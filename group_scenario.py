"""Loopback replicas for the shared-backup-group acceptance scenarios.

The backup replica implements the trusted replica contract: an actual GET
(carrying ``X-Backup-Work``) is one plain GET on the original path and its
final response is only written after the work exits; ``POST
/_backup_stop/<id>`` answers ``204`` only once that work has exited and could
never start again, and may be repeated.  Every actual GET can be held open, and
a stop can be made to genuinely terminate a held work, so tests can script
joins, exits and confirmed stops.  The primary replica answers ``503`` (release
in progress) unless a per-path gate lets it through.
"""
import http.client
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        # Clients hang up on purpose in several scenarios.
        return


def _handler_for(server_obj):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            return server_obj.handle_get(self)

        def do_POST(self):
            return server_obj.handle_post(self)

    return Handler


def _reply(handler, status, body=b''):
    handler.send_response(status)
    handler.send_header('Content-Length', str(len(body)))
    handler.end_headers()
    if body:
        try:
            handler.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


class _Served:
    def __init__(self):
        self.server = None
        self.thread = None

    def endpoint(self):
        return self.server.server_address

    def stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.thread.join()
            self.server = None

    def _serve(self):
        server = _QuietServer(('127.0.0.1', 0), _handler_for(self))
        thread = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': 0.01}, daemon=True)
        thread.start()
        self.server, self.thread = server, thread
        return self


class _Work:
    __slots__ = ('work_id', 'path', 'hold', 'stop', 'running', 'exited', 'abort')

    def __init__(self, work_id, path, hold):
        self.work_id = work_id
        self.path = path
        self.hold = hold
        self.stop = Event()
        self.running = True
        self.exited = Event()
        self.abort = Event()


class BackupReplica(_Served):
    """Trusted backup replica with explicit work-exit and stop semantics."""

    def __init__(self):
        super().__init__()
        self.lock = threading.Lock()
        self.generation = 0
        self.holds = {}               # path -> Event holding actual GETs
        self._open_gates = set()      # paths explicitly held open
        self.works = {}               # work id -> _Work
        self.stop_requests = []       # every id asked to stop
        self.gets = []                # (path, work id) for actual GETs
        self.probes = []              # paths of non-actual GETs
        self.overlap = 0
        self.peak_overlap = 0
        self.stop_terminates = True   # a stop genuinely ends held work
        self.truncate_paths = {}      # path -> remaining works that drop
        self.error_paths = {}         # path -> HTTP status for actual works

    # -- scripting ---------------------------------------------------------

    def next_generation(self):
        with self.lock:
            self.generation += 1
            self.stop_requests.clear()
        return self.generation

    def body(self, path):
        with self.lock:
            return ('path=%s generation=%d'
                    % (path, self.generation)).encode('ascii')

    def gets_for(self, path):
        with self.lock:
            return [wid for seen, wid in self.gets if seen == path]

    def wait_started(self, count=1, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                if len(self.gets) >= count:
                    return True
            time.sleep(0.01)
        return False

    def wait_exited(self, work_id, timeout=5):
        with self.lock:
            work = self.works.get(work_id)
        return work is not None and work.exited.wait(timeout)

    def running(self, work_id):
        with self.lock:
            work = self.works.get(work_id)
            return work is not None and work.running

    def snapshot(self):
        with self.lock:
            return {
                'gets': list(self.gets),
                'probes': list(self.probes),
                'peak_overlap': self.peak_overlap,
                'stop_requests': list(self.stop_requests),
                'running': {wid: w.running for wid, w in self.works.items()},
            }

    def release(self, path):
        with self.lock:
            self._open_gates.discard(path)
            self.holds.setdefault(path, Event()).set()

    def hold(self, path):
        with self.lock:
            event = self.holds.setdefault(path, Event())
            event.clear()
            self._open_gates.add(path)
        return event

    def request_stop(self, work_id):
        return _post_stop(self.endpoint(), work_id)

    def truncate(self, path, times=1):
        with self.lock:
            self.truncate_paths[path] = times

    def fail_with(self, path, status):
        with self.lock:
            self.error_paths[path] = status

    # -- HTTP --------------------------------------------------------------

    def handle_get(self, handler):
        work_id = handler.headers.get('X-Backup-Work')
        if work_id is None or not (1 <= len(work_id) <= 64) or not all(
                c.isalnum() or c in '_-' for c in work_id):
            with self.lock:
                self.probes.append(handler.path)
            return _reply(handler, 503)

        with self.lock:
            hold = self.holds.get(handler.path)
            if hold is None:
                hold = Event()
                hold.set()
            error = self.error_paths.get(handler.path)
            work = _Work(work_id, handler.path, hold)
            self.works[work_id] = work
            self.gets.append((handler.path, work_id))
            self.overlap += 1
            self.peak_overlap = max(self.peak_overlap, self.overlap)

        while not work.abort.is_set():
            if work.hold.wait(0.02):
                break
        if work.abort.is_set():
            with self.lock:
                work.running = False
                self.overlap -= 1
            work.exited.set()
            handler.close_connection = True
            try:
                handler.connection.close()
            except OSError:
                pass
            return
        if error is not None:
            try:
                _reply(handler, error)
            finally:
                with self.lock:
                    work.running = False
                    self.overlap -= 1
            work.exited.set()
            return
        body = self.body(handler.path)
        with self.lock:
            truncate = self.truncate_paths.get(handler.path, 0) > 0
            if truncate:
                self.truncate_paths[handler.path] -= 1
        try:
            if truncate:
                # A complete header, a partial body, then the connection drops:
                # the work exits without delivering a usable response.
                handler.send_response(200)
                handler.send_header('Content-Length', str(len(body)))
                handler.end_headers()
                try:
                    handler.wfile.write(body[:max(0, len(body) - 4)])
                except (BrokenPipeError, ConnectionResetError):
                    pass
                handler.close_connection = True
            else:
                _reply(handler, 200, body)
        finally:
            with self.lock:
                work.running = False
                self.overlap -= 1
            work.exited.set()

    def handle_post(self, handler):
        if not handler.path.startswith('/_backup_stop/'):
            return _reply(handler, 404)
        work_id = handler.path[len('/_backup_stop/'):]
        with self.lock:
            self.stop_requests.append(work_id)
            work = self.works.get(work_id)
        if work is None or not work.running:
            return _reply(handler, 204)       # exited: can never start again
        if not self.stop_terminates:
            return _reply(handler, 409)       # cannot stop it; it keeps going
        work.stop.set()
        work.abort.set()
        with self.lock:
            self.holds.setdefault(work.path, Event()).set()
        if not work.exited.wait(5):
            return _reply(handler, 409)
        return _reply(handler, 204)


def _post_stop(endpoint, work_id):
    conn = http.client.HTTPConnection(*endpoint, timeout=5)
    try:
        conn.request('POST', '/_backup_stop/' + work_id, body=b'',
                     headers={'Content-Length': '0'})
        reply = conn.getresponse()
        reply.read()
        return reply.status
    finally:
        conn.close()


class PrimaryReplica(_Served):
    """A primary that reports release-in-progress unless a path is released."""

    def __init__(self):
        super().__init__()
        self.lock = threading.Lock()
        self.requests = []
        self.healthy = {}          # path -> bytes to answer 200 with
        self.gates = {}            # path -> Event that must be set for 200
        self.seen = {}             # path -> Event set when a GET arrives

    def release(self, path, body=b'primary body'):
        with self.lock:
            self.healthy[path] = body
            self.gates.setdefault(path, Event()).set()

    def pause(self, path):
        with self.lock:
            self.healthy.pop(path, None)
            gate = self.gates.setdefault(path, Event())
            gate.clear()
        return gate

    def wait_seen(self, path, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.lock:
                event = self.seen.get(path)
            if event is not None and event.is_set():
                return True
            time.sleep(0.01)
        return False

    def handle_get(self, handler):
        with self.lock:
            self.requests.append(handler.path)
            self.seen.setdefault(handler.path, Event()).set()
            gate = self.gates.get(handler.path)
        if gate is not None:
            gate.wait(30)
        with self.lock:
            body = self.healthy.get(handler.path)
        if body is None:
            return _reply(handler, 503)
        return _reply(handler, 200, body)

    def handle_post(self, handler):
        return _reply(handler, 405)

    def count(self, path):
        with self.lock:
            return sum(1 for seen in self.requests if seen == path)
