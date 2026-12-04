from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from hedged_read import Reader


@contextmanager
def serve(respond):
    class Fixture(BaseHTTPRequestHandler):
        def do_GET(self):
            status, body = respond(self.path)
            try:
                self.send_response(status)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, fmt, *args):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Fixture) as server:
        worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            worker.join()


def exercise():
    primary_started, release_primary = Event(), Event()

    def primary(path):
        primary_started.set()
        release_primary.wait(3)
        return 200, b'replica data'

    def backup(path):
        assert primary_started.wait(2)
        return 200, b'replica data'

    with serve(primary) as first, serve(backup) as second:
        try:
            return Reader(first, second).get('/record', hedge_after=0.05, timeout=2)
        finally:
            release_primary.set()


if __name__ == '__main__':
    from hedged_read import Response

    assert exercise() == Response('backup', b'replica data')
    print('winner=backup payload=replica_data returned_while_primary_waiting=true')
