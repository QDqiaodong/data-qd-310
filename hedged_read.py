"""Bounded speculative reads from two trusted HTTP replicas."""
import base64
import hashlib
import json
import math
import re
import socket
import time
import uuid
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler
from queue import Empty, Queue
from socketserver import ThreadingTCPServer
from threading import BoundedSemaphore, Condition, Event, Thread


MAX_BODY = 1024 * 1024
MAX_RANGE_LENGTH = 8 * 1024 * 1024
MIN_BLOCK = 4096
MAX_BLOCK = 65536
MAX_TIMEOUT = 60
MAX_RANGE_GETS = 3
MAX_GROUP_SLOTS = 4
MAX_GROUP_WAITERS = 16
MAX_GROUP_TIMEOUT = 30

_ETAG = re.compile(r'"[A-Za-z0-9._-]{1,64}"')
_DIGEST = re.compile(r'[0-9a-f]{64}')
_CONTENT_RANGE = re.compile(r'bytes (\d+)-(\d+)/(\d+)')


class ReadFailed(OSError):
    pass


class BackupCapacity(ReadFailed):
    """A grouped read could not get backup work capacity.

    ``reason`` is ``'capacity'`` when another path holds every group slot,
    ``'full'`` when the group already tracks its maximum number of waiters,
    and ``'group'`` when the running group could not be reached or stopped
    doing the work in time.
    """

    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


class RangeReadFailed(ReadFailed):
    """A bounded same-version range read could not be completed.

    ``reason`` is ``'version'`` when a replica answered a conditional request
    with 412, ``'replica'`` when no replica can advance the read, ``'capacity'``
    when a needed replica slot is held, and ``'budget'`` when continuing would
    exceed the GET count or response-body byte allowance.
    """

    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class Response:
    replica: str
    body: bytes


class _VersionChanged(Exception):
    """A replica answered the conditional request with 412."""


class _NotCandidate(Exception):
    """A response was not a usable same-version 206 for the requested range."""


class _Interrupted(Exception):
    """The candidate response ended before its declared range."""


class _DigestMismatch(Exception):
    """A fully received block did not match its manifest digest."""


class _BudgetExceeded(Exception):
    """Reading further would exceed the response-body allowance."""


@dataclass
class _RangeProgress:
    offset: int = 0
    used: int = 0
    gets: int = 0


def _timed_out(error, deadline):
    """Classify an I/O error as an exhausted deadline.

    ``socket.timeout`` is only an alias of :class:`TimeoutError` from Python
    3.10, so also treat the legacy class and any error observed after the
    deadline as expiry.
    """
    return (isinstance(error, (TimeoutError, socket.timeout))
            or time.monotonic() >= deadline)


def _valid_endpoint(endpoint):
    return (isinstance(endpoint, tuple) and len(endpoint) == 2
            and isinstance(endpoint[0], str) and bool(endpoint[0])
            and type(endpoint[1]) is int and 1 <= endpoint[1] <= 65535)


def _valid_group_path(path):
    return (type(path) is str and 1 <= len(path) <= 256
            and path.startswith('/')
            and all('!' <= character <= '~' for character in path))


def _finite_seconds(value, *, allow_zero):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError('expected a finite number of seconds')
    try:
        finite = math.isfinite(value)
    except OverflowError:
        finite = False
    if not finite or value < 0 or (not allow_zero and value == 0):
        raise ValueError('expected a finite number of seconds')
    return value


def _http_fetch(endpoint, path, deadline, headers=None):
    left = deadline - time.monotonic()
    if left <= 0:
        raise TimeoutError('read deadline reached')
    conn = HTTPConnection(*endpoint, timeout=left)
    reply = None
    try:
        conn.request('GET', path, headers=headers or {})
        reply = conn.getresponse()
        if reply.status != 200:
            raise ReadFailed(f'HTTP {reply.status}')
        chunks = bytearray()
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError('read deadline reached')
            # HTTPConnection may detach the socket on connection-close responses.
            # The caller deadline still bounds selection even if a worker is draining.
            if conn.sock is not None:
                conn.sock.settimeout(left)
            part = reply.read1(min(65536, MAX_BODY + 1 - len(chunks)))
            if not part:
                if reply.length not in (None, 0):
                    raise ReadFailed('incomplete response')
                return bytes(chunks)
            chunks.extend(part)
            if len(chunks) > MAX_BODY:
                raise ReadFailed('response exceeds size limit')
    finally:
        if reply is not None:
            reply.close()
        conn.close()


class Reader:
    def __init__(self, primary, backup, *, primary_slots=8, backup_slots=1):
        if (type(primary_slots) is not int or primary_slots < 1
                or type(backup_slots) is not int or backup_slots < 0):
            raise ValueError('invalid concurrency limits')
        self._primary, self._backup = primary, backup
        self._primary_slots = BoundedSemaphore(primary_slots)
        self._backup_slots = BoundedSemaphore(backup_slots)

    @staticmethod
    def _fetch(endpoint, path, deadline, headers=None):
        return _http_fetch(endpoint, path, deadline, headers)

    def get(self, path, *, hedge_after, timeout):
        if not (math.isfinite(hedge_after) and math.isfinite(timeout) and 0 <= hedge_after < timeout):
            raise ValueError('expected 0 <= hedge_after < timeout')
        start = time.monotonic()
        deadline = start + timeout
        completions = Queue()

        def launch(label, endpoint, slots):
            if not slots.acquire(blocking=False):
                return False

            def run():
                try:
                    outcome = Response(label, self._fetch(endpoint, path, deadline))
                except (OSError, HTTPException, ValueError) as error:
                    outcome = error
                finally:
                    slots.release()
                completions.put((label, outcome, time.monotonic()))

            try:
                Thread(target=run, daemon=True).start()
            except BaseException:
                slots.release()
                raise
            return True

        if not launch('primary', self._primary, self._primary_slots):
            raise ReadFailed('primary concurrency limit reached')
        errors = {}
        pending = 1
        backup_decided = False
        while pending:
            now = time.monotonic()
            if now >= deadline:
                raise TimeoutError('read deadline reached')
            wake = deadline if backup_decided or 'primary' in errors else start + hedge_after
            try:
                label, outcome, finished = completions.get(timeout=max(0, wake - now))
            except Empty:
                if backup_decided:
                    raise TimeoutError('read deadline reached') from None
            else:
                pending -= 1
                if finished > deadline:
                    raise TimeoutError('read deadline reached')
                if isinstance(outcome, Response):
                    return outcome
                errors[label] = str(outcome)
            if not backup_decided:
                backup_decided = True
                if launch('backup', self._backup, self._backup_slots):
                    pending += 1
                else:
                    errors['backup'] = 'concurrency limit reached'
        raise ReadFailed(f'replica reads failed: {errors}')

    def get_group(self, path, *, group, hedge_after, timeout):
        """Hedge the primary with work coordinated by a loopback backup group.

        Backup work is shared by every front-end process that joins the group
        while it is reading the same ``path``.  The group owns the actual GET,
        its slot accounting and the result, so a caller can leave (success,
        deadline or process exit) without cancelling work another caller still
        needs.  Primary I/O still uses this instance's primary replica and
        primary concurrency limit; the instance's own backup limit is unused.
        """
        if not _valid_group_path(path):
            raise ValueError('path must be 1-256 visible ASCII characters '
                             'starting with /')
        if not _valid_endpoint(group):
            raise ValueError('group must be a (host, port) address')
        _finite_seconds(hedge_after, allow_zero=True)
        _finite_seconds(timeout, allow_zero=False)
        if not (0 <= hedge_after < timeout <= MAX_GROUP_TIMEOUT):
            raise ValueError('expected 0 <= hedge_after < timeout <= %d'
                             % MAX_GROUP_TIMEOUT)

        start = time.monotonic()
        deadline = start + timeout
        completions = Queue()
        abandoned = Event()
        primary_pending = False
        backup_pending = False
        backup_started = False
        denial = None
        errors = {}

        def run_primary():
            try:
                outcome = Response(
                    'primary', self._fetch(self._primary, path, deadline))
            except (OSError, HTTPException, ValueError) as error:
                outcome = error
            finally:
                self._primary_slots.release()
            completions.put(('primary', outcome, time.monotonic()))

        def run_backup():
            try:
                outcome = _join_group(group, path, deadline, abandoned)
            except BaseException as error:      # noqa: BLE001
                outcome = error
            completions.put(('backup', outcome, time.monotonic()))

        if self._primary_slots.acquire(blocking=False):
            try:
                Thread(target=run_primary, daemon=True).start()
            except BaseException:
                self._primary_slots.release()
                raise
            primary_pending = True
        else:
            errors['primary'] = 'concurrency limit reached'

        try:
            while True:
                now = time.monotonic()
                if now >= deadline:
                    raise TimeoutError('read deadline reached')
                if not backup_started and (not primary_pending
                                           or now >= start + hedge_after):
                    backup_started = True
                    Thread(target=run_backup, daemon=True).start()
                    backup_pending = True

                if primary_pending and not backup_started:
                    wake = start + hedge_after
                else:
                    wake = deadline
                try:
                    label, outcome, finished = completions.get(
                        timeout=max(0, wake - now))
                except Empty:
                    continue

                if finished > deadline:
                    raise TimeoutError('read deadline reached')
                if label == 'primary':
                    primary_pending = False
                else:
                    backup_pending = False

                if isinstance(outcome, Response):
                    return outcome
                if isinstance(outcome, BackupCapacity):
                    denial = outcome
                elif isinstance(outcome, TimeoutError):
                    raise TimeoutError('read deadline reached')
                else:
                    errors[label] = str(outcome)

                if backup_started and not primary_pending and not backup_pending:
                    if denial is not None:
                        raise denial
                    raise ReadFailed(f'replica reads failed: {errors}')
        finally:
            abandoned.set()

    def read_into(self, path, *, etag, length, block_size, digests,
                  write_block, timeout):
        """Fetch one immutable, same-version object and commit it block by block.

        The object is identified by the strong ``etag`` from the release
        manifest and must have exactly ``length`` bytes with the supplied per
        block SHA-256 ``digests``.  Each block is verified before
        ``write_block(offset, data)`` is called; committed blocks are never
        repeated.  Reads start on the primary replica; an interrupted primary
        response may be continued from a block boundary on the backup.

        Raises :class:`RangeReadFailed` for version changes, unusable replicas,
        missing slots and exhausted GET/body budgets.  The shared deadline
        raises :class:`TimeoutError`.  Exceptions from ``write_block`` are
        propagated unchanged and end the call.
        """
        start = time.monotonic()
        if type(path) is not str:
            raise ValueError('path must be a string')
        if not isinstance(etag, str) or _ETAG.fullmatch(etag) is None:
            raise ValueError('etag must be a quoted strong ETag')
        if type(length) is not int or not (1 <= length <= MAX_RANGE_LENGTH):
            raise ValueError('length must be an integer between 1 and %d'
                             % MAX_RANGE_LENGTH)
        if type(block_size) is not int or not (MIN_BLOCK <= block_size <= MAX_BLOCK):
            raise ValueError('block_size must be an integer between %d and %d'
                             % (MIN_BLOCK, MAX_BLOCK))
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise ValueError('timeout must be a finite number of seconds')
        try:
            finite = math.isfinite(timeout)
        except OverflowError:
            finite = False
        if not finite or not (0 < timeout <= MAX_TIMEOUT):
            raise ValueError('timeout must be greater than 0 and at most %d'
                             % MAX_TIMEOUT)
        if isinstance(digests, (str, bytes, bytearray)):
            raise ValueError('digests must be a sequence of SHA-256 hex strings')
        try:
            digest_list = list(digests)
        except TypeError:
            raise ValueError(
                'digests must be a sequence of SHA-256 hex strings') from None
        block_count = (length + block_size - 1) // block_size
        if len(digest_list) != block_count:
            raise ValueError('digests must match the number of blocks')
        for digest in digest_list:
            if not isinstance(digest, str) or _DIGEST.fullmatch(digest) is None:
                raise ValueError('digests must be lowercase SHA-256 hex strings')
        digest_list = tuple(digest_list)
        if not callable(write_block):
            raise ValueError('write_block must be callable')

        deadline = start + timeout
        body_allowance = length + block_size
        progress = _RangeProgress()

        labels = {'primary': self._primary, 'backup': self._backup}
        slots = {'primary': self._primary_slots, 'backup': self._backup_slots}
        label = 'primary'
        failed_since_progress = set()

        while progress.offset < length:
            if time.monotonic() >= deadline:
                raise TimeoutError('read deadline reached')
            if progress.gets >= MAX_RANGE_GETS:
                raise RangeReadFailed(
                    'budget', 'GET allowance exhausted before the object was complete')
            if progress.used >= body_allowance:
                raise RangeReadFailed(
                    'budget', 'response body allowance exhausted before the object was complete')
            # Even a perfect continuation would have to read every remaining
            # byte, so if that cannot fit there is no need to start a GET.
            if progress.used + (length - progress.offset) > body_allowance:
                raise RangeReadFailed(
                    'budget', 'remaining bytes exceed the response body allowance')

            semaphore = slots[label]
            if not semaphore.acquire(blocking=False):
                raise RangeReadFailed('capacity', '%s slot is busy' % label)
            progress.gets += 1
            before = progress.offset
            try:
                try:
                    self._range_transfer(
                        labels[label], path, etag, progress.offset, length - 1,
                        deadline, progress, body_allowance, block_size, length,
                        digest_list, write_block)
                except _VersionChanged:
                    raise RangeReadFailed(
                        'version', 'replica reported that another version is published')
                except _BudgetExceeded:
                    raise RangeReadFailed(
                        'budget', 'response body allowance exhausted before the object was complete')
                except (_Interrupted, _NotCandidate, _DigestMismatch) as error:
                    if progress.offset > before:
                        # Some progress was made on this replica; only this
                        # replica has failed since the last committed block.
                        failed_since_progress = {label}
                    else:
                        failed_since_progress.add(label)
                    other = 'backup' if label == 'primary' else 'primary'
                    if other in failed_since_progress:
                        # Neither replica can advance from here.  Continuing is
                        # only possible by spending a GET or byte allowance we
                        # do not have; otherwise the replicas themselves failed.
                        remaining = length - progress.offset
                        if (progress.gets >= MAX_RANGE_GETS
                                or progress.used + remaining > body_allowance):
                            raise RangeReadFailed(
                                'budget', 'continuation allowance exhausted')
                        raise RangeReadFailed('replica', str(error))
                    label = other
            finally:
                # The transfer closes its connection before raising, so the
                # slot is only offered again after that I/O has been cleaned up.
                semaphore.release()

            if progress.offset >= length:
                return length

    def _range_transfer(self, endpoint, path, etag, start, end, deadline,
                        progress, body_allowance, block_size, length,
                        digests, write_block):
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError('read deadline reached')
        conn = HTTPConnection(*endpoint, timeout=left)
        reply = None
        try:
            try:
                conn.request('GET', path, headers={
                    'If-Match': etag,
                    'Range': 'bytes=%d-%d' % (start, end),
                })
                reply = conn.getresponse()
            except (OSError, HTTPException) as error:
                if _timed_out(error, deadline):
                    raise TimeoutError('read deadline reached') from error
                raise _Interrupted(str(error)) from error

            if time.monotonic() >= deadline:
                raise TimeoutError('read deadline reached')
            if reply.status == 412:
                raise _VersionChanged()
            if reply.status != 206:
                raise _NotCandidate('HTTP %d' % reply.status)

            tag = reply.getheader('ETag')
            if tag is None or tag.strip() != etag:
                raise _NotCandidate('missing or mismatched ETag')
            content_range = reply.getheader('Content-Range')
            match = _CONTENT_RANGE.fullmatch((content_range or '').strip())
            if (match is None or int(match.group(1)) != start
                    or int(match.group(2)) != end
                    or int(match.group(3)) != length):
                raise _NotCandidate('mismatched Content-Range')
            declared = reply.getheader('Content-Length')
            try:
                declared_length = int(declared)
            except (TypeError, ValueError):
                declared_length = -1
            if declared_length != end - start + 1:
                raise _NotCandidate('mismatched Content-Length')

            self._range_blocks(reply, conn, deadline, progress, body_allowance,
                               block_size, length, digests, write_block)
        finally:
            if reply is not None:
                try:
                    reply.close()
                except OSError:
                    pass
            try:
                conn.close()
            except OSError:
                pass

    def _range_blocks(self, reply, conn, deadline, progress, body_allowance,
                      block_size, length, digests, write_block):
        buffer = bytearray()
        while progress.offset < length:
            block_start = progress.offset
            block_end = min(block_start + block_size, length)
            block_length = block_end - block_start
            need = block_length - len(buffer)
            room = body_allowance - progress.used
            if room <= 0 or need > room:
                raise _BudgetExceeded()

            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError('read deadline reached')
            # HTTPConnection may detach the socket on connection-close responses.
            if conn.sock is not None:
                conn.sock.settimeout(left)
            try:
                part = reply.read1(need)
            except (OSError, HTTPException) as error:
                if _timed_out(error, deadline):
                    raise TimeoutError('read deadline reached') from error
                raise _Interrupted(str(error)) from error
            if not part:
                if time.monotonic() >= deadline:
                    raise TimeoutError('read deadline reached')
                raise _Interrupted('response ended before the block was complete')

            progress.used += len(part)
            buffer.extend(part)
            if len(buffer) == block_length:
                index = block_start // block_size
                if hashlib.sha256(buffer).hexdigest() != digests[index]:
                    raise _DigestMismatch(
                        'block at offset %d failed verification' % block_start)
                if time.monotonic() >= deadline:
                    raise TimeoutError('read deadline reached')
                write_block(block_start, bytes(buffer))
                progress.offset = block_end
                buffer.clear()














# --- Shared backup work group ------------------------------------------------
#
# ``BackupGroup`` runs a loopback control server.  Front-end calls register
# with ``Reader.get_group``; the group starts and owns the actual backup GET,
# so one round of work per path serves every caller that joined it and outlives
# callers that leave.  A round keeps its slot until its work has genuinely
# exited.  When exit cannot be observed directly (the connection was lost or a
# response was abandoned), the replica's ``POST /_backup_stop/<work ID>``
# ``204`` is required before the slot is reused -- never a caller leaving, a
# closed socket or a deadline.

_STOP_ROUTE = '/_backup_stop/'
_CONTROL_JOIN = '/_work/join'
_CONTROL_POLL = '/_work/poll'
_CONTROL_LEAVE = '/_work/leave'
_NEGOTIATE_TIMEOUT = 5.0
_CALLER_STALE = 2.0   # no poll for this long: the front-end has exited


class _Round:
    """One deliverable round of backup work for a path.

    Only callers that joined before the work produced its body receive that
    body.  The round then finishes and releases its slot, so a later call
    starts fresh work and never treats the finished body as a cache.  A round
    makes at most two actual backup GETs, never in parallel.
    """

    def __init__(self, path):
        self.path = path
        self.tokens = set()
        self.work = None
        self.gets = 0
        self.aborted = False
        self.finished = False
        self.holds_slot = True


class _BackupWork:
    def __init__(self, round_):
        self.round = round_
        self.work_id = uuid.uuid4().hex
        self.state = 'live'            # live -> stopped -> exited
        self.stop_attempts = 0


def _post_stop(backup, work_id):
    """``POST /_backup_stop/<id>``; returns the status or ``None``."""
    conn = HTTPConnection(*backup, timeout=MAX_GROUP_TIMEOUT)
    reply = None
    try:
        conn.request('POST', _STOP_ROUTE + work_id, body=b'',
                     headers={'Content-Length': '0'})
        reply = conn.getresponse()
        reply.read()
        return reply.status
    except (OSError, HTTPException):
        return None
    finally:
        if reply is not None:
            reply.close()
        conn.close()


class BackupGroup:
    """A loopback group that owns and shares actual backup work.

    Entering the context starts a control server bound to ``127.0.0.1``.  Its
    ``address`` is passed to foreground processes on this host, which call
    ``Reader.get_group``.  The group performs the actual backup GET itself and
    keeps it running while members come and go, so one round serves every call
    that joined it and a departing caller cannot cancel it.  ``slots`` (1-4)
    bounds actual backup work; a call whose path cannot obtain a slot is
    denied immediately instead of queueing.

    A work that delivered a complete ``200`` has delivered its final answer.
    A work whose replica acknowledges a stop with ``204`` has exited.  Those
    are the only two ways a round's slot becomes reusable.
    """

    def __init__(self, backup, *, slots=1):
        if not _valid_endpoint(backup):
            raise ValueError('backup must be a (host, port) address')
        if type(slots) is not int or not (1 <= slots <= MAX_GROUP_SLOTS):
            raise ValueError('slots must be an integer between 1 and %d'
                             % MAX_GROUP_SLOTS)
        self._backup = backup
        self._slots = slots
        self._cond = Condition()
        self._rounds = {}             # path -> _Round (holding a slot)
        self._callers = {}            # token -> [round, last poll time]
        self._results = {}            # token -> ('body', bytes)|('failed', str)
        self._denials = 0
        self._used = 0                # rounds plus unconfirmed stops
        self._seq = 0
        self._closed = False
        self._server = None
        self._worker = None
        self._reaper = None
        self._reaper_stop = Event()

    # -- context management ------------------------------------------------

    def __enter__(self):
        if self._server is not None:
            raise RuntimeError('BackupGroup is already running')
        server = _GroupServer(('127.0.0.1', 0), _GroupHandler)
        server.group = self
        worker = Thread(target=server.serve_forever,
                        kwargs={'poll_interval': 0.01}, daemon=True)
        worker.start()
        self._server, self._worker = server, worker
        self._reaper_stop = Event()
        self._reaper = Thread(target=self._reap, daemon=True)
        self._reaper.start()
        return self

    def _reap(self):
        """Drop callers whose front-end stopped polling, without new joins."""
        while not self._reaper_stop.wait(0.5):
            with self._cond:
                self._prune()
                self._cond.notify_all()

    @property
    def address(self):
        if self._server is None:
            raise RuntimeError('BackupGroup is not running')
        return self._server.server_address

    def status(self):
        with self._cond:
            self._prune()
            waiters = {}
            for info in self._callers.values():
                path = info[0].path
                waiters[path] = waiters.get(path, 0) + 1
            return {'waiters': waiters, 'capacity_denials': self._denials}

    def __exit__(self, exc_type, exc, tb):
        if self._server is None:
            return False
        with self._cond:
            self._closed = True
            for round_ in list(self._rounds.values()):
                round_.finished = True
                self._begin_stop(round_)
            self._cond.notify_all()
        self._reaper_stop.set()
        self._reaper.join()
        self._server.shutdown()
        self._server.server_close()
        self._worker.join()
        self._server = self._worker = self._reaper = None
        return False

    # -- front-end control (called by the control server) ------------------

    def join(self, path):
        """Start or join a round; return a token or an immediate denial."""
        launch = None
        with self._cond:
            self._prune()
            if self._closed:
                self._denials += 1
                return {'kind': 'deny', 'reason': 'group'}
            if len(self._callers) >= MAX_GROUP_WAITERS:
                self._denials += 1
                return {'kind': 'deny', 'reason': 'full'}
            round_ = self._rounds.get(path)
            if round_ is None:
                if self._used >= self._slots:
                    self._denials += 1
                    return {'kind': 'deny', 'reason': 'capacity'}
                round_ = _Round(path)
                self._rounds[path] = round_
                self._used += 1
                round_.gets = 1
                launch = self._new_work(round_)
            elif round_.aborted:
                # This round's delivery was lost with its last caller, and its
                # work has not been confirmed exited, so its slot is still
                # counted.  A new call starts a fresh round only once the slot
                # comes back.
                self._denials += 1
                return {'kind': 'deny', 'reason': 'capacity'}
            elif len(round_.tokens) >= MAX_GROUP_WAITERS:
                self._denials += 1
                return {'kind': 'deny', 'reason': 'full'}
            self._seq += 1
            token = self._seq
            round_.tokens.add(token)
            self._callers[token] = [round_, time.monotonic()]
        if launch is not None:
            self._start(round_, launch)
        return {'kind': 'ok', 'token': token}

    def poll(self, token, wait):
        """Return the caller's result, or ``waiting`` after ``wait`` seconds."""
        end = time.monotonic() + wait
        with self._cond:
            while True:
                result = self._results.pop(token, None)
                if result is not None:
                    self._callers.pop(token, None)
                    if result[0] == 'body':
                        return {'state': 'done',
                                'body': base64.b64encode(result[1])
                                .decode('ascii')}
                    return {'state': 'failed', 'error': result[1]}
                if token not in self._callers:
                    return {'state': 'gone'}
                self._callers[token][1] = time.monotonic()
                left = end - time.monotonic()
                if left <= 0:
                    return {'state': 'waiting'}
                self._cond.wait(left)

    def leave(self, token):
        """Withdraw a caller without taking other callers' chance away."""
        with self._cond:
            info = self._callers.pop(token, None)
            self._results.pop(token, None)
            if info is None:
                return
            round_ = info[0]
            round_.tokens.discard(token)
            if round_.finished or round_.aborted or round_.tokens:
                return
            # The last eligible caller left while the work could still deliver.
            round_.aborted = True
            self._begin_stop(round_)

    # -- work orchestration ------------------------------------------------

    def _prune(self):
        """Forget callers whose front-end stopped polling (it has exited)."""
        now = time.monotonic()
        for token, info in list(self._callers.items()):
            if now - info[1] < _CALLER_STALE:
                continue
            del self._callers[token]
            self._results.pop(token, None)
            round_ = info[0]
            round_.tokens.discard(token)
            if round_.finished or round_.aborted or round_.tokens:
                continue
            round_.aborted = True
            self._begin_stop(round_)

    def _new_work(self, round_):
        round_.work = _BackupWork(round_)
        return round_.work

    def _start(self, round_, work):
        Thread(target=self._run, args=(round_, work), daemon=True).start()

    def _begin_stop(self, round_):
        """Stop the round's work (or free the slot if it already exited)."""
        if not round_.holds_slot:
            return
        work = round_.work
        if work is None:
            self._release_slot(round_)       # never started
            return
        if work.state == 'exited':
            self._release_slot(round_)
            return
        if work.state == 'stopped':
            return                           # a stop is already in progress
        work.state = 'stopped'
        Thread(target=self._stop, args=(round_, work), daemon=True).start()

    def _maybe_replace(self, round_):
        """After a confirmed exit, give a surviving caller one replacement."""
        if (not round_.holds_slot or self._closed or round_.aborted
                or round_.finished or not round_.tokens or round_.gets >= 2):
            if not round_.finished and not round_.aborted:
                # The replica's final answer, or exhausted replacement, is
                # authoritative for the callers still waiting.
                self._fail(round_, 'backup work exited before delivering')
            else:
                self._release_slot(round_)
            return
        round_.gets += 1
        work = self._new_work(round_)
        self._start(round_, work)

    def _release_slot(self, round_):
        if round_.holds_slot:
            round_.holds_slot = False
            self._used -= 1
            if round_.aborted or round_.finished:
                # An aborted round never again serves anybody; drop it so the
                # next call for this path starts fresh work.
                if self._rounds.get(round_.path) is round_:
                    del self._rounds[round_.path]
            self._cond.notify_all()

    def _deliver(self, round_, body):
        round_.finished = True
        for token in round_.tokens:
            self._results[token] = ('body', body)
        self._release_slot(round_)

    def _fail(self, round_, message):
        round_.finished = True
        for token in round_.tokens:
            self._results[token] = ('failed', message)
        self._release_slot(round_)

    def _run(self, round_, work):
        """One actual backup GET, bounded by the group's own work deadline."""
        deadline = time.monotonic() + MAX_GROUP_TIMEOUT
        conn = HTTPConnection(*self._backup, timeout=MAX_GROUP_TIMEOUT)
        reply = None
        body = None
        lost = False
        failed = None
        try:
            try:
                conn.request('GET', round_.path,
                             headers={'X-Backup-Work': work.work_id})
                reply = conn.getresponse()
            except (OSError, HTTPException, ValueError):
                lost = True
            if reply is not None:
                if reply.status != 200:
                    failed = 'HTTP %d' % reply.status
                else:
                    chunks = bytearray()
                    while True:
                        left = deadline - time.monotonic()
                        if left <= 0 or conn.sock is None:
                            lost = True
                            break
                        conn.sock.settimeout(left)
                        try:
                            part = reply.read1(
                                min(65536, MAX_BODY + 1 - len(chunks)))
                        except (OSError, HTTPException, ValueError):
                            lost = True
                            break
                        if not part:
                            if reply.length not in (None, 0):
                                lost = True
                            else:
                                body = bytes(chunks)
                            break
                        chunks.extend(part)
                        if len(chunks) > MAX_BODY:
                            failed = 'response exceeds size limit'
                            break
        finally:
            if reply is not None:
                try:
                    reply.close()
                except OSError:
                    pass
            try:
                conn.close()
            except OSError:
                pass

        with self._cond:
            # A complete body or a final non-200 means the replica finished
            # this work, even if a stop request was also in flight.
            if body is not None:
                work.state = 'exited'
                if not round_.aborted and not round_.finished:
                    self._deliver(round_, body)
                else:
                    self._release_slot(round_)      # discard the late body
            elif failed is not None:
                work.state = 'exited'
                if not round_.aborted and not round_.finished:
                    self._fail(round_, failed)
                else:
                    self._release_slot(round_)
            elif lost:
                if work.state == 'live':
                    # The replica may still be running: require a stop.
                    self._begin_stop(round_)
            self._cond.notify_all()

    def _stop(self, round_, work):
        """Stop actual work; only a ``204`` lets its slot move on."""
        status = _post_stop(self._backup, work.work_id)
        with self._cond:
            if status != 204:
                # Unconfirmed: the work may still run, so keep its slot.  A
                # bounded retry may still confirm the exit; after that the slot
                # simply stays counted rather than being released early.
                if work.stop_attempts < 40 and not round_.finished:
                    work.stop_attempts += 1
                    Thread(target=self._retry_stop, args=(round_, work),
                           daemon=True).start()
                return
            work.state = 'exited'
            if round_.finished:
                if round_.holds_slot:
                    self._release_slot(round_)
            elif not round_.aborted and round_.tokens:
                # Genuinely stopped and someone still waits: one sequential,
                # non-parallel replacement per round.
                self._maybe_replace(round_)
            else:
                self._release_slot(round_)
            self._cond.notify_all()

    def _retry_stop(self, round_, work):
        time.sleep(0.25)
        with self._cond:
            if round_.finished:
                return
        self._stop(round_, work)


def _control(group, route, message, timeout):
    """Send one JSON control message to a group and return its reply."""
    body = json.dumps(message).encode('ascii')
    conn = HTTPConnection(*group, timeout=timeout)
    reply = None
    try:
        conn.request('POST', route, body=body,
                     headers={'Content-Type': 'application/json',
                              'Content-Length': str(len(body))})
        reply = conn.getresponse()
        payload = reply.read()
        if reply.status != 200:
            raise ReadFailed('group HTTP %d' % reply.status)
        return json.loads(payload.decode('ascii'))
    finally:
        if reply is not None:
            reply.close()
        conn.close()


def _join_group(group, path, deadline, abandoned):
    """Ask the group to start or join backup work and await its result."""
    token = None
    while token is None:
        left = deadline - time.monotonic()
        if left <= 0 or abandoned.is_set():
            return TimeoutError('read deadline reached')
        try:
            reply = _control(group, _CONTROL_JOIN, {'path': path},
                             max(0.001, min(left, _NEGOTIATE_TIMEOUT)))
        except (TimeoutError, socket.timeout, HTTPException):
            # A slow/busy control plane; the caller deadline bounds retrying.
            if time.monotonic() >= deadline:
                return TimeoutError('read deadline reached')
            continue
        except (OSError, ValueError) as error:
            if time.monotonic() >= deadline:
                return TimeoutError('read deadline reached')
            return ReadFailed('backup group unavailable: %s' % error)
        if reply.get('kind') == 'deny':
            return BackupCapacity(reply.get('reason', 'capacity'),
                                  'backup work capacity unavailable')
        token = reply.get('token')

    # The caller only owns this token; the round's work and slot survive its
    # departure.  Polling is best effort under a busy host, bounded by the call
    # deadline, so a transient control-plane stall is retried, never fatal.
    try:
        while True:
            if abandoned.is_set():
                return TimeoutError('read deadline reached')
            left = deadline - time.monotonic()
            if left <= 0:
                return TimeoutError('read deadline reached')
            wait = max(0.001, min(0.2, left))
            try:
                reply = _control(group, _CONTROL_POLL,
                                 {'token': token, 'wait': wait},
                                 max(wait + 1.0, min(left, 2.0)))
            except (TimeoutError, socket.timeout, HTTPException):
                continue
            except (OSError, ValueError):
                continue
            if reply.get('state') == 'done':
                return Response('backup', base64.b64decode(reply['body']))
            if reply.get('state') == 'failed':
                return ReadFailed('backup work failed: %s'
                                  % reply.get('error', 'unknown'))
            if reply.get('state') == 'gone':
                return ReadFailed('backup work was lost')
    finally:
        _leave_group(group, token)


def _leave_group(group, token):
    """Best effort withdrawal, retried briefly so a busy host still notices.

    Leaving only forfeits this caller's chance at the round; it never cancels
    work another caller still waits on.  If the group cannot be told, its
    caller reaper notices the silence and does the same, later.
    """
    end = time.monotonic() + 1.0
    while True:
        try:
            _control(group, _CONTROL_LEAVE, {'token': token}, 0.5)
            return
        except (OSError, HTTPException, ValueError):
            if time.monotonic() >= end:
                return


class _GroupServer(ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address):
        # Front-ends leave abruptly on purpose; that must not stop the group.
        return


class _GroupHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def do_POST(self):
        try:
            length = int(self.headers.get('Content-Length') or 0)
        except ValueError:
            length = 0
        payload = self.rfile.read(length) if length else b''
        group = self.server.group
        try:
            message = json.loads(payload.decode('ascii')) if payload else {}
            if self.path == _CONTROL_JOIN:
                reply = group.join(message['path'])
            elif self.path == _CONTROL_POLL:
                reply = group.poll(
                    message['token'],
                    min(float(message.get('wait', 0)), MAX_GROUP_TIMEOUT))
            elif self.path == _CONTROL_LEAVE:
                group.leave(message['token'])
                reply = {'state': 'left'}
            else:
                self._send(404, {'error': 'unknown route'})
                return
        except (KeyError, TypeError, ValueError, AttributeError):
            self._send(400, {'error': 'bad control message'})
            return
        self._send(200, reply)

    def do_GET(self):
        self._send(405, {'error': 'control plane accepts POST only'})

    def _send(self, status, message):
        data = json.dumps(message).encode('ascii')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, fmt, *args):
        pass
