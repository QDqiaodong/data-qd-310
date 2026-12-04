"""Bounded speculative reads from two trusted HTTP replicas."""
import math
import time
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from queue import Empty, Queue
from threading import BoundedSemaphore, Thread


MAX_BODY = 1024 * 1024


class ReadFailed(OSError):
    pass


@dataclass(frozen=True)
class Response:
    replica: str
    body: bytes


class Reader:
    def __init__(self, primary, backup, *, primary_slots=8, backup_slots=1):
        if (type(primary_slots) is not int or primary_slots < 1
                or type(backup_slots) is not int or backup_slots < 0):
            raise ValueError('invalid concurrency limits')
        self._primary, self._backup = primary, backup
        self._primary_slots = BoundedSemaphore(primary_slots)
        self._backup_slots = BoundedSemaphore(backup_slots)

    @staticmethod
    def _fetch(endpoint, path, deadline):
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError('read deadline reached')
        conn = HTTPConnection(*endpoint, timeout=left)
        reply = None
        try:
            conn.request('GET', path)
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
