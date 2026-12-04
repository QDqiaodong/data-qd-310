"""Bounded speculative reads from two trusted HTTP replicas."""
import hashlib
import math
import re
import socket
import time
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
from queue import Empty, Queue
from threading import BoundedSemaphore, Thread


MAX_BODY = 1024 * 1024
MAX_RANGE_LENGTH = 8 * 1024 * 1024
MIN_BLOCK = 4096
MAX_BLOCK = 65536
MAX_TIMEOUT = 60
MAX_RANGE_GETS = 3

_ETAG = re.compile(r'"[A-Za-z0-9._-]{1,64}"')
_DIGEST = re.compile(r'[0-9a-f]{64}')
_CONTENT_RANGE = re.compile(r'bytes (\d+)-(\d+)/(\d+)')


class ReadFailed(OSError):
    pass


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
