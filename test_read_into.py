import hashlib
import threading
import time
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

from hedged_read import RangeReadFailed, ReadFailed, Reader, Response


ETAG_OLD = '"release-1.0"'
ETAG_NEW = '"release-2.0"'
BLOCK = 4096
PAYLOAD = bytes(range(256)) * 52           # 13312 bytes = 3 full blocks + 1024
TAIL = b'\xa5' * 1000
OBJECT = PAYLOAD + TAIL                     # 3 full blocks + one short block


def digest(data):
    return hashlib.sha256(data).hexdigest()


def manifest(data, block=BLOCK):
    return [digest(data[i:i + block]) for i in range(0, len(data), block)]


class ObjectReplica:
    """A loopback HTTP replica with conditional range support and hooks."""

    def __init__(self, data, etag=ETAG_OLD, *, corrupt_for=None,
                 truncate_after=None, no_range_status=200, range_status=206,
                 content_range=None, content_length=None, resp_etag=None):
        self.data = data
        self.etag = etag
        self.corrupt_for = corrupt_for or {}
        self.truncate_after = truncate_after
        self.no_range_status = no_range_status
        self.range_status = range_status
        # Optional overrides make a 206 a non-candidate for the requested range.
        self.content_range = content_range
        self.content_length = content_length
        self.resp_etag = resp_etag
        self.log = []
        self.requests = []
        self.lock = threading.Lock()

    def snapshot(self):
        with self.lock:
            return list(self.log), list(self.requests)

    def sent_bytes(self):
        with self.lock:
            return sum(n for kind, n in self.log if kind in ('sent', 'truncated'))

    def handler(self, on_get=None):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def do_GET(self):
                ranges = self.headers.get('Range')
                cond = self.headers.get('If-Match')
                with outer.lock:
                    outer.requests.append((self.path, ranges, cond))
                if on_get is not None:
                    on_get(self)
                if ranges is None:
                    # Whole-object GET used by the legacy Reader.get contract.
                    status = outer.no_range_status
                    body = b'' if status != 200 else outer.data
                    self.send_response(status)
                    if status == 200:
                        self.send_header('ETag', outer.etag)
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    if body:
                        try:
                            self.wfile.write(body)
                        except (BrokenPipeError, ConnectionResetError):
                            pass
                    return

                if cond is not None and cond != outer.etag:
                    self.send_response(412)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                if outer.range_status != 206:
                    self.send_response(outer.range_status)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                if not ranges.startswith('bytes='):
                    self.send_response(400)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                spec = ranges[len('bytes='):]
                start_s, end_s = spec.split('-')
                start, end = int(start_s), int(end_s)
                body = bytearray(outer.data[start:end + 1])
                for offset, replacement in outer.corrupt_for.items():
                    if start <= offset <= end:
                        body[offset - start:offset - start + len(replacement)] = replacement
                self.send_response(206)
                self.send_header('ETag', outer.resp_etag or outer.etag)
                self.send_header(
                    'Content-Range',
                    outer.content_range if outer.content_range is not None
                    else 'bytes %d-%d/%d' % (start, end, len(outer.data)))
                self.send_header(
                    'Content-Length',
                    str(outer.content_length) if outer.content_length is not None
                    else str(end - start + 1))
                self.end_headers()
                cut = outer.truncate_after
                payload = bytes(body) if cut is None else bytes(body[:cut])
                try:
                    self.wfile.write(payload)
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    return
                with outer.lock:
                    outer.log.append(
                        ('truncated' if cut is not None else 'sent', len(payload)))
                if cut is not None:
                    self.close_connection = True
                    try:
                        self.connection.close()
                    except OSError:
                        pass

            def log_message(self, fmt, *args):
                pass

        return Handler


@contextmanager
def replica(obj, on_get=None):
    import sys

    class QuietServer(ThreadingHTTPServer):
        def handle_error(self, request, client_address):
            # Deliberate truncations make clients hang up mid-response.
            if isinstance(sys.exc_info()[1], (ConnectionResetError,
                                              BrokenPipeError)):
                return
            super().handle_error(request, client_address)

    server = QuietServer(('127.0.0.1', 0), obj.handler(on_get))
    worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
    worker.start()
    try:
        yield server.server_address
    finally:
        server.shutdown()
        worker.join()
        server.server_close()


def run_read(reader, path, data, *, etag=ETAG_OLD, block=BLOCK, timeout=3,
             on_deliver=None):
    blocks = []
    digests = manifest(data, block)

    def write(offset, chunk):
        blocks.append((offset, bytes(chunk), digest(chunk)))
        if on_deliver is not None:
            on_deliver(offset, chunk)

    total = reader.read_into(path, etag=etag, length=len(data),
                             block_size=block, digests=digests,
                             write_block=write, timeout=timeout)
    return total, blocks


def expected_blocks(data, block=BLOCK):
    return [(offset, data[offset:offset + block],
             digest(data[offset:offset + block]))
            for offset in range(0, len(data), block)]


def interrupted(data=OBJECT, corrupt_for=None, **extra):
    """Primary dies inside block 1 after committing block 0."""
    return (ObjectReplica(data, truncate_after=BLOCK + 150,
                          corrupt_for=corrupt_for, **extra),
            ObjectReplica(data))


class RangeBudget:
    """Record GET count and received response-body bytes for one call."""

    def __init__(self, primary, backup):
        self.primary = primary
        self.backup = backup

    def gets(self):
        return len(self.primary.snapshot()[1]) + len(self.backup.snapshot()[1])

    def body_bytes(self):
        return self.primary.sent_bytes() + self.backup.sent_bytes()


class ReadIntoTests(unittest.TestCase):
    def test_argument_validation_rejects_before_any_io(self):
        attempted = Event()

        primary = ObjectReplica(OBJECT)
        backup = ObjectReplica(OBJECT)
        # No valid call is ever made, so a GET reaching a replica is a failure.
        with replica(primary, lambda _h: attempted.set()) as first, \
                replica(backup) as second:
            reader = Reader(first, second)
            calls = []

            def write(offset, chunk):
                calls.append((offset, chunk))

            def bad(**overrides):
                kwargs = dict(path='/x', etag=ETAG_OLD, length=1,
                              block_size=BLOCK, digests=[digest(b'x')],
                              write_block=write, timeout=1)
                kwargs.update(overrides)
                with self.assertRaises(ValueError):
                    reader.read_into(**kwargs)

            bad(etag='release-1.0')
            bad(etag='"bad tag"')
            bad(etag='""')
            bad(etag='"' + 'a' * 65 + '"')
            bad(path=5)
            bad(length=0)
            bad(length=8 * 1024 * 1024 + 1)
            bad(length=True)
            bad(block_size=4095)
            bad(block_size=65537)
            bad(block_size=BLOCK, digests=[])
            bad(block_size=BLOCK, digests=['0' * 64, '0' * 64])
            bad(digests=['0' * 63])
            bad(digests=['A' * 64])
            bad(digests='0' * 64)
            bad(timeout=0)
            bad(timeout=61)
            bad(timeout=float('inf'))
            bad(timeout=float('nan'))
            bad(timeout=10 ** 400)
            bad(timeout=True)
            bad(write_block=None)
            self.assertEqual(calls, [])
            self.assertFalse(attempted.is_set())

    def test_healthy_primary_completes_in_one_get(self):
        primary = ObjectReplica(OBJECT)
        backup = ObjectReplica(OBJECT)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/object', OBJECT)
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))
        self.assertEqual(len(primary.snapshot()[1]), 1)
        self.assertEqual(len(backup.snapshot()[1]), 0)

    def test_continuation_recovers_after_clean_partial_block(self):
        events = []
        first_block_delivered = Event()

        def on_deliver(offset, chunk):
            events.append(('deliver', offset))
            if offset == 0:
                first_block_delivered.set()

        primary, backup = interrupted()
        budget = RangeBudget(primary, backup)

        def observe_primary(handler):
            events.append(('primary_get', handler.headers.get('Range')))

        def observe_backup(handler):
            events.append(('backup_get', handler.headers.get('Range')))

        with replica(primary, observe_primary) as first, \
                replica(backup, observe_backup) as second:
            total, blocks = run_read(
                Reader(first, second), '/object', OBJECT, on_deliver=on_deliver)
            # The receiver was synchronously handed the first block.
            self.assertTrue(first_block_delivered.is_set())
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))
        # Block 0 was delivered before the backup request was made.
        backup_at = next(i for i, event in enumerate(events)
                         if event[0] == 'backup_get')
        first_delivery = next(i for i, event in enumerate(events)
                              if event == ('deliver', 0))
        self.assertLess(first_delivery, backup_at)
        self.assertEqual([event for event in events if event[0] == 'deliver'],
                         [('deliver', 0), ('deliver', BLOCK),
                          ('deliver', 2 * BLOCK), ('deliver', 3 * BLOCK)])
        self.assertEqual([b[0] for b in blocks], [0, BLOCK, 2 * BLOCK, 3 * BLOCK])

        _, preq = primary.snapshot()
        _, breq = backup.snapshot()
        self.assertEqual(len(preq), 1)
        self.assertEqual(len(breq), 1)
        self.assertEqual(preq[0], ('/object', 'bytes=0-%d' % (len(OBJECT) - 1),
                                   ETAG_OLD))
        self.assertEqual(breq[0], ('/object',
                                   'bytes=%d-%d' % (BLOCK, len(OBJECT) - 1),
                                   ETAG_OLD))
        self.assertLessEqual(budget.gets(), 3)
        self.assertLessEqual(budget.body_bytes(), len(OBJECT) + BLOCK)

    def test_continuation_recovers_after_corrupted_partial_block(self):
        # Bytes already sent for block 1 disagree with the manifest; they must
        # be discarded and the whole block re-read from the backup.
        primary, backup = interrupted(corrupt_for={BLOCK + 20: b'\x00'})
        budget = RangeBudget(primary, backup)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/object', OBJECT)
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))
        _, preq = primary.snapshot()
        _, breq = backup.snapshot()
        self.assertEqual(len(preq), 1)
        self.assertEqual(len(breq), 1)
        self.assertEqual(breq[0], ('/object',
                                   'bytes=%d-%d' % (BLOCK, len(OBJECT) - 1),
                                   ETAG_OLD))
        self.assertLessEqual(budget.gets(), 3)
        self.assertLessEqual(budget.body_bytes(), len(OBJECT) + BLOCK)

    def test_version_change_on_backup_ends_call_and_frees_slots(self):
        delivered = []
        primary = ObjectReplica(OBJECT, truncate_after=BLOCK + 150)
        # Same bytes, but the backup has moved to the next release.
        backup = ObjectReplica(OBJECT, etag=ETAG_NEW)

        with replica(primary) as first, replica(backup) as second:
            reader = Reader(first, second)
            with self.assertRaises(RangeReadFailed) as caught:
                run_read(reader, '/object', OBJECT,
                         on_deliver=lambda offset, chunk: delivered.append(offset))
            self.assertEqual(caught.exception.reason, 'version')
            self.assertEqual(delivered, [0])
            _, preq = primary.snapshot()
            _, breq = backup.snapshot()
            self.assertEqual(len(preq), 1)
            # 412 ended the call immediately; the backup was not asked twice.
            self.assertEqual(len(breq), 1)

            # Re-used instance against the same endpoints: both slots were
            # returned.  Republishing the old version lets the read continue.
            backup.etag = ETAG_OLD
            total, blocks = run_read(reader, '/object', OBJECT)
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))

    def test_version_412_wins_even_when_bytes_match_digests(self):
        # Only the version differs, yet the 412 must end the call.
        primary = ObjectReplica(OBJECT, truncate_after=BLOCK + 150,
                                etag=ETAG_OLD)
        backup = ObjectReplica(OBJECT, etag=ETAG_NEW)
        with replica(primary) as first, replica(backup) as second:
            reader = Reader(first, second)
            with self.assertRaises(RangeReadFailed) as caught:
                run_read(reader, '/object', OBJECT)
        self.assertEqual(caught.exception.reason, 'version')

    def test_capacity_reason_when_backup_slot_disabled(self):
        primary, _ = interrupted()
        with replica(primary) as first:
            reader = Reader(first, ('127.0.0.1', 1), backup_slots=0)
            with self.assertRaises(RangeReadFailed) as caught:
                run_read(reader, '/object', OBJECT)
        self.assertEqual(caught.exception.reason, 'capacity')

    def test_replica_reason_when_no_replica_can_advance(self):
        primary = ObjectReplica(OBJECT, range_status=503)
        backup = ObjectReplica(OBJECT, range_status=400)
        with replica(primary) as first, replica(backup) as second:
            reader = Reader(first, second)
            with self.assertRaises(RangeReadFailed) as caught:
                run_read(reader, '/object', OBJECT)
        self.assertEqual(caught.exception.reason, 'replica')

    def test_budget_reason_when_body_allowance_exhausted(self):
        data = PAYLOAD[:BLOCK]                    # exactly one block
        digests = manifest(data)
        bad_primary = ObjectReplica(data, corrupt_for={1: b'\xff'})
        bad_backup = ObjectReplica(data, corrupt_for={1: b'\xff'})
        delivered = []
        with replica(bad_primary) as first, replica(bad_backup) as second:
            reader = Reader(first, second)

            def write(offset, chunk):
                delivered.append(offset)

            with self.assertRaises(RangeReadFailed) as caught:
                reader.read_into('/object', etag=ETAG_OLD, length=len(data),
                                 block_size=BLOCK, digests=digests,
                                 write_block=write, timeout=3)
        self.assertEqual(caught.exception.reason, 'budget')
        self.assertEqual(delivered, [])

    def test_capacity_blocks_old_get_while_backup_is_held(self):
        release_backup = Event()
        backup_requested = Event()

        def hold_backup(_handler):
            backup_requested.set()
            release_backup.wait(5)

        primary = ObjectReplica(OBJECT, truncate_after=BLOCK + 150,
                                no_range_status=503)
        backup = ObjectReplica(OBJECT)

        with replica(primary) as first, replica(backup, hold_backup) as second:
            reader = Reader(first, second)
            outcome = {}

            def worker():
                try:
                    outcome['result'] = run_read(reader, '/object', OBJECT,
                                                 timeout=4)
                except BaseException as error:      # noqa: BLE001
                    outcome['error'] = error

            thread = Thread(target=worker, daemon=True)
            thread.start()
            self.assertTrue(backup_requested.wait(3))
            _, breq_held = backup.snapshot()

            # The continuation still holds the only backup slot, so an old
            # GET must not open a backup request even after primary 503.
            with self.assertRaises(ReadFailed):
                reader.get('/object', hedge_after=0, timeout=2)
            _, breq_after = backup.snapshot()
            self.assertEqual(len(breq_after), len(breq_held))

            release_backup.set()
            thread.join(6)
            self.assertFalse(thread.is_alive())
            total, blocks = outcome['result']
            self.assertEqual(total, len(OBJECT))
            self.assertEqual(blocks, expected_blocks(OBJECT))

            # Once the continuation has cleaned up, the old GET may use backup.
            result = reader.get('/object', hedge_after=0.05, timeout=2)
            self.assertEqual(result.replica, 'backup')
            self.assertEqual(result.body, OBJECT)

    def test_continuation_from_offset_zero_when_first_block_is_cut(self):
        primary = ObjectReplica(OBJECT, truncate_after=1000)
        backup = ObjectReplica(OBJECT)
        budget = RangeBudget(primary, backup)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/object', OBJECT)
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))
        _, breq = backup.snapshot()
        self.assertEqual(len(breq), 1)
        self.assertEqual(breq[0], ('/object',
                                   'bytes=0-%d' % (len(OBJECT) - 1), ETAG_OLD))
        self.assertLessEqual(budget.gets(), 3)
        self.assertLessEqual(budget.body_bytes(), len(OBJECT) + BLOCK)

    def test_single_short_block_object(self):
        data = bytes(range(200))
        primary = ObjectReplica(data)
        backup = ObjectReplica(data)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/tiny', data,
                                     block=65536)
        self.assertEqual(total, len(data))
        self.assertEqual(blocks, [(0, data, digest(data))])
        _, preq = primary.snapshot()
        self.assertEqual(preq[0], ('/tiny', 'bytes=0-%d' % (len(data) - 1),
                                   ETAG_OLD))

    def test_alternate_block_size_continuation(self):
        data = bytes((i * 7) % 251 for i in range(40000))
        block = 16384
        primary = ObjectReplica(data, truncate_after=block + 900)
        backup = ObjectReplica(data)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/object', data,
                                     block=block)
        self.assertEqual(total, len(data))
        self.assertEqual(blocks, expected_blocks(data, block))
        _, breq = backup.snapshot()
        self.assertEqual(breq[0], ('/object',
                                   'bytes=%d-%d' % (block, len(data) - 1),
                                   ETAG_OLD))

    def test_primary_failure_then_full_backup(self):
        primary = ObjectReplica(OBJECT, range_status=503)
        backup = ObjectReplica(OBJECT)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/object', OBJECT)
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))
        _, breq = backup.snapshot()
        self.assertEqual(breq[0], ('/object',
                                   'bytes=0-%d' % (len(OBJECT) - 1), ETAG_OLD))

    def test_complete_but_corrupt_block_is_re_read_from_backup(self):
        # Primary serves the whole object but block 2 mismatches the manifest.
        primary = ObjectReplica(OBJECT, corrupt_for={2 * BLOCK + 5: b'\xfe'})
        backup = ObjectReplica(OBJECT)
        with replica(primary) as first, replica(backup) as second:
            total, blocks = run_read(Reader(first, second), '/object', OBJECT)
        self.assertEqual(total, len(OBJECT))
        self.assertEqual(blocks, expected_blocks(OBJECT))
        _, breq = backup.snapshot()
        self.assertEqual(len(breq), 1)
        self.assertEqual(breq[0], ('/object',
                                   'bytes=%d-%d' % (2 * BLOCK, len(OBJECT) - 1),
                                   ETAG_OLD))

    def test_primary_412_ends_call_before_reading_any_block(self):
        # A 412 on the primary ends the call even with an intact backup.
        primary = ObjectReplica(OBJECT, etag=ETAG_NEW)
        backup = ObjectReplica(OBJECT)
        delivered = []
        with replica(primary) as first, replica(backup) as second:
            reader = Reader(first, second)
            with self.assertRaises(RangeReadFailed) as caught:
                run_read(reader, '/object', OBJECT,
                         on_deliver=lambda o, c: delivered.append(o))
        self.assertEqual(caught.exception.reason, 'version')
        self.assertEqual(delivered, [])
        _, breq = backup.snapshot()
        self.assertEqual(len(breq), 0)

    def test_three_get_budget_stops_before_a_fourth_attempt(self):
        # Primary and backup both truncate mid-block, and the read makes
        # progress each time, so the alternation would need a fourth GET.
        primary = ObjectReplica(OBJECT, truncate_after=BLOCK + 150)
        backup = ObjectReplica(OBJECT, truncate_after=BLOCK + 150)
        budget = RangeBudget(primary, backup)
        delivered = []
        with replica(primary) as first, replica(backup) as second:
            reader = Reader(first, second)

            def write(offset, chunk):
                delivered.append(offset)

            with self.assertRaises(RangeReadFailed) as caught:
                reader.read_into('/object', etag=ETAG_OLD, length=len(OBJECT),
                                 block_size=BLOCK, digests=manifest(OBJECT),
                                 write_block=write, timeout=5)
        self.assertEqual(caught.exception.reason, 'budget')
        # Exactly three GETs, split one/one/one across the two replicas, and
        # the confirmed prefix is preserved.
        self.assertEqual(budget.gets(), 3)
        self.assertEqual(delivered, [0, BLOCK, 2 * BLOCK])
        self.assertLessEqual(budget.body_bytes(), len(OBJECT) + BLOCK)

    def test_non_candidate_primary_headers_fall_through_to_backup(self):
        # Each bad 206 header must be treated as non-candidate, not committed.
        for overrides in (
                {'content_range': 'bytes 0-1/%d' % len(OBJECT)},
                {'content_range': 'bytes 0-%d/999999' % (len(OBJECT) - 1)},
                {'content_length': len(OBJECT) + 1},
                {'resp_etag': ETAG_NEW},
        ):
            primary = ObjectReplica(OBJECT, **overrides)
            backup = ObjectReplica(OBJECT)
            with self.subTest(overrides=overrides):
                with replica(primary) as first, replica(backup) as second:
                    reader = Reader(first, second)
                    total, blocks = run_read(reader, '/object', OBJECT)
                self.assertEqual(total, len(OBJECT))
                self.assertEqual(blocks, expected_blocks(OBJECT))
                self.assertEqual(len(backup.snapshot()[1]), 1)

    def test_write_block_exception_is_propagated_unchanged(self):
        class Boom(Exception):
            pass

        marker = Boom('stop')
        primary, backup = interrupted()
        calls = []

        def write(offset, chunk):
            calls.append(offset)
            raise marker

        with replica(primary) as first, replica(backup) as second:
            reader = Reader(first, second)
            with self.assertRaises(Boom) as caught:
                reader.read_into('/object', etag=ETAG_OLD, length=len(OBJECT),
                                 block_size=BLOCK,
                                 digests=manifest(OBJECT),
                                 write_block=write, timeout=3)
        self.assertIs(caught.exception, marker)
        self.assertEqual(calls, [0])
        _, breq = backup.snapshot()
        self.assertEqual(len(breq), 0)

    def test_single_deadline_covers_backup_wait(self):
        never = Event()
        primary = ObjectReplica(OBJECT, truncate_after=BLOCK + 150)
        backup = ObjectReplica(OBJECT)
        with replica(primary) as first, \
                replica(backup, lambda _h: never.wait(10)) as second:
            reader = Reader(first, second)
            start = time.monotonic()
            try:
                with self.assertRaises(TimeoutError):
                    run_read(reader, '/object', OBJECT, timeout=0.5)
            finally:
                never.set()
            self.assertLess(time.monotonic() - start, 2)


if __name__ == '__main__':
    unittest.main()
