import unittest
from threading import Event

from demo import exercise, serve
from hedged_read import ReadFailed, Reader, Response


class HedgedReadTests(unittest.TestCase):
    def test_speculative_replica_delivers_before_healthy_primary_finishes(self):
        self.assertEqual(exercise(), Response('backup', b'replica data'))

    def test_fast_primary_uses_no_backup(self):
        attempted = Event()

        def backup(path):
            attempted.set()
            return 200, b'backup'

        with serve(lambda _: (200, b'primary')) as first, serve(backup) as second:
            result = Reader(first, second).get('/record', hedge_after=1, timeout=2)
        self.assertEqual(result, Response('primary', b'primary'))
        self.assertFalse(attempted.is_set())

    def test_both_error_statuses_are_reported(self):
        with serve(lambda _: (503, b'busy')) as first, serve(lambda _: (404, b'absent')) as second:
            with self.assertRaises(ReadFailed) as caught:
                Reader(first, second).get('/record', hedge_after=1, timeout=2)
        self.assertIn('HTTP 503', str(caught.exception))
        self.assertIn('HTTP 404', str(caught.exception))

    def test_backup_capacity_zero_uses_only_primary(self):
        with serve(lambda _: (503, b'busy')) as first, serve(lambda _: (200, b'ok')) as second:
            with self.assertRaisesRegex(ReadFailed, 'backup.*concurrency limit reached'):
                Reader(first, second, backup_slots=0).get('/record', hedge_after=0, timeout=2)
