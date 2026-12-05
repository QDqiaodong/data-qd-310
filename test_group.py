"""Acceptance tests for shared backup work in a loopback ``BackupGroup``.

Every scenario uses the real entry points: ``BackupGroup`` runs in this test
process, and each foreground is a separate ``python`` process running
``group_worker.py`` (only one calls ``Reader.get_group`` in-process, for the
mismatched-backup-address check).
"""
import base64
import json
import subprocess
import sys
import time
import unittest

from hedged_read import (BackupCapacity, BackupGroup, Reader, ReadFailed,
                         Response)

from group_scenario import BackupReplica, PrimaryReplica


class Foreground:
    """One foreground process running a single ``Reader.get_group`` call."""

    def __init__(self, primary, backup, group, path, *, hedge_after=0,
                 timeout=6):
        self.proc = subprocess.Popen(
            [sys.executable, '-B', 'group_worker.py',
             '--primary', '%s:%d' % primary,
             '--backup', '%s:%d' % backup,
             '--group', '%s:%d' % group,
             '--path', path,
             '--hedge-after', str(hedge_after),
             '--timeout', str(timeout)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            cwd=sys.path[0])

    def result(self, timeout=10):
        out, err = self.proc.communicate(timeout=timeout)
        if self.proc.stdout is not None:
            self.proc.stdout.close()
        if self.proc.stderr is not None:
            self.proc.stderr.close()
        lines = [line for line in out.splitlines() if line.strip()]
        if not lines:
            raise AssertionError('foreground produced no result: %r' % err)
        return json.loads(lines[-1])

    def body(self, timeout=10):
        result = self.result(timeout)
        if 'error' in result:
            raise AssertionError('foreground failed: %r' % result)
        return base64.b64decode(result['body'])

    def kill(self):
        self.proc.kill()
        self.proc.wait()
        for stream in (self.proc.stdout, self.proc.stderr):
            if stream is not None:
                stream.close()


def wait_until(predicate, timeout=5, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


class GroupAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.primary = PrimaryReplica()
        self.backup = BackupReplica()
        self.primary._serve()
        self.backup._serve()
        self._foregrounds = []

    def foreground(self, primary, backup, group, path, **options):
        process = Foreground(primary, backup, group, path, **options)
        self._foregrounds.append(process)
        return process

    def tearDown(self):
        self.primary.stop()
        self.backup.stop()
        for proc in self._foregrounds:
            if proc.proc.poll() is None:
                proc.kill()

    def group(self, *, slots=1):
        group = BackupGroup(self.backup.endpoint(), slots=slots)
        group.__enter__()
        self.addCleanup(group.__exit__, None, None, None)
        return group

    # -- local verification: two foregrounds share one round ---------------

    def test_two_foregrounds_share_one_round_then_a_fresh_round(self):
        group = self.group(slots=1)
        self.backup.hold('/report')

        first = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report')
        self.assertTrue(self.backup.wait_started(1))
        second = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                            group.address, '/report')
        self.assertTrue(wait_until(
            lambda: group.status()['waiters'].get('/report') == 2))

        # Both joined the same round and only one actual work has started.
        self.assertEqual(len(self.backup.gets_for('/report')), 1)
        self.assertEqual(group.status(),
                         {'waiters': {'/report': 2}, 'capacity_denials': 0})

        self.backup.release('/report')
        first_body = first.body()
        second_body = second.body()
        self.assertEqual(first_body, second_body)
        self.assertIn(b'generation=0', first_body)
        self.assertEqual(len(self.backup.gets_for('/report')), 1)
        self.assertEqual(self.backup.snapshot()['peak_overlap'], 1)

        # A later call is a new round and reads the new bytes, not a cache.
        self.backup.next_generation()
        third = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report')
        self.assertIn(b'generation=1', third.body())
        self.assertEqual(len(self.backup.gets_for('/report')), 2)

    def test_first_foreground_exits_and_survivor_still_receives(self):
        group = self.group(slots=1)
        # The replica cannot stop the work before it exits, so even a stop
        # request that arrives stays unconfirmed and the slot remains counted.
        self.backup.stop_terminates = False
        self.backup.hold('/report')
        first = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report')
        self.assertTrue(self.backup.wait_started(1))
        second = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                            group.address, '/report')
        self.assertTrue(wait_until(
            lambda: group.status()['waiters'].get('/report') == 2))

        first.kill()
        # The work is still running and its slot stays counted.
        self.assertEqual(self.backup.snapshot()['running'][
            self.backup.gets_for('/report')[0]], True)

        denied = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                            group.address, '/audit', timeout=3)
        audit = denied.result()
        self.assertEqual(audit['error'], 'BackupCapacity')
        self.assertEqual(audit['reason'], 'capacity')
        self.assertEqual(self.backup.gets_for('/audit'), [])
        # After the departing caller's token is reaped, the group still cannot
        # confirm the work exited, so the slot stays counted and /audit stays
        # denied on a fresh call.
        self.assertTrue(wait_until(
            lambda: group.status()['waiters'].get('/report') == 1))
        denied2 = self.foreground(self.primary.endpoint(),
                                  self.backup.endpoint(), group.address,
                                  '/audit', timeout=3)
        self.assertEqual(denied2.result()['error'], 'BackupCapacity')
        self.assertEqual(self.backup.gets_for('/audit'), [])

        # A paused healthy primary wins even though the backup branch is denied.
        self.primary.pause('/health')
        health = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                            group.address, '/health', hedge_after=0.05,
                            timeout=4)
        self.assertTrue(wait_until(
            lambda: self.backup.snapshot()['gets'] and
            group.status()['capacity_denials'] >= 2))
        self.primary.release('/health', b'healthy')
        self.assertEqual(health.result()['replica'], 'primary')
        self.assertEqual(health.body(), b'healthy')

        # Let the original work finish; the survivor still receives it.
        self.backup.release('/report')
        report = second.body()
        self.assertIn(b'generation=0', report)
        self.assertEqual(len(self.backup.gets_for('/report')), 1)
        self.assertEqual(self.backup.snapshot()['peak_overlap'], 1)

        # Once the round is over, another path reads its own bytes.
        self.backup.next_generation()
        self.backup.release('/audit')
        fresh = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/audit')
        self.assertIn(b'/audit generation=1', fresh.body())
        self.assertEqual(len(self.backup.gets_for('/audit')), 1)

    def test_stop_replacement_delivers_to_survivor(self):
        # The first actual work drops its response (so it genuinely exits and
        # is not acknowledged by the stop route before that).  The round then
        # starts exactly one sequential replacement that serves the survivor.
        group = self.group(slots=1)
        self.backup.truncate('/report')
        self.backup.hold('/report')
        first = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report')
        self.assertTrue(self.backup.wait_started(1))
        second = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                            group.address, '/report', timeout=8)
        self.assertTrue(wait_until(
            lambda: group.status()['waiters'].get('/report') == 2))
        first.kill()

        original = self.backup.gets_for('/report')[0]
        # Let the first work run: it truncates and exits without delivering.
        self.backup.release('/report')
        self.assertTrue(self.backup.wait_exited(original, timeout=3))
        self.assertTrue(wait_until(
            lambda: len(self.backup.gets_for('/report')) == 2, timeout=3))

        second_body = second.body()
        self.assertIn(b'generation=0', second_body)
        self.assertEqual(len(self.backup.gets_for('/report')), 2)
        self.assertEqual(self.backup.snapshot()['peak_overlap'], 1)

    def test_short_and_long_deadlines_keep_long_callers_work(self):
        group = self.group(slots=1)
        self.backup.hold('/report')
        short = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report', hedge_after=0,
                           timeout=0.5)
        self.assertTrue(self.backup.wait_started(1))
        long = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                          group.address, '/report', hedge_after=0,
                          timeout=10)
        short_result = short.result()
        self.assertEqual(short_result['error'], 'TimeoutError')
        # The short caller's own deadline must not end the work the long caller
        # still needs; release at once and let the long caller collect it.
        self.assertEqual(len(self.backup.gets_for('/report')), 1)
        self.backup.release('/report')
        self.assertIn(b'generation=0', long.body())
        self.assertEqual(len(self.backup.gets_for('/report')), 1)

    def test_work_identity_is_unique_and_a_plain_get(self):
        group = self.group(slots=1)
        first = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report')
        self.assertEqual(first.body(), b'path=/report generation=0')
        # Sequential: with one slot the second path must not be denied here.
        second = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/audit')
        self.assertEqual(second.body(), b'path=/audit generation=0')
        gets = self.backup.snapshot()['gets']
        work_ids = [wid for _, wid in gets]
        self.assertEqual(sorted(path for path, _ in gets),
                         ['/audit', '/report'])
        self.assertEqual(len(set(work_ids)), len(work_ids))
        for work_id in work_ids:
            self.assertTrue(1 <= len(work_id) <= 64)
            self.assertTrue(all(c.isalnum() or c in '_-' for c in work_id))
        self.assertEqual(self.backup.snapshot()['probes'], [])
        self.assertEqual(self.backup.snapshot()['peak_overlap'], 1)

    def test_waiter_cap_rejects_the_seventeenth_caller(self):
        group = self.group(slots=1)
        self.backup.hold('/report')
        waiters = [self.foreground(self.primary.endpoint(),
                                   self.backup.endpoint(), group.address,
                                   '/report', timeout=12)
                   for _ in range(16)]
        self.assertTrue(wait_until(
            lambda: group.status()['waiters'].get('/report') == 16,
            timeout=10))
        self.assertEqual(len(self.backup.gets_for('/report')), 1)
        overflow = self.foreground(self.primary.endpoint(),
                                   self.backup.endpoint(), group.address,
                                   '/report', timeout=8)
        overflow_result = overflow.result(timeout=15)
        self.assertEqual(overflow_result['error'], 'BackupCapacity')
        self.assertEqual(overflow_result['reason'], 'full')
        self.assertEqual(group.status()['capacity_denials'], 1)
        self.assertEqual(len(self.backup.gets_for('/report')), 1)

    def test_one_round_never_starts_a_second_work_when_callers_leave(self):
        group = self.group(slots=1)
        self.backup.hold('/report')
        first = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report')
        self.assertTrue(self.backup.wait_started(1))
        joined = 1
        for _ in range(4):
            extra = self.foreground(self.primary.endpoint(),
                                    self.backup.endpoint(), group.address,
                                    '/report', timeout=6)
            joined += 1
            self.assertTrue(wait_until(
                lambda: group.status()['waiters'].get('/report') >= joined))
            extra.kill()
        survivor = self.foreground(self.primary.endpoint(),
                                   self.backup.endpoint(), group.address,
                                   '/report', timeout=6)
        joined += 1
        self.assertTrue(wait_until(
            lambda: group.status()['waiters'].get('/report') >= joined))
        self.assertEqual(len(self.backup.gets_for('/report')), 1)
        self.backup.release('/report')
        self.assertEqual(first.body(), b'path=/report generation=0')
        self.assertEqual(survivor.body(), b'path=/report generation=0')
        self.assertEqual(len(self.backup.gets_for('/report')), 1)

    def test_backup_final_failure_fails_the_round_and_frees_the_slot(self):
        group = self.group(slots=1)
        self.backup.fail_with('/report', 503)
        failed = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/report', timeout=4)
        self.assertEqual(failed.result()['error'], 'ReadFailed')
        self.assertEqual(len(self.backup.gets_for('/report')), 1)

        # The slot was freed by the final answer; another path can proceed.
        self.backup.release('/audit')
        fresh = self.foreground(self.primary.endpoint(), self.backup.endpoint(),
                           group.address, '/audit', timeout=4)
        self.assertEqual(fresh.body(), b'path=/audit generation=0')

    def test_get_group_in_process_contract(self):
        # In-process entry point used once here to check validation happens
        # before any HTTP request and to observe the call directly.
        group = self.group(slots=1)
        reader = Reader(self.primary.endpoint(), self.backup.endpoint())
        self.primary.release('/small', b'small body')
        with self.assertRaises(ValueError):
            reader.get_group('/small', group=group.address, hedge_after=-1,
                             timeout=2)
        with self.assertRaises(ValueError):
            reader.get_group('/small', group=group.address, hedge_after=0,
                             timeout=0)
        with self.assertRaises(ValueError):
            reader.get_group('/small', group=group.address, hedge_after=0,
                             timeout=31)
        self.assertEqual(self.backup.snapshot()['gets'], [])
        # With a healthy primary and a hedge delay longer than its response
        # time, no backup work is ever started.
        result = reader.get_group('/small', group=group.address,
                                  hedge_after=1, timeout=3)
        self.assertEqual(result.replica, 'primary')
        self.assertEqual(result.body, b'small body')
        self.assertEqual(self.backup.snapshot()['gets'], [])

    def test_primary_only_read_never_joins_the_group(self):
        group = self.group(slots=1)
        self.backup.hold('/report')
        # Occupy the only slot with a separate path's earlier round.
        blocker = self.foreground(self.primary.endpoint(),
                                  self.backup.endpoint(), group.address,
                                  '/report')
        self.assertTrue(self.backup.wait_started(1))
        self.primary.release('/fast', b'fast primary')
        reader = Reader(self.primary.endpoint(), self.backup.endpoint())
        result = reader.get_group('/fast', group=group.address,
                                  hedge_after=5, timeout=6)
        self.assertEqual(result, Response('primary', b'fast primary'))
        self.assertEqual(group.status()['capacity_denials'], 0)
        self.assertEqual(self.backup.gets_for('/fast'), [])
        self.backup.release('/report')
        self.assertIn(b'generation=0', blocker.body())


if __name__ == '__main__':
    unittest.main()
