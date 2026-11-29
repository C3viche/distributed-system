"""Deterministic restart scheduling tests using the real buffered GFD channel."""

import selectors
import socket
import unittest
from unittest.mock import patch

from distributed_system.common import BufferedJsonConnection, recv_json
from distributed_system.rm.rm import ReplicationManager


class RelaunchTests(unittest.TestCase):
    def setUp(self):
        self.clock = patch('distributed_system.rm.rm.time.monotonic', return_value=100.0).start()
        self.addCleanup(patch.stopall)
        patch('distributed_system.rm.rm.REPLICATION_MODE', 'active').start()
        self.rm = ReplicationManager()
        self.addCleanup(self.rm._selector.close)
        local, self.remote = socket.socketpair()
        self.addCleanup(local.close)
        self.addCleanup(self.remote.close)
        self.remote.settimeout(0.2)
        self.gfd = local
        self.rm._connections[local] = BufferedJsonConnection(local)
        self.rm._selector.register(local, selectors.EVENT_READ)
        self.send(type='register_gfd', gfd_id='GFD')
        self.snapshot(['S1', 'S2', 'S3'])

    def send(self, **message):
        self.rm._handle_message(self.gfd, message)

    def snapshot(self, members):
        self.send(type='membership', members=members, member_count=len(members))

    def delete(self, replica='S2'):
        self.send(type='delete_replica', replica_id=replica)

    def tick(self, now):
        self.clock.return_value = now
        self.rm._tick_relaunches()

    def receive(self):
        self.rm._connections[self.gfd].flush()
        return recv_json(self.remote)

    def assert_attempt(self, attempt, replica='S2'):
        self.assertEqual(self.receive(), {'type': 'relaunch_replica',
                                         'replica_id': replica, 'attempt': attempt})

    def test_delay_and_selector_deadline(self):
        self.delete()
        self.rm._next_status = 105
        self.assertEqual(self.rm._wait_timeout(), 2)
        self.tick(101.99)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)
        self.tick(102)
        self.assert_attempt(1)
        self.assertEqual(self.rm._wait_timeout(), 3)

    def test_three_attempts_then_give_up_and_duplicate_delete_does_not_restart(self):
        self.delete()
        for attempt, now in enumerate((102, 112, 122), 1):
            self.tick(now)
            self.assert_attempt(attempt)
            self.tick(now + 9.99)
            self.assertFalse(self.rm._connections[self.gfd].has_pending_output)
        with patch('distributed_system.rm.rm.log') as log:
            self.tick(132)
        self.assertTrue(any('giving up' in call.args[0] for call in log.call_args_list))
        self.assertNotIn('S2', self.rm._relaunches)
        self.delete()
        self.tick(200)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)

    def test_duplicate_delete_preserves_deadline(self):
        self.delete()
        self.clock.return_value = 101
        self.delete()
        self.assertEqual(self.rm._relaunches['S2'].deadline, 102)

    def test_return_cancels_and_next_death_resets_attempts(self):
        self.delete()
        self.tick(102)
        self.assert_attempt(1)
        self.send(type='add_replica', replica_id='S2')
        self.assertNotIn('S2', self.rm._relaunches)
        self.tick(112)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)
        self.delete()
        self.tick(114)
        self.assert_attempt(1)

    def test_return_before_first_attempt_cancels(self):
        self.delete()
        self.snapshot(['S1', 'S2', 'S3'])
        self.tick(200)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)

    def test_failure_and_timeout_count_once(self):
        self.delete()
        self.tick(102)
        self.assert_attempt(1)
        for _ in range(2):
            self.send(type='relaunch_failed', replica_id='S2', reason='no terminal')
        self.assertTrue(self.rm._relaunches['S2'].failed)
        self.tick(111)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)
        self.tick(112)
        self.assert_attempt(2)
        self.send(type='relaunch_failed', replica_id='S2', reason='late', attempt=1)
        self.assertFalse(self.rm._relaunches['S2'].failed)

    def test_unrequested_failure_is_ignored_and_only_gfd_can_report(self):
        self.send(type='relaunch_failed', replica_id='S2', reason='late')
        self.assertFalse(self.rm._relaunches)
        with self.assertRaises(ValueError):
            self.rm._handle_message(self.remote, {'type': 'relaunch_failed',
                                                  'replica_id': 'S2', 'reason': 'bad'})

    def test_independent_replica_deadlines(self):
        self.delete('S2')
        self.clock.return_value = 101
        self.delete('S3')
        self.tick(102)
        self.assert_attempt(1, 'S2')
        self.tick(103)
        self.assert_attempt(1, 'S3')

    def test_disconnected_or_unsynchronized_gfd_does_not_consume_attempts(self):
        self.delete()
        self.rm._gfd = None
        self.rm._next_status = 205
        self.tick(200)
        self.assertEqual(self.rm._wait_timeout(), 5)
        self.rm._gfd = self.gfd
        self.rm._snapshot_received = False
        self.tick(201)
        self.assertEqual(self.rm._relaunches['S2'].attempt, 0)
        self.snapshot(['S1', 'S3'])
        self.tick(202)
        self.assert_attempt(1)

    def test_initial_empty_snapshot_never_launches_missing_servers(self):
        self.rm.membership = []
        self.snapshot([])
        self.tick(200)
        self.assertFalse(self.rm._relaunches)

    def test_snapshot_removal_schedules_and_current_member_is_never_restarted(self):
        self.snapshot(['S1', 'S3'])
        self.assertIn('S2', self.rm._relaunches)
        self.rm.membership.append('S2')
        self.tick(102)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)
        self.assertFalse(self.rm._relaunches)

    def replica_connection(self):
        local, remote = socket.socketpair()
        self.addCleanup(local.close)
        self.addCleanup(remote.close)
        remote.settimeout(0.2)
        self.rm._connections[local] = BufferedJsonConnection(local)
        self.rm._selector.register(local, selectors.EVENT_READ)
        return local, remote

    def test_join_before_delayed_add_waits_then_recovers_from_healthy_primary(self):
        from distributed_system.rm.rm import Recovery

        with patch('distributed_system.rm.rm.REPLICATION_MODE', 'passive'):
            donor, _ = self.replica_connection()
            self.rm.replicas['S1'] = Recovery(donor, recovery_id='seed', ready=True)
            self.rm._bootstrapped = True
            old_primary, _ = self.replica_connection()
            self.rm.replicas['S2'] = Recovery(old_primary, recovery_id='old', ready=True)
            self.rm.primary_id = 'S2'
            self.delete()
            self.assertEqual(self.rm.primary_id, 'S1')
            self.tick(102)
            # The restarted server's direct RM channel can beat the GFD relay.
            joining, _ = self.replica_connection()
            self.rm._handle_message(joining, {'type': 'join_request', 'replica_id': 'S2'})
            self.assertIsNone(self.rm.replicas['S2'].recovery_id)
            self.clock.return_value = 111.99
            self.send(type='add_replica', replica_id='S2')
            state = self.rm.replicas['S2']
            self.assertEqual(state.donor, 'S1')
            self.assertIsNotNone(state.recovery_id)
            self.tick(112)
            self.assertNotIn('S2', self.rm._relaunches)
            self.rm._handle_message(joining, {'type': 'sync_complete', 'replica_id': 'S2',
                                             'recovery_id': state.recovery_id})
            self.assertTrue(state.ready)
            self.assertEqual(self.rm.primary_id, 'S1')

    def test_late_failure_after_return_does_not_schedule_another_restart(self):
        self.delete()
        self.tick(102)
        self.assert_attempt(1)
        self.send(type='add_replica', replica_id='S2')
        self.send(type='relaunch_failed', replica_id='S2', reason='delayed failure')
        self.tick(200)
        self.assertFalse(self.rm._relaunches)
        self.assertFalse(self.rm._connections[self.gfd].has_pending_output)

    def test_late_uncorrelated_failure_cannot_advance_new_cycle(self):
        self.delete()
        self.tick(102)
        self.assert_attempt(1)
        self.send(type='add_replica', replica_id='S2')
        self.delete()
        self.tick(104)
        self.assert_attempt(1)
        # The current wire format cannot distinguish failures from old cycles.
        # Such a report may affect the log, but must never accelerate retries.
        self.send(type='relaunch_failed', replica_id='S2', reason='old cycle')
        self.assertEqual(self.rm._relaunches['S2'].deadline, 114)
        self.assertEqual(self.rm._relaunches['S2'].attempt, 1)
        self.tick(114)
        self.assert_attempt(2)

    def test_closed_socket_event_in_same_selector_batch_is_skipped(self):
        key = self.rm._selector.get_key(self.gfd)

        def stale_batch(**kwargs):
            self.rm._close_peer(self.gfd)
            return [(key, selectors.EVENT_READ | selectors.EVENT_WRITE)]

        with patch.object(self.rm._selector, 'select') as select:
            calls = 0

            def select_batch(**kwargs):
                nonlocal calls
                calls += 1
                if calls == 1:
                    return stale_batch(**kwargs)
                raise KeyboardInterrupt

            select.side_effect = select_batch
            self.rm.host, self.rm.port = '127.0.0.1', 0
            with self.assertRaises(KeyboardInterrupt):
                self.rm.serve()
        self.assertEqual(calls, 2)

    def test_status_includes_pending_attempt_and_failure(self):
        self.delete()
        self.tick(102)
        self.send(type='relaunch_failed', replica_id='S2', reason='launch failed')
        with patch('distributed_system.rm.rm.log') as log:
            self.rm._print_status_if_time()
        self.assertIn('pending relaunches S2 (attempt 1/3 failed)', log.call_args.args[0])


class RelaunchTCPTests(unittest.TestCase):
    """Prove the serve loop wakes for a restart without incoming traffic."""

    def test_idle_event_loop_dispatches_and_repeated_kill_resets(self):
        import test_rm

        harness = test_rm.ReplicationManagerTests()
        self.addCleanup(harness.doCleanups)
        with patch.dict('os.environ', REPLICATION_MODE='active'):
            harness.setUp()
        gfd = harness.connect()
        gfd.settimeout(4)
        harness.send(gfd, {'type': 'membership', 'members': ['S1', 'S2'],
                           'member_count': 2})
        for _ in range(2):
            harness.send(gfd, {'type': 'delete_replica', 'replica_id': 'S2'})
            self.assertEqual(recv_json(gfd), {'type': 'relaunch_replica',
                                             'replica_id': 'S2', 'attempt': 1})
            harness.send(gfd, {'type': 'add_replica', 'replica_id': 'S2'})


if __name__ == '__main__':
    unittest.main()
