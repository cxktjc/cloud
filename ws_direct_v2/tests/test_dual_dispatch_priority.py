"""The complete pair can persist during gate preparation, never send early."""
import threading
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution import journal_store


class DualDispatchPriorityTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.trade = self.case.trade
        self.trade.enable_nonblocking_io()
        self.disk_entered = threading.Event()
        self.release_disk = threading.Event()
        self.disk_finished = threading.Event()
        self.gate_published = threading.Event()
        self.wire_called = threading.Event()
        # Release a deliberately blocked append even when an assertion fails.
        self.addCleanup(self.release_disk.set)
        self.original_commit = journal_store.commit_journal
        self.original_gate = self.trade._publish_entry_gate

    def commit(self, *args):
        self.disk_entered.set()
        if not self.release_disk.wait(3):
            raise TimeoutError('test did not release journal append')
        result = self.original_commit(*args)
        self.disk_finished.set()
        return result

    def wire(self, orders):
        self.assertTrue(self.gate_published.is_set(), 'wire ran before send gate publication')
        self.assertTrue(self.disk_finished.is_set(), 'wire ran before durable pair commit')
        result = self.case.batch(orders)
        self.wire_called.set()
        return result

    def assert_durable_pair(self):
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        rows = restored.state['tracked_orders']
        self.assertEqual(len(rows), 2)
        self.assertEqual({row['strategy_leg'] for row in rows.values()}, {'NEW', 'BASE'})
        self.assertEqual(set(rows), set(self.trade.tracked))
        for cid, row in rows.items():
            self.assertTrue(restored.owns_client(cid))
            self.assertEqual(set(row['pair_members']), set(rows))

    def test_complete_pair_is_submitted_before_gate_preparation_finishes(self):
        def gate():
            if len(self.trade.tracked) == 2 and not self.gate_published.is_set():
                # This callback is the intentionally unfinished owner gate.
                # The writer must already have received BOTH exact slots.
                self.assertTrue(self.disk_entered.wait(2),
                    'pair snapshot was not submitted before gate preparation')
                self.assertFalse(self.wire_called.is_set())
                self.release_disk.set()
                self.trade.ledger.flush_pending().result(2)
                self.assert_durable_pair()
                # Durability alone cannot dispatch before gate preparation ends.
                self.assertFalse(self.wire_called.is_set())
                self.original_gate()
                self.gate_published.set()
            else:
                self.original_gate()
        self.trade.client._post_batch_orders = Mock(side_effect=self.wire)
        with patch.object(journal_store, 'commit_journal', side_effect=self.commit), \
                patch.object(self.trade, '_publish_entry_gate', side_effect=gate):
            self.case.event()
            self.assertTrue(self.wire_called.wait(2))
            self.assertEqual(len(self.case.batches), 1)

    def test_published_gate_still_cannot_send_before_durability(self):
        def gate():
            self.original_gate()
            if len(self.trade.tracked) == 2:
                self.gate_published.set()
        self.trade.client._post_batch_orders = Mock(side_effect=self.wire)
        with patch.object(journal_store, 'commit_journal', side_effect=self.commit), \
                patch.object(self.trade, '_publish_entry_gate', side_effect=gate):
            self.case.event()
            self.assertTrue(self.disk_entered.wait(2))
            self.assertTrue(self.gate_published.is_set())
            self.assertFalse(self.wire_called.is_set())
            self.assertFalse(self.trade.ledger.flush_pending().done())
            self.release_disk.set()
            self.assertTrue(self.wire_called.wait(2))
            self.assert_durable_pair()
            self.assertEqual(len(self.case.batches), 1)


if __name__ == '__main__':
    unittest.main()
