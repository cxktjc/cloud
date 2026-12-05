"""Repeated zero-fill ACKs are idle; exact fill/unknown/terminal evidence is not."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixture


class AckReplayTests(unittest.TestCase):
    def setUp(self):
        self.case = fixture.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.trade = self.case.trade
        self.case.event()
        self.cid, self.row = next(iter(self.trade.tracked.items()))
        self.ack = deepcopy(self.case.orders[self.cid])

    def test_repeated_ack_keeps_deadlines_and_does_not_rebuild_gate_or_request_save(self):
        self.row.update(cancel_requested=True, cancel_reason='replaced_by_closer',
                        cancel_not_before_epoch=self.case.case.now+15)
        before = deepcopy(self.row)
        with patch.object(self.trade.ledger, 'save') as save, \
             patch.object(self.trade, '_publish_entry_gate') as gate:
            for _ in range(20):
                self.trade._entry_result(self.cid, deepcopy(self.ack))
        self.assertEqual(self.row, before)
        save.assert_not_called()
        gate.assert_not_called()

    def test_maintenance_still_queries_each_exact_order_and_refreshes_current_gate_once(self):
        self.trade.step(now=self.case.case.now)
        self.trade.client.query_exact_order.reset_mock()
        with patch.object(self.trade, '_publish_entry_gate', wraps=self.trade._publish_entry_gate) as gate:
            self.trade.step(now=self.case.case.now)
        self.assertEqual(self.trade.client.query_exact_order.call_count, 2)
        self.assertEqual(gate.call_count, 1)

    def test_first_ack_and_unknown_resolution_are_applied(self):
        self.row.update(entry_ack_observed=False, fate_unknown=True, last_status='UNKNOWN')
        self.row.pop('entry_confirmed_at_epoch', None)
        with patch.object(self.trade, '_publish_entry_gate', wraps=self.trade._publish_entry_gate) as gate:
            self.trade._entry_result(self.cid, self.ack)
        self.assertTrue(self.row['entry_ack_observed'])
        self.assertFalse(self.row['fate_unknown'])
        self.assertEqual(self.row['last_status'], 'NEW')
        self.assertTrue(self.row['entry_confirmed_at_epoch'])
        gate.assert_called_once()

    def test_newly_discovered_exchange_id_is_not_skipped(self):
        self.row.pop('order_id')
        self.trade._entry_result(self.cid, self.ack)
        self.assertEqual(self.row['order_id'], str(self.ack['orderId']))

    def test_identity_conflicts_and_invalid_quantities_are_checked_before_idle_path(self):
        for update in (dict(clientOrderId='foreign'), dict(orderId='foreign'),
                       dict(executedQty='nan'), dict(executedQty='-1')):
            with self.subTest(update=update), self.assertRaises(RuntimeError):
                self.trade._entry_result(self.cid, dict(self.ack, **update))

    def test_partial_and_later_full_fill_are_booked_after_repeated_new(self):
        self.trade._entry_result(self.cid, self.ack)
        qty = self.row['qty']
        self.trade._entry_result(self.cid, dict(self.ack, status='PARTIALLY_FILLED',
            executedQty=str(qty/2), avgPrice=str(self.row['submitted_limit_price'])))
        self.assertEqual(self.trade.positions[self.cid]['quantity'], qty/2)
        self.assertIn(self.cid, self.trade.tracked)
        self.trade._entry_result(self.cid, dict(self.ack, status='FILLED',
            executedQty=str(qty), avgPrice=str(self.row['submitted_limit_price'])))
        self.assertEqual(self.trade.positions[self.cid]['quantity'], qty)
        self.assertNotIn(self.cid, self.trade.tracked)

    def test_unpriced_fill_is_retained_across_delayed_new_then_priced_once(self):
        qty = self.row['qty']
        self.trade._entry_result(self.cid, dict(self.ack, status='FILLED', executedQty=str(qty)))
        self.assertEqual(self.row['entry_fill_pending']['quantity'], qty)
        self.trade._entry_result(self.cid, self.ack)
        self.assertEqual(self.row['last_status'], 'FILL_PRICE_PENDING')
        self.assertNotIn(self.cid, self.trade.positions)
        self.trade._entry_result(self.cid, dict(self.ack, status='FILLED', executedQty=str(qty),
            avgPrice=str(self.row['submitted_limit_price'])))
        self.assertEqual(self.trade.positions[self.cid]['quantity'], qty)
        self.assertNotIn(self.cid, self.trade.tracked)

    def test_zero_fill_cancellation_is_never_skipped(self):
        self.trade._entry_result(self.cid, dict(self.ack, status='CANCELED'))
        self.assertNotIn(self.cid, self.trade.tracked)
        self.assertNotIn(self.cid, self.trade.positions)


if __name__ == '__main__':
    unittest.main()
