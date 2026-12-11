"""Confirmed zero-fill rotation victims may earn a NEW current-bar opportunity."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.client import OwnershipLedger


class RotationReentryTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.trade.market

    def rows(self, symbol='N0USDT'):
        return [r for r in self.trade.tracked.values() if r['symbol'] == symbol]

    def rotate_pair(self):
        self.h.publish(symbols=tuple(f'N{i}USDT' for i in range(5)))
        for i in range(4):
            self.h.event(f'N{i}USDT', 1.018)
        self.h.event('N0USDT', 1.02)  # Unique farthest group, not a tie by symbol.
        self.h.event('N4USDT', 1.014)
        victims = list(self.rows())
        self.assertEqual(len(victims), 2)
        self.assertTrue(all(r.get('rotation_retiring') and
                            r.get('cancel_reason') == 'replaced_by_closer' for r in victims))
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 4)
        return victims

    def terminate(self, row, *, status='CANCELED', quantity=0):
        cid = row['client_order_id']
        result = dict(self.h.orders[cid], status=status, executedQty=str(quantity),
                      avgPrice='1' if quantity else '0')
        self.h.orders[cid] = result
        self.trade._entry_result(cid, result)

    def test_rotated_pair_can_return_on_a_new_real_touch_with_new_cids(self):
        victims = self.rotate_pair()
        old = {r['client_order_id'] for r in victims}
        for row in victims:
            self.terminate(row)
        self.h.case.now += .001
        self.h.event('N0USDT', .99)
        self.assertEqual(len(self.h.batches), 6)
        self.assertEqual(len(self.rows()), 2)
        self.assertFalse(old & {r['client_order_id'] for r in self.rows()})
        self.assertEqual({r['limit_price'] for r in self.rows()}, {1., .995})
        self.assertEqual(len(self.trade.dual_book.pending_groups()), 4)

    def test_exact_zero_fill_outcome_is_retryable_without_a_five_second_sleep(self):
        victims = self.rotate_pair()
        for row in victims:
            self.terminate(row)
            outcome = self.trade.ledger.state['dual_entry_outcomes'][row['plan_key']]
            self.assertTrue(outcome['retry'])
            self.assertLessEqual(outcome['retry_after'], self.h.case.now)
            self.assertEqual(outcome['cid'], row['client_order_id'])

    def test_cancel_requested_or_one_terminal_sibling_cannot_duplicate_pair(self):
        victims = self.rotate_pair()
        self.h.case.now += .001
        self.h.event('N0USDT', .99)
        self.assertEqual(len(self.h.batches), 5)
        self.terminate(victims[0])
        self.h.case.now += .001
        self.h.event('N0USDT', .989)
        self.assertEqual(len(self.h.batches), 5)
        self.assertIn(victims[1]['client_order_id'], self.trade.tracked)

    def test_pre_cancel_cache_and_queued_touch_do_not_authorize_reentry(self):
        victims = self.rotate_pair()
        self.market.update('N0USDT', '.99', int(self.h.case.now*1000))
        old_tick = self.market.latest_ingress['N0USDT']
        self.h.case.now += .001
        for row in victims:
            self.terminate(row)
        self.assertFalse(self.trade._admit_symbol('N0USDT', old_tick, self.h.case.now))
        self.assertFalse(self.trade._admit_symbol('N0USDT', None, self.h.case.now))
        self.assertEqual(len(self.h.batches), 5)

    def test_partial_fill_racing_rotation_remains_owned_and_blocks_reentry(self):
        victims = self.rotate_pair()
        self.terminate(victims[0], quantity=1)
        self.terminate(victims[1])
        self.h.case.now += .001
        self.h.event('N0USDT', .99)
        self.assertEqual(len(self.h.batches), 5)
        self.assertIn(victims[0]['client_order_id'], self.trade.positions)
        outcome = self.trade.ledger.state['dual_entry_outcomes'][victims[0]['plan_key']]
        self.assertFalse(outcome['retry'])

    def test_other_cancel_reasons_do_not_gain_rotation_retry_permission(self):
        self.h.publish(symbols=('N0USDT', 'N1USDT', 'N2USDT'))
        for index, reason in enumerate(('dual_plan_withdrawn', 'order_bar_expired', 'position_cap_reached')):
            with self.subTest(reason=reason):
                symbol = f'N{index}USDT'
                self.h.event(symbol)
                row = self.rows(symbol)[0]
                row['rotation_retiring'] = True
                row['cancel_reason'] = reason
                self.terminate(row)
                outcome = self.trade.ledger.state['dual_entry_outcomes'][row['plan_key']]
                self.assertFalse(outcome['retry'])

    def test_session_or_limit_change_cannot_inherit_cancelled_plan_permission(self):
        victims = self.rotate_pair()
        for row in victims:
            self.terminate(row)
        self.h.case.now += .001
        self.h.payload['signal_session_id'] = 'another-session'
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.h.event('N0USDT', .99)
        self.assertEqual(len(self.h.batches), 5)
        self.assertFalse(self.market.entry_opportunities.contains('N0USDT'))

    def test_expired_original_bar_is_not_rearmed(self):
        victims = self.rotate_pair()
        self.h.case.now = self.h.case.bar/1000+180
        for row in victims:
            self.terminate(row)
            self.assertFalse(self.trade.ledger.state['dual_entry_outcomes'][row['plan_key']]['retry'])

    def test_changed_limit_or_deadline_cannot_reuse_zero_cancel_permission(self):
        victims = self.rotate_pair()
        for row in victims:
            self.terminate(row)
        plans = self.trade._dual_templates['N0USDT']
        self.h.case.now += .001
        self.market.update('N0USDT', '.99', int(self.h.case.now*1000))
        for field in ('limit_price', 'exit_due_epoch'):
            with self.subTest(field=field):
                old = plans['NEW'][field]
                plans['NEW'][field] += .001
                self.assertFalse(self.trade._admit_symbol('N0USDT', self.market.latest_ingress['N0USDT'], self.h.case.now))
                plans['NEW'][field] = old
        self.assertEqual(len(self.h.batches), 5)

    def test_risk_override_is_not_mistaken_for_a_distance_cancel(self):
        victims = self.rotate_pair()
        for row in victims:
            row['cancel_urgent_reason'] = 'position_cap_reached'
            self.terminate(row)
            self.assertFalse(self.trade.ledger.state['dual_entry_outcomes'][row['plan_key']]['retry'])

    def test_mailbox_recaptures_new_touch_even_with_a_full_ordinary_queue(self):
        victims = self.rotate_pair()
        for row in victims:
            self.terminate(row)
        self.h.case.now += .001
        self.market.events.maxsize = 1
        self.market.events.watch('N1USDT', True)
        self.market.update('N1USDT', '1.3', int(self.h.case.now*1000))
        self.assertTrue(self.market.events.full())
        self.market.update('N0USDT', '.99', int(self.h.case.now*1000))
        self.assertTrue(self.market.entry_opportunities.contains('N0USDT'))
        self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 6)
        self.assertEqual(len(self.rows()), 2)

    def test_fresh_book_is_not_shadowed_by_a_lower_pre_cancel_tick(self):
        victims = self.rotate_pair()
        self.market.update('N0USDT', '.99', int(self.h.case.now*1000))
        self.h.case.now += .001
        for row in victims:
            self.terminate(row)
        self.h.case.now += .001
        self.market.book.group_connected(1)
        self.market.update_book('N0USDT', '1.01', '2', int(self.h.case.now*1000), 1)
        self.trade._service_entry_opportunities(limit=8, budget_seconds=.1)
        self.assertEqual(len(self.h.batches), 6)
        self.assertTrue(all(r['entry_bid0'] == 1.01 and r['entry_tick'] is None for r in self.rows()))

    def test_retry_signature_and_quote_boundary_survive_durable_reload(self):
        victims = self.rotate_pair()
        for row in victims:
            self.terminate(row)
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        for row in victims:
            old = self.trade.ledger.state['dual_entry_outcomes'][row['plan_key']]
            saved = restored.state['dual_entry_outcomes'][row['plan_key']]
            self.assertEqual(saved, old)
            self.assertTrue(saved['retry'])
            self.assertEqual(saved['retry_quote_after_epoch_ms'], self.h.case.now*1000)
            self.assertEqual(saved['retry_plan']['limit_price'], row['limit_price'])

    def test_four_real_slots_still_block_a_new_touch_after_cancel(self):
        victims = self.rotate_pair()
        for row in victims:
            self.terminate(row)
        self.trade.ledger.state['dual_slot_locks'] = {str(i): self.h.case.now+60 for i in range(4)}
        self.h.case.now += .001
        self.h.event('N0USDT', .99)
        self.assertEqual(len(self.h.batches), 5)
        self.assertFalse(self.rows())

    def test_restored_orders_rearm_without_process_local_timing_rows(self):
        victims = self.rotate_pair()
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        self.trade.ledger.state, self.trade.ledger.intents = restored.state, restored.intents
        for row in victims:
            self.trade.session_entries.timings._rows.pop(row['client_order_id'], None)
            self.terminate(row)
            outcome = self.trade.ledger.state['dual_entry_outcomes'][row['plan_key']]
            self.assertTrue(outcome['retry'])
            self.assertEqual(outcome['retry_session'], 'dual-test')
        self.h.case.now += .001
        self.h.event('N0USDT', .99)
        self.assertEqual(len(self.h.batches), 6)

    def test_base_only_zero_cancel_rearms_and_sends_original_limit_on_fresh_quote(self):
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
                                                if r['strategy_leg'] == 'BASE']
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        wires = []
        def broker(method, symbol, side, qty, *, client_order_id, price, before_send, **kwargs):
            before_send()
            wires.append((client_order_id, price, qty))
            result = dict(symbol=symbol, clientOrderId=client_order_id, orderId=str(len(wires)),
                          status='NEW', executedQty='0', avgPrice='0')
            self.h.orders[client_order_id] = result
            return deepcopy(result)
        with patch.object(self.trade.client, '_broker_call', side_effect=broker):
            self.h.event(price=.995*1.0244)
            row = self.rows()[0]
            row['rotation_retiring'] = True
            self.trade._cancel_entry(row['client_order_id'], 'replaced_by_closer')
            self.terminate(row)
            self.h.case.now += .001
            self.h.event(price=.994)
        self.assertEqual(len(wires), 2)
        self.assertNotEqual(wires[0][0], wires[1][0])
        self.assertEqual(wires[0][1], wires[1][1])


if __name__ == '__main__':
    unittest.main()
