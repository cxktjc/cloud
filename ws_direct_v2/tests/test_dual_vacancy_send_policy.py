"""Offline exact-CID vacancy freeze; rotations and all safety gates remain live."""
from copy import deepcopy
from dataclasses import replace
import unittest
from unittest.mock import patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.submit_errors import (
    ConfirmedSubmitRejection, EntryQuoteUnavailable, EntrySendGateRejection)
from v9711_live.execution.terminal import entry_timing_lines


class VacancySendPolicyTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade, self.market = self.h.trade, self.h.trade.market

    def quote(self, symbol, price):
        self.market.update(symbol, str(price), int(self.h.case.now*1000))
        while not self.market.events.empty():
            event = self.market.events.get_nowait()
            try:
                if event is not None:
                    self.market.decide(event, lambda _: None)
            finally:
                self.market.events.task_done()

    def defer(self, symbol='N0USDT', price=1.018):
        jobs = []
        def hold(key, work, done, **kwargs):
            if key[0] in {'entry', 'entry_batch'}:
                jobs.append((work, done))
        with patch.object(self.trade, '_run_network', side_effect=hold):
            self.h.event(symbol, price)
        self.assertEqual(len(jobs), 1)
        self.trade._publish_entry_gate()
        return jobs[0]

    def assert_pair_sent_original(self, work):
        before = deepcopy(self.trade.tracked)
        result = work()
        self.assertTrue(all(error is None for _, error in result.values()))
        self.assertEqual(len(self.h.batches[-1]), 2)
        for wire in self.h.batches[-1]:
            row = before[wire['newClientOrderId']]
            self.assertEqual(wire['price'], row['prepared_price_text'])
            self.assertEqual(wire['quantity'], row['prepared_qty_text'])
        return result

    def test_vacant_pair_rebound_keeps_first_admission_original_limits_and_quantities(self):
        work, done = self.defer()
        self.quote('N0USDT', 1.08)
        result = self.assert_pair_sent_original(work)
        done(result, None)
        for cid, row in self.trade.tracked.items():
            self.assertEqual(row['entry_admission_mode'], 'ordinary_vacancy')
            sent = result[cid][0]['_entry_send_quote']
            self.assertEqual(sent['entry_tick'], 1.018)
            self.assertEqual(sent['entry_send_check'], 'vacancy_preserved')
            timing = self.trade.session_entries.timings.order(cid)
            self.assertIn('不因反弹拦截', '\n'.join(entry_timing_lines(timing)))

    def test_base_only_245_admission_rebound_keeps_original_single_order(self):
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
                                                if r['strategy_leg'] == 'BASE']
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        work, _ = self.defer(price=.995*1.0245)
        row = next(iter(self.trade.tracked.values()))
        self.assertEqual(row['strategy_leg'], 'BASE')
        self.assertEqual(row['entry_admission_mode'], 'ordinary_vacancy')
        self.quote('N0USDT', .995*1.06)
        sent = []
        def wire(method, symbol, side, qty, *, client_order_id, price, before_send, **kwargs):
            before_send()
            sent.append((price, qty))
            return dict(symbol=symbol, clientOrderId=client_order_id, orderId='77', status='NEW', executedQty='0')
        with patch.object(self.trade.client, '_broker_call', side_effect=wire):
            result = work()
        self.assertEqual(sent, [(row['prepared_price_text'], row['prepared_qty_text'])])
        self.assertEqual(result['_entry_send_quote']['entry_send_check'], 'vacancy_preserved')

    def test_first_admission_outside_ceiling_does_not_register_or_send(self):
        self.h.event(price=1.0246)
        self.assertFalse(self.trade.tracked)
        self.assertFalse(self.h.batches)

    def test_mode_is_durable_and_published_per_exact_cid_not_inferred_from_occupancy(self):
        self.defer()
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        disk = restored.state['tracked_orders']
        for cid in self.trade.tracked:
            self.assertEqual(disk[cid]['entry_admission_mode'], 'ordinary_vacancy')
            detail = self.trade.client.entry_gate['admitted_entry_quotes'][cid]
            self.assertEqual(detail['entry_admission_mode'], 'ordinary_vacancy')
        cid = next(iter(self.trade.tracked))
        self.trade.client.entry_gate['admitted_entry_quotes'][cid].pop('entry_admission_mode')
        self.quote('N0USDT', 1.08)
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)

    def build(self, count):
        self.h.publish(symbols=tuple(f'N{i}USDT' for i in range(9)))
        for i in range(count):
            self.h.event(f'N{i}USDT', 1.018)
        self.assertEqual(len(self.trade.dual_book.pending_groups()), count)
        for i in range(count):
            self.quote(f'N{i}USDT', 1.018 if i == 0 else 1.0175)

    def assert_rotation_rechecks(self, count, initial):
        self.build(count)
        before = len(self.h.batches)
        work, _ = self.defer('N8USDT', initial)
        rows = [r for r in self.trade.tracked.values() if r['symbol'] == 'N8USDT']
        self.assertEqual(len(rows), 2)
        for row in rows:
            self.assertEqual(row['entry_admission_mode'], 'distance_rotation')
            self.assertEqual(row['rotation_origin']['original_group_count'], count)
        self.quote('N8USDT', 1.08)
        result = work()
        self.assertEqual(len(self.h.batches), before)
        self.assertTrue(all(isinstance(error, EntryQuoteUnavailable) for _, error in result.values()))
        for row in rows:
            timing = self.trade.session_entries.timings.order(row['client_order_id'])
            self.assertEqual(timing['entry_send_check'], 'far_rejected')

    def test_full_book_rotation_rechecks_even_when_initially_within_15(self):
        self.assert_rotation_rechecks(8, 1.014)

    def test_four_group_rotation_cannot_borrow_the_vacancy_freeze(self):
        self.assert_rotation_rechecks(4, 1.014)

    def test_rotation_still_sends_when_latest_price_within_saved_ceiling(self):
        self.build(8)
        work, _ = self.defer('N8USDT', 1.014)
        self.quote('N8USDT', 1.0145)
        result = self.assert_pair_sent_original(work)
        self.assertTrue(all(value['_entry_send_quote']['entry_quote_policy'] == 'distance_rechecked'
                            for value, _ in result.values()))

    def test_seven_group_ordinary_addition_is_not_mislabeled_as_rotation(self):
        self.build(7)
        # No relative improvement: this is a true addition to the free slot.
        work, _ = self.defer('N8USDT', 1.018)
        for row in self.trade.tracked.values():
            if row['symbol'] == 'N8USDT':
                self.assertEqual(row['entry_admission_mode'], 'ordinary_vacancy')
                self.assertNotIn('rotation_origin', row)
        self.quote('N8USDT', 1.08)
        self.assert_pair_sent_original(work)

    def test_source_disconnect_blocks_despite_frozen_distance(self):
        work, _ = self.defer()
        self.market.group_failed(1, 'offline source outage')
        result = work()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(error is not None for _, error in result.values()))

    def test_invalid_latest_ingress_cannot_borrow_the_owner_cached_price(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        with self.market._lock:
            self.market.latest_ingress['N0USDT'] = replace(self.market.latest_ingress['N0USDT'], valid=False)
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)
        self.assertEqual(self.trade.session_entries.timings.order(cid)['entry_send_check'],
                         'vacancy_source_unavailable')

    def test_valid_book_failover_preserves_vacancy_distance_without_using_dead_tick(self):
        work, _ = self.defer()
        self.market.book.group_connected(1)
        self.market.update_book('N0USDT', '1.08', '5', int(self.h.case.now*1000), 1)
        self.market.group_failed(1, 'tick disconnected, live book remains')
        result = work()
        self.assertEqual(len(self.h.batches), 1)
        self.assertTrue(all(error is None for _, error in result.values()))

    def test_generation_revoked_quote_is_not_a_valid_source(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        self.market.group_connected(1)  # prior positive quote has old generation
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)

    def test_unsubscribed_symbol_cannot_reuse_its_old_vacancy_quote(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        self.market.set_signal_subscriptions(set())
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)

    def test_overload_and_future_quote_still_invalidate_the_source(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        latest = self.market.latest_ingress['N0USDT']
        with self.market._lock:
            self.market.latest_ingress['N0USDT'] = replace(latest, exchange_ms=int((self.h.case.now+6)*1000))
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)
        with self.market._lock:
            self.market.latest_ingress['N0USDT'] = latest
            self.market.overloaded = True
        self.addCleanup(setattr, self.market, 'overloaded', False)
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)

    def test_promoted_follow_keeps_existing_skip_rule_even_with_a_vacancy_flag(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        self.trade.client.entry_gate['follow_entries'] = {cid: {}}
        with patch.object(self.market, 'send_quote', side_effect=AssertionError('follow price reread')):
            result = self.trade._entry_quote_send_snapshot('N0USDT', cid, 1.)
        self.assertEqual(result['entry_send_check'], 'follow_skipped')

    def test_exact_current_bar_touch_keeps_its_existing_precedence(self):
        self.h.event(price=.999)
        self.assertEqual(len(self.h.batches), 1)
        for cid, row in self.trade.tracked.items():
            self.assertEqual(row['entry_admission_mode'], 'ordinary_vacancy')
            self.assertEqual(self.trade.session_entries.timings.order(cid)['entry_send_check'], 'touch_preserved')

    def test_wrong_or_missing_exact_identity_cannot_gain_vacancy_permission(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        for symbol, identity in (('N1USDT', cid), ('N0USDT', 'unknown-cid')):
            with self.subTest(symbol=symbol, identity=identity):
                with self.assertRaises(ConfirmedSubmitRejection):
                    self.trade._entry_quote_send_snapshot(symbol, identity, 1.)

    def test_expiry_withdrawal_capacity_positions_and_exposure_gates_still_block(self):
        work, _ = self.defer()
        original = deepcopy(self.trade.client.entry_gate)
        changes = (
            {'expires': self.h.case.now-1}, {'ready': False}, {'allowed': frozenset()},
            {'reserved_legs': 4}, {'capacity_ok': False}, {'pending_group_count': 9},
            {'follow_order_count': 4},
        )
        for change in changes:
            with self.subTest(change=change):
                self.trade.client.entry_gate = dict(original, **change)
                result = work()
                self.assertFalse(self.h.batches)
                self.assertTrue(all(isinstance(error, EntrySendGateRejection) for _, error in result.values()))

    def test_bar_expired_after_registration_is_still_blocked(self):
        work, _ = self.defer()
        self.h.case.now = (self.h.case.bar+cfg.BAR_MS+cfg.ENTRY_BAR_ADMISSION_GRACE_MS)/1000+.001
        result = work()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(error is not None for _, error in result.values()))

    def test_signal_reader_health_still_blocks(self):
        work, _ = self.defer()
        with patch.object(self.trade.client, 'entry_signal_guard', return_value=False):
            result = work()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(isinstance(error, EntrySendGateRejection) for _, error in result.values()))

    def test_four_real_leg_fills_during_wait_revoke_the_unsent_vacancy_gate(self):
        self.h.publish(symbols=('N0USDT', 'N1USDT', 'N8USDT'))
        self.h.event('N0USDT', 1.018)
        self.h.event('N1USDT', 1.018)
        incumbents = list(self.trade.tracked)
        work, _ = self.defer('N8USDT')
        for cid in incumbents:
            row = self.trade.tracked[cid]
            self.trade._entry_result(cid, dict(self.h.orders[cid], status='FILLED',
                executedQty=str(row['qty']), avgPrice=str(row['submitted_limit_price'])))
        self.assertEqual(len(self.trade.positions), 4)
        self.trade._publish_entry_gate()
        result = work()
        self.assertEqual(len(self.h.batches), 2)
        self.assertTrue(all(isinstance(error, EntrySendGateRejection) for _, error in result.values()))

    def test_real_equity_reduction_rechecks_single_entry_gross_limit(self):
        work, _ = self.defer()
        self.trade.ledger.state['realized_balance'] = 1.
        self.trade._publish_entry_gate()
        result = work()
        self.assertFalse(self.h.batches)
        self.assertTrue(all(isinstance(error, EntrySendGateRejection) for _, error in result.values()))

    def test_vacancy_check_reads_only_this_symbol_not_the_market_pool(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        with patch.object(self.market, 'price_maps', side_effect=AssertionError('whole-pool scan')), \
             patch.object(self.market, 'send_quote', wraps=self.market.send_quote) as read:
            self.trade._entry_quote_send_snapshot('N0USDT', cid, 1.)
        read.assert_called_once_with('N0USDT')

    def test_changed_prepared_quantity_or_price_still_blocks_both_legs(self):
        work, _ = self.defer()
        original = self.trade.client.prepare_limit
        for field in ('qty', 'price'):
            def changed(*args, **kwargs):
                return dict(original(*args, **kwargs), **{field: '12345'})
            with self.subTest(field=field), patch.object(self.trade.client, 'prepare_limit', side_effect=changed):
                result = work()
                self.assertFalse(self.h.batches)
                self.assertTrue(all(isinstance(error, EntrySendGateRejection) for _, error in result.values()))

    def test_nondual_gate_cannot_use_a_copied_vacancy_flag(self):
        self.defer()
        cid = next(iter(self.trade.tracked))
        self.trade.client.entry_gate['dual_contract'] = False
        self.quote('N0USDT', 1.08)
        with self.assertRaises(EntryQuoteUnavailable):
            self.trade.client._checked_entry_quote('N0USDT', cid, 1.)


if __name__ == '__main__':
    unittest.main()
