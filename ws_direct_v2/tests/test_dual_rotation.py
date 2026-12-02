"""Distance rotation runs through the real dual owner and durable group book."""
from copy import deepcopy
import json
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.terminal import TradeTerminalView
from v9711_live.execution.submit_errors import EntryQuoteUnavailable


class DualRotationTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.clock = [100.]
        mono = patch('v9711_live.execution.dual_trade.time.monotonic',side_effect=lambda:self.clock[0])
        mono.start()
        self.addCleanup(mono.stop)
        self.h.publish(symbols=tuple(f'N{i}USDT' for i in range(9))+('BUSDT',))

    def quote(self, symbol, price):
        market = self.trade.market
        market.update(symbol,str(price),int(self.h.case.now*1000))
        while not market.events.empty():
            tick = market.events.get_nowait()
            try:
                if tick is not None:
                    market.decide(tick,lambda tick:None)
            finally:
                market.events.task_done()

    def build(self, count=8, *, similar=True):
        for i in range(count):
            self.h.event(f'N{i}USDT',price=1.018)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),count)
        for i in range(count):
            self.quote(f'N{i}USDT',1.018 if i==0 else 1.0175 if similar else 1.010)

    def pending(self):
        return self.trade.ledger.state.get('dual_pending_rotation')

    def origin(self):
        return next(r['rotation_origin'] for r in self.trade.tracked.values() if r['symbol']=='N8USDT')

    def reserve(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(self.pending()['victim'],'N0USDT')
        return deepcopy(self.pending())

    def terminal(self, pending, *, count=None):
        victims = pending['victims'] if count is None else pending['victims'][:count]
        for victim in victims:
            cid = victim['client_order_id']
            result = dict(self.h.orders[cid],status='CANCELED')
            self.h.orders[cid] = result
            self.trade._entry_result(cid,result)

    def test_full_eight_groups_reserve_entire_pair_instead_of_permanent_rejection(self):
        pending = self.reserve()
        self.assertEqual(len(pending['victims']),2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.h.batches),8)
        self.trade.client.cancel.assert_not_called()
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested'] for v in pending['victims']))

    def test_underfilled_rotation_uses_original_inclusive_point_three_margin(self):
        self.build(1)
        self.h.event('N8USDT',price=1.015)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.003)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),2)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()

    def test_underfilled_insufficient_improvement_can_fill_an_independent_vacancy(self):
        self.build(1)
        self.h.event('N8USDT',price=1.015001)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.trade.dual_book.pending_groups()),2)

    def test_five_groups_use_original_inclusive_point_two_two_margin(self):
        self.build(5,similar=False)
        self.h.event('N8USDT',price=1.0158)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.0022)
        self.assertFalse(self.origin()['similar_order_rule'])
        self.assertEqual(len(self.trade.dual_book.pending_groups()),6)

    def test_similar_groups_use_inclusive_point_one_margin(self):
        self.build()
        self.h.event('N8USDT',price=1.017)
        self.assertAlmostEqual(self.pending()['minimum_improvement'],.001)
        self.assertTrue(self.pending()['similar_order_rule'])

    def test_full_groups_below_required_margin_do_not_churn(self):
        self.build()
        self.h.event('N8USDT',price=1.017001)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(len(self.h.batches),8)

    def test_pair_uses_new_anchor_instead_of_deeper_base_gap(self):
        self.build()
        self.h.event('N8USDT',price=1.0175)
        self.assertIsNone(self.pending())
        self.assertAlmostEqual(self.trade._dual_rotation_last['victim_gap'],.018)

    def test_missing_fresh_incumbent_quote_does_not_guess_a_victim(self):
        self.build()
        original = self.trade._dual_prices
        with patch.object(self.trade,'_dual_prices',side_effect=lambda:
                {s:p for s,p in original().items() if s!='N0USDT'}):
            self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(self.trade._dual_rotation_last['reason'],'incumbent_quote_unavailable')

    def test_incumbent_ranking_uses_valid_local_prices_without_new_send_age_gate(self):
        self.build()
        original = self.trade.market.admission_quote
        def quote(symbol,**kw):
            self.assertEqual(symbol,'N8USDT')
            return original(symbol,**kw)
        with patch.object(self.trade.market,'admission_quote',side_effect=quote):
            self.h.event('N8USDT',price=1.015)
        self.assertEqual(self.pending()['victim'],'N0USDT')

    def test_unknown_incumbent_cannot_start_rotation(self):
        self.build()
        next(iter(self.trade.tracked.values()))['fate_unknown'] = True
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()

    def test_partial_group_is_not_a_rotation_victim(self):
        self.build(1)
        self.h.fill('NEW',.5)
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()

    def test_follow_orders_are_excluded_from_victim_selection_and_group_count(self):
        self.build(5,similar=False)
        follows = [row for row in self.trade.tracked.values() if row['symbol']=='N0USDT']
        for row in follows:
            row['signal_follow'] = True
        self.quote('N1USDT',1.018)
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(self.origin()['victim'],'N1USDT')
        self.assertEqual(self.origin()['original_group_count'],4)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.003)
        self.assertTrue(all(not row.get('cancel_requested') for row in follows))

    def test_invalid_new_quantity_cannot_cancel_valid_old_group(self):
        self.build()
        original = self.trade.client.prepare_limit
        self.trade.client.prepare_limit = lambda s,*args: dict(ok=False,reason='test') if s=='N8USDT' else original(s,*args)
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(self.trade._dual_rotation_last['blocking_reason'],'precision_or_minimum')

    def test_one_cancel_terminal_does_not_free_a_pair_group(self):
        pending = self.reserve()
        self.terminal(pending,count=1)
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(len(self.h.batches),8)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)

    def test_reserved_replacement_slot_cannot_be_stolen_after_both_terminals(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('BUSDT',1.014)
        plan = self.trade._dual_templates['BUSDT']['NEW']
        check = self.trade.dual_book.check_entry(plan,prices=self.trade._dual_prices(),prepare=self.trade.client.prepare_limit)
        self.assertEqual(check['reason'],'rotation_slot_reserved')

    def test_both_zero_fill_terminals_allow_one_new_batch_without_exceeding_eight(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('N8USDT',1.015)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.h.batches[-1]),2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertTrue(all(r['symbol']=='N8USDT' for r in self.h.batches[-1]))

    def test_rebound_after_cancels_keeps_original_improvement_gate(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('N8USDT',1.018)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNotNone(self.pending())
        self.assertEqual(len(self.h.batches),8)
        self.assertEqual(self.trade._dual_rotation_last['reason'],'challenger_rebounded')

    def test_fill_racing_cancel_clears_synthetic_replacement(self):
        pending = self.reserve()
        cid = pending['victims'][0]['client_order_id']
        self.trade._entry_result(cid,dict(self.h.orders[cid],status='CANCELED',executedQty='1',avgPrice='1'))
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),8)
        self.assertEqual(self.trade.positions[cid]['quantity'],1.)

    def test_bar_expiry_does_not_extend_rotation_or_submit_expired_pair(self):
        self.reserve()
        self.h.case.now = self.h.case.bar/1000+180
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),8)

    def test_restart_resumes_original_reservation_and_ack_based_minimum_age(self):
        pending = self.reserve()
        cid = pending['victims'][0]['client_order_id']
        due = self.trade.tracked[cid]['cancel_not_before_epoch']
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        restored._load_dual_signal(self.h.case.now)
        restored._continue_dual_rotation(self.h.case.now)
        self.assertEqual(restored.ledger.state['dual_pending_rotation']['victims'],pending['victims'])
        self.assertEqual(restored.tracked[cid]['cancel_not_before_epoch'],due)

    def test_crash_between_reservation_and_cancel_mark_recovers_both_original_cids(self):
        pending = self.reserve()
        for victim in pending['victims']:
            row = self.trade.tracked[victim['client_order_id']]
            for field in ('cancel_requested','cancel_reason','cancel_not_before_epoch'):
                row.pop(field,None)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested'] for v in pending['victims']))
        self.trade.client.cancel.assert_not_called()

    def test_rotation_respects_minimum_age_and_response_based_interval(self):
        pending = self.reserve()
        self.h.case.now += 15
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,1)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.clock[0] += 1.499
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,1)
        self.clock[0] += .001
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,2)
        self.assertFalse(any(v['client_order_id'] in self.trade.tracked for v in pending['victims']))
        self.quote('N8USDT',1.015)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(len(self.h.batches),9)

    def test_feedback_and_panel_explain_distance_comparison_and_pending_group(self):
        self.reserve()
        self.trade.step(now=self.h.case.now)
        feedback = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        self.assertEqual(feedback['dual_rotation']['pending']['victim'],'N0USDT')
        text = TradeTerminalView()._format(feedback)
        self.assertIn('普通挂单距离换组: 已启用',text)
        self.assertIn('N0USDT → N8USDT',text)

    def test_local_pair_quote_rejection_restores_original_replacement_qualification(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('N8USDT',1.015)
        with patch.object(self.trade.client,'place_dual_limit_pair',side_effect=EntryQuoteUnavailable('rebound')):
            self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(self.pending()['victims'],pending['victims'])
        self.assertFalse(any(r['symbol']=='N8USDT' for r in self.trade.tracked.values()))
        self.h.case.now += .25
        self.quote('N8USDT',1.015)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),9)

    def test_unknown_replacement_pair_keeps_original_cids_without_reconstructing_pair(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('N8USDT',1.015)
        with patch.object(self.trade.client,'place_dual_limit_pair',side_effect=TimeoutError('lost reply')) as send:
            self.trade._continue_dual_rotation(self.h.case.now)
            cids = {cid for cid,r in self.trade.tracked.items() if r['symbol']=='N8USDT'}
            self.trade._continue_dual_rotation(self.h.case.now)
            self.h.event('N8USDT',price=1.015)
            send.assert_called_once()
        self.assertIsNone(self.pending())
        self.assertEqual(len(cids),2)
        self.assertTrue(all(self.trade.tracked[cid]['fate_unknown'] for cid in cids))

    def test_relative_replacement_can_use_original_ceiling_above_initial_admission(self):
        self.build()
        for i in range(8):
            self.quote(f'N{i}USDT',1.0205 if i==0 else 1.020)
        self.h.event('N8USDT',price=1.0195)
        pending = deepcopy(self.pending())
        self.assertIsNotNone(pending)
        self.terminal(pending)
        self.quote('N8USDT',1.0195)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),9)
        new = next(r for r in self.trade.tracked.values() if r['symbol']=='N8USDT' and r['strategy_leg']=='NEW')
        self.assertAlmostEqual(new['entry_gap_ceiling'],.0195)

    def test_new_admission_above_one_point_eight_five_without_rotation_still_rejects(self):
        self.h.event('N8USDT',price=1.019)
        self.assertFalse(self.h.batches)
        self.assertIsNone(self.pending())

    def test_filled_sibling_exit_lock_keeps_remaining_base_out_of_rotation(self):
        self.build(1)
        cid = self.h.fill('NEW')
        self.trade._request_exit(cid,'hard_stop_25')
        self.assertIn(cid,self.trade.ledger.state['dual_slot_locks'])
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        remaining = [r for r in self.trade.tracked.values() if r['symbol']=='N0USDT']
        self.assertTrue(all(not r.get('cancel_requested') for r in remaining))

    def test_changed_challenger_price_clears_reservation_even_with_same_plan_key(self):
        self.reserve()
        self.trade._dual_templates['N8USDT']['NEW']['limit_price'] = .99
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),8)

    def test_lost_cancel_replies_wait_for_exact_terminal_queries(self):
        pending = self.reserve()
        self.h.case.now += 15
        self.trade.client.cancel = Mock(side_effect=TimeoutError('cancel ACK lost'))
        self.trade._continue_dual_rotation(self.h.case.now)
        self.clock[0] += 1.5
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.h.batches),8)
        for victim in pending['victims']:
            cid = victim['client_order_id']
            self.h.orders[cid] = dict(self.h.orders[cid],status='CANCELED')
        self.trade._reconcile_dual(self.h.case.now)
        self.quote('N8USDT',1.015)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),9)

    def test_accepted_sibling_prevents_restoring_or_resending_whole_pair(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('N8USDT',1.015)
        def pair(requests):
            accepted,rejected = requests
            value = dict(symbol=accepted['symbol'],clientOrderId=accepted['client_order_id'],
                orderId='accepted',status='NEW',executedQty='0',avgPrice='0')
            return {accepted['client_order_id']:(value,None),
                    rejected['client_order_id']:(None,EntryQuoteUnavailable('local quote rejection'))}
        with patch.object(self.trade.client,'place_dual_limit_pair',side_effect=pair) as send:
            self.trade._continue_dual_rotation(self.h.case.now)
            self.h.event('N8USDT',price=1.015)
            send.assert_called_once()
        self.assertIsNone(self.pending())
        self.assertEqual(sum(r['symbol']=='N8USDT' for r in self.trade.tracked.values()),1)

    def test_inconsistent_pair_bars_do_not_cancel_an_old_group(self):
        self.build()
        self.trade._dual_templates['N8USDT']['BASE']['order_bar_open_ms'] += 1
        self.quote('N8USDT',1.010)
        self.trade._admit_symbol('N8USDT',None,self.h.case.now)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()

    def test_minimum_rest_wait_does_not_refresh_cancel_scheduler_on_every_quote(self):
        self.reserve()
        with patch.object(self.trade,'entry_cancel_plan',side_effect=AssertionError('unnecessary scheduler lock')):
            for _ in range(100):
                self.trade._continue_dual_rotation(self.h.case.now)
        self.trade.client.cancel.assert_not_called()

    def test_underfilled_local_rejection_reuses_free_slot_without_waiting_for_old_cancel(self):
        self.build(1)
        old = set(self.trade.tracked)
        with patch.object(self.trade.client,'place_dual_limit_pair',side_effect=EntryQuoteUnavailable('rebound')):
            self.h.event('N8USDT',price=1.015)
        self.assertEqual(set(self.trade.tracked),old)
        self.assertIsNotNone(self.pending())
        self.h.case.now += .25
        self.quote('N8USDT',1.015)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertTrue(old <= self.trade.tracked.keys())
        self.assertEqual(len(self.h.batches),2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),2)
        self.trade.client.cancel.assert_not_called()


if __name__ == '__main__':
    unittest.main()
