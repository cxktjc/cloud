"""Distance rotation runs through the real dual owner and durable group book."""
from copy import deepcopy
import json
import threading
import time
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.terminal import TradeTerminalView
from v9711_live.execution.submit_errors import EntryQuoteUnavailable
from v9711_live.execution.dual_gate import check_dual_gate
from v9711_live.execution.submit_errors import EntrySendGateRejection
from v9711_live.execution.nonblocking_io import NetworkIO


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

    def test_base_and_new_share_245_vacancy_distance(self):
        base = {'BASE': dict(symbol='SOLOUSDT', strategy_leg='BASE', limit_price=1.,
            order_bar_open_ms=self.h.case.bar, exit_due_epoch=self.h.case.now+180)}
        pair = dict(base, NEW=dict(symbol='PAIRUSDT', strategy_leg='NEW', limit_price=1.,
            order_bar_open_ms=self.h.case.bar, exit_due_epoch=self.h.case.now+1080))
        self.assertEqual(self.trade._dual_first_admission_gap(base,0),.0245)
        self.assertEqual(self.trade._dual_first_admission_gap(base,4),.0245)
        self.assertEqual(self.trade._dual_first_admission_gap(base,5),.0245)
        self.assertEqual(self.trade._dual_first_admission_gap(base,7),.0245)
        self.assertEqual(self.trade._dual_first_admission_gap(pair,0),.0245)
        self.assertEqual(self.trade._dual_first_admission_gap(pair,5),.0245)

    def test_new_pair_vacancy_boundary_and_rebound_keep_both_legs(self):
        self.trade._load_dual_signal(self.h.case.now)
        self.h.event('N0USDT', price=1.024501)
        self.assertFalse(self.h.batches)
        self.h.event('N0USDT', price=1.0245)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)
        self.h.event('N0USDT', price=1.0246)
        self.assertEqual(len(self.trade.tracked), 2)
        self.assertFalse(any(r.get('cancel_requested') for r in self.trade.tracked.values()))

    def test_new_only_uses_wider_queue_after_first_event(self):
        from v9711_live.contracts import atomic_write_json
        self.h.payload['candidate_templates'] = [r for r in self.h.payload['candidate_templates']
                                                 if r['strategy_leg'] == 'NEW']
        atomic_write_json(cfg.DESIRED_FILE, self.h.payload)
        self.trade._load_dual_signal(self.h.case.now)
        self.trade.market.events.enable_ingress_screening()
        self.h.event(price=1.04)
        self.assertFalse(self.trade.tracked)
        self.h.event(price=1.0245)
        self.assertEqual([r['strategy_leg'] for r in self.trade.tracked.values()], ['NEW'])

    def test_pre_drop_quotes_pass_with_vacancies(self):
        self.h.event('N0USDT', price=.01585/.015483)
        self.h.event('N1USDT', price=.4748/.463905)
        self.assertEqual([len(batch) for batch in self.h.batches], [2, 2])

    def test_new_vacancy_range_does_not_expand_full_rotation(self):
        self.build()
        self.quote('N0USDT', 1.04)
        self.h.event('N8USDT', price=1.0235)
        self.assertEqual(len(self.h.batches), 8)
        self.assertFalse(self.pending())

    def test_base_only_admission_ceiling_allows_245_with_free_slot_but_not_full_book(self):
        self.h.publish(symbols=('N0USDT',))
        self.trade._load_dual_signal(self.h.case.now)
        plan = self.trade._dual_templates['N0USDT']
        quote = {'selected':plan['BASE']['limit_price']*1.0245}
        self.assertAlmostEqual(self.trade._dual_admission_ceiling(
            'N0USDT',{'BASE':plan['BASE']},quote,{},self.h.case.now,active_groups=set()),.0245)
        self.assertIsNone(self.trade._dual_admission_ceiling(
            'N0USDT',{'BASE':plan['BASE']},quote,{},self.h.case.now,
            active_groups={('A0USDT',1),('A1USDT',1),('A2USDT',1),('A3USDT',1),
                           ('A4USDT',1),('A5USDT',1),('A6USDT',1),('A7USDT',1)}))

    def origin(self):
        return next(r['rotation_origin'] for r in self.trade.tracked.values() if r['symbol']=='N8USDT')

    def reserve(self):
        """Crash/retry checkpoint after rotation reservation, before new IDs."""
        self.build()
        self.quote('N8USDT',1.015)
        quote = self.trade.market.admission_quote('N8USDT')
        prices = dict(self.trade._dual_prices(),N8USDT=quote['selected'])
        self.trade._dual_admission_ceiling('N8USDT',self.trade._dual_templates['N8USDT'],quote,prices,self.h.case.now)
        self.assertEqual(self.pending()['victim'],'N0USDT')
        return deepcopy(self.pending())

    def terminal(self, pending, *, count=None):
        victims = pending['victims'] if count is None else pending['victims'][:count]
        for victim in victims:
            cid = victim['client_order_id']
            result = dict(self.h.orders[cid],status='CANCELED')
            self.h.orders[cid] = result
            self.trade._entry_result(cid,result)

    def test_full_eight_groups_send_new_batch_before_any_cancel_ack(self):
        self.build()
        incumbent_reads = Mock(wraps=self.trade.market.entry_prices)
        with patch.object(self.trade.market,'entry_prices',incumbent_reads):
            self.h.event('N8USDT',price=1.015)
        incumbent_reads.assert_called_once_with({f'N{i}USDT' for i in range(8)})
        origin = self.origin()
        self.assertEqual(len(origin['victims']),2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),9)
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.h.batches[-1]),2)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested'] for v in origin['victims']))
        row = next(r for r in self.trade.tracked.values() if r['symbol']=='N8USDT')
        check_dual_gate(self.trade.client.entry_gate,row['symbol'],row['client_order_id'],self.h.case.bar,now=self.h.case.now)
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate,'N0USDT',origin['victims'][0]['client_order_id'],
                self.h.case.bar,now=self.h.case.now)

    def test_one_group_uses_regular_admission_without_canceling_incumbent(self):
        self.build(1)
        old = set(self.trade.tracked)
        self.h.event('N8USDT',price=1.015)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.trade.dual_book.pending_groups()),2)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),2)
        self.assertTrue(old <= self.trade.tracked.keys())
        self.assertFalse(any(row.get('cancel_requested') for row in self.trade.tracked.values()))
        self.assertEqual(len(self.h.batches[-1]),2)

    def test_underfilled_insufficient_improvement_can_fill_an_independent_vacancy(self):
        self.build(1)
        self.h.event('N8USDT',price=1.015001)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.trade.dual_book.pending_groups()),2)

    def test_five_groups_rotate_at_existing_five_group_margin(self):
        self.build(5,similar=False)
        self.h.event('N8USDT',price=1.0158)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),5)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),6)
        self.assertEqual(self.origin()['victim'],'N0USDT')
        self.assertEqual(self.origin()['original_group_count'],5)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.0022)
        self.assertIsNone(self.pending())

    def test_seven_group_rotation_does_not_need_an_eighth_group_first(self):
        self.build(7)
        self.h.event('N8USDT',price=1.010)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),7)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),8)
        self.assertEqual(self.origin()['original_group_count'],7)
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested']
                            for v in self.origin()['victims']))
        self.h.event('BUSDT',price=1.0185)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),9)
        self.assertEqual(len(self.h.batches[-1]),2)

    def test_full_group_rotation_without_similar_distances_uses_point_two_two_margin(self):
        self.build(similar=False)
        self.h.event('N8USDT',price=1.0158)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.0022)
        self.assertFalse(self.origin()['similar_order_rule'])
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),9)

    def test_three_groups_fill_fourth_vacancy_without_rotation(self):
        self.build(3)
        self.h.event('N8USDT',price=1.015)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.trade.dual_book.pending_groups()),4)
        self.assertEqual(len(self.h.batches),4)
        self.assertFalse(any(row.get('cancel_requested') for row in self.trade.tracked.values()))

    def test_four_groups_start_rotation_with_existing_improvement_threshold(self):
        self.build(4)
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),4)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),5)
        self.assertEqual(self.origin()['victim'],'N0USDT')
        self.assertEqual(self.origin()['original_group_count'],4)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.003)
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested']
                            for v in self.origin()['victims']))

    def test_underfilled_candidate_above_initial_ceiling_cannot_rotate(self):
        self.build(1)
        old = set(self.trade.tracked)
        self.quote('N0USDT',1.022935)
        self.h.event('N8USDT',price=1.024584)
        self.assertTrue(old <= self.trade.tracked.keys())
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),1)
        self.assertIsNone(self.pending())
        self.assertFalse(any(row.get('cancel_requested') for row in self.trade.tracked.values()))

    def test_pair_sizing_checks_are_not_repeated_during_reservation(self):
        self.build(1)
        original = self.trade.dual_book.check_entry
        with patch.object(self.trade.dual_book,'check_entry',wraps=original) as checks:
            self.h.event('N8USDT',price=1.0185)
        self.assertEqual(checks.call_count,2)
        self.assertEqual(len(self.h.batches),2)

    def test_full_capacity_rotation_backlog_rejects_before_reading_market_prices(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        # Fast-path unit check at the NEW eight-retirement-credit boundary.
        full = {(f'OLD{i}', self.h.case.bar) for i in range(8)}
        with patch.object(self.trade.dual_book,'rotation_backlog_groups',return_value=full), \
             patch.object(self.trade.market,'entry_prices',side_effect=AssertionError(
                'rotation backlog must not rank incumbents')):
            with patch.object(self.trade.market,'risk_prices',side_effect=AssertionError(
                    'rotation backlog rejection must not value positions')):
                self.h.event('BUSDT',price=1.013)
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(self.trade._dual_rotation_last['reason'],'retiring_backlog')

    def test_missing_incumbent_quote_falls_back_to_regular_vacancy_admission(self):
        self.build(1)
        original = self.trade.market.entry_prices
        def missing(symbols=None):
            prices = original(symbols)
            return {symbol:price for symbol,price in prices.items() if symbol!='N0USDT'}
        with patch.object(self.trade.market,'entry_prices',side_effect=missing) as reads:
            self.h.event('N8USDT',price=1.0185)
        self.assertEqual(reads.call_count,1)
        self.assertEqual(len(self.h.batches),2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),2)
        self.assertIsNone(self.pending())
        self.assertTrue(all(not row.get('cancel_requested') for row in self.trade.tracked.values()))

    def test_similar_groups_require_two_tenths_of_a_percentage_point(self):
        self.build()
        self.h.event('N8USDT',price=1.016001)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(len(self.h.batches),8)
        self.assertEqual(self.trade._dual_rotation_last['reason'],'insufficient_improvement')
        self.assertAlmostEqual(self.trade._dual_rotation_last['minimum_improvement'],.002)

    def test_similar_groups_rotate_at_inclusive_two_tenths_boundary(self):
        self.build()
        self.h.event('N8USDT',price=1.016)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.002)
        self.assertTrue(self.origin()['similar_order_rule'])

    def test_bless_style_point_one_five_percentage_point_edge_does_not_rotate(self):
        self.build()
        self.quote('N0USDT',1.022359)
        self.quote('N1USDT',1.021)
        old = set(self.trade.tracked)
        self.h.event('N8USDT',price=1.020853)
        self.assertTrue(old <= self.trade.tracked.keys())
        self.assertIsNone(self.pending())
        self.assertFalse(any(row.get('cancel_requested') for cid,row in self.trade.tracked.items()
                             if cid in old))
        self.assertEqual(len(self.h.batches),8)
        self.assertAlmostEqual(self.trade._dual_rotation_last['challenger_gap'],.020853)
        self.assertAlmostEqual(self.trade._dual_rotation_last['victim_gap'],.022359)
        self.assertAlmostEqual(self.trade._dual_rotation_last['minimum_improvement'],.002)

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

    def test_missing_fresh_incumbent_quote_excludes_only_that_victim(self):
        self.build()
        original = self.trade.market.entry_prices
        def missing(symbols=None):
            prices = original(symbols)
            return {symbol:price for symbol,price in prices.items() if symbol!='N0USDT'}
        with patch.object(self.trade.market,'entry_prices',side_effect=missing):
            self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.assertEqual(self.origin()['victim'], 'N7USDT')
        self.assertTrue(all(not r.get('cancel_requested') for r in self.trade.tracked.values()
                            if r['symbol'] == 'N0USDT'))

    def test_incumbent_ranking_uses_valid_local_prices_without_new_send_age_gate(self):
        self.build()
        original = self.trade.market.admission_quote
        def quote(symbol,**kw):
            self.assertEqual(symbol,'N8USDT')
            return original(symbol,**kw)
        with patch.object(self.trade.market,'admission_quote',side_effect=quote):
            self.h.event('N8USDT',price=1.015)
        self.assertEqual(self.origin()['victim'],'N0USDT')

    def test_unknown_incumbent_cannot_be_rotated_but_others_can(self):
        self.build()
        next(iter(self.trade.tracked.values()))['fate_unknown'] = True
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.assertEqual(self.origin()['victim'], 'N7USDT')
        self.assertTrue(all(not r.get('cancel_requested') for r in self.trade.tracked.values()
                            if r['symbol'] == 'N0USDT'))

    def test_partial_group_is_not_a_rotation_victim(self):
        self.build(similar=False)
        self.h.fill('NEW',.5)
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()

    def test_follow_orders_are_excluded_from_victim_selection_and_group_count(self):
        self.build(similar=False)
        follows = [row for row in self.trade.tracked.values() if row['symbol']=='N0USDT']
        for row in follows:
            row['signal_follow'] = True
        self.quote('N1USDT',1.018)
        self.h.event('BUSDT',price=1.018)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertTrue(all(not row.get('cancel_requested') for row in self.trade.tracked.values()))
        self.quote('BUSDT',1.010)
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(self.origin()['victim'],'N1USDT')
        self.assertEqual(self.origin()['original_group_count'],8)
        self.assertAlmostEqual(self.origin()['minimum_improvement'],.0022)
        self.assertTrue(all(not row.get('cancel_requested') for row in follows))

    def test_invalid_new_quantity_cannot_cancel_valid_old_group(self):
        self.build()
        original = self.trade.client.prepare_limit
        self.trade.client.prepare_limit = lambda s,*args: dict(ok=False,reason='test') if s=='N8USDT' else original(s,*args)
        self.h.event('N8USDT',price=1.010)
        self.assertIsNone(self.pending())
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(self.trade._dual_rotation_last['blocking_reason'],'precision_or_minimum')

    def test_one_cancel_terminal_does_not_delay_replacement_or_erase_other_identity(self):
        pending = self.reserve()
        self.terminal(pending,count=1)
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertIn(pending['victims'][1]['client_order_id'],self.trade.tracked)

    def test_reserved_replacement_slot_cannot_be_stolen_after_both_terminals(self):
        pending = self.reserve()
        self.terminal(pending)
        self.quote('BUSDT',1.014)
        plan = self.trade._dual_templates['BUSDT']['NEW']
        check = self.trade.dual_book.check_entry(plan,prices=self.trade._dual_prices(),prepare=self.trade.client.prepare_limit)
        self.assertEqual(check['reason'],'rotation_slot_reserved')

    def test_closer_executable_challenger_takes_over_waiting_rotation_reservation(self):
        pending = self.reserve()
        self.trade.market.reject_entry_quotes('N8USDT')
        self.h.event('BUSDT',price=1.014)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.h.batches[-1]),2)
        self.assertTrue(all(r['symbol']=='BUSDT' for r in self.h.batches[-1]))
        origin = next(r['rotation_origin'] for r in self.trade.tracked.values() if r['symbol']=='BUSDT')
        self.assertEqual(origin['challenger'],'BUSDT')
        self.assertEqual(origin['victims'],pending['victims'])
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested']
                            for v in pending['victims']))

    def test_worse_challenger_cannot_take_over_reserved_rotation(self):
        pending = self.reserve()
        self.trade.market.reject_entry_quotes('N8USDT')
        self.h.event('BUSDT',price=1.016)
        self.assertEqual(self.pending()['challenger'],pending['challenger'])
        self.assertEqual(len(self.h.batches),8)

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

    def test_restart_consumes_registered_replacement_but_preserves_original_cancel_age(self):
        pending = self.reserve()
        cid = pending['victims'][0]['client_order_id']
        due = self.trade.tracked[cid]['cancel_not_before_epoch']
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        restored._load_dual_signal(self.h.case.now)
        restored._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(restored.ledger.state['dual_pending_rotation'])
        self.assertTrue(all(v['client_order_id'] in restored.tracked for v in pending['victims']))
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
        self.assertEqual(len(self.h.batches),9)
        self.clock[0] += 1.499
        self.trade.step(now=self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,1)
        self.clock[0] += .001
        self.trade.step(now=self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,2)
        self.assertFalse(any(v['client_order_id'] in self.trade.tracked for v in pending['victims']))
        self.quote('N8USDT',1.015)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(len(self.h.batches),9)

    def test_feedback_and_panel_explain_distance_comparison_and_pending_group(self):
        self.reserve()
        self.trade.step(now=self.h.case.now)
        feedback = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        self.assertIsNone(feedback['dual_rotation']['pending'])
        self.assertFalse(feedback['dual_rotation']['cancel_terminal_before_slot_reuse'])
        self.assertTrue(feedback['dual_rotation']['fill_vacancies_first'])
        self.assertFalse(feedback['dual_rotation']['rotation_before_vacancy_fill'])
        self.assertEqual(feedback['dual_rotation']['minimum_groups'],4)
        policy = self.trade._gap_policy.describe()
        self.assertEqual(policy['minimum_groups_for_rotation'],4)
        self.assertFalse(policy['underfilled_rotation_before_vacancy_fill'])
        self.assertFalse(policy['rotation_before_vacancy_fill'])
        self.assertEqual(feedback['pending_group_count'],8)
        self.assertEqual(feedback['physical_pending_group_count'],9)
        self.assertEqual(feedback['rotation_retiring_group_count'],1)
        self.assertEqual(feedback['dual_rotation']['rotation_backlog_groups'],1)
        text = TradeTerminalView()._format(feedback)
        self.assertIn('5\u7ec4\u8d77\u4e14\u8ddd\u79bb\u76f8\u8fd1\u65f6\u22650.20\u4e2a\u767e\u5206\u70b9',text)
        self.assertIn('\u666e\u901a\u6302\u5355\u8ddd\u79bb\u6362\u7ec4: \u81f3\u5c114\u7ec4\u624d\u6bd4\u8f83',text)
        self.assertIn('BASE_ONLY',text)
        self.assertFalse(feedback['dual_rotation']['rotation_blocked_by_backlog'])
        self.assertEqual(feedback['dual_rotation']['max_retiring_groups'],8)
        self.assertIn('最多8组待撤，满额才暂停新增换组',text)
        self.assertIn('旧组待撤1/8组，未达上限，允许继续比较换组',text)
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
            self.quote(f'N{i}USDT',1.0243 if i==0 else 1.010)
        self.h.event('N8USDT',price=1.021)
        pending = deepcopy(self.origin())
        self.terminal(pending)
        self.quote('N8USDT',1.0195)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(self.pending())
        self.assertEqual(len(self.h.batches),9)
        new = next(r for r in self.trade.tracked.values() if r['symbol']=='N8USDT' and r['strategy_leg']=='NEW')
        self.assertAlmostEqual(new['entry_gap_ceiling'],.021)

    def test_new_admission_above_two_point_four_five_without_rotation_still_rejects(self):
        self.h.event('N8USDT',price=1.0246)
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

    def test_lost_cancel_replies_do_not_delay_new_batch_or_forget_old_orders(self):
        pending = self.reserve()
        self.h.case.now += 15
        self.trade.client.cancel = Mock(side_effect=TimeoutError('cancel ACK lost'))
        self.trade._continue_dual_rotation(self.h.case.now)
        self.clock[0] += 1.5
        self.trade.step(now=self.h.case.now)
        self.assertEqual(self.trade.client.cancel.call_count,2)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.h.batches),9)
        self.assertTrue(all(v['client_order_id'] in self.trade.tracked for v in pending['victims']))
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

    def test_four_group_local_rejection_restores_the_exact_rotation_for_retry(self):
        self.build(4)
        old = set(self.trade.tracked)
        with patch.object(self.trade.client,'place_dual_limit_pair',side_effect=EntryQuoteUnavailable('rebound')):
            self.h.event('N8USDT',price=1.015)
        self.assertEqual(set(self.trade.tracked),old)
        self.assertEqual(self.pending()['victim'],'N0USDT')
        self.assertTrue(all(self.trade.tracked[v['client_order_id']]['cancel_requested']
                            for v in self.pending()['victims']))
        self.assertEqual(len(self.h.batches),4)
        self.h.case.now += .25
        self.quote('N8USDT',1.015)
        self.h.event('N8USDT',price=1.015)
        self.assertIsNone(self.pending())
        self.assertTrue(old <= self.trade.tracked.keys())
        self.assertEqual(len(self.h.batches),5)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),4)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),5)
        self.trade.client.cancel.assert_not_called()

    def test_local_rejection_does_not_restore_below_four_rotation_permission(self):
        rejected = {'rotation_origin':dict(challenger='N8USDT',original_group_count=3,
            challenger_plan_keys=[],victim='N0USDT',victims=[])}
        self.trade._restore_dual_rotation(rejected)
        self.assertIsNone(self.pending())

    def test_restart_clears_legacy_under_four_rotation_permission_and_keeps_exact_orders(self):
        pending = self.reserve()
        self.trade.ledger.state['dual_pending_rotation']['original_group_count'] = 1
        self.trade.ledger.save()
        original = set(self.trade.tracked)
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        restored._load_dual_signal(self.h.case.now)
        restored._continue_dual_rotation(self.h.case.now)
        self.assertIsNone(restored.ledger.state['dual_pending_rotation'])
        self.assertEqual(set(restored.tracked),original)
        self.assertEqual(len(self.h.batches),8)
        self.assertTrue(all(v['client_order_id'] in restored.tracked for v in pending['victims']))
        # Previously requested exact cancels remain owned and reconciled.
        self.assertTrue(all(restored.tracked[v['client_order_id']]['cancel_requested']
                            for v in pending['victims']))

    def test_retiring_unknown_orders_keep_their_credit_without_globally_blocking_rotation(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        first = self.origin()
        for victim in first['victims']:
            self.trade.tracked[victim['client_order_id']]['fate_unknown'] = True
        self.h.event('BUSDT',price=1.013)
        self.assertEqual(len(self.h.batches),10)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),10)
        self.assertEqual(len(self.trade.dual_book.rotation_retiring_groups()),2)
        self.assertEqual(self.trade._dual_rotation_last['reason'],'replacement_registered')
        self.assertTrue(all(v['client_order_id'] in self.trade.tracked for v in first['victims']))

    def test_saved_rotation_reservation_survives_other_bounded_retirements(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        first = self.origin()
        second_rows = [row for row in self.trade.tracked.values() if row['symbol']=='N1USDT']
        second_victims = [dict(client_order_id=row['client_order_id'],plan_key=row['plan_key'])
                          for row in second_rows]
        for row in second_rows:
            row.update(rotation_retiring=True,cancel_requested=True)
        plans = self.trade._dual_templates['BUSDT']
        anchor = plans.get('NEW') or plans['BASE']
        self.trade.ledger.state['dual_pending_rotation'] = dict(
            victim='N1USDT',victim_bar_open_ms=second_rows[0]['order_bar_open_ms'],
            victims=second_victims,challenger='BUSDT',
            challenger_plan_keys=sorted(row['plan_key'] for row in plans.values()),
            challenger_plans=self.trade._rotation_plan_signature(plans),challenger_gap=.013,
            order_bar_open_ms=anchor['order_bar_open_ms'],expires_at_ms=anchor['order_bar_open_ms']+cfg.BAR_MS,
            original_group_count=8,victim_gap=.019,minimum_improvement=.001,
            requested_at_epoch=self.h.case.now,victim_terminal=False)
        self.trade.ledger.save()
        self.assertIsNotNone(self.trade._advance_dual_rotation(self.h.case.now))
        self.assertIsNotNone(self.pending())
        self.assertTrue(all(row['client_order_id'] in self.trade.tracked for row in first['victims']))
        self.assertTrue(all(row['client_order_id'] in self.trade.tracked for row in second_victims))
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),2)

    def test_full_rotation_resumes_after_previous_retiring_group_is_terminal(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        first = deepcopy(self.origin())
        self.terminal(first)
        self.assertFalse(self.trade.dual_book.rotation_backlog_groups())
        self.h.event('BUSDT',price=1.013)
        self.assertEqual(len(self.h.batches),10)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),9)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),1)

    def test_regular_vacancy_fill_remains_available_during_rotation_backlog(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        ordinary = [dict(client_order_id=cid,plan_key=row['plan_key'])
                    for cid,row in self.trade.tracked.items() if row['symbol']=='N1USDT']
        self.terminal({'victims':ordinary})
        self.assertEqual(len(self.trade.dual_book.pending_groups()),7)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),1)
        self.h.event('BUSDT',price=1.0185)
        self.assertEqual(len(self.h.batches),10)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),1)

    def test_vacancy_fill_remains_available_during_rotation_backlog(self):
        self.build(4)
        self.h.event('N8USDT',price=1.015)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),1)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),4)
        self.h.event('BUSDT',price=1.0185)
        self.assertEqual(len(self.h.batches),6)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),5)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),1)
        self.assertTrue(any(row['symbol']=='BUSDT' for row in self.trade.tracked.values()))

    def test_retiring_credit_cannot_admit_an_extra_unqualified_group(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        self.h.event('BUSDT',price=1.01755)
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertFalse(any(r['symbol']=='BUSDT' for r in self.trade.tracked.values()))

    def test_partly_marked_pair_does_not_release_a_full_group_credit(self):
        self.build()
        rows = [r for r in self.trade.tracked.values() if r['symbol']=='N0USDT']
        rows[0].update(rotation_retiring=True,cancel_requested=True)
        rows[1]['rotation_retiring'] = True
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.rotation_backlog_groups()),1)
        rows[1]['cancel_requested'] = True
        self.assertEqual(len(self.trade.dual_book.pending_groups()),7)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),8)

    def test_unrelated_cancel_requests_still_reserve_their_group(self):
        self.build()
        for row in self.trade.tracked.values():
            if row['symbol']=='N0USDT':
                row.update(cancel_requested=True,fate_unknown=True)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertFalse(self.trade.dual_book.rotation_retiring_groups())

    def test_restart_keeps_all_physical_identities_but_only_eight_admission_groups(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        original = set(self.trade.tracked)
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        self.assertEqual(set(restored.tracked),original)
        self.assertEqual(len(restored.dual_book.pending_groups()),8)
        self.assertEqual(len(restored.dual_book.physical_pending_groups()),9)
        self.assertTrue(all(restored.ledger.owns_client(cid) for cid in original))

    def test_late_fill_of_retiring_old_order_is_accounted_once_as_an_actual_position(self):
        self.build()
        self.h.event('N8USDT',price=1.015)
        cid = self.origin()['victims'][0]['client_order_id']
        result = dict(self.h.orders[cid],status='PARTIALLY_FILLED',executedQty='1',avgPrice='1')
        self.h.orders[cid] = result
        self.trade._entry_result(cid,result)
        balance = self.trade.ledger.state['realized_balance']
        self.trade._entry_result(cid,result)
        self.assertEqual(self.trade.positions[cid]['quantity'],1.)
        self.assertEqual(self.trade.ledger.state['realized_balance'],balance)
        self.assertEqual(self.trade.dual_book.reserved_slots(),1)
        self.assertAlmostEqual(self.trade.dual_book.exposure({'N0USDT':1.}),1.)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)

    def test_upgrade_of_old_pending_rotation_marks_backlog_before_immediate_send(self):
        pending = self.reserve()
        for victim in pending['victims']:
            self.trade.tracked[victim['client_order_id']].pop('rotation_retiring')
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.trade._continue_dual_rotation(self.h.case.now)
        self.assertEqual(len(self.h.batches),9)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),8)
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),9)
        self.trade.client.cancel.assert_not_called()

    def test_blocked_cancel_worker_does_not_block_new_pair_batch(self):
        self.h.case.now += 15
        # Build after advancing to keep ACKs at the current clock, then age the
        # exact ACKs so the original cancel can really be in flight.
        self.build()
        for row in self.trade.tracked.values():
            row['entry_confirmed_at_epoch'] -= 15
        io = NetworkIO(workers=3,cancel_clock=lambda:self.clock[0])
        self.trade._network_io = self.trade.client.network_io = io
        self.trade._publish_entry_gate()
        entered,release = threading.Event(),threading.Event()
        self.addCleanup(release.set)
        def cancel(**kw):
            entered.set()
            if not release.wait(2):
                raise TimeoutError('test cancel not released')
            return self.h.cancel(**kw)
        self.trade.client.cancel = Mock(side_effect=cancel)
        self.quote('N8USDT',1.015)
        quote = self.trade.market.admission_quote('N8USDT')
        self.trade._dual_admission_ceiling('N8USDT',self.trade._dual_templates['N8USDT'],quote,
            dict(self.trade._dual_prices(),N8USDT=quote['selected']),self.h.case.now)
        self.assertTrue(entered.wait(1))
        self.h.event('N8USDT',price=1.015)
        until = time.perf_counter()+1
        while time.perf_counter()<until and len(self.h.batches)<9:
            self.trade._drain_network()
            threading.Event().wait(.001)
        self.assertEqual(len(self.h.batches),9)
        self.assertFalse(release.is_set())
        self.assertEqual(len(self.trade.dual_book.physical_pending_groups()),9)


if __name__ == '__main__':
    unittest.main()
