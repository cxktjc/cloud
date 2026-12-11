"""Real temporary durable files, shared-symbol dual fills and market exits."""
from copy import deepcopy
import json
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import Mock, patch

from tests import test_signal_follow_v2 as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.dual_signal import EXECUTION_MODE
from v9711_live.execution.client import OwnershipLedger
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.stream import Health


class DualTradeTests(unittest.TestCase):
    def setUp(self):
        self.case = fixtures.SignalFollowTests('test_uses_original_signal_price_without_normal_gap_gate')
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.trade = DualTrade(enabled=False, nonblocking_io=False)
        self.trade.market = self.case.trade.market
        self.trade.ledger.state['realized_balance'] = 100.
        self.trade.client.enabled, self.trade.client.dry_run = True, False
        self.trade._stream_health = Mock(return_value=dict(fresh=True, age_seconds=0))
        self.trade.client.warm_worker_transport = lambda: None
        self.trade.client.stream = Mock()
        self.trade.client.stream.health.return_value = Health('test', 0., 1)
        self.trade.client.stream.lookup_order.return_value = None
        self.trade.view = Mock()
        self.trade.client.query_exact_order = Mock(side_effect=lambda ledger, **kw:
            (deepcopy(self.orders.get(kw['client_order_id'])), kw['client_order_id'] in self.orders))
        self.orders, self.batches, self.closes, self.cancel_batches = {}, [], [], []
        self.trade.client._post_batch_orders = Mock(side_effect=self.batch)
        self.trade.client._delete_batch_orders = Mock(side_effect=self.cancel_batch)
        self.trade.client.place_market_close = Mock(side_effect=self.close)
        self.trade.client.cancel = Mock(side_effect=self.cancel)
        self.addCleanup(self.trade.shutdown_io)
        self.publish()

    def publish(self, symbols=('N0USDT',)):
        rows = [dict(symbol=s, strategy_leg=leg, limit_price=price,
                    plan_key=f'{s}:{self.case.bar}:{leg}', order_bar_open_ms=self.case.bar,
                    entry_bar_open_ms=self.case.bar, exit_due_epoch=self.case.bar/1000+(1080 if leg == 'NEW' else 180))
                for s in symbols for leg, price in (('NEW', 1.), ('BASE', .995))]
        self.payload = dict(schema_version=1, contract_version=3, execution_mode=EXECUTION_MODE,
            signal_ready=True, generated_at_epoch=self.case.now, expires_at_epoch=self.case.now+30,
            signal_session_id='dual-test', bar_open_ms=self.case.bar, candidate_templates=rows)
        atomic_write_json(cfg.DESIRED_FILE, self.payload)

    def batch(self, wires):
        restored = OwnershipLedger(self.trade.ledger.path, self.trade.ledger.state_path)
        self.assertTrue(all(restored.owns_client(w['newClientOrderId']) for w in wires))
        self.assertEqual(len(restored.state['tracked_orders']), len(self.trade.tracked))
        self.batches.append(deepcopy(wires))
        rows = []
        for wire in reversed(wires):
            cid = wire['newClientOrderId']
            result = dict(symbol=wire['symbol'], clientOrderId=cid, orderId=str(len(self.orders)+1),
                          status='NEW', executedQty='0', avgPrice='0', origQty=wire['quantity'])
            self.orders[cid] = result
            rows.append(deepcopy(result))
        return rows

    def close(self, **kw):
        self.closes.append(dict(kw))
        result = dict(symbol=kw['symbol'], clientOrderId=kw['client_order_id'],
            orderId=str(100+len(self.closes)), status='FILLED', executedQty=str(kw['qty']), avgPrice='1.01')
        self.orders[kw['client_order_id']] = result
        return result

    def cancel(self, **kw):
        result = dict(self.orders[kw['client_order_id']], status='CANCELED')
        self.orders[kw['client_order_id']] = result
        return result

    def cancel_batch(self, symbol, cids):
        self.cancel_batches.append((symbol, list(cids)))
        return [self.cancel(symbol=symbol, client_order_id=cid) if cid in self.orders else
                dict(code=-2011, msg='Unknown order sent.') for cid in reversed(cids)]

    def event(self, symbol='N0USDT', price=1.001):
        self.trade.market.update(symbol, str(price), int(self.case.now*1000))
        while not self.trade.market.events.empty():
            tick = self.trade.market.events.get_nowait()
            try:
                if tick is None:
                    self.trade._drain_network()
                else:
                    self.trade.market.decide(tick, self.trade.on_tick)
            finally:
                self.trade.market.events.task_done()

    def fill(self, leg, fraction=1.):
        cid, row = next((cid, row) for cid, row in self.trade.tracked.items() if row['strategy_leg'] == leg)
        result = dict(self.orders[cid], status='FILLED' if fraction == 1 else 'PARTIALLY_FILLED',
                      executedQty=str(row['qty']*fraction), avgPrice=str(row['submitted_limit_price']))
        self.orders[cid] = result
        self.trade._entry_result(cid, result)
        return cid

    def test_same_symbol_pair_is_one_batch_with_two_recoverable_identities(self):
        self.event()
        self.assertEqual(len(self.batches), 1)
        self.assertEqual(len(self.batches[0]), 2)
        self.assertEqual({r['strategy_leg'] for r in self.trade.tracked.values()}, {'NEW', 'BASE'})
        self.assertEqual(len({r['client_order_id'] for r in self.trade.tracked.values()}), 2)

    def test_pair_registration_freezes_both_source_clocks_once_and_keeps_event_time(self):
        market=self.trade.market
        market.quote_diagnostics=Mock(wraps=market.quote_diagnostics)
        self.event()
        self.assertEqual(market.quote_diagnostics.call_count,1)
        for cid in self.trade.tracked:
            timing=self.trade.session_entries.timings.order(cid)
            self.assertEqual(timing['event_time_ms'],int(self.case.now*1000))
            self.assertEqual(timing['trigger_event_time_ms'],int(self.case.now*1000))
            self.assertEqual(set(timing['source_clocks_at_registration']),{'tick','bookTicker'})
            self.assertEqual(timing['source_clocks_at_registration']['tick']['reason'],'available')
        market.group_failed(1,'test later EOF')
        for cid in self.trade.tracked:
            self.assertEqual(self.trade.session_entries.timings.order(cid)[
                'source_clocks_at_registration']['tick']['reason'],'available')

    def test_empty_position_risk_check_does_not_revalue_resting_orders(self):
        self.event()
        with patch.object(self.trade.market,'risk_prices',side_effect=AssertionError('no actual position')):
            self.trade._enforce_position_cap()
        self.assertEqual(len(self.trade.tracked),2)

    def test_position_risk_check_only_values_filled_symbols(self):
        self.publish(symbols=('N0USDT','N1USDT'))
        self.event('N0USDT')
        self.event('N1USDT')
        self.fill('NEW',fraction=.5)
        with patch.object(self.trade.market,'risk_prices',wraps=self.trade.market.risk_prices) as prices:
            self.trade._enforce_position_cap()
        prices.assert_called_once_with({'N0USDT'})
        self.assertEqual(len(self.trade.positions),1)

    def test_existing_exact_pair_skips_repeated_admission_quote_and_incumbent_valuation(self):
        self.event()
        with patch.object(self.trade.market,'admission_quote',side_effect=AssertionError('pair already registered')), \
             patch.object(self.trade,'_dual_prices',side_effect=AssertionError('pair already registered')):
            self.assertFalse(self.trade._admit_symbol('N0USDT',None,self.case.now))
        self.assertEqual(len(self.batches),1)
        self.fill('NEW')
        self.assertEqual(len(self.trade.positions),1)

    def test_flat_pair_one_quote_pass_keeps_both_in_batch_and_never_uses_single_order(self):
        from v9711_live.execution.submit_errors import EntryQuoteUnavailable
        original = self.trade.client._entry_send_check
        def check(row, *, check_quotes=True):
            result = original(row,check_quotes=check_quotes)
            if check_quotes and self.trade.tracked[row['client_order_id']]['strategy_leg']=='BASE':
                raise EntryQuoteUnavailable('BASE second quote expired')
            return result
        self.trade.client._entry_send_check = check
        self.trade.client.place_limit_for_bar = Mock(side_effect=AssertionError('paired entry must remain batch'))
        self.event()
        self.assertEqual((len(self.batches),len(self.batches[0])),(1,2))
        self.trade.client.place_limit_for_bar.assert_not_called()
        self.assertEqual({r['strategy_leg'] for r in self.trade.tracked.values()},{'NEW','BASE'})
        base = next(cid for cid,r in self.trade.tracked.items() if r['strategy_leg']=='BASE')
        self.assertEqual(self.trade.session_entries.timings.order(base)['entry_send_check'],'paired_leg_passed')

    def test_flat_pair_one_risk_check_pass_registers_and_sends_both(self):
        self.trade.ledger.state['realized_balance'] = 20.
        def prepare(symbol,limit,amount):
            return dict(ok=True,price=str(limit),qty='50' if limit==1. else '70')
        self.trade.client.prepare_limit = prepare
        self.event()
        self.assertEqual((len(self.batches),len(self.trade.tracked)),(1,2))
        self.assertTrue(all(r['pair_admitted_by']==['NEW'] for r in self.trade.tracked.values()))

    def test_full_position_capacity_waiter_retries_pair_after_one_slot_releases(self):
        from unittest.mock import patch
        self.publish(symbols=('N0USDT','N1USDT'))
        self.trade._load_dual_signal(self.case.now)
        for i in range(4):
            self.trade.ledger.state.setdefault('dual_slot_locks', {})[f'held-{i}'] = self.case.now+600
        self.trade._retry_dual_capacity_waiters(self.case.now)
        self.assertEqual(self.trade.dual_book.reserved_slots(),4)

        prices = {'N1USDT':1.01}
        quote = dict(selected=1.01,tick=1.01,bid0=None,source='tick',timing={},missing_reason=None)
        with patch.object(self.trade,'_dual_prices',return_value=prices), \
                patch.object(self.trade.market,'admission_quote',return_value=quote):
            self.assertFalse(self.trade._admit_symbol('N1USDT',None,self.case.now))
            self.assertIn('N1USDT',self.trade._dual_capacity_wait)
            self.assertFalse(self.batches)

            self.trade.ledger.state['dual_slot_locks'].pop('held-0')
            self.trade._retry_dual_capacity_waiters(self.case.now)
            self.assertFalse(self.batches)
            self.assertIn('N1USDT',self.trade._dual_capacity_wait)

            self.trade.ledger.state['dual_slot_locks'].pop('held-1')
            self.trade._retry_dual_capacity_waiters(self.case.now)
        self.assertEqual(len(self.batches),1)
        self.assertEqual(len(self.batches[0]),2)
        self.assertEqual({row['strategy_leg'] for row in self.trade.tracked.values()},{'NEW','BASE'})
        self.assertNotIn('N1USDT',self.trade._dual_capacity_wait)

    def test_capacity_waiter_expires_at_bar_end_without_sending(self):
        self.publish(symbols=('N0USDT','N1USDT'))
        self.trade._load_dual_signal(self.case.now)
        candidate = self.trade._dual_templates['N1USDT']['NEW']
        self.trade._remember_dual_capacity_wait(candidate)
        self.trade._dual_capacity_last_slots = 1
        self.trade._retry_dual_capacity_waiters(self.case.now+180.)
        self.assertNotIn('N1USDT',self.trade._dual_capacity_wait)
        self.assertFalse(self.batches)

    def test_single_leg_capacity_waiter_survives_repeated_quotes_and_retries_once(self):
        from unittest.mock import patch
        self.payload['candidate_templates'] = [row for row in self.payload['candidate_templates']
                                                if row['strategy_leg'] == 'BASE']
        atomic_write_json(cfg.DESIRED_FILE, self.payload)
        self.trade.ledger.state['dual_slot_locks'] = {
            f'held-{i}': self.case.now+600 for i in range(4)}
        self.trade.client.place_limit_for_bar = Mock(side_effect=lambda **kw:
            dict(symbol=kw['symbol'], clientOrderId=kw['client_order_id'], orderId='1',
                 status='NEW', executedQty='0', avgPrice='0'))
        with patch('v9711_live.execution.dual_trade.LOG.info') as log:
            for _ in range(20):
                self.event()
            added = [call for call in log.call_args_list
                     if call.args[0] == 'dual capacity waiter added symbol=%s bar=%s waiters=%s']
            self.assertEqual(len(added), 1)
            self.assertEqual(list(self.trade._dual_capacity_wait), ['N0USDT'])
            self.trade.client.place_limit_for_bar.assert_not_called()
            self.assertFalse(self.trade.tracked)
            self.assertFalse(self.batches)

            self.trade.ledger.state['dual_slot_locks'].pop('held-0')
            self.trade._retry_dual_capacity_waiters(self.case.now)
        self.trade.client.place_limit_for_bar.assert_called_once()
        self.assertNotIn('N0USDT', self.trade._dual_capacity_wait)
        self.assertEqual(len(self.trade.tracked), 1)
        self.assertEqual(next(iter(self.trade.tracked.values()))['strategy_leg'], 'BASE')
        self.trade._retry_dual_capacity_waiters(self.case.now)
        self.event()
        self.trade.client.place_limit_for_bar.assert_called_once()

    def test_pending_orders_do_not_consume_gross_but_actual_fills_revoke_send_permission(self):
        from v9711_live.execution.dual_gate import check_dual_gate
        from v9711_live.execution.submit_errors import EntrySendGateRejection
        self.publish(symbols=('N0USDT','N1USDT','N2USDT'))
        self.event('N0USDT')
        self.event('N1USDT')
        self.assertEqual(len(self.batches),2)
        self.assertEqual(len(self.trade.tracked),4)
        gross = self.trade.dual_book.exposure(self.trade._dual_prices())
        self.assertEqual(gross,0.)
        self.trade._publish_entry_gate()
        cid,row = next(iter(self.trade.tracked.items()))
        check_dual_gate(self.trade.client.entry_gate,row['symbol'],cid,self.case.bar,now=self.case.now)
        self.event('N2USDT')
        self.assertEqual(len(self.batches),3)
        self.assertEqual(len(self.trade.tracked),6)
        self.assertEqual(self.trade.dual_book.reserved_slots(),0)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),3)
        self.event('N0USDT',price=2.)
        self.event('N1USDT',price=2.)
        self.trade._publish_entry_gate()
        self.assertEqual(self.trade.dual_book.exposure(self.trade._dual_prices()),0.)
        check_dual_gate(self.trade.client.entry_gate,row['symbol'],cid,self.case.bar,now=self.case.now)
        self.event('N0USDT',price=1.)
        self.fill('NEW')
        self.trade.ledger.state['realized_balance'] = 10.
        self.trade._publish_entry_gate()
        cid,row = next(iter(self.trade.tracked.items()))
        self.assertGreater(self.trade.dual_book.exposure(self.trade._dual_prices()),30.)
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate,row['symbol'],cid,self.case.bar,now=self.case.now)

    def test_base_and_new_fill_separately_and_only_base_exits_next_bar(self):
        self.event()
        new, base = self.fill('NEW'), self.fill('BASE')
        self.assertEqual(len(self.trade.positions), 2)
        self.case.now = self.case.bar/1000+180
        self.trade.step(now=self.case.now)
        self.assertEqual(len(self.closes), 1)
        self.assertNotIn(base, self.trade.positions)
        self.assertIn(new, self.trade.positions)
        self.assertEqual(self.trade.ledger.state['dual_close_history'][next(iter(self.trade.ledger.state['dual_close_history']))]['strategy_leg'], 'BASE')

    def test_partial_entry_blocks_close_until_exact_cancel_terminal_and_counts_one_leg(self):
        self.event()
        cid = self.fill('NEW', .5)
        self.assertEqual(len(self.trade.dual_book.occupied()), 2)
        self.trade._request_exit(cid, 'hard_stop_25')
        self.assertNotIn(cid, self.trade.tracked)
        self.assertFalse(self.closes)
        self.trade._request_exit(cid, 'hard_stop_25')
        self.assertEqual(len(self.closes), 1)
        self.assertNotIn(cid, self.trade.positions)

    def test_cumulative_fill_replay_does_not_duplicate_quantity_or_fees(self):
        self.event()
        cid = self.fill('NEW', .5)
        before = deepcopy(self.trade.positions[cid])
        balance = self.trade.ledger.state['realized_balance']
        self.trade._entry_result(cid, self.orders[cid])
        self.assertEqual(self.trade.positions[cid]['quantity'], before['quantity'])
        self.assertEqual(self.trade.ledger.state['realized_balance'], balance)

    def test_old_bar_or_invalid_signal_cannot_submit_new_pair(self):
        self.case.now += 181
        self.event()
        self.assertFalse(self.batches)
        self.assertFalse(self.trade.tracked)

    def test_lost_batch_response_retains_both_identities_without_blind_retry(self):
        self.trade.client._post_batch_orders.side_effect = TimeoutError('lost response')
        self.event()
        self.assertEqual(len(self.trade.tracked), 2)
        self.assertTrue(all(r['fate_unknown'] for r in self.trade.tracked.values()))
        self.event(price=1.002)
        self.trade.client._post_batch_orders.assert_called_once()

    def test_blocked_journal_prevents_both_sends_and_releases_them_together(self):
        from unittest.mock import patch
        from v9711_live.execution import journal_store
        release, started = threading.Event(), threading.Event()
        original = journal_store.commit_journal
        def blocked(handle, raw):
            started.set()
            if not release.wait(2):
                raise AssertionError('disk release missing')
            return original(handle, raw)
        self.trade.enable_nonblocking_io()
        with patch.object(journal_store, 'commit_journal', side_effect=blocked):
            try:
                self.event()
                self.assertTrue(started.wait(1))
                self.assertFalse(self.batches)
                self.assertEqual(len(self.trade.tracked), 2)
                release.set()
                deadline = time.perf_counter()+2
                while not self.batches and time.perf_counter() < deadline:
                    self.trade._drain_network()
                    time.sleep(.001)
                self.assertEqual(len(self.batches), 1)
            finally:
                release.set()

    def test_withdrawn_leg_revokes_send_gate_and_cancels_only_that_leg(self):
        self.event()
        base = next(cid for cid, row in self.trade.tracked.items() if row['strategy_leg'] == 'BASE')
        self.payload['candidate_templates'] = [r for r in self.payload['candidate_templates'] if r['strategy_leg'] == 'NEW']
        atomic_write_json(cfg.DESIRED_FILE, self.payload)
        self.trade._load_dual_signal(self.case.now)
        self.trade._publish_entry_gate()
        self.assertNotIn(base, self.trade.client.entry_gate['allowed'])
        self.trade.step(now=self.case.now)
        self.assertTrue(self.trade.tracked[base]['cancel_requested'])
        self.trade.client.cancel.assert_not_called()
        self.case.now += 15
        self.trade.step(now=self.case.now)
        self.assertNotIn(base, self.trade.tracked)
        self.assertEqual([r['strategy_leg'] for r in self.trade.tracked.values()], ['NEW'])

    def test_new_take_profit_disabled_on_entry_bar_and_enabled_next_bar(self):
        self.event()
        cid = self.fill('NEW')
        self.trade._check_exits({'N0USDT': 1.05}, self.case.now)
        self.assertFalse(self.closes)
        self.trade._check_exits({'N0USDT': 1.05}, self.case.bar/1000+180)
        self.assertEqual(len(self.closes), 1)
        self.assertNotIn(cid, self.trade.positions)

    def test_hard_stop_has_priority_and_deadline_exits_without_quotes(self):
        self.event()
        cid = self.fill('NEW')
        self.trade.positions[cid].update(floor=.9, floor_active_from_ms=self.case.bar)
        self.trade._check_exits({'N0USDT': .70}, self.case.now)
        self.assertEqual(next(iter(self.trade.ledger.state['dual_close_history'].values()))['reason'], 'hard_stop_25')
        self.fill('BASE')
        self.trade._check_exits({}, self.case.bar/1000+180)
        self.assertFalse(self.trade.positions)
        self.assertEqual(len(self.closes), 2)

    def test_trailing_uses_completed_high_and_arms_only_next_bar(self):
        self.event()
        cid = self.fill('NEW')
        stamp = self.case.bar+cfg.BAR_MS
        atomic_write_json(cfg.STATE_DIR/'dual_risk_bars.json', dict(through_ms=stamp,
            bars={'N0USDT': [dict(open_time_ms=stamp, high=1.1, close=1.08)]}))
        self.trade._update_risk()
        self.assertEqual(self.trade.positions[cid]['floor'], 0)
        self.case.now = (stamp+cfg.BAR_MS)/1000
        self.trade._update_risk()
        self.assertAlmostEqual(self.trade.positions[cid]['floor'], 1.1*.94)
        self.assertEqual(self.trade.positions[cid]['floor_active_from_ms'], stamp+cfg.BAR_MS)
        self.trade._check_exits({'N0USDT': 1.02}, self.case.now)
        self.assertNotIn(cid, self.trade.positions)

    def test_manual_flat_settles_both_legs_once_and_blocks_reentry(self):
        self.event()
        new, base = self.fill('NEW'), self.fill('BASE')
        before = self.trade.ledger.state['realized_balance']
        owned = deepcopy(self.trade.positions)
        self.trade.client.stream.manual_flat_evidence.return_value = dict(average_price=1.02)
        self.trade._external_flats(self.case.now)
        expected = sum(p['quantity']*(1.02-p['entry_price'])-p['quantity']*1.02*.0005 for p in owned.values())
        self.assertAlmostEqual(self.trade.ledger.state['realized_balance'], before+expected)
        self.assertFalse(self.trade.positions)
        self.assertEqual(set(self.trade.ledger.state['dual_external_history']), {new, base})
        self.trade._external_flats(self.case.now)
        self.assertAlmostEqual(self.trade.ledger.state['realized_balance'], before+expected)
        self.event()
        self.assertEqual(len(self.batches), 1)

    def test_external_flat_keeps_old_close_record_for_manual_handling(self):
        self.event()
        cid = self.fill('NEW')
        self.fill('BASE')
        self.trade.client.place_market_close.side_effect = TimeoutError('unknown close')
        self.trade._request_exit(cid, 'hard_stop_25')
        close_cid = self.trade.positions[cid]['close_client_order_id']
        self.trade.client.stream.manual_flat_evidence.return_value = dict(average_price=1.02)
        self.trade._external_flats(self.case.now)
        self.assertFalse(self.trade.positions)
        self.assertIn(close_cid, self.trade.ledger.state['dual_retired_closes'])
        self.assertTrue(self.trade.ledger.owns_client(close_cid))
        balance = self.trade.ledger.state['realized_balance']
        self.trade.client.query_exact_order.return_value = (dict(_retired_close_inactive=True), True)
        self.trade.client.query_exact_order.side_effect = None
        self.trade._cleanup_dual_retired(self.case.now)
        self.assertTrue(self.trade.ledger.owns_client(close_cid))
        self.trade.client.query_exact_order.assert_not_called()
        self.assertEqual(self.trade.ledger.state['realized_balance'], balance)

    def test_external_flat_consumes_late_own_fill_before_settling_remaining_legs(self):
        self.event()
        cid = self.fill('NEW')
        self.fill('BASE')
        self.trade.client.place_market_close.side_effect = TimeoutError('unknown close')
        self.trade._request_exit(cid, 'hard_stop_25')
        pos = self.trade.positions[cid]
        exact = dict(symbol=pos['symbol'], clientOrderId=pos['close_client_order_id'],
            orderId='999', status='FILLED', executedQty=str(pos['quantity']), avgPrice='1.01')
        self.trade.client.stream.lookup_order.return_value = exact
        self.trade.client.stream.manual_flat_evidence.return_value = dict(average_price=1.02)
        self.trade._external_flats(self.case.now)
        self.assertNotIn(cid, self.trade.positions)
        self.assertEqual(len(self.trade.positions), 1)
        self.assertFalse(self.trade.ledger.state['dual_external_history'])
        self.trade._external_flats(self.case.now)
        self.assertFalse(self.trade.positions)
        self.assertEqual(len(self.trade.ledger.state['dual_external_history']), 1)

    def test_confirmed_close_rejection_backs_off_instead_of_busy_looping(self):
        from v9711_live.execution.submit_errors import ConfirmedSubmitRejection
        self.event()
        cid = self.fill('NEW')
        self.trade.client.place_market_close.side_effect = ConfirmedSubmitRejection('rejected')
        self.trade.positions[cid]['exit_due_epoch'] = self.case.now-1
        self.trade._check_exits({}, self.case.now)
        self.assertGreater(self.trade._next_exit_wake_delay(now=self.case.now), 0)
        self.trade._check_exits({}, self.case.now)
        self.trade.client.place_market_close.assert_called_once()

    def test_retired_close_does_not_start_automatic_queries_or_cancels(self):
        from v9711_live.execution.client import ExchangeClient
        class NotFound(Exception):
            code = -2013
        self.event()
        key = self.fill('NEW')
        self.fill('BASE')
        self.trade.client.place_market_close.side_effect = TimeoutError('unknown close')
        self.trade._request_exit(key, 'hard_stop_25')
        cid = self.trade.positions[key]['close_client_order_id']
        self.trade.client.stream.manual_flat_evidence.return_value = dict(average_price=1.02)
        self.trade._external_flats(self.case.now)
        self.trade.ledger.unknown_since('c:'+cid, now=self.case.now-1000)
        calls = []
        def broker(method, *args, **kwargs):
            calls.append(method)
            if method == 'get_open_orders':
                return []
            raise NotFound('Order does not exist')
        self.trade.client._broker_call = Mock(side_effect=broker)
        self.trade.client.query_exact_order = ExchangeClient.query_exact_order.__get__(self.trade.client)
        before = self.trade.ledger.state['realized_balance']
        self.trade._cleanup_dual_retired(self.case.now)
        self.assertTrue(self.trade.ledger.owns_client(cid))
        for offset in (6, 17):
            self.trade._cleanup_dual_retired(self.case.now+offset)
        self.assertTrue(self.trade.ledger.owns_client(cid))
        self.assertEqual(calls, [])
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(self.trade.ledger.state['realized_balance'], before)

    def test_metadata_quantity_change_cannot_send_beyond_reserved_amount(self):
        original = self.trade.client.prepare_limit
        calls = 0
        def changed(*args, **kwargs):
            nonlocal calls
            result = original(*args, **kwargs)
            calls += 1
            if calls > 2:
                result = dict(result, qty=str(float(result['qty'])*10))
            return result
        self.trade.client.prepare_limit = changed
        self.event()
        self.assertFalse(self.batches)
        self.assertFalse(self.trade.tracked)
        self.assertFalse(self.trade.positions)

    def test_synchronous_batch_checks_revoked_dual_permission_before_wire(self):
        from v9711_live.execution.batch_entry import BatchEntryMixin
        from v9711_live.execution.submit_errors import EntrySendGateRejection
        self.event()
        row = next(iter(self.trade.tracked.values()))
        self.trade.client.entry_gate = dict(self.trade.client.entry_gate, allowed=frozenset())
        with self.assertRaises(EntrySendGateRejection):
            BatchEntryMixin._entry_send_check(self.trade.client, row, check_quotes=False)

    def test_incomplete_fee_history_cannot_undercount_cumulative_fee(self):
        result = dict(executedQty=100, _user_fills=[dict(qty=10, commission=.001, commissionAsset='USDT')])
        self.assertEqual(self.trade._fee(result, 100), .05)
        result['_user_fills'][0]['qty'] = 100
        self.assertEqual(self.trade._fee(result, 100), .001)
        result['_user_fills'][0]['commissionAsset'] = 'BNB'
        self.assertEqual(self.trade._fee(result, 100), .05)

    def test_restart_preserves_two_same_symbol_legs_and_full_partial_reservation(self):
        self.event()
        new, base = self.fill('NEW', .5), self.fill('BASE')
        self.trade.ledger.save()
        restored = DualTrade(enabled=False, nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        self.assertEqual(set(restored.positions), {new, base})
        self.assertEqual(set(restored.tracked), {new})
        self.assertEqual(restored.dual_book.reserved_slots(), 2)
        self.assertEqual(restored.positions[new]['quantity'], self.trade.positions[new]['quantity'])
        self.assertEqual(restored.ledger.state['realized_balance'], self.trade.ledger.state['realized_balance'])
        self.assertTrue(all(restored.ledger.owns_client(cid) for cid in (new, base)))

    def test_missing_held_symbol_quote_blocks_additional_risk(self):
        self.publish(('N0USDT', 'N1USDT'))
        self.event()
        self.fill('NEW')
        self.fill('BASE')
        self.trade._dual_prices = Mock(return_value={})
        self.event('N1USDT')
        self.assertEqual(len(self.batches), 1)
        self.trade._publish_entry_gate()
        self.assertFalse(self.trade.client.entry_gate['capacity_ok'])
