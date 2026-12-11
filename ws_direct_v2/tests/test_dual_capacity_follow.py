"""Offline owner/worker coverage for 4 filled legs, 8 groups and 3 follows."""
from copy import deepcopy
import json
import unittest
from unittest.mock import Mock

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.dual_gate import check_dual_gate
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.nonblocking_io import NetworkIO
from v9711_live.execution.submit_errors import EntrySendGateRejection
from v9711_live.execution.terminal import TradeTerminalView


class DualCapacityFollowTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.singles = []
        self.trade.client._broker_call = Mock(side_effect=self.broker)

    def broker(self, method, *args, **kw):
        self.assertEqual(method,'place_order')
        probe = kw['before_send']
        probe()
        probe.wire_sent()
        symbol,side,quantity = args
        self.assertEqual(side,'BUY')
        cid = kw['client_order_id']
        row = dict(symbol=symbol,clientOrderId=cid,orderId=str(1000+len(self.singles)),
                   status='NEW',executedQty='0',avgPrice='0',origQty=quantity)
        self.singles.append(dict(kw,symbol=symbol,quantity=quantity))
        self.h.orders[cid] = row
        return deepcopy(row)

    def target(self, symbol='N0USDT', leg='NEW', *, bar=None):
        bar = self.h.case.bar-cfg.BAR_MS if bar is None else bar
        return dict(symbol=symbol,strategy_leg=leg,entry_bar_open_ms=bar,
            order_bar_open_ms=bar,position_id=f'model:{symbol}:{bar}:{leg}',
            plan_key=f'{symbol}:{bar}:{leg}',quantity=50.,entry_price=1.,limit_price=1.,
            exit_due_epoch=(bar+(6 if leg=='NEW' else 1)*cfg.BAR_MS)/1000)

    def publish(self, targets, symbols=()):
        self.h.publish(symbols=symbols)
        self.h.payload['target_positions'] = targets
        atomic_write_json(cfg.DESIRED_FILE,self.h.payload)

    def feedback(self):
        self.trade._dual_last_feedback = 0
        self.trade.step(now=self.h.case.now)
        return json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))

    def tiny_sizing(self):
        prepare = self.trade.client.prepare_limit
        def small(*args):
            result = prepare(*args)
            return dict(result,qty=str(float(result['qty'])*.1)) if result.get('ok') else result
        self.trade.client.prepare_limit = small

    def test_eight_pairs_allow_sixteen_wire_orders_and_fourth_fill_revokes_workers(self):
        symbols = tuple(f'N{i}USDT' for i in range(9))
        self.publish([],symbols)
        for symbol in symbols:
            self.h.event(symbol)
        self.assertEqual(len(self.trade.tracked),16)
        self.assertEqual(len(self.h.batches),8)
        self.assertEqual(self.trade.dual_book.reserved_slots(),0)
        f = self.feedback()
        self.assertEqual(f['comparison']['capacity']['total_pending_order_count'],8)
        self.assertEqual(f['comparison']['capacity']['pending_order_leg_count'],16)
        rows = list(self.trade.tracked.items())
        for cid,row in rows[:4]:
            result = dict(self.h.orders[cid],status='FILLED',executedQty=str(row['qty']),avgPrice='1')
            self.h.orders[cid] = result
            self.trade._entry_result(cid,result)
        cid,row = rows[4]
        gate = self.trade.client.entry_gate
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(gate,row['symbol'],cid,row['order_bar_open_ms'],now=self.h.case.now)
        io = NetworkIO()
        self.addCleanup(io.shutdown)
        io.set_entry_gate(gate)
        with self.assertRaises(EntrySendGateRejection):
            io.check_entry(row['symbol'],cid,row['order_bar_open_ms'])
        # A fill already accepted by the exchange is never dropped to fake a cap.
        result = dict(self.h.orders[cid],status='FILLED',executedQty=str(row['qty']),avgPrice='1')
        self.h.orders[cid] = result
        self.trade._entry_result(cid,result)
        self.assertEqual(len(self.trade.positions),5)
        self.trade._enforce_position_cap()
        self.assertFalse(self.trade.tracked)
        self.assertEqual(len(self.trade.positions),5)
        self.assertFalse(self.h.closes)

    def test_three_follows_are_separate_from_eight_groups_in_feedback_and_send_guard(self):
        targets = [self.target(s) for s in ('AUSDT','BUSDT','CUSDT','N8USDT')]
        self.publish(targets,tuple(f'N{i}USDT' for i in range(8)))
        for i in range(8):
            self.h.event(f'N{i}USDT')
        # Disk-backed registration of eight pairs can outlive the quote-age
        # budget on a loaded test host; keep follow admission evidence fresh.
        for symbol in ('AUSDT','BUSDT','CUSDT','N8USDT'):
            self.h.event(symbol,price=1.01)
        f = self.feedback()
        self.assertEqual(len(self.singles),3)
        self.assertEqual((len(self.trade.dual_book.pending_groups()),self.trade.dual_book.follow_count()),(8,3))
        cap = f['comparison']['capacity']
        self.assertEqual((cap['total_pending_order_count'],cap['signal_follow_order_count']),(8,3))
        self.assertEqual(cap['total_entry_order_leg_count'],19)
        text = TradeTerminalView()._format(f)
        self.assertIn('普通挂单=8/8',text)
        self.assertIn('补挂单=3/3',text)
        cid,row = next((k,r) for k,r in self.trade.tracked.items() if r.get('signal_follow'))
        self.assertTrue(check_dual_gate(self.trade.client.entry_gate,row['symbol'],cid,
                                       row['order_bar_open_ms'],now=self.h.case.now))
        io = NetworkIO()
        self.addCleanup(io.shutdown)
        io.set_entry_gate(self.trade.client.entry_gate)
        self.assertTrue(io.check_entry(row['symbol'],cid,row['order_bar_open_ms']))

    def test_follow_quantity_is_fixed_and_withdrawal_cancels_original_identity(self):
        target = self.target()
        self.publish([target])
        self.feedback()
        cid,row = next(iter(self.trade.tracked.items()))
        qty = row['qty']
        self.assertTrue(row['signal_follow'])
        self.assertEqual(row['limit_price'],target['limit_price'])
        self.trade.ledger.state['realized_balance'] = 90.
        self.h.case.now += 1
        self.feedback()
        self.assertEqual(self.trade.tracked[cid]['qty'],qty)
        self.assertEqual(len(self.singles),1)
        self.trade.client.cancel.assert_not_called()
        self.publish([])
        self.feedback()
        self.assertTrue(self.trade.tracked[cid]['cancel_requested'])
        self.trade.client.cancel.assert_not_called()
        self.h.case.now += 14
        self.feedback()
        self.assertNotIn(cid,self.trade.tracked)
        self.assertEqual(self.trade.client.cancel.call_args.kwargs['client_order_id'],cid)
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(self.trade.client.entry_gate,row['symbol'],cid,row['order_bar_open_ms'],
                            now=self.h.case.now)

    def test_follow_restart_keeps_separate_counts_cid_and_frozen_quantity(self):
        self.publish([self.target()])
        self.feedback()
        cid,row = next(iter(self.trade.tracked.items()))
        self.trade.ledger.save()
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market = self.trade.market
        restored._load_dual_signal(self.h.case.now)
        restored._publish_entry_gate()
        self.assertEqual(restored.dual_book.follow_count(),1)
        self.assertEqual(len(restored.dual_book.pending_groups()),0)
        self.assertEqual(restored.tracked[cid]['qty'],row['qty'])
        self.assertEqual(restored.tracked[cid]['signal_follow_position_id'],row['signal_follow_position_id'])
        self.assertIn(cid,restored.client.entry_gate['allowed'])
        self.assertEqual(restored.client.entry_gate['reserved_legs'],0)

    def test_account_stream_deadline_does_not_gate_but_follow_still_expires_at_due(self):
        target = self.target()
        self.publish([target])
        self.feedback()
        cid,row = next(iter(self.trade.tracked.items()))
        gate = dict(self.trade.client.entry_gate,expires=target['exit_due_epoch']+10)
        self.assertTrue(check_dual_gate(gate,row['symbol'],cid,row['order_bar_open_ms'],
                                        now=row['order_bar_open_ms']/1000+180.1))
        with self.assertRaises(EntrySendGateRejection):
            check_dual_gate(gate,row['symbol'],cid,row['order_bar_open_ms'],now=target['exit_due_epoch'])

    def test_confirmed_signal_entry_promotes_resting_order_without_cancel_replace(self):
        self.h.event()
        cid,row = next((k,r) for k,r in self.trade.tracked.items() if r['strategy_leg']=='NEW')
        original = deepcopy(row)
        base = next(k for k,r in self.trade.tracked.items() if r['strategy_leg']=='BASE')
        target = self.target(bar=self.h.case.bar)
        self.h.case.bar += cfg.BAR_MS
        self.h.case.now = self.h.case.bar/1000+1
        self.publish([target])
        self.feedback()
        self.assertTrue(self.trade.tracked[cid]['signal_follow'])
        self.assertEqual(self.trade.tracked[cid]['qty'],original['qty'])
        self.assertEqual(self.trade.tracked[cid]['submitted_limit_price'],original['submitted_limit_price'])
        self.assertEqual(len(self.singles),0)
        self.assertEqual(self.trade.dual_book.follow_count(),1)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),0)
        self.trade.client.cancel.assert_not_called()
        self.assertEqual(self.h.cancel_batches, [('N0USDT', [base])])  # Follow NEW is not cancelled.

    def test_expired_base_future_target_and_already_filled_leg_do_not_follow(self):
        self.h.event()
        new = self.h.fill('NEW')
        self.trade._request_exit(new,'base_next_bar')  # Exercise already-closed exact identity.
        old_bar = self.h.case.bar
        self.h.case.bar += cfg.BAR_MS
        self.h.case.now = self.h.case.bar/1000+1
        targets = [self.target(bar=old_bar),self.target('N1USDT','BASE',bar=old_bar),
                   self.target('N2USDT',bar=self.h.case.bar+cfg.BAR_MS)]
        self.publish(targets)
        self.feedback()
        self.assertEqual(len(self.singles),0)
        self.assertFalse(self.trade.tracked)

    def test_follow_pending_cancel_keeps_separate_slot_and_full_financial_reservation(self):
        self.publish([self.target(s) for s in ('AUSDT','BUSDT','CUSDT')])
        self.feedback()
        cid,row = next(iter(self.trade.tracked.items()))
        gross = self.trade.dual_book.exposure(self.trade._dual_prices())
        self.trade.client.cancel.side_effect = TimeoutError('cancel response lost')
        self.trade._cancel_entry(cid,'test_cancel')
        self.assertTrue(self.trade.tracked[cid]['cancel_requested'])
        self.assertEqual(self.trade.dual_book.follow_count(),3)
        self.assertEqual(len(self.trade.dual_book.pending_groups()),0)
        self.assertAlmostEqual(self.trade.dual_book.exposure(self.trade._dual_prices()),gross)

    def test_restart_keeps_follow_identity_quantity_and_separate_counter(self):
        self.publish([self.target()])
        self.feedback()
        cid,row = next(iter(self.trade.tracked.items()))
        self.trade.ledger.save()
        restored = DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        self.assertEqual(restored.tracked[cid]['qty'],row['qty'])
        self.assertEqual(restored.tracked[cid]['signal_follow_position_id'],row['signal_follow_position_id'])
        self.assertEqual(restored.dual_book.follow_count(),1)
        self.assertEqual(len(restored.dual_book.pending_groups()),0)
        restored.market = self.trade.market
        restored._load_dual_signal(self.h.case.now)
        restored._publish_entry_gate()
        self.assertTrue(check_dual_gate(restored.client.entry_gate,row['symbol'],cid,
                                       row['order_bar_open_ms'],now=self.h.case.now))

    def test_pair_send_gate_uses_either_leg_remaining_projection_after_partial_fill(self):
        self.h.event()
        new = self.h.fill('NEW',.5)
        base = next(k for k,r in self.trade.tracked.items() if r['strategy_leg']=='BASE')
        for row in self.trade.tracked.values():
            row['reserved_notional'] = 100000.
        self.trade.ledger.state['realized_balance'] = 20.
        self.trade._publish_entry_gate()
        gate = self.trade.client.entry_gate
        pos = self.trade.positions[new]
        self.assertAlmostEqual(self.trade.dual_book.exposure(self.trade._dual_prices()),pos['quantity']*1.001)
        check_dual_gate(gate,pos['symbol'],new,pos['order_bar_open_ms'],now=self.h.case.now)
        check_dual_gate(gate,pos['symbol'],base,pos['order_bar_open_ms'],now=self.h.case.now)
        io = NetworkIO()
        self.addCleanup(io.shutdown)
        io.set_entry_gate(gate)
        self.assertFalse(io.check_entry(pos['symbol'],new,pos['order_bar_open_ms']))
        self.assertFalse(io.check_entry(pos['symbol'],base,pos['order_bar_open_ms']))

    def test_actual_gross_reaches_three_x_cancels_resting_orders_without_closing_positions(self):
        self.publish([self.target('AUSDT')],('N0USDT',))
        self.h.event()
        self.feedback()
        self.assertEqual(self.trade.dual_book.follow_count(),1)
        new = self.h.fill('NEW')
        prices = self.trade._dual_prices()
        gross = self.trade.dual_book.exposure(prices)
        unrealized = sum(p['quantity']*(prices[p['symbol']]-p['entry_price']) for p in self.trade.positions.values())
        self.trade.ledger.state['realized_balance'] = gross/3-unrealized
        self.trade._enforce_position_cap()
        self.assertEqual(list(self.trade.positions),[new])
        self.assertFalse(self.trade.tracked)
        self.assertEqual(self.trade.client.cancel.call_count,2)
        self.assertFalse(self.h.closes)
        self.assertEqual(len(self.trade.ledger.state['dual_entry_outcomes']),3)
