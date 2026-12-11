"""Unpriced positive fills never poison callbacks or release an exact identity."""
from copy import deepcopy
import json
import threading
import time
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.client import ExchangeClient
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.nonblocking_io import NetworkIO
from v9711_live.execution.submit_errors import ConfirmedSubmitRejection
from v9711_live.execution.terminal import TradeTerminalView


class DualFillEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.h.event()
        self.cid = next(cid for cid,row in self.trade.tracked.items() if row['strategy_leg']=='NEW')

    def result(self, *, qty=10.,status='CANCELED',price=None,**fields):
        result = dict(self.h.orders[self.cid],status=status,executedQty=str(qty),**fields)
        if price is None:result.pop('avgPrice',None)
        else:result['avgPrice'] = str(price)
        return result

    def test_missing_cancel_average_retains_identity_and_pauses_new_entries(self):
        self.trade._entry_result(self.cid,self.result())
        self.assertIn(self.cid,self.trade.tracked)
        self.assertNotIn(self.cid,self.trade.positions)
        self.assertEqual(self.trade.tracked[self.cid]['entry_fill_pending']['quantity'],10.)
        self.assertEqual(self.trade.tracked[self.cid]['accounted_entry_qty'],0.)
        self.assertFalse(self.trade._new_entry_risk_ready())
        self.assertFalse(self.trade.client.entry_gate['ready'])
        self.h.publish(symbols=('N0USDT','N1USDT'))
        self.h.event('N1USDT')
        self.assertEqual(len(self.h.batches),1)
        self.assertTrue(self.trade.ledger.owns_client(self.cid))
        self.trade._dual_last_feedback=0
        self.trade.step(now=self.h.case.now)

    def test_complete_account_receipt_prices_fill_and_consumes_pending_cancel(self):
        self.trade._entry_result(self.cid,self.result())
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED',price=.99))
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertEqual(self.trade.positions[self.cid]['quantity'],10.)
        self.assertAlmostEqual(self.trade.positions[self.cid]['entry_price'],.99)
        self.assertFalse(self.trade._pending_fill_prices())
        self.assertTrue(self.trade._new_entry_risk_ready())
        balance=self.trade.ledger.state['realized_balance']
        self.trade._entry_result(self.cid,self.result(price=.99))
        self.assertEqual(self.trade.positions[self.cid]['quantity'],10.)
        self.assertEqual(self.trade.ledger.state['realized_balance'],balance)

    def test_exact_cumulative_quote_can_supply_missing_average(self):
        self.trade._entry_result(self.cid,self.result(cumQuote='9.9',price=0))
        self.assertAlmostEqual(self.trade.positions[self.cid]['entry_price'],.99)
        self.assertFalse(self.trade._pending_fill_prices())

    def test_stale_entry_cumulative_quantity_is_ignored(self):
        self.trade._entry_result(self.cid,self.result(qty=5,status='PARTIALLY_FILLED',price=.99))
        self.trade._entry_result(self.cid,self.result(qty=0,status='NEW',price=0))
        self.assertEqual(self.trade.positions[self.cid]['quantity'],5.)
        self.assertEqual(self.trade.tracked[self.cid]['accounted_entry_qty'],5.)

    def test_stale_close_cumulative_quantity_is_ignored_and_later_fill_applies(self):
        self.h.fill('NEW')
        requested = self.trade.positions[self.cid]['quantity']
        partial = requested/2
        def partial_close(**kw):
            return dict(symbol=kw['symbol'],clientOrderId=kw['client_order_id'],orderId='close123',
                        status='PARTIALLY_FILLED',executedQty=str(partial),avgPrice='1.01')
        self.trade.client.place_market_close = Mock(side_effect=partial_close)
        self.trade._request_exit(self.cid,'hard_stop_25')
        pos = self.trade.positions[self.cid]
        close_id = pos['close_client_order_id']
        balance = self.trade.ledger.state['realized_balance']
        self.trade._close_result(self.cid,dict(symbol='N0USDT',clientOrderId=close_id,orderId='close123',
            status='NEW',executedQty='0',avgPrice='0'))
        self.assertEqual(pos['close_accounted_qty'],partial)
        self.assertEqual(pos['quantity'],requested-partial)
        self.assertEqual(pos['close_client_order_id'],close_id)
        self.assertEqual(self.trade.ledger.state['realized_balance'],balance)
        self.trade._close_result(self.cid,dict(symbol='N0USDT',clientOrderId=close_id,orderId='close123',
            status='FILLED',executedQty=str(requested),avgPrice='1.02'))
        self.assertNotIn(self.cid,self.trade.positions)
        self.assertEqual(self.trade.ledger.state['dual_close_history'][close_id]['quantity'],requested)

    def test_same_accounted_quantity_reuses_exact_cost_and_actual_fee(self):
        fill=dict(qty='10',commission='0.00198',commissionAsset='USDT')
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED',price=.99,_user_fills=[fill]))
        before=deepcopy(self.trade.positions[self.cid])
        balance=self.trade.ledger.state['realized_balance']
        self.trade._entry_result(self.cid,self.result())
        self.assertNotIn(self.cid,self.trade.tracked)
        self.assertEqual(self.trade.positions[self.cid]['entry_notional'],before['entry_notional'])
        self.assertEqual(self.trade.positions[self.cid]['entry_fees'],before['entry_fees'])
        self.assertEqual(self.trade.ledger.state['realized_balance'],balance)

    def test_close_quantity_conflict_is_quarantined_without_breaking_owner(self):
        self.h.fill('NEW')
        requested = self.trade.positions[self.cid]['quantity']
        self.trade.client.place_market_close.side_effect = lambda **kw: dict(
            symbol=kw['symbol'], clientOrderId=kw['client_order_id'], orderId='close123',
            status='FILLED', executedQty=str(requested*2), avgPrice='1.01')
        balance = self.trade.ledger.state['realized_balance']

        self.trade._request_exit(self.cid, 'hard_stop_25')
        pos = self.trade.positions[self.cid]
        close_id = pos['close_client_order_id']
        self.assertEqual(pos['close_integrity_pending']['quantity'], requested*2)
        self.assertEqual(pos['quantity'], requested)
        self.assertEqual(self.trade.ledger.state['realized_balance'], balance)
        self.assertIn('c:'+close_id, self.trade.ledger.intents)
        self.assertFalse(self.trade._new_entry_risk_ready())

        self.trade._close_result(self.cid, dict(symbol='N0USDT', clientOrderId=close_id,
            orderId='close123', status='FILLED', executedQty=str(requested), avgPrice='1.01'))
        self.assertNotIn(self.cid, self.trade.positions)
        self.assertFalse(self.trade._pending_fill_prices())

    def test_close_quantity_conflict_is_visible_in_feedback(self):
        self.h.fill('NEW')
        requested = self.trade.positions[self.cid]['quantity']
        self.trade.client.place_market_close.side_effect = lambda **kw: dict(
            symbol=kw['symbol'], clientOrderId=kw['client_order_id'], orderId='close123',
            status='FILLED', executedQty=str(requested*2), avgPrice='1.01')
        self.trade._request_exit(self.cid, 'hard_stop_25')
        self.trade._dual_last_feedback = 0
        self.trade.step(now=self.h.case.now)
        feedback = json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        self.assertEqual(feedback['close_orders']['N0USDT[NEW]']['status'], 'FILL_QUANTITY_PENDING')
        self.assertEqual(feedback['pending_fill_evidence'][0]['reason'], 'cumulative_quantity_out_of_bounds')

    def test_larger_unpriced_fill_cannot_use_smaller_accounted_average(self):
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED',price=.99))
        self.trade._entry_result(self.cid,self.result(qty=20))
        self.assertEqual(self.trade.positions[self.cid]['quantity'],10.)
        self.assertEqual(self.trade.tracked[self.cid]['entry_fill_pending']['quantity'],20.)
        self.trade._entry_result(self.cid,self.result(qty=20,price=.98))
        self.assertEqual(self.trade.positions[self.cid]['quantity'],20.)
        self.assertAlmostEqual(self.trade.positions[self.cid]['entry_notional'],19.6)

    def test_subset_fills_on_unpriced_replay_cannot_replace_known_actual_fee(self):
        fill=dict(qty='10',commission='0.00198',commissionAsset='USDT')
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED',price=.99,_user_fills=[fill]))
        balance=self.trade.ledger.state['realized_balance']
        subset=dict(qty='5',commission='0.00099',commissionAsset='USDT')
        self.trade._entry_result(self.cid,self.result(_user_fills=[subset]))
        self.assertEqual(self.trade.positions[self.cid]['entry_fees'],.00198)
        self.assertEqual(self.trade.ledger.state['realized_balance'],balance)

    def test_complete_quantity_without_commission_cannot_replace_known_actual_fee(self):
        fill=dict(qty='10',commission='0.00198',commissionAsset='USDT')
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED',price=.99,_user_fills=[fill]))
        balance=self.trade.ledger.state['realized_balance']
        self.trade._entry_result(self.cid,self.result(_user_fills=[dict(qty='10',commissionAsset='USDT')]))
        self.assertEqual(self.trade.positions[self.cid]['entry_fees'],.00198)
        self.assertEqual(self.trade.ledger.state['realized_balance'],balance)

    def test_delayed_lower_quantity_receipt_does_not_erase_pending_fill(self):
        self.trade._entry_result(self.cid,self.result())
        self.trade._entry_result(self.cid,self.result(qty=0,status='NEW',price=0))
        self.assertEqual(self.trade.tracked[self.cid]['entry_fill_pending']['quantity'],10.)
        self.assertFalse(self.trade.client.entry_gate['ready'])

    def test_delayed_same_quantity_unpriced_partial_does_not_erase_known_terminal(self):
        self.trade._entry_result(self.cid,self.result())
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED'))
        self.assertEqual(self.trade.tracked[self.cid]['entry_fill_pending']['status'],'CANCELED')
        self.trade._entry_result(self.cid,self.result(status='PARTIALLY_FILLED',price=.99))
        self.assertNotIn(self.cid,self.trade.tracked)

    def test_pending_receipt_is_logged_and_saved_once(self):
        with patch('v9711_live.execution.dual_fill_evidence.LOG.warning') as warning, \
                patch.object(self.trade.ledger,'save',wraps=self.trade.ledger.save) as save:
            for _ in range(10):self.trade._entry_result(self.cid,self.result())
        self.assertEqual(warning.call_count,1)
        self.assertEqual(save.call_count,1)

    def test_restart_retains_pending_fill_and_recovers_from_exact_query(self):
        self.trade._entry_result(self.cid,self.result())
        restored=DualTrade(enabled=False,nonblocking_io=False)
        self.addCleanup(restored.shutdown_io)
        restored.market=self.trade.market
        self.assertEqual(restored.tracked[self.cid]['entry_fill_pending']['quantity'],10.)
        restored.client.query_exact_order=Mock(side_effect=lambda ledger,**kw:
            (self.result(price=.99),True) if kw['client_order_id']==self.cid else (None,False))
        restored._reconcile_dual(self.h.case.now)
        self.assertEqual(restored.positions[self.cid]['quantity'],10.)
        self.assertFalse(restored._pending_fill_prices())

    def test_pending_positive_fill_cannot_be_retired_by_late_submit_rejection(self):
        self.trade._entry_result(self.cid,self.result())
        self.trade._entry_complete(self.cid,None,ConfirmedSubmitRejection('delayed local rejection'))
        self.assertIn(self.cid,self.trade.tracked)
        self.assertTrue(self.trade.ledger.owns_client(self.cid))

    def test_cancel_callbacks_drain_and_unblock_another_same_symbol_cancel(self):
        io=NetworkIO(workers=2,cancel_clock=time.perf_counter)
        self.trade._network_io=self.trade.client.network_io=io
        base=next(cid for cid,row in self.trade.tracked.items() if row['strategy_leg']=='BASE')
        self.trade.client._delete_batch_orders=Mock(side_effect=lambda symbol, ids:
            [self.result() if cid==self.cid else dict(self.h.orders[base],status='CANCELED') for cid in ids])
        with self.trade.entry_cancel_plan():
            self.trade._cancel_entry(self.cid,'order_bar_expired')
            self.trade._cancel_entry(base,'order_bar_expired')
        until=time.perf_counter()+2
        while time.perf_counter()<until:
            self.trade._drain_network()
            if not io.contains(('cancel','N0USDT',self.cid)) and base not in self.trade.tracked:break
            threading.Event().wait(.001)
        self.assertNotIn(base,self.trade.tracked)
        self.trade.client.cancel.assert_not_called()
        self.trade.client._delete_batch_orders.assert_called_once()
        self.assertEqual(set(self.trade.client._delete_batch_orders.call_args.args[1]), {self.cid,base})
        self.assertIn(self.cid,self.trade.tracked)
        self.assertEqual(self.trade.tracked[self.cid]['entry_fill_pending']['quantity'],10.)

    def test_close_fill_without_average_retains_close_identity_without_resubmission(self):
        self.h.fill('NEW')
        def incomplete_close(**kw):
            return dict(symbol=kw['symbol'],clientOrderId=kw['client_order_id'],orderId='close123',
                        status='FILLED',executedQty=str(kw['qty']),avgPrice='0')
        self.trade.client.place_market_close=Mock(side_effect=incomplete_close)
        self.trade._request_exit(self.cid,'hard_stop_25')
        pos=self.trade.positions[self.cid]
        close_id=pos['close_client_order_id']
        qty=pos['quantity']
        self.assertEqual(pos['close_fill_pending']['quantity'],qty)
        self.trade._request_exit(self.cid,'hard_stop_25')
        self.trade.client.place_market_close.assert_called_once()
        self.trade._close_result(self.cid,dict(symbol='N0USDT',clientOrderId=close_id,orderId='close123',
            status='FILLED',executedQty=str(qty),avgPrice='1.01'))
        self.assertNotIn(self.cid,self.trade.positions)
        self.assertFalse(self.trade._pending_fill_prices())

    def test_fast_query_recovers_pending_fill_despite_recent_unpriced_stream_row(self):
        pending=self.result(updateTime=int(self.h.case.now*1000))
        self.trade._entry_result(self.cid,pending)
        self.trade.client.stream.lookup_order.return_value=pending
        self.trade.client._broker_call=Mock(return_value=self.result(price=.99))
        def query():
            return ExchangeClient.query_exact_order(self.trade.client,self.trade.ledger,
                symbol='N0USDT',order_id=self.trade.tracked[self.cid]['order_id'],client_order_id=self.cid,
                now=self.h.case.now)
        query()
        self.trade.client._broker_call.assert_not_called()
        self.h.case.now+=cfg.ORDER_UNKNOWN_FALLBACK_SECONDS+.001
        result,known=query()
        self.assertTrue(known)
        self.trade.client._broker_call.assert_called_once()
        self.trade._entry_result(self.cid,result)
        self.assertEqual(self.trade.positions[self.cid]['quantity'],10.)

    def test_stale_zero_fill_and_negative_queries_cannot_release_positive_fill(self):
        self.trade._entry_result(self.cid,self.result())
        self.trade.client.stream.lookup_order.return_value=self.result(qty=0,status='NEW',price=0)
        error=RuntimeError('order not found')
        error.code=-2013
        self.trade.client._broker_call=Mock(side_effect=error)
        for _ in range(3):
            self.h.case.now+=12
            result,known=ExchangeClient.query_exact_order(self.trade.client,self.trade.ledger,
                symbol='N0USDT',order_id=self.trade.tracked[self.cid]['order_id'],client_order_id=self.cid,
                now=self.h.case.now)
            self.assertFalse(known)
            self.assertIsNone(result)
        self.assertTrue(self.trade.ledger.owns_client(self.cid))
        self.assertIn(self.cid,self.trade.tracked)

    def test_unpriced_query_retries_at_fast_interval_instead_of_stable_five_minutes(self):
        pending=self.result(updateTime=int(self.h.case.now*1000))
        self.trade._entry_result(self.cid,pending)
        self.trade.client.stream.lookup_order.return_value=pending
        self.trade.client._broker_call=Mock(return_value=pending)
        def query():
            return ExchangeClient.query_exact_order(self.trade.client,self.trade.ledger,
                symbol='N0USDT',order_id=self.trade.tracked[self.cid]['order_id'],client_order_id=self.cid,
                now=self.h.case.now)
        self.h.case.now+=cfg.ORDER_UNKNOWN_FALLBACK_SECONDS+.001
        query()
        self.h.case.now+=cfg.ORDER_UNKNOWN_QUERY_INTERVAL_SECONDS-.001
        query()
        self.assertEqual(self.trade.client._broker_call.call_count,1)
        self.h.case.now+=.002
        query()
        self.assertEqual(self.trade.client._broker_call.call_count,2)

    def test_pending_price_is_visible_in_panel(self):
        self.trade._entry_result(self.cid,self.result())
        self.trade._dual_last_feedback=0
        self.trade.step(now=self.h.case.now)
        feedback=json.loads(cfg.EXECUTION_FEEDBACK_FILE.read_text(encoding='utf-8'))
        self.assertEqual(feedback['pending_fill_evidence'][0]['quantity'],10.)
        self.assertIn('fill_price_pending',feedback['entry_diagnostics']['blockers'])
        self.assertIn('成交均价待核对',TradeTerminalView()._format(feedback))

    def test_unpriced_fill_publishes_gate_that_blocks_new_entry(self):
        self.trade._entry_result(self.cid,self.result())
        self.assertFalse(self.trade._new_entry_risk_ready())
        self.assertFalse(self.trade.client.entry_gate['ready'])


if __name__=='__main__':unittest.main()
