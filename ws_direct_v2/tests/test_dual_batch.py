"""Same-symbol dual entries preserve exact independent batch outcomes."""
import time
import unittest
from unittest.mock import Mock

from v9711_live.execution.client import ExchangeClient
from v9711_live.execution.submit_errors import ConfirmedSubmitRejection, EntryQuoteUnavailable


class DualBatchTests(unittest.TestCase):
    def setUp(self):
        self.client = ExchangeClient(enabled=True, dry_run=False)
        self.client.prepare_limit = Mock(side_effect=lambda symbol, price, amount:
            dict(ok=True, price=str(price), qty=str(amount / price)))
        self.client._entry_send_check = Mock(return_value={})
        self.rows = [dict(symbol='XUSDT', strategy_leg=leg, client_order_id='test_' + leg,
            limit_price=price, notional=10., order_bar_open_ms=int(time.time()*1000)//180000*180000)
            for leg, price in (('NEW', 97.5), ('BASE', 97.))]
        self.client._post_batch_orders = Mock(side_effect=lambda orders:
            [dict(symbol=o['symbol'], clientOrderId=o['newClientOrderId'],
                  orderId=i+1, status='NEW', executedQty='0')
             for i, o in enumerate(reversed(orders))])

    def test_pair_uses_one_batch_and_matches_reversed_results_by_cid(self):
        result = self.client.place_dual_limit_pair(self.rows)
        self.client._post_batch_orders.assert_called_once()
        orders = self.client._post_batch_orders.call_args.args[0]
        self.assertEqual([o['symbol'] for o in orders], ['XUSDT', 'XUSDT'])
        self.assertEqual([o['price'] for o in orders], ['97.5', '97.0'])
        for row in self.rows:
            value, error = result[row['client_order_id']]
            self.assertIsNone(error)
            self.assertEqual(value['clientOrderId'], row['client_order_id'])

    def test_quote_preflight_log_is_emitted_before_batch_request(self):
        order = []
        self.client._entry_send_check = Mock(return_value=dict(
            entry_qualified_by='depth', entry_tick=None, entry_bid0=98.,
            entry_tick_gap=None, entry_depth_gap=.01, entry_gap_ceiling=.0185))
        self.client._post_batch_orders.side_effect = lambda orders: (
            order.append('request') or [dict(symbol=o['symbol'], clientOrderId=o['newClientOrderId'],
                orderId=i+1, status='NEW', executedQty='0') for i,o in enumerate(orders)])
        from unittest.mock import patch
        original = self.client._log_entry_quote
        def logged(symbol, cid, detail):
            order.append('quote_log')
            original(symbol, cid, detail)
        with patch.object(type(self.client), '_log_entry_quote', side_effect=logged):
            self.client.place_dual_limit_pair(self.rows)
        self.assertEqual(order, ['quote_log', 'quote_log', 'request'])

    def test_legacy_batch_still_rejects_duplicate_symbols(self):
        with self.assertRaises(ConfirmedSubmitRejection):
            self.client.place_limit_batch(self.rows)
        self.client._post_batch_orders.assert_not_called()

    def test_duplicate_leg_cid_or_mismatched_bar_never_sends(self):
        changes = [('strategy_leg', 'NEW'), ('client_order_id', 'test_NEW'),
                   ('order_bar_open_ms', self.rows[0]['order_bar_open_ms'] + 180000)]
        for key, value in changes:
            rows = [dict(r) for r in self.rows]
            rows[1][key] = value
            with self.subTest(key=key), self.assertRaises(ConfirmedSubmitRejection):
                self.client.place_dual_limit_pair(rows)
        self.client._post_batch_orders.assert_not_called()

    def test_partial_rejection_is_attributed_only_to_that_leg(self):
        self.client._post_batch_orders.return_value = [
            dict(symbol='XUSDT', clientOrderId='test_NEW', orderId=7, status='NEW'),
            dict(code=-4003, msg='Quantity less than zero')]
        self.client._post_batch_orders.side_effect = None
        result = self.client.place_dual_limit_pair(self.rows)
        self.assertIsNone(result['test_NEW'][1])
        self.assertIsNotNone(result['test_BASE'][1])
        self.client._post_batch_orders.assert_called_once()

    def test_uncertain_transport_does_not_retry_either_member(self):
        self.client._post_batch_orders.side_effect = TimeoutError('response lost')
        result = self.client.place_dual_limit_pair(self.rows)
        self.client._post_batch_orders.assert_called_once()
        self.assertTrue(all(isinstance(result[r['client_order_id']][1], TimeoutError) for r in self.rows))

    def test_pair_member_permission_failure_never_downgrades_to_single_order(self):
        def check(row, **kwargs):
            if row['client_order_id'] == 'test_BASE':
                raise ConfirmedSubmitRejection('BASE no longer sendable')
            return {}
        self.client._entry_send_check.side_effect = check
        self.client.place_limit_for_bar = Mock(return_value={'clientOrderId': 'test_NEW'})
        result = self.client.place_dual_limit_pair(self.rows)
        self.client._post_batch_orders.assert_not_called()
        self.client.place_limit_for_bar.assert_not_called()
        self.assertIsNotNone(result['test_NEW'][1])
        self.assertIsNotNone(result['test_BASE'][1])

    def test_one_qualifying_quote_sends_both_legs_in_same_batch(self):
        def check(row, *, check_quotes=True):
            if check_quotes and row['client_order_id']=='test_BASE':
                raise EntryQuoteUnavailable('BASE secondary quote expired')
            return dict(entry_qualified_by='tick',entry_tick=98.,entry_bid0=None,
                            entry_gap_ceiling=.0185,entry_quote_source='tick',
                            entry_tick_gap=98/97.5-1,entry_depth_gap=None)
        self.client._entry_send_check.side_effect = check
        self.client.place_limit_for_bar = Mock()
        result = self.client.place_dual_limit_pair(self.rows)
        self.assertEqual(len(self.client._post_batch_orders.call_args.args[0]),2)
        self.client.place_limit_for_bar.assert_not_called()
        self.assertTrue(all(error is None for value,error in result.values()))
        detail = result['test_BASE'][0]['_entry_send_quote']
        self.assertEqual(detail['entry_send_check'],'paired_leg_passed')
        self.assertAlmostEqual(detail['entry_tick_gap'],98./97.-1)

    def test_both_quotes_rejected_or_account_permission_failed_sends_neither(self):
        for account in (False,True):
            def check(row, *, check_quotes=True):
                if check_quotes and (not account or row['client_order_id']=='test_BASE'):
                    raise EntryQuoteUnavailable('not available',retry_gate='account' if account else 'quote')
                return {}
            self.client._entry_send_check.side_effect = check
            self.client.place_limit_for_bar = Mock()
            result = self.client.place_dual_limit_pair(self.rows)
            self.assertTrue(all(error is not None for value,error in result.values()))
            self.client._post_batch_orders.assert_not_called()
            self.client.place_limit_for_bar.assert_not_called()

    def test_both_quote_failures_keep_each_legs_own_gap_evidence(self):
        failures = {
            'test_NEW': EntryQuoteUnavailable('NEW tick=+2.3533% ceiling=+1.8500%',
                quote_watermarks={'tick': 11, 'bid0': 21}),
            'test_BASE': EntryQuoteUnavailable('BASE tick=+2.8809% ceiling=+2.3750%',
                quote_watermarks={'tick': 12, 'bid0': 22}),
        }
        def check(row, *, check_quotes=True):
            if check_quotes:
                raise failures[row['client_order_id']]
            return {}
        self.client._entry_send_check.side_effect = check
        self.client.place_limit_for_bar = Mock()
        result = self.client.place_dual_limit_pair(self.rows)
        self.client._post_batch_orders.assert_not_called()
        self.client.place_limit_for_bar.assert_not_called()
        for cid, failure in failures.items():
            self.assertIs(result[cid][1], failure)
