"""Same-symbol dual entries preserve exact independent batch outcomes."""
import time
import unittest
from unittest.mock import Mock

from v9711_live.execution.client import ExchangeClient
from v9711_live.execution.submit_errors import ConfirmedSubmitRejection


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

    def test_remaining_singleton_strips_leg_metadata_and_uses_single_order(self):
        def check(row, **kwargs):
            if row['client_order_id'] == 'test_BASE':
                raise ConfirmedSubmitRejection('BASE no longer sendable')
            return {}
        self.client._entry_send_check.side_effect = check
        self.client.place_limit_for_bar = Mock(return_value={'clientOrderId': 'test_NEW'})
        result = self.client.place_dual_limit_pair(self.rows)
        self.client._post_batch_orders.assert_not_called()
        self.client.place_limit_for_bar.assert_called_once()
        self.assertNotIn('strategy_leg', self.client.place_limit_for_bar.call_args.kwargs)
        self.assertIsNone(result['test_NEW'][1])
        self.assertIsNotNone(result['test_BASE'][1])
