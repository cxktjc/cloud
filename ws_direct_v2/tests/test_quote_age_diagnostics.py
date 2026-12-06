"""Quote age is diagnostic; invalid ordering and lifecycle still govern use."""
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from tests.test_depth_relay import SECRET, quote
from v9711_live.execution.dual_diagnostics import pair_lines
from v9711_live.execution.ws_market import DualMarket


class QuoteAgeTests(unittest.TestCase):
    def setUp(self):
        self.epoch, self.nano = 1800000000., 100_000_000_000
        for name, clock in (('time',lambda:self.epoch), ('time_ns',lambda:round(self.epoch*1e9)),
                            ('monotonic',lambda:self.nano/1e9), ('monotonic_ns',lambda:self.nano)):
            mocked=patch.object(time,name,side_effect=clock)
            mocked.start()
            self.addCleanup(mocked.stop)
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.market=DualMarket(['XUSDT'],Path(temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        self.receiver=self.market.depth_relay
        self.states,self.ids={},{}
        self.apply(dict(t='state',g=1,epoch=1,up=True))
        self.market.direct_book.group_connected(1)

    def advance(self,ms):
        self.epoch+=ms/1000
        self.nano+=round(ms*1e6)

    def apply(self,row):
        self.receiver.apply(row,(1,),self.states,self.ids,time.monotonic_ns(),time.time_ns()//1000)

    def drain(self):
        while not self.market.events.empty():
            self.market.decide(self.market.events.get_nowait(),lambda _:None)
            self.market.events.task_done()

    def test_new_late_relay_receipt_refreshes_price_without_age_rejection(self):
        self.apply(quote())
        self.drain()
        cached=self.market.book.latest_ingress['XUSDT']
        self.advance(8000)
        incoming=quote(u=2,age_ms=200)
        incoming.update(r=incoming['r']-2000,x=incoming['x']-1000)
        self.apply(incoming)
        self.advance(5)
        row=self.market.quote_diagnostics('XUSDT')['relay']
        self.assertEqual(row['reason'],'available')
        self.assertAlmostEqual(row['effective_age_ms'],205,delta=1)
        self.assertEqual(row['last_message_age_ms'],5)
        self.assertAlmostEqual(row['last_message_source_age_ms'],200,delta=1)
        self.assertEqual(row['last_message_outcome'],'source_age_observed')
        self.assertAlmostEqual(row['exchange_to_sender_ms'],198,delta=1)
        self.assertEqual((row['sender_queue_ms'],row['sender_to_receiver_ms']),(1,1))
        self.assertIsNot(self.market.book.latest_ingress['XUSDT'],cached)
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)
        self.advance(60_000)
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)
        panel='\n'.join(pair_lines(dict(rows=[dict(symbol='XUSDT',quote_ages=dict(relay=row),
            legs={leg:dict(limit_price=1.,reason='admission_quote_expired') for leg in ('NEW','BASE')})])))
        self.assertIn('可用来源 depth5转发',panel)
        self.assertIn('距上次收报：depth5转发 5.0ms',panel)
        self.assertIn('源龄偏大，报价仍已缓存',panel)
        self.assertIn('发送→交易机=1.0ms',panel)

    def test_initial_old_positive_relay_quote_is_cached_and_sendable(self):
        self.apply(quote(age_ms=200))
        row=self.market.quote_diagnostics('XUSDT')['relay']
        self.assertEqual(row['reason'],'available')
        self.assertAlmostEqual(row['effective_age_ms'],200,delta=1)
        self.assertEqual(row['last_message_age_ms'],0)
        self.assertEqual(row['last_message_outcome'],'source_age_observed')
        self.assertEqual(self.market.send_quote('XUSDT')['selected'],1.01)
        self.assertAlmostEqual(self.receiver.metrics()['event_to_receiver_ms_p99'],200,delta=1)

    def test_duplicate_local_book_does_not_refresh_but_age_does_not_revoke_authority(self):
        self.market.update_direct_book('XUSDT','1.01','2',int(self.epoch*1000),1)
        self.drain()
        cached=self.market.direct_book.latest_ingress['XUSDT']
        self.advance(500)
        self.market.update_direct_book('XUSDT','1.00','2',int(self.epoch*1000),1)
        row=self.market.quote_diagnostics('XUSDT')['bookTicker']
        self.assertEqual(row['last_message_age_ms'],0)
        self.assertEqual(row['last_message_outcome'],'duplicate_or_old_update')
        self.assertEqual(row['effective_age_ms'],500)
        self.assertIs(self.market.direct_book.latest_ingress['XUSDT'],cached)
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)
        self.advance(1)
        self.market.update_direct_book('XUSDT','1.01','2',int(self.epoch*1000),2)
        row=self.market.quote_diagnostics('XUSDT')['bookTicker']
        self.assertEqual(row['last_message_outcome'],'cache_updated')
        self.assertEqual(row['effective_age_ms'],0)

    def test_duplicate_relay_receipt_is_visible_without_age_revoking_cached_book(self):
        self.apply(quote())
        self.drain()
        cached=self.market.book.latest_ingress['XUSDT']
        self.advance(500)
        self.apply(quote(bid='1.00'))
        row=self.market.quote_diagnostics('XUSDT')['relay']
        self.assertEqual(row['last_message_age_ms'],0)
        self.assertEqual(row['last_message_outcome'],'duplicate_or_old_update')
        self.assertEqual(row['effective_age_ms'],500)
        self.assertIs(self.market.book.latest_ingress['XUSDT'],cached)
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)

    def test_new_same_price_book_refreshes_receipt_even_when_owner_wake_is_coalesced(self):
        self.market.update_direct_book('XUSDT','1.01','2',int(self.epoch*1000),1)
        self.drain()
        self.advance(50)
        self.market.update_direct_book('XUSDT','1.01','3',int(self.epoch*1000),2)
        self.assertTrue(self.market.events.empty())
        row=self.market.quote_diagnostics('XUSDT')['bookTicker']
        self.assertEqual(row['last_message_age_ms'],0)
        self.assertEqual(row['effective_age_ms'],0)
        self.assertEqual(row['last_message_outcome'],'cache_updated')
        self.assertEqual(self.market.send_quote('XUSDT')['bid0'],1.01)

    def test_out_of_order_tick_is_observed_but_does_not_overwrite_current_price(self):
        self.market.update('XUSDT','1.04',int(self.epoch*1000))
        cached=self.market.latest_ingress['XUSDT']
        self.advance(500)
        self.market.update('XUSDT','1.00',int(self.epoch*1000)-1000)
        row=self.market.quote_diagnostics('XUSDT')['tick']
        self.assertEqual(row['last_message_age_ms'],0)
        self.assertEqual(row['last_message_outcome'],'exchange_time_regressed')
        self.assertEqual(row['effective_age_ms'],500)
        self.assertIs(self.market.latest_ingress['XUSDT'],cached)


if __name__=='__main__':
    unittest.main()
