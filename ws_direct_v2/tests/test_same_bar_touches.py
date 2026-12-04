"""Historical observations authorize original limits, never fake fills/latest prices."""
import asyncio
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from collectors import depth_relay as sender, depth_wire as wire
from tests.test_depth_relay import SECRET, quote, until
from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.execution.depth_relay import DepthRelayServer
from v9711_live.execution.ws_market import DualMarket


class TouchOrderTests(unittest.TestCase):
    def setUp(self):
        self.h=fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade,self.market=self.h.trade,self.h.trade.market
        self.trade._load_dual_signal(self.h.case.now)
        self.market.update('N0USDT','1.06',int(self.h.case.now*1000))
        self.drain(False)
        self.receiver=DepthRelayServer(self.market,host='127.0.0.1',port=0,secret=SECRET,shards=1)
        self.states,self.ids={},{}
        self.apply(dict(t='state',g=1,epoch=1,up=True))

    def apply(self,row):
        self.receiver.apply(row,(1,),self.states,self.ids,time.monotonic_ns(),int(self.h.case.now*1e6))

    def late(self):
        with patch('time.time_ns',return_value=int(self.h.case.now*1e9)):
            self.apply(quote('N0USDT',bid='.999',age_ms=250))

    def drain(self,trade=True):
        rows=[]
        while not self.market.events.empty():
            tick=self.market.events.get_nowait()
            self.market.decide(tick,self.trade.on_tick if trade else lambda t:rows.append(t))
            self.market.events.task_done()
        return rows

    def test_late_actual_touch_sends_original_pair_without_becoming_current_bid(self):
        self.late()
        self.assertNotIn('N0USDT',self.market.book.latest_ingress)
        self.assertIsNone(self.market.send_quote('N0USDT')['bid0'])
        self.drain()
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(len(self.h.batches[0]),2)
        self.assertEqual({r['limit_price'] for r in self.trade.tracked.values()},{1.,.995})
        self.assertTrue(all(r['entry_touch_evidence']['price']==.999 for r in self.trade.tracked.values()))
        self.assertEqual(self.market.prices()['N0USDT'],1.06)
        self.assertEqual(self.receiver.counts['late_touches'],1)

    def test_received_rebound_and_later_disconnect_do_not_erase_a_real_touch(self):
        self.late()
        self.market.update_book('N0USDT','1.04','2',int(self.h.case.now*1000),2)
        self.receiver.invalidate((1,),'test relay closed after authenticated observation')
        self.drain()
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(len(self.trade.tracked),2)

    def test_older_tick_touch_does_not_replace_newer_tick_valuation(self):
        self.market.update('N0USDT','.999',int(self.h.case.now*1000)-250)
        self.assertEqual(self.market.latest_ingress['N0USDT'].price,'1.06')
        self.drain()
        self.assertEqual(len(self.h.batches),1)
        self.assertEqual(self.market.prices()['N0USDT'],1.06)

    def test_queue_delay_and_durability_delay_do_not_erase_touch_within_original_bar(self):
        self.late()
        original=self.trade.client.place_dual_limit_pair
        nano=time.monotonic_ns
        def delayed(requests):
            with patch.object(time,'monotonic_ns',side_effect=lambda:nano()+1_000_000_000):
                return original(requests)
        self.trade.client.place_dual_limit_pair=delayed
        with patch.object(time,'monotonic_ns',side_effect=lambda:nano()+600_000_000):
            self.drain()
        self.assertEqual(len(self.h.batches),1)
        for cid,row in self.trade.tracked.items():
            self.assertEqual(self.trade._entry_quote_send_snapshot('N0USDT',cid,row['limit_price'])[
                'entry_send_check'],'touch_preserved')

    def test_bar_expiry_or_withdrawal_revokes_touch_and_no_old_bar_order_is_sent(self):
        self.late()
        self.market.events.set_policy({},set())
        self.drain()
        self.assertFalse(self.h.batches)
        self.trade._load_dual_signal(self.h.case.now)
        self.market.events.set_policy(self.trade._dual_queue_templates,set())
        self.late()
        self.h.case.now=self.h.case.bar/1000+180
        self.drain()
        self.assertFalse(self.h.batches)

    def test_account_gate_recovery_retries_touch_without_another_quote_and_never_duplicates(self):
        self.trade._account_deadline=self.h.case.now-1
        self.late()
        self.drain()
        self.assertFalse(self.h.batches)
        self.assertIn('N0USDT',self.trade._dual_touch_events)
        self.trade.step(now=self.h.case.now)
        self.assertEqual(len(self.h.batches),1)
        self.trade.step(now=self.h.case.now)
        self.trade.step(now=self.h.case.now)
        self.assertEqual(len(self.h.batches),1)

    def test_age_only_diagnostic_is_distinct_from_a_disconnected_feed(self):
        self.market.update_book('N0USDT','1.04','2',int(self.h.case.now*1000),1)
        clock=self.market._quote_clock()
        later=(clock[0]+.3,clock[1]+.3,clock[2]+300_000_000)
        with patch.object(self.market,'_quote_clock',return_value=later):
            row=self.market.quote_diagnostics('N0USDT')['bookTicker']
            self.assertEqual(row['reason'],'quote_age_exceeded')
            self.assertGreaterEqual(row['effective_age_ms'],300)
        self.market.book.group_failed(1,'test EOF')
        self.assertEqual(self.market.quote_diagnostics('N0USDT')['bookTicker']['reason'],'disconnected')


class ListenerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.market=DualMarket(['XUSDT'],Path(self.temp.name)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        self.stop=asyncio.Event()
        self.task=asyncio.create_task(self.market._run_depth_relay(self.stop))
        await self.market.depth_relay.ready.wait()

    async def asyncTearDown(self):
        self.stop.set()
        await self.task

    async def test_listening_socket_is_rebound_if_it_unexpectedly_stops(self):
        relay=self.market.depth_relay
        previous=relay.server
        port=relay.port
        previous.close()
        await previous.wait_closed()
        await until(lambda:relay.counts['listener_failures']>0)
        self.assertFalse(self.task.done())
        await until(lambda:relay.server is not previous and relay.metrics()['listening'])
        self.assertEqual(relay.port,port)
        reader,writer=await asyncio.open_connection('127.0.0.1',port)
        self.assertEqual((await wire.read_control(reader))['v'],wire.VERSION)
        writer.close()
        await writer.wait_closed()

    async def test_late_sender_frame_does_not_close_connection_or_stop_listener(self):
        publisher=sender.Publisher([['XUSDT']],1)
        channel=publisher.channels[0]
        task=asyncio.create_task(channel.run('127.0.0.1',self.market.depth_relay.port,SECRET,self.stop))
        try:
            await until(lambda:channel.queue is not None)
            publisher.group_connected(1)
            # No active strategy template: B discards this old snapshot, but
            # the sender must still deliver it without tearing down the shard.
            row=quote(age_ms=300)
            row['r']-=300000
            publisher.publish(row)
            publisher.publish(quote(u=2))
            await until(lambda:self.market.depth_relay.counts['quotes']==1)
            self.assertEqual(channel.counts['late_sent'],1)
            self.assertEqual(channel.counts['disconnects'],0)
            self.assertEqual(self.market.depth_relay.metrics()['active_shards'],[0])
            self.assertTrue(self.market.depth_relay.metrics()['listening'])
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)


if __name__=='__main__':
    unittest.main()
