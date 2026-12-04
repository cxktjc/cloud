"""Receive bursts yield cooperatively without losing or reordering market updates."""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
import time
import unittest
from unittest.mock import patch

from collectors import ticker_ws
from v9711_live.execution.ws_market import DualMarket


class ReceiveFairnessTests(unittest.IsolatedAsyncioTestCase):
    async def run_burst(self, stream, processing_seconds):
        market=DualMarket(['XUSDT'],Path('unused-offline-fairness.json'))
        feed=market.book if stream=='bookTicker' else market
        stop=asyncio.Event()
        count,seen,scheduled_at=[],[],[]
        clock=[1.]
        original=feed.update_book if stream=='bookTicker' else feed.update
        def update(*args,**kwargs):
            result=original(*args,**kwargs)
            count.append(1)
            while not market.events.empty():
                market.decide(market.events.get_nowait(),lambda row:seen.append(float(row.price)))
            clock[0]+=processing_seconds
            if len(count)==1:
                asyncio.get_running_loop().call_soon(lambda:scheduled_at.append(len(count)))
            if len(count)==128:
                stop.set()
            return result
        if stream=='bookTicker':
            feed.update_book=update
        else:
            feed.update=update
        class Socket:
            latency=.001
            remote_address=('192.0.2.1',443)
            local_address=('127.0.0.1',12345)
            def __init__(self):
                self.index=0
            async def recv(self):
                i=self.index
                self.index+=1
                stamp=int(time.time()*1000)
                value='1.02' if i%2==0 else '1.00'
                return json.dumps(dict(e=stream,s='XUSDT',u=i+1,p=value,q='1',
                    b=value,B='2',E=stamp,T=stamp))
        class Context:
            async def __aenter__(self):
                return Socket()
            async def __aexit__(self,*args):
                pass
        fake_time=SimpleNamespace(time=time.time,monotonic=lambda:clock[0],
                                 perf_counter=lambda:clock[0],monotonic_ns=time.monotonic_ns)
        with patch.object(ticker_ws.websockets,'connect',return_value=Context()), \
             patch.object(ticker_ws,'time',fake_time):
            await ticker_ws.consume_group(['XUSDT'],feed,base=ticker_ws.BOOK_SUBSCRIBE_WS_BASE,
                ping_interval=30,ping_timeout=20,read_timeout=None,reconnect_before=None,
                stop=stop,group_index=1,stream_kind=stream)
        await asyncio.sleep(0)
        self.assertEqual(len(count),128)
        self.assertEqual(feed.counts['received'],128)
        self.assertEqual(seen,[1.02 if i%2==0 else 1. for i in range(128)])
        self.assertEqual(feed.counts['rejected_backlog'],0)
        self.assertEqual(feed.counts['overflow'],0)
        return scheduled_at[0]

    async def test_costly_tick_and_book_bursts_yield_before_an_entire_64_frame_batch(self):
        for stream in ('aggTrade','bookTicker'):
            with self.subTest(stream=stream):
                # Virtual processing cost avoids wall-clock performance assertions.
                self.assertEqual(await self.run_burst(stream,.002),1)

    async def test_cheap_bursts_still_yield_by_64_frames_and_keep_all_crossings(self):
        for stream in ('aggTrade','bookTicker'):
            with self.subTest(stream=stream):
                self.assertEqual(await self.run_burst(stream,0.),64)
