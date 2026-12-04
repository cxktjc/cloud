"""Offline 13 bookTicker + 7 aggTrade burst scheduling, actual parser/cache/owner.

Synthetic already-buffered sockets; no TLS, network, account, disk or broker.
Optional fixed callback CPU models ingress work; this is not production latency.
"""
import argparse
import asyncio
import gc
import json
import logging
from pathlib import Path
import time
from unittest.mock import patch

from collectors import ticker_ws
from v9711_live.execution.ws_market import DualMarket
from tests.benchmark_ws_diagnostics import baseline_module


async def measure(collector, frames, processing_us):
    symbols=[f'S{i:03}USDT' for i in range(647)]
    market=DualMarket(symbols,Path('unused-offline-fairness.json'))
    stop=asyncio.Event()
    total=frames*(len(market.groups)+len(market.book.groups))
    received=[0]
    lags=[]
    cpu_started,started=time.process_time(),time.perf_counter()
    for feed in market.quote_feeds:
        original=feed.update_book if feed.source=='bid0' else feed.update
        def update(*args,_original=original,**kwargs):
            result=_original(*args,**kwargs)
            while not market.events.empty():
                market.decide(market.events.get_nowait(),lambda row:None)
            if processing_us:
                deadline=time.perf_counter()+processing_us/1e6
                while time.perf_counter()<deadline:
                    pass
            received[0]+=1
            if received[0]==total:
                stop.set()
            return result
        if feed.source=='bid0':
            feed.update_book=update
        else:
            feed.update=update
    class Socket:
        remote_address=('192.0.2.1',443)
        local_address=('127.0.0.1',12345)
        latency=.001
        def __init__(self):
            self.index=0
        async def send(self,raw):
            request=json.loads(raw)
            self.symbols=[s.split('@')[0].upper() for s in request['params']]
            self.stream=request['params'][0].split('@')[1]
        async def recv(self):
            if self.index==frames:
                await stop.wait()
                raise asyncio.CancelledError()
            i=self.index
            self.index+=1
            stamp=int(time.time()*1000)
            # Every new price alternates across cycles for each coin, preserving crossings.
            value='1.02' if i//len(self.symbols)%2==0 else '1.00'
            return json.dumps(dict(e=self.stream,s=self.symbols[i%len(self.symbols)],
                u=i+1,p=value,q='1',b=value,B='2',E=stamp,T=stamp))
    class Context:
        async def __aenter__(self):
            return Socket()
        async def __aexit__(self,*args):
            pass
    async def watch():
        while not stop.is_set():
            deadline=time.perf_counter()+.001
            await asyncio.sleep(.001)
            lags.append(max(0.,time.perf_counter()-deadline)*1000)
    tasks=[]
    watcher=asyncio.create_task(watch())
    try:
        with patch.object(collector.websockets,'connect',return_value=Context()):
            for feed,stream,base in ((market.book,'bookTicker',collector.BOOK_SUBSCRIBE_WS_BASE),
                                     (market,'aggTrade',collector.MARKET_SUBSCRIBE_WS_BASE)):
                for index,group in enumerate(feed.groups,1):
                    tasks.append(asyncio.create_task(collector.consume_group(group,feed,
                        base=base,stream_kind=stream,subscribe=True,ping_interval=30,ping_timeout=20,
                        read_timeout=None,reconnect_before=None,stop=stop,group_index=index)))
            async with asyncio.timeout(max(10,total*(processing_us/1e6+.0001)*3)):
                await asyncio.gather(*tasks,return_exceptions=True)
    finally:
        stop.set()
        watcher.cancel()
        for task in tasks:
            task.cancel()
        await asyncio.gather(watcher,*tasks,return_exceptions=True)
    elapsed,cpu=time.perf_counter()-started,time.process_time()-cpu_started
    ordered=sorted(lags)
    decided=sum(f.counts['decided'] for f in market.quote_feeds)
    expired=sum(f.counts['rejected_backlog'] for f in market.quote_feeds)
    overflow=sum(f.counts['overflow'] for f in market.quote_feeds)
    assert received[0]==total and decided==total and not expired and not overflow
    return dict(frames=total,decided=decided,connections=len(tasks),elapsed_s=round(elapsed,4),
        cpu_s=round(cpu,4),throughput=round(total/elapsed),processing_us=processing_us,
        probe_samples=len(ordered),probe_lag_p99_ms=round(ordered[int((len(ordered)-1)*.99)],3) if ordered else None,
        probe_lag_max_ms=round(max(ordered),3) if ordered else None,expired=expired,overflow=overflow)


async def run(args):
    before=baseline_module('collectors._baseline_fairness_ticker','collectors/ticker_ws.py',args.baseline)
    rows=[]
    for iteration in range(args.repeats):
        versions=[('before',before),('after',ticker_ws)]
        if iteration%2:
            versions.reverse()
        for label,collector in versions:
            gc.collect()
            with patch.object(time,'monotonic_ns',new=time.perf_counter_ns):
                row=dict(version=label,iteration=iteration+1,
                         **await measure(collector,args.frames,args.processing_us))
            rows.append(row)
            print(json.dumps(row),flush=True)
    args.output.write_text(json.dumps(dict(scope=__doc__,baseline=args.baseline,rows=rows),indent=2)+'\n',encoding='utf8')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline',default='fcd2108')
    parser.add_argument('--frames',type=int,default=512,help='frames per connection')
    parser.add_argument('--processing-us',type=float,default=0.)
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if args.frames<1 or args.repeats<1 or args.processing_us<0:
        parser.error('positive frames/repeats and nonnegative processing cost required')
    logging.disable(logging.CRITICAL)
    asyncio.run(run(args))
