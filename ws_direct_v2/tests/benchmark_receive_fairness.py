"""Offline 13 bookTicker + 7 aggTrade burst scheduling, actual parser/cache/owner.

Synthetic already-buffered sockets; no TLS, network, account, disk or broker.
Optional fixed callback CPU models ingress work; this is not production latency.
"""
import argparse
import asyncio
from contextlib import asynccontextmanager
import gc
import json
import logging
from pathlib import Path
import time
from unittest.mock import patch

from collectors import ticker_ws
from v9711_live.execution.ws_market import DualMarket
from tests.benchmark_ws_diagnostics import baseline_module


async def measure(collector, frames, processing_us, payload_padding, target_mib_per_second,
                  near_symbols):
    symbols=[f'S{i:03}USDT' for i in range(647)]
    market=DualMarket(symbols,Path('unused-offline-fairness.json'),book_source='relay',
        relay_options=dict(host='127.0.0.1',port=0,secret=b'offline-benchmark-secret-32-bytes!!',shards=2))
    market.events.enable_ingress_screening()
    market.coalesce_equal_trades=True
    hot=set(symbols[:near_symbols])
    if near_symbols:
        market.events.set_policy({symbol:{'limit_price':1.0} for symbol in hot},set())
    stop=asyncio.Event()
    feeds=(market,market.book,market.direct_book)
    total=frames*sum(len(feed.groups) for feed in feeds)
    received=[0]
    scheduled_bytes=[0]
    scheduled_start=[None]
    schedule_lag_max=[0.]
    lags=[]
    cpu_started,started=time.process_time(),time.perf_counter()
    for feed in market.quote_feeds:
        original=feed.update_book if feed.source in ('bid0','bookTicker') else feed.update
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
        if feed.source in ('bid0','bookTicker'):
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
        async def recv(self, decode=None):
            if self.index==frames:
                await stop.wait()
                raise asyncio.CancelledError()
            i=self.index
            self.index+=1
            stamp=int(time.time()*1000)
            # Every new price alternates across cycles for each coin, preserving crossings.
            symbol=self.symbols[i%len(self.symbols)]
            if symbol in hot:
                value='1.02' if i//len(self.symbols)%2==0 else '1.00'
            else:
                value='1.10' if i//len(self.symbols)%2==0 else '1.11'
            message=json.dumps(dict(e=self.stream,s=self.symbols[i%len(self.symbols)],
                u=i+1,p=value,q='1',b=value,B='2',E=stamp,T=stamp,
                x='x'*payload_padding),separators=(',',':'))
            if target_mib_per_second:
                if scheduled_start[0] is None:
                    scheduled_start[0]=time.perf_counter()
                scheduled_bytes[0]+=len(message.encode())
                due=scheduled_start[0]+scheduled_bytes[0]/(target_mib_per_second*1024*1024)
                delay=due-time.perf_counter()
                if delay>0:
                    await asyncio.sleep(delay)
                else:
                    schedule_lag_max[0]=max(schedule_lag_max[0],-delay*1000)
            return message.encode() if decode is False else message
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
                                     (market.direct_book,'bookTicker',collector.BOOK_SUBSCRIBE_WS_BASE),
                                     (market,'aggTrade',collector.MARKET_SUBSCRIBE_WS_BASE)):
                for index,group in enumerate(feed.groups,1):
                    tasks.append(asyncio.create_task(collector.consume_group(group,feed,
                        base=base,stream_kind=stream,subscribe=True,ping_interval=30,ping_timeout=20,
                        read_timeout=None,reconnect_before=None,stop=stop,group_index=index)))
            async with asyncio_timeout(max(10,total*(processing_us/1e6+.0001)*3)):
                await asyncio.gather(*tasks,return_exceptions=True)
        while not market.events.empty():
            event=market.events.get_nowait()
            if event is not None:
                market.decide(event,lambda row:None)
            market.events.task_done()
    finally:
        stop.set()
        watcher.cancel()
        for task in tasks:
            task.cancel()
        await asyncio.gather(watcher,*tasks,return_exceptions=True)
    elapsed,cpu=time.perf_counter()-started,time.process_time()-cpu_started
    ordered=sorted(lags)
    decided=sum(f.counts['decided'] for f in market.quote_feeds)
    screened_far=sum(f.counts['screened_far'] for f in market.quote_feeds)
    expired=sum(f.counts['rejected_backlog'] for f in market.quote_feeds)
    overflow=sum(f.counts['overflow'] for f in market.quote_feeds)
    queue_remaining=market.events.qsize()
    owner_delays=sorted(value for feed in market.quote_feeds for value in feed.latencies_us)
    owner_p95=owner_delays[min(len(owner_delays)-1,int((len(owner_delays)-1)*.95))] if owner_delays else None
    owner_p99=owner_delays[min(len(owner_delays)-1,int((len(owner_delays)-1)*.99))] if owner_delays else None
    assert received[0]==total and decided+screened_far==total and not expired and not overflow and not queue_remaining
    input_bytes=total*len(json.dumps(dict(e='bookTicker',s='S000USDT',u=1,p='1.02',q='1',
        b='1.02',B='2',E=1,T=1,x='x'*payload_padding)).encode())
    return dict(frames=total,decided=decided,screened_far=screened_far,
        connections=len(tasks),input_bytes=input_bytes,
        input_mib_per_second=round(input_bytes/elapsed/1024/1024,3),elapsed_s=round(elapsed,4),
        target_mib_per_second=target_mib_per_second or None,near_symbols=near_symbols,
        max_receive_schedule_lag_ms=round(schedule_lag_max[0],3),
        cpu_s=round(cpu,4),cpu_cores=round(cpu/elapsed,3),throughput=round(total/elapsed),
        queue_peak=market.events.peak,queue_remaining=queue_remaining,
        owner_delay_p95_ms=round(owner_p95/1000,3) if owner_p95 is not None else None,
        owner_delay_p99_ms=round(owner_p99/1000,3) if owner_p99 is not None else None,
        processing_us=processing_us,
        probe_samples=len(ordered),probe_lag_p99_ms=round(ordered[int((len(ordered)-1)*.99)],3) if ordered else None,
        probe_lag_max_ms=round(max(ordered),3) if ordered else None,expired=expired,overflow=overflow)


@asynccontextmanager
async def asyncio_timeout(seconds):
    """Timeout context compatible with Python 3.10 and newer."""
    task=asyncio.current_task()
    loop=asyncio.get_running_loop()
    handle=loop.call_later(seconds,task.cancel)
    try:
        yield
    except asyncio.CancelledError as exc:
        if handle.cancelled() or handle.when() > loop.time():
            raise
        raise TimeoutError(f'benchmark exceeded {seconds}s') from exc
    finally:
        handle.cancel()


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
                         **await measure(collector,args.frames,args.processing_us,args.payload_padding,
                                         args.target_mib_per_second,args.near_symbols))
            rows.append(row)
            print(json.dumps(row),flush=True)
    args.output.write_text(json.dumps(dict(scope=__doc__,baseline=args.baseline,rows=rows),indent=2)+'\n',encoding='utf8')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline',default='fcd2108')
    parser.add_argument('--frames',type=int,default=512,help='frames per connection')
    parser.add_argument('--processing-us',type=float,default=0.)
    parser.add_argument('--payload-padding',type=int,default=0,
                        help='irrelevant JSON value bytes per frame, for controlled wire-rate tests')
    parser.add_argument('--target-mib-per-second',type=float,default=0.,
                        help='pace all connections together at this synthetic input byte rate')
    parser.add_argument('--near-symbols',type=int,default=8,
                        help='symbols with active limits; all remaining symbols generate far prices')
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if (args.frames<1 or args.repeats<1 or args.processing_us<0 or args.payload_padding<0
            or not 0<=args.near_symbols<=647
            or args.target_mib_per_second<0):
        parser.error('positive frames/repeats and nonnegative processing cost/payload padding required')
    logging.disable(logging.CRITICAL)
    asyncio.run(run(args))
