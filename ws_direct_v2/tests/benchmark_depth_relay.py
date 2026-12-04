"""Synthetic depth5 normalization + MAC + real TCP + Trade owner benchmark.

No exchange, strategy, durable intent or mirror writer. Both endpoints share
this process; measured CPU is their sum, not a two-host production CPU claim.
"""
import argparse
import asyncio
from collections import deque
import json
import logging
from pathlib import Path
import tempfile
import time
from unittest.mock import patch

from collectors import depth_wire as wire
from collectors.depth_relay import Publisher
from collectors.ticker_ws import chunks
from v9711_live.execution.ws_market import DualMarket


def p(values,n):
    ordered=sorted(values)
    return round(ordered[int((len(ordered)-1)*n)],3) if ordered else None


async def measure(rate,seconds,local_book=False):
    symbols=[f'S{i:03}USDT' for i in range(700)]
    secret=b'offline-benchmark-secret-32-bytes!!'
    with tempfile.TemporaryDirectory() as directory:
        market=DualMarket(symbols,Path(directory)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=secret,shards=2))
        publisher=Publisher(list(chunks(symbols,50)),2)
        stop=asyncio.Event()
        receiver=asyncio.create_task(market.depth_relay.run(stop))
        await market.depth_relay.ready.wait()
        for group in range(1,15):
            publisher.group_connected(group)
        senders=[asyncio.create_task(c.run('127.0.0.1',market.depth_relay.port,secret,stop)) for c in publisher.channels]
        async with asyncio.timeout(3):
            while not all(c.queue is not None for c in publisher.channels):
                await asyncio.sleep(.001)
        delays,local_lags=deque(maxlen=16384),[]
        frames=int(rate*seconds)
        wake=asyncio.Event()
        original=market.update_book
        def ingress(*args,**kwargs):
            result=original(*args,**kwargs)
            wake.set()
            return result
        market.update_book=ingress
        def decided(tick):
            if tick is not None and tick.relay_timing:
                delays.append((time.time_ns()/1e6-tick.relay_timing[0])*1000)
            if local_book and tick is not None:
                market.admission_quote(tick.symbol,event=tick)
        async def owner():
            while not stop.is_set():
                if market.events.empty():
                    await wake.wait()
                wake.clear()
                for _ in range(128):
                    if market.events.empty():
                        break
                    market.decide(market.events.get_nowait(),decided)
                await asyncio.sleep(0)
        async def watch():
            while not stop.is_set():
                due=time.perf_counter()+.005
                await asyncio.sleep(.005)
                local_lags.append(max(0.,time.perf_counter()-due)*1000)
        owner_task,watcher=asyncio.create_task(owner()),asyncio.create_task(watch())
        began,cpu=time.perf_counter(),time.process_time()
        if local_book:
            for group in market.direct_book.generation:
                market.direct_book.group_connected(group)
        try:
            for i in range(frames):
                if i % 32 == 0:
                    remaining=began+i/rate-time.perf_counter()
                    if remaining>0:
                        await asyncio.sleep(remaining)
                    else:
                        # A synthetic producer shares this loop with the sink;
                        # it must not starve the owner while catching up.
                        await asyncio.sleep(0)
                symbol=symbols[i%700]
                value=('1.010','1.011','1.010')[i//700%3]
                now=time.time_ns()//1000
                stamp=now//1000
                data=dict(e='depthUpdate',s=symbol,st=1,u=i+1,E=stamp,T=stamp,
                    b=[[value,'2'],['1.009','3'],['1.008','4'],['1.007','5'],['1.006','6']],
                    a=[['1.030','2'],['1.031','3'],['1.032','4'],['1.033','5'],['1.034','6']])
                # Include upstream JSON decode; constructing the fake payload adds extra CPU too.
                row=wire.depth5_quote(json.loads(json.dumps(data)),{symbol},i%700//50+1,1,now)
                publisher.publish(row)
                if local_book:
                    # Same rate of independent bookTicker JSON plus its normal
                    # parser/owner admission work; no live upstream connection.
                    book=json.loads(json.dumps(dict(e='bookTicker',s=symbol,u=i+1,
                        b=value,B='2',a='1.030',A='2',E=stamp,T=stamp)))
                    market.direct_book._last_wire_ns=time.monotonic_ns()
                    market.update_direct_book(symbol,book['b'],book['B'],book['T'],book['u'],
                        event_time_ms=book['E'],ask=book['a'],ask_quantity=book['A'])
                    wake.set()
            async with asyncio.timeout(5):
                while market.depth_relay.counts['quotes'] < frames:
                    if any(c.counts['overflow'] or c.counts['disconnects'] for c in publisher.channels):
                        raise RuntimeError('benchmark lost its live relay channel')
                    await asyncio.sleep(.001)
                while not market.events.empty():
                    await asyncio.sleep(.001)
            elapsed,used=time.perf_counter()-began,time.process_time()-cpu
            return dict(target_rate=rate,frames=frames,elapsed_s=round(elapsed,3),
                local_book=local_book,bookticker_received=market.direct_book.counts['received'],
                bookticker_decided=market.direct_book.counts['decided'],
                received=market.depth_relay.counts['quotes'],decided=market.book.counts['decided'],
                throughput=round(frames/elapsed),cpu_seconds=round(used,4),cpu_percent_one_core=round(used/elapsed*100,2),
                source_receive_to_owner_us_p50=p(delays,.5),source_receive_to_owner_us_p99=p(delays,.99),
                event_loop_lag_max_ms=round(max(local_lags,default=0),3),
                owner_overflow=sum(f.counts['overflow'] for f in market.book_feeds),
                owner_expired=sum(f.counts['rejected_backlog'] for f in market.book_feeds),
                relay=market.depth_relay.metrics(),channels=[dict(c.counts) for c in publisher.channels])
        finally:
            stop.set()
            for task in (*senders,owner_task,watcher):
                task.cancel()
            await asyncio.gather(*senders,owner_task,watcher,return_exceptions=True)
            await receiver


async def run(args):
    rows=[]
    for rate in args.rates:
        for iteration in range(args.repeats):
            # Windows monotonic_ns can be coarse; use one high-resolution source for both simulated endpoints.
            with patch.object(time,'monotonic_ns',new=time.perf_counter_ns):
                rows.append(dict(iteration=iteration+1,**await measure(rate,args.seconds,args.local_book)))
    print(json.dumps(dict(scope=__doc__,rows=rows),indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rates',type=int,nargs='+',default=[7000,14000])
    parser.add_argument('--seconds',type=float,default=3.)
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--local-book',action='store_true',
        help='also inject bookTicker at the same rate and evaluate real admission on each owner callback')
    args=parser.parse_args()
    if args.seconds<=0 or args.repeats<1 or any(rate<=0 for rate in args.rates):
        parser.error('positive rates/seconds/repeats required')
    logging.disable(logging.CRITICAL)
    asyncio.run(run(args))
