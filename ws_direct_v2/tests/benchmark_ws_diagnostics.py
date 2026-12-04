"""Offline old/new receive + immediate owner comparison. No exchange or files written.

python -B -m tests.benchmark_ws_diagnostics --rate 14000 --seconds 2
Requires the recorded baseline commit in the local Git repository.
"""
import argparse
import asyncio
from collections import deque
import gc
import json
import logging
import os
import subprocess
import sys
import time
import types
from pathlib import Path
from unittest.mock import patch

from collectors import ticker_ws
from v9711_live.execution import ws_market


def baseline_module(name, path, revision):
    repo = Path(__file__).resolve().parents[2]
    result = subprocess.run(['git','-c',f'safe.directory={repo.as_posix()}',
        '-C',str(repo),'show',f'{revision}:ws_direct_v2/{path}'],check=True,capture_output=True)
    module = types.ModuleType(name)
    module.__package__ = name.rsplit('.',1)[0]
    module.__file__ = str(repo/'ws_direct_v2'/path)
    sys.modules[name] = module
    exec(compile(result.stdout.decode('utf8'),module.__file__,'exec'),module.__dict__)
    return module


async def measure(collector, market_module, frames, rate):
    symbols=[f'S{i:03}USDT' for i in range(50)]
    market=market_module.DualMarket(symbols,Path('unused-offline-mirror.json'))
    feed=market.book
    stop=asyncio.Event()
    lags=[]
    cpu_started,started=time.process_time(),time.perf_counter()
    updates=[0]
    original=feed.update_book
    def update(*args,**kwargs):
        value=original(*args,**kwargs)
        while not market.events.empty():
            tick=market.events.get_nowait()
            market.decide(tick,lambda event:None)
        updates[0]+=1
        if updates[0]==frames: stop.set()
        return value
    feed.update_book=update
    class Socket:
        remote_address=('192.0.2.1',443)
        local_address=('127.0.0.1',12345)
        latency=.001
        def __init__(self):
            self.sent=0
            self.recv_messages=types.SimpleNamespace(frames=deque(range(64)),paused=False)
        async def recv(self):
            if rate and self.sent and self.sent%64==0:
                remaining=started+self.sent/rate-time.perf_counter()
                if remaining>0: await asyncio.sleep(remaining)
            i=self.sent
            self.sent+=1
            stamp=int(time.time()*1000)
            return json.dumps(dict(e='bookTicker',s=symbols[i%50],u=i+1,
                b=str(1.01+((i//50)%3)*.001),B='2',E=stamp,T=stamp))
    class Context:
        async def __aenter__(self): return Socket()
        async def __aexit__(self,*args): pass
    async def watcher():
        while not stop.is_set():
            due=time.perf_counter()+.005
            await asyncio.sleep(.005)
            lags.append(max(0.,time.perf_counter()-due)*1000)
    watch=asyncio.create_task(watcher())
    try:
        with patch.object(collector.websockets,'connect',return_value=Context()):
            await collector.consume_group(symbols,feed,base=collector.BOOK_SUBSCRIBE_WS_BASE,
                ping_interval=30,ping_timeout=20,read_timeout=None,reconnect_before=None,
                stop=stop,group_index=1,stream_kind='bookTicker')
    finally:
        watch.cancel()
        await asyncio.gather(watch,return_exceptions=True)
    wall,cpu=time.perf_counter()-started,time.process_time()-cpu_started
    samples=sorted(feed.latencies_us)
    return dict(frames=frames,elapsed_s=round(wall,4),frames_per_second=round(frames/wall),
        cpu_seconds=round(cpu,4),cpu_percent_one_core=round(cpu/wall*100,2),
        loop_lag_max_ms=round(max(lags,default=0),3),
        receive_to_decision_p50_us=round(samples[int((len(samples)-1)*.5)],3),
        receive_to_decision_p99_us=round(samples[int((len(samples)-1)*.99)],3),
        receive_to_decision_samples=len(samples),queue_expired=feed.counts['rejected_backlog'],overflow=feed.counts['overflow'])


async def run(args):
    # Windows' monotonic clock may be quantized to ~16ms; use the same high-resolution
    # source for receive and owner timestamps in BOTH compared implementations.
    old_collector=baseline_module('collectors._baseline_ticker','collectors/ticker_ws.py',args.baseline)
    old_market=baseline_module('v9711_live.execution._baseline_market','v9711_live/execution/ws_market.py',args.baseline)
    old_diagnostics=baseline_module('collectors._baseline_diagnostics','collectors/ws_diagnostics.py',args.baseline)
    old_collector.ConnectionDiagnostics=old_diagnostics.ConnectionDiagnostics
    old_collector.diagnosed_connection=old_diagnostics.diagnosed_connection
    rows=[]
    for iteration in range(args.repeats):
        order=[('before',old_collector,old_market),('after',ticker_ws,ws_market)]
        if iteration%2: order.reverse()
        for label,collector,market in order:
            gc.collect()
            with patch.object(time, 'monotonic_ns', new=time.perf_counter_ns):
                result=await measure(collector,market,int(args.rate*args.seconds),0 if args.unpaced else args.rate)
            rows.append(dict(version=label,iteration=iteration+1,**result))
    print(json.dumps(dict(baseline=args.baseline,rate=args.rate,seconds=args.seconds,rows=rows,
        scope='same-process synthetic JSON receive + real in-memory owner; no TLS/network/production CPU claim'),indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline',default='9efe405')
    parser.add_argument('--rate',type=int,default=14000)
    parser.add_argument('--seconds',type=float,default=2.)
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--unpaced',action='store_true',help='saturate receive instead of throttling to target rate')
    parser.add_argument('--ingress-clocks',action='store_true',help='include opt-in per-frame clock/backlog diagnostics')
    args=parser.parse_args()
    if args.rate<=0 or args.seconds<=0 or args.repeats<1: parser.error('positive rate/seconds/repeats required')
    logging.disable(logging.CRITICAL)
    with patch.dict(os.environ,{'V9711_WS_INGRESS_CLOCKS':'1' if args.ingress_clocks else '0'}):
        asyncio.run(run(args))
