"""Real loopback TCP ingress while controlled local ready callbacks consume CPU.

The producer has its own loop/thread, like the remote collector. No live WS,
TLS, account or order calls. Busy callbacks model local scheduling contention;
this is not a measured production TLS workload or an end-to-end guarantee.
"""
import argparse
import asyncio
import json
import logging
from pathlib import Path
import sys
import tempfile
import threading
import time

from collectors import depth_wire as wire
from v9711_live.execution.ws_market import DualMarket

SECRET=b'offline-relay-isolation-secret-32-bytes!!'


async def until(predicate,seconds=5.):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(.001)


async def measure(isolated,frames,rate,callbacks,callback_ms,rounds):
    with tempfile.TemporaryDirectory() as directory:
        market=DualMarket(['XUSDT'],Path(directory)/'unused.json',book_source='relay',
            relay_options=dict(host='127.0.0.1',port=0,secret=SECRET,shards=1))
        receiver=market.depth_relay
        stop=asyncio.Event()
        serve=market._run_depth_relay_threaded if isolated else market._run_depth_relay
        task=asyncio.create_task(serve(stop))
        await until(lambda:receiver.server is not None and receiver.server.is_serving())
        ready,go,done=threading.Event(),threading.Event(),threading.Event()
        errors=[]
        async def produce():
            reader,writer=await asyncio.open_connection('127.0.0.1',receiver.port)
            try:
                challenge=await wire.read_control(reader)
                hello=dict(v=wire.VERSION,session='a'*32,shard=0,shards=1,groups=receiver.group_hash)
                proof,key=wire.keys(SECRET,challenge['nonce'],hello)
                writer.write(wire.encode(dict(hello=hello,proof=proof))+b'\n')
                await writer.drain()
                if not (await wire.read_control(reader)).get('ok'):
                    raise RuntimeError('authentication rejected')
                writer.write(wire.frame(dict(t='state',g=1,epoch=1,up=True,seq=1),key))
                await writer.drain()
                ready.set()
                while not go.is_set():
                    await asyncio.sleep(.001)
                began=time.perf_counter()
                for i in range(frames):
                    if i%8==0:
                        await asyncio.sleep(max(0.,began+i/rate-time.perf_counter()))
                    now=time.time_ns()//1000
                    row=dict(t='q',s='XUSDT',g=1,epoch=1,u=i+1,E=now//1000,T=now//1000,
                        r=now,x=now,b='1.01' if i%2 else '1.02',B='2',a='1.04',A='2',seq=i+2)
                    writer.write(wire.frame(row,key))
                    if i%8==7:
                        await writer.drain()
                await writer.drain()
                while not done.is_set():
                    await asyncio.sleep(.001)
            finally:
                writer.close()
                await writer.wait_closed()
        def producer():
            try:
                asyncio.run(produce())
            except BaseException as exc:
                errors.append(repr(exc))
        thread=threading.Thread(target=producer,name='offline-remote-relay',daemon=True)
        thread.start()
        try:
            await until(lambda:ready.is_set() or errors)
            assert not errors,errors
            go.set()
            loop=asyncio.get_running_loop()
            began,cpu=time.perf_counter(),time.process_time()
            for _ in range(rounds):
                finished=asyncio.Event()
                remaining=[callbacks]
                def busy():
                    end=time.perf_counter()+callback_ms/1000
                    while time.perf_counter()<end:
                        pass
                    remaining[0]-=1
                    if remaining[0]==0:
                        finished.set()
                for _ in range(callbacks):
                    loop.call_soon(busy)
                await finished.wait()
            await until(lambda:receiver.counts['quotes']+receiver.counts['stale_rejected']==frames)
            result=receiver.metrics()
            assert not errors,errors
            assert result['quotes']+result.get('stale_rejected',0)==frames
            assert not market.book.counts['overflow']
            return dict(mode='isolated' if isolated else 'shared',frames=frames,rate=rate,
                elapsed_s=round(time.perf_counter()-began,3),cpu_s=round(time.process_time()-cpu,3),
                fresh=result['quotes'],stale=result.get('stale_rejected',0),
                forward_p50_ms=result['forward_ms_p50'],forward_p99_ms=result['forward_ms_p99'],
                accounted_frames=result['quotes']+result.get('stale_rejected',0),
                receiver_thread=result['receiver_thread'])
        finally:
            done.set()
            go.set()
            await asyncio.to_thread(thread.join,3.)
            stop.set()
            await asyncio.wait_for(task,3.)
            assert not thread.is_alive()
            assert all(not t.is_alive() for t in market._threads)


async def run(args):
    results=[]
    for i in range(args.repeats):
        for isolated in ((False,True) if i%2==0 else (True,False)):
            row=await measure(isolated,args.frames,args.rate,args.callbacks,args.callback_ms,args.rounds)
            row['iteration']=i+1
            results.append(row)
            print(json.dumps(row),flush=True)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(dict(rows=results,scope=__doc__),indent=2)+'\n',encoding='utf-8')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--frames',type=int,default=1200)
    parser.add_argument('--rate',type=int,default=1200)
    parser.add_argument('--callbacks',type=int,default=64)
    parser.add_argument('--callback-ms',type=float,default=4.)
    parser.add_argument('--rounds',type=int,default=4)
    parser.add_argument('--repeats',type=int,default=3)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if min(args.frames,args.rate,args.callbacks,args.callback_ms,args.rounds,args.repeats)<=0:
        parser.error('positive counts required')
    logging.disable(logging.CRITICAL)
    previous=sys.getswitchinterval()
    sys.setswitchinterval(.001)
    try:
        asyncio.run(run(args))
    finally:
        sys.setswitchinterval(previous)


if __name__=='__main__':
    main()
