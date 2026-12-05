"""Read-only depth relay sink using the real Trade ingress/owner, without trading."""
import argparse
import asyncio
import contextlib
import json
import logging
import os
from pathlib import Path
import signal
import time

from collectors import depth_wire as wire
from collectors.ticker_ws import load_symbols
from v9711_live import config as cfg
from v9711_live.execution.ws_market import DualMarket


async def run(args):
    market=DualMarket(load_symbols(args.symbols_file),cfg.PRICE_FILE,book_source='relay',relay_group_size=args.group_size,
        relay_options=dict(host=args.bind,port=args.port,secret=wire.secret_from_env(args.secret_file),shards=args.shards,
            allowed_peers=args.allow_peer if args.allow_peer is not None else os.environ.get('V9711_DEPTH_RELAY_ALLOWED_PEERS','')))
    stop=asyncio.Event()
    loop=asyncio.get_running_loop()
    for sig in (signal.SIGINT,signal.SIGTERM):
        with contextlib.suppress(NotImplementedError,RuntimeError):
            loop.add_signal_handler(sig,stop.set)
    receiver=asyncio.create_task(market.depth_relay.run(stop))
    began,last=time.monotonic(),0.
    try:
        while not stop.is_set() and time.monotonic()-began < args.seconds:
            for _ in range(512):
                if market.events.empty():
                    break
                market.decide(market.events.get_nowait(),lambda tick:None)
            if receiver.done():
                await receiver
                raise RuntimeError('relay listener stopped')
            now=time.monotonic()
            if now-last >= 5:
                print(json.dumps(dict(phase='STATS',read_only=True,
                    **market.depth_relay.metrics(),book_received=market.book.counts['received'],
                    book_decided=market.book.counts['decided'],queue=market.events.qsize()),ensure_ascii=False),flush=True)
                last=now
            await asyncio.sleep(.001)
    finally:
        stop.set()
        await receiver
        print(json.dumps(dict(phase='SUMMARY',read_only=True,**market.depth_relay.metrics()),ensure_ascii=False),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bind',default='10.7.0.16')
    parser.add_argument('--port',type=int,default=wire.PORT)
    parser.add_argument('--shards',type=int,default=2)
    parser.add_argument('--symbols-file',type=Path,default=cfg.SYMBOLS_FILE)
    parser.add_argument('--group-size',type=int,default=50)
    parser.add_argument('--seconds',type=float,default=120)
    parser.add_argument('--secret-file')
    parser.add_argument('--allow-peer',action='append',
        help='Exact permitted source IP; repeat for multiple peers. Overrides V9711_DEPTH_RELAY_ALLOWED_PEERS.')
    args=parser.parse_args()
    if args.seconds <= 0:
        parser.error('--seconds must be positive')
    logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__=='__main__':
    raise SystemExit(main())
