"""Collect Binance depth5@100ms and push bid0/ask0 to Trade over authenticated TCP.

No exchange API keys, accounts, orders, state files or per-quote disk writes.
"""
from __future__ import annotations
import argparse
import asyncio
from collections import Counter
import contextlib
import json
import logging
from pathlib import Path
import random
import signal
import time
import uuid

import websockets
from . import depth_wire as wire
from .json_codec import loads as json_loads
from .ticker_ws import DEFAULT_SYMBOLS, BOOK_SUBSCRIBE_WS_BASE, chunks, load_symbols, raw_receiver
from .ws_diagnostics import ConnectionDiagnostics, ConnectLimiter, diagnosed_connection

LOG = logging.getLogger('v9711.depth_relay.sender')
DEPTH_RELAY_DROP_RISE = 0.001


class PushChannel:
    def __init__(self, publisher, shard, *, queue_size=2048):
        self.publisher, self.shard = publisher, shard
        self.queue_size = queue_size
        self.queue = None
        self.writer = None
        self.counts = Counter()
        self.phase = 'OFFLINE'
        self.last_failure_phase = None

    def put(self, row):
        if self.queue is None:
            self.counts['offline_discarded'] += int(row['t'] == 'q')
            return
        try:
            self.queue.put_nowait(row)
            self.counts['queue_peak'] = max(self.counts['queue_peak'], self.queue.qsize())
        except asyncio.QueueFull:
            self.counts['overflow'] += 1
            self.queue = None
            self.writer.transport.abort()  # Fail closed; never silently drop a crossing then continue.
            LOG.error('relay shard=%s queue overflow; connection revoked', self.shard)

    async def _send(self, writer, key, queue):
        seq = 0
        while True:
            try:
                first = queue.get_nowait() if not queue.empty() else await asyncio.wait_for(queue.get(), .5)
            except asyncio.TimeoutError:
                first = dict(t='ping')
            rows = [first]
            while len(rows) < 64 and not queue.empty():
                rows.append(queue.get_nowait())
            output = []
            for original in rows:
                now = time.time_ns()//1000
                if original['t'] == 'q' and now-original['r'] > 150000:
                    # Keep authenticated observations in order. B separates an
                    # old snapshot from a same-bar touch; age alone is not a
                    # transport fault and must not close a healthy connection.
                    self.counts['late_sent'] += 1
                seq += 1
                output.append(wire.frame(dict(original, seq=seq, x=now), key))
            writer.write(b''.join(output))
            async with asyncio.timeout(.25):
                await writer.drain()
            self.counts['sent'] += len(rows)
            await asyncio.sleep(0)  # No timer batching; let upstream sockets drain too.

    async def run(self, host, port, secret, stop):
        retry = 1.
        while not stop.is_set():
            writer, sender, disconnected, connected = None, None, None, None
            started = time.monotonic()
            self.phase = 'TCP_CONNECT'
            try:
                reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port, limit=wire.LIMIT), 5.)
                wire.tune_socket(writer)
                self.phase = 'CHALLENGE_READ'
                LOG.info('relay TCP connected target=%s:%s shard=%s local=%s peer=%s',
                         host, port, self.shard, writer.get_extra_info('sockname'),
                         writer.get_extra_info('peername'))
                challenge = await wire.read_control(reader)
                nonce = challenge.get('nonce')
                if challenge.get('v') != wire.VERSION or not isinstance(nonce, str) or len(nonce) != 64:
                    raise ValueError('invalid relay challenge')
                hello = dict(v=wire.VERSION, session=self.publisher.session, shard=self.shard,
                    shards=len(self.publisher.channels), groups=wire.fingerprint(self.publisher.groups))
                proof, key = wire.keys(secret, nonce, hello)
                self.phase = 'AUTH_WRITE'
                writer.write(wire.encode(dict(hello=hello, proof=proof))+b'\n')
                await asyncio.wait_for(writer.drain(), 5.)
                self.phase = 'AUTH_ACK_READ'
                if (await wire.read_control(reader)).get('ok') is not True:
                    raise ValueError('relay authentication/configuration rejected')
                connected = time.monotonic()
                self.phase = 'STREAMING'
                self.writer = writer
                queue = self.queue = asyncio.Queue(self.queue_size)
                for group, symbols in enumerate(self.publisher.groups, 1):
                    if (group-1) % len(self.publisher.channels) == self.shard:
                        for symbol in symbols:
                            self.publisher._last_depth_bid.pop(symbol, None)
                for group, row in self.publisher.states.items():
                    if (group-1) % len(self.publisher.channels) == self.shard:
                        self.put(row)
                LOG.info('relay connected target=%s:%s shard=%s local=%s', host, port,
                         self.shard, writer.get_extra_info('sockname'))
                sender = asyncio.create_task(self._send(writer, key, queue))
                disconnected = asyncio.create_task(reader.read(1))
                done, _ = await asyncio.wait((sender, disconnected), return_when=asyncio.FIRST_COMPLETED)
                if sender in done:
                    await sender
                raise ConnectionError('relay receiver closed the connection')
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.counts['disconnects'] += 1
                self.last_failure_phase = self.phase
                if connected is not None and time.monotonic()-connected >= 30:
                    retry = 1.
                LOG.warning('relay shard=%s disconnected target=%s:%s stage=%s elapsed_ms=%.3f '
                            'tcp_connected=%s authenticated=%s retry=%.1fs error=%r',
                            self.shard, host, port, self.phase, (time.monotonic()-started)*1000,
                            writer is not None, connected is not None, retry, exc)
            finally:
                self.queue = self.writer = None
                pending = [task for task in (sender, disconnected) if task is not None]
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if writer is not None:
                    writer.close()
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(writer.wait_closed(), 1.)
            self.phase = 'BACKOFF'
            await asyncio.sleep(retry+random.uniform(0., .25))
            retry = min(retry*2, 30.)
        self.phase = 'STOPPED'


class Publisher:
    def __init__(self, groups, shards=2, *, queue_size=2048):
        self.groups, self.session = groups, uuid.uuid4().hex
        self.generation, self.states, self._ws_connections = {}, {}, {}
        self._last_depth_bid = {}
        self.channels = [PushChannel(self, i, queue_size=queue_size) for i in range(shards)]

    def publish(self, row):
        self.channels[(row['g']-1) % len(self.channels)].put(row)

    def publish_depth_quote(self, row):
        symbol, group = row['s'], row['g']
        channel = self.channels[(group-1) % len(self.channels)]
        bid = float(row['b'])
        previous = self._last_depth_bid.get(symbol)
        if not (bid > 0 and float(row['B']) > 0 and float(row['a']) > 0 and float(row['A']) > 0):
            self._last_depth_bid[symbol] = 0.
            channel.counts['depth_invalid_forwarded'] += 1
            self.publish(row)
            return True
        self._last_depth_bid[symbol] = bid
        if previous is None or previous <= 0:
            channel.counts['depth_baseline_forwarded'] += 1
            self.publish(row)
            return True
        if bid < previous * (1. - DEPTH_RELAY_DROP_RISE):
            channel.counts['depth_drop_forwarded'] += 1
            self.publish(row)
            return True
        channel.counts['depth_filtered'] += 1
        return False

    def group_connected(self, group):
        self.generation[group] = self.generation.get(group, 0)+1
        for symbol in self.groups[group-1]:
            self._last_depth_bid.pop(symbol, None)
        self._state(group, True, 'connected; waiting for fresh depth5')

    def group_failed(self, group, reason):
        self._state(group, False, reason[:300])

    def _state(self, group, up, reason):
        row = dict(t='state', g=group, epoch=self.generation.get(group, 0), up=up, reason=reason)
        self.states[group] = row
        self.publish(row)


async def collect_group(symbols, publisher, group, stop, limiter, *, endpoint=BOOK_SUBSCRIBE_WS_BASE,
                        startup_done=None):
    allowed, retry, traces = set(symbols), 1., set()
    while not stop.is_set():
        d = ConnectionDiagnostics('depth5@100ms', group, endpoint, True, len(symbols), publisher, traces=traces)
        try:
            async with diagnosed_connection(websockets.connect, endpoint, d, limiter,
                proxy=None, ping_interval=30, ping_timeout=20, open_timeout=15, close_timeout=3,
                compression=None, max_queue=4096) as ws:
                await asyncio.wait_for(ws.send(json.dumps(dict(method='SUBSCRIBE',
                    params=[s.lower()+'@depth5@100ms' for s in symbols], id=group))), 15.)
                recv = raw_receiver(ws)
                d.stage('SUBSCRIBE_SENT')
                if startup_done is not None:
                    startup_done.set()
                while not stop.is_set():
                    d.phase = 'RECEIVING'
                    raw = await recv()
                    received_ns, received_us = time.monotonic_ns(), time.time_ns()//1000
                    d.wire(received_ns)
                    d.phase = 'PARSING'
                    message = json_loads(raw)
                    if not isinstance(message, dict):
                        raise ValueError('depth5 response must be an object')
                    if 'code' in message or 'error' in message:
                        raise ValueError('depth5 subscription error: '+str(message)[:300])
                    if message.get('id') == group and 'result' in message:
                        if message['result'] is not None:
                            raise ValueError('unexpected depth5 SUBSCRIBE result')
                        d.acked = True
                        d.stage('SUBSCRIBE_ACK')
                        continue
                    row = wire.depth5_quote(message, allowed, group, publisher.generation[group], received_us)
                    if row is not None:
                        publisher.publish_depth_quote(row)
                        if float(row['b']) > 0 and float(row['B']) > 0:
                            d.valid(received_ns)
                    if d.raw_count % 64 == 0:
                        await asyncio.sleep(0)
        except asyncio.CancelledError:
            if startup_done is not None:
                startup_done.set()
            raise
        except Exception as exc:
            if startup_done is not None:
                startup_done.set()
            if d.connected is not None and time.monotonic()-d.connected >= 30:
                retry = 1.
            d.failure(exc)
            delay = retry+(group-1)/32+random.uniform(0., .25)
            d.stage('RECONNECTING', retry_seconds=delay)
            await asyncio.sleep(delay)
            retry = min(retry*2, 30.)


async def run(args):
    groups = list(chunks(load_symbols(args.symbols_file), args.group_size))
    publisher, stop, limiter = Publisher(groups, args.shards), asyncio.Event(), ConnectLimiter()
    secret = wire.secret_from_env(args.secret_file)
    loop = asyncio.get_running_loop()
    exit_reason = 'stop_requested'
    def request_stop(sig):
        nonlocal exit_reason
        if not stop.is_set():
            exit_reason = 'signal:'+signal.Signals(sig).name
            LOG.info('depth relay stop requested reason=%s', exit_reason)
            stop.set()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, request_stop, sig)
    tasks = [asyncio.create_task(channel.run(args.target, args.port, secret, stop),
                                name=f'depth-relay-shard-{channel.shard}') for channel in publisher.channels]
    async def start_groups():
        for index, group in enumerate(groups, 1):
            if stop.is_set():
                break
            startup_done = asyncio.Event()
            tasks.append(asyncio.create_task(collect_group(group, publisher, index, stop, limiter,
                                                          startup_done=startup_done),
                                             name=f'depth5-group-{index}'))
            try:
                await asyncio.wait_for(startup_done.wait(), 35.)
            except asyncio.TimeoutError:
                LOG.error('depth5 group=%s startup exceeded 35s; continuing later groups',index)
            await asyncio.sleep(1.)
    startup = asyncio.create_task(start_groups(), name='depth5-startup')
    LOG.info('depth5 relay target=%s:%s symbols=%s upstream_groups=%s shards=%s',
             args.target, args.port, sum(map(len, groups)), len(groups), args.shards)
    try:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), 5.)
            except asyncio.TimeoutError:
                LOG.info('relay statistics channels=%s', [dict(c.counts, shard=c.shard,
                    queue=c.queue.qsize() if c.queue else 0, connected=c.queue is not None,
                    phase=c.phase, last_failure_phase=c.last_failure_phase) for c in publisher.channels])
            if stop.is_set():
                break
            if startup.done():
                if startup.cancelled():
                    raise RuntimeError('depth5-startup cancelled unexpectedly')
                startup.result()
            for task in tasks:
                if task.done():
                    if task.cancelled():
                        raise RuntimeError(f'{task.get_name()} cancelled unexpectedly')
                    if task.exception() is not None:
                        raise RuntimeError(f'{task.get_name()} failed') from task.exception()
                    task.result()
                    raise RuntimeError(f'{task.get_name()} exited unexpectedly')
    except asyncio.CancelledError:
        exit_reason = 'main_task_cancelled'
        raise
    except BaseException as exc:
        exit_reason = 'unhandled_exception:'+type(exc).__name__
        LOG.exception('depth relay fatal error; cancelling collectors')
        raise
    finally:
        LOG.info('depth relay stopping reason=%s', exit_reason)
        stop.set()
        startup.cancel()
        await asyncio.gather(startup, return_exceptions=True)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        LOG.info('depth relay stopped reason=%s', exit_reason)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--target', default='10.7.0.16')
    parser.add_argument('--port', type=int, default=wire.PORT)
    parser.add_argument('--symbols-file', type=Path, default=DEFAULT_SYMBOLS)
    parser.add_argument('--group-size', type=int, default=50)
    parser.add_argument('--shards', type=int, default=2)
    parser.add_argument('--secret-file', type=Path)
    args = parser.parse_args()
    if not wire.relay_address(args.target) or not 0 < args.port < 65536:
        parser.error('target must be a private/loopback or public unicast literal IP and port 1..65535')
    if not 1 <= args.group_size <= 100 or not 1 <= args.shards <= 8:
        parser.error('group-size 1..100 and shards 1..8 required; match the Trade grouping')
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
