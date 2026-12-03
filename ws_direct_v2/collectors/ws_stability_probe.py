"""Read-only WS stability probe: raw recv vs production consumer + DummyState.

No account, strategy, QuoteQueue, production state writer or order client is used.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import ipaddress
import json
import logging
import math
import random
import signal
import socket
import time
from collections import Counter, deque
from pathlib import Path
from urllib.parse import urlsplit

import websockets

from . import ticker_ws
from .ws_diagnostics import ConnectionDiagnostics, ConnectLimiter, diagnosed_connection


def emit(**row):
    print(json.dumps(dict(utc=ticker_ws.utc_now(), **row), ensure_ascii=False, default=str), flush=True)


def percentiles(values):
    ordered = sorted(values)
    return {f'p{n}': round(ordered[int((len(ordered)-1)*n/100)], 3) if ordered else None
            for n in (50, 95, 99)} | {'max': round(ordered[-1], 3) if ordered else None}


def endpoint_for(stream, subscribe_mode):
    if stream == 'bookTicker':
        return ticker_ws.BOOK_SUBSCRIBE_WS_BASE if subscribe_mode == 'subscribe' else ticker_ws.BOOK_WS_BASE
    return ticker_ws.MARKET_SUBSCRIBE_WS_BASE if subscribe_mode == 'subscribe' else ticker_ws.WS_BASE


def connection_options(endpoint, peer_ip):
    if not peer_ip:
        return {}
    # URL retains HTTP Host. TLS retains the original hostname and normal verification.
    return dict(host=str(ipaddress.ip_address(peer_ip)), server_hostname=urlsplit(endpoint).hostname)


def build_groups(symbols, size, count, start=1):
    groups = list(ticker_ws.chunks(symbols, size))[start-1:start-1+count]
    if len(groups) != count:
        raise ValueError(f'requested {count} disjoint groups from group {start}, only {len(groups)} available')
    return groups


class DummyState:
    """Receives the production parser callback without strategy, files or queues."""
    def __init__(self):
        self.generation = {}
        self._ws_connections = {}
        self._ws_loop_lag_ms = 0.
        self._last_wire_ns = 0
        self.closed_raw = self.valid = 0
        self.seen = set()
        self.last_receive = None
        self.max_gap_ms = 0.
        self.delays = deque(maxlen=4096)
        self.negative_delays = 0
        self.errors = []
        self.current_peer = None
        self.per_ip = {}
        self.subscribe_mode = 'subscribe'

    def group_connected(self, group):
        self.generation[group] = self.generation.get(group, 0)+1

    def group_received(self, group):
        pass

    def group_failed(self, group, reason):
        self.errors.append(reason)
        del self.errors[:-8]

    def observe(self, symbol, stamp):
        now = time.monotonic()
        self.valid += 1
        self.seen.add(symbol)
        if self.last_receive is not None:
            self.max_gap_ms = max(self.max_gap_ms, (now-self.last_receive)*1000)
        self.last_receive = now
        delay = time.time()*1000-stamp
        self.delays.append(delay)
        if delay < 0:
            self.negative_delays += 1
        if self.current_peer in self.per_ip:
            row = self.per_ip[self.current_peer]
            row['delay_sample'].append(delay)
            row['valid_messages'] += 1
            row['negative_delay_count'] += int(delay < 0)
        return True

    def update(self, symbol, price, stamp, *, event_time_ms=None, **kwargs):
        try:
            value = float(price)
        except (ValueError, TypeError):
            return False
        return math.isfinite(value) and value > 0 and self.observe(symbol, event_time_ms or stamp)

    def update_book(self, symbol, bid, quantity, stamp, update_id, *, event_time_ms=None, **kwargs):
        try:
            price, qty = float(bid), float(quantity)
        except (ValueError, TypeError):
            return False
        return all(math.isfinite(v) and v > 0 for v in (price, qty)) and self.observe(symbol, event_time_ms or stamp)

    def event(self, row):
        peer = row.get('peer')
        key = str(peer[0]) if isinstance(peer, (list, tuple)) and peer else 'unconnected'
        stats = self.per_ip.setdefault(key, dict(attempts=0, disconnects=0, requested_stops=0,
            acknowledged=0, errors=Counter(), lifetimes=[], delay_sample=deque(maxlen=8192),
            valid_messages=0, negative_delay_count=0))
        if row['phase'] == 'HANDSHAKE_COMPLETE':
            self.current_peer = key
            stats['attempts'] += 1
        elif row['phase'] == 'SUBSCRIBE_ACK':
            stats['acknowledged'] += 1
        elif row['phase'] == 'DISCONNECTED':
            self.closed_raw += row['raw_messages']
            if key == 'unconnected':
                stats['attempts'] += 1
            requested = row['classification'] == 'task_cancelled'
            stats['requested_stops' if requested else 'disconnects'] += 1
            if not requested:
                stats['errors'][row['classification']] += 1
            if row['connected_seconds'] is not None:
                stats['lifetimes'].append(row['connected_seconds'])
        elif row['phase'] == 'STOPPED':
            self.closed_raw += row['raw_messages']
            stats['requested_stops'] += 1
            if row['connected_seconds'] is not None:
                stats['lifetimes'].append(row['connected_seconds'])
        emit(**row)

    def summary(self, seconds):
        output = {}
        for ip, row in self.per_ip.items():
            life = row['lifetimes']
            connected = sum(life)
            output[ip] = {k: v for k, v in row.items() if k not in ('lifetimes', 'delay_sample')}
            output[ip].update(lifetime_min_s=min(life) if life else None,
                lifetime_mean_s=sum(life)/len(life) if life else None,
                lifetime_max_s=max(life) if life else None,
                disconnects_per_observation_hour=row['disconnects']*3600/seconds,
                disconnects_per_connected_hour=row['disconnects']*3600/connected if connected else None,
                subscription_success_rate=(row['acknowledged']/row['attempts']
                    if row['attempts'] and self.subscribe_mode == 'subscribe' else None),
                event_delay_ms_sample=percentiles(row['delay_sample']))
        return output


async def raw_receiver(symbols, state, args, stop, group, limiter):
    allowed, traces, retry = set(symbols), set(), 1.
    while not stop.is_set():
        d = ConnectionDiagnostics(args.stream, group, args.endpoint,
            args.subscribe_mode == 'subscribe', len(symbols), state, state.event, traces)
        try:
            url = args.endpoint if d.subscribe else ticker_ws.stream_url(symbols, args.endpoint, args.stream)
            async with diagnosed_connection(websockets.connect, url, d, limiter, proxy=None,
                ping_interval=args.ping_interval, ping_timeout=args.ping_timeout, open_timeout=15,
                close_timeout=3, max_queue=4096, compression=None,
                **connection_options(args.endpoint, args.peer_ip)) as ws:
                if d.subscribe:
                    await ws.send(json.dumps(dict(method='SUBSCRIBE',
                        params=[f'{s.lower()}@{args.stream}' for s in symbols], id=group)))
                    d.stage('SUBSCRIBE_SENT')
                while not stop.is_set():
                    if d.raw_count and d.raw_count % 64 == 0:
                        await asyncio.sleep(0)
                    d.phase = 'RECEIVING'
                    raw = await ws.recv()
                    wire_ns = time.monotonic_ns()
                    d.wire(wire_ns)
                    d.phase = 'PARSING'
                    msg = json.loads(raw)
                    if not isinstance(msg, dict):
                        continue
                    if 'code' in msg or 'error' in msg:
                        raise ValueError(f'subscription error: {msg}')
                    if msg.get('id') == group and 'result' in msg:
                        if msg['result'] is not None:
                            raise ValueError(f'unexpected SUBSCRIBE result={msg["result"]}')
                        d.acked = True
                        d.stage('SUBSCRIBE_ACK')
                        continue
                    data = msg.get('data', msg)
                    if not isinstance(data, dict) or data.get('e') != args.stream or data.get('s') not in allowed or data.get('st', 1) != 1:
                        continue
                    stamp = data.get('T', data.get('E', 0))
                    if args.stream == 'bookTicker':
                        ok = state.update_book(data['s'], data.get('b'), data.get('B'), stamp,
                            data.get('u'), event_time_ms=data.get('E'))
                    else:
                        ok = state.update(data['s'], data.get('p'), stamp, event_time_ms=data.get('E'))
                    if ok:
                        d.valid(wire_ns)
        except asyncio.CancelledError:
            raise
        except Exception:
            if d.connected is not None and time.monotonic()-d.connected >= ticker_ws.STABLE_CONNECTION_SECONDS:
                retry = 1.
            slot = ((group-1)*2+int(args.stream != 'bookTicker')) % 32
            delay = retry+slot/32+random.uniform(0., .25)
            d.stage('RECONNECTING', retry_seconds=delay)
            await asyncio.sleep(delay)
            retry = min(retry*2, 30.)


async def run(args):
    symbols = ticker_ws.load_symbols(args.symbols_file)
    groups = build_groups(symbols, args.group_size, args.group_count, args.start_group)
    host = urlsplit(args.endpoint).hostname
    resolved = sorted({r[4][0] for r in await asyncio.get_running_loop().getaddrinfo(host,
                       urlsplit(args.endpoint).port or 443, family=socket.AF_INET, type=socket.SOCK_STREAM)})
    emit(phase='START', mode=args.mode, stream=args.stream, endpoint=args.endpoint,
        subscribe_mode=args.subscribe_mode, group_sizes=[len(g) for g in groups],
        group_symbols=groups, dns_ipv4=resolved, peer_ip=args.peer_ip,
        ping_interval=args.ping_interval, ping_timeout=args.ping_timeout,
        websockets=websockets.__version__, seconds=args.seconds, note='read-only; delay depends on wall-clock synchronization')
    if args.resolve_only:
        return
    stop, limiter = asyncio.Event(), ConnectLimiter()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError, RuntimeError):
            loop.add_signal_handler(sig, stop.set)
    states = [DummyState() for _ in groups]
    for state in states:
        state.subscribe_mode = args.subscribe_mode
    tasks = []
    for group, (symbols, state) in enumerate(zip(groups, states), args.start_group):
        if args.mode == 'raw':
            task = raw_receiver(symbols, state, args, stop, group, limiter)
        else:
            task = ticker_ws.consume_group(symbols, state, base=args.endpoint, stream_kind=args.stream,
                ping_interval=args.ping_interval, ping_timeout=args.ping_timeout, read_timeout=None,
                reconnect_before=None, stop=stop, group_index=group,
                subscribe=args.subscribe_mode == 'subscribe', diagnostic_observer=state.event,
                connect_kwargs=connection_options(args.endpoint, args.peer_ip), connect_limiter=limiter)
        tasks.append(asyncio.create_task(task))
    began, cpu_start, last, counts = time.monotonic(), time.process_time(), time.monotonic(), [0]*len(states)
    lag_max, requested_stop = 0., False
    try:
        while not stop.is_set() and time.monotonic()-began < args.seconds:
            expected = time.monotonic()+.1
            try:
                await asyncio.wait_for(stop.wait(), min(.1, args.seconds-(time.monotonic()-began)))
            except asyncio.TimeoutError:
                pass
            now = time.monotonic()
            lag_max = max(lag_max, max(0., now-expected)*1000)
            for state in states:
                state._ws_loop_lag_ms = lag_max
            if now-last >= 5:
                for i, state in enumerate(states):
                    d = next(iter(state._ws_connections.values()), None)
                    if d is not None:
                        total_raw = state.closed_raw + (0 if d.failure_recorded else d.raw_count)
                        emit(phase='STATS', **d.snapshot(), total_messages=total_raw,
                             messages_per_second=(total_raw-counts[i])/(now-last),
                             event_delay_ms_sample=percentiles(state.delays), negative_delay_count=state.negative_delays,
                             max_receive_gap_ms=d.max_wire_gap_ns/1e6,
                             max_valid_receive_gap_ms=state.max_gap_ms, symbols_with_data=len(state.seen),
                             disconnect_count=sum(row['disconnects'] for row in state.per_ip.values()))
                        counts[i] = total_raw
                        d.max_wire_gap_ns = 0
                        state.delays.clear()
                        state.max_gap_ms = 0.
                last, lag_max = now, 0.
            for task in tasks:
                if task.done() and not task.cancelled():
                    error = task.exception()
                    if error is not None:
                        raise error
        requested_stop = True  # Observation deadline or an explicit SIGINT/SIGTERM.
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.monotonic()-began
        emit(phase='SUMMARY', observation_seconds=elapsed,
            cpu_seconds=time.process_time()-cpu_start, cpu_percent_one_core=(time.process_time()-cpu_start)/elapsed*100,
            groups=[dict(group=i, total_valid=state.valid, per_ip=state.summary(elapsed))
                    for i, state in enumerate(states, args.start_group)],
            requested_stop=requested_stop, percentiles='bounded recent samples; final per-IP <=8192 events')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stream', choices=('bookTicker', 'aggTrade'), default='bookTicker')
    parser.add_argument('--mode', choices=('raw', 'consumer'), default='consumer')
    parser.add_argument('--endpoint')
    parser.add_argument('--symbols-file', type=Path, default=ticker_ws.DEFAULT_SYMBOLS)
    parser.add_argument('--group-size', type=int, default=50)
    parser.add_argument('--group-count', type=int, default=1)
    parser.add_argument('--start-group', type=int, default=1)
    parser.add_argument('--seconds', type=float, default=600)
    parser.add_argument('--subscribe-mode', choices=('subscribe', 'url'), default='subscribe')
    parser.add_argument('--peer-ip')
    parser.add_argument('--resolve-only', action='store_true')
    parser.add_argument('--ping-interval', type=float, default=30)
    parser.add_argument('--ping-timeout', type=float, default=20)
    args = parser.parse_args()
    if not 1 <= args.group_size <= 1024 or not 1 <= args.group_count <= 32 or args.start_group < 1 or args.seconds <= 0:
        parser.error('positive seconds/start-group required; group-size 1..1024; group-count 1..32')
    if args.ping_interval <= 0 or args.ping_timeout <= 0:
        parser.error('ping interval and timeout must be positive')
    if args.peer_ip:
        try:
            ipaddress.ip_address(args.peer_ip)
        except ValueError:
            parser.error('--peer-ip must be a literal IP')
    args.endpoint = args.endpoint or endpoint_for(args.stream, args.subscribe_mode)
    parsed = urlsplit(args.endpoint)
    if parsed.scheme not in ('ws', 'wss') or not parsed.hostname or parsed.query:
        parser.error('endpoint must be ws(s) base without query; URL mode appends stream names')
    if parsed.hostname == 'fstream.binance.com':
        expected = '/public/' if args.stream == 'bookTicker' else '/market/'
        if not parsed.path.startswith(expected):
            parser.error(f'{args.stream} requires {expected} route')
        mode_path = 'ws' if args.subscribe_mode == 'subscribe' else 'stream'
        if parsed.path.rstrip('/').split('/')[-1] != mode_path:
            parser.error(f'use {expected}{mode_path} with selected subscribe mode')
    logging.basicConfig(level=logging.WARNING, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    try:
        asyncio.run(run(args))
    except (ValueError, OSError) as exc:
        parser.exit(1, str(exc)+'\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
