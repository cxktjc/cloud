#!/usr/bin/env python3
"""High-frequency Binance USD-M aggTrade snapshot writer for v9711.

The strategy still consumes one atomic local JSON file. This process replaces
periodic REST ticker probes with Binance public WebSocket aggTrade streams,
subscribes only to the symbols in config/symbols.txt, and publishes a coalesced
snapshot every 100ms by default. Signal deduplicates unchanged price content,
so this does not force a full model evaluation on every heartbeat.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import os
import random
import signal
import tempfile
import time
import inspect
from functools import partial
from contextlib import AsyncExitStack
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import websockets
from websockets.exceptions import ConnectionClosed

from . import binance_network
from .json_codec import loads as json_loads
from .ws_diagnostics import ConnectionDiagnostics, diagnosed_connection, RECEIVE_SLICE_SECONDS
from v9711_live import config as live_cfg

LOG = logging.getLogger("v9711.ticker_ws")
DEPLOY_ROOT = Path(os.environ.get("V9711_DEPLOY_ROOT", str(Path(__file__).resolve().parents[1]))).expanduser().resolve()
DEFAULT_SYMBOLS = DEPLOY_ROOT / "config" / "symbols.txt"
DEFAULT_OUTPUT = DEPLOY_ROOT / "var" / "binance_ticker_price" / "latest.json"
WS_BASE = "wss://fstream.binance.com/market/stream"
BOOK_WS_BASE = "wss://fstream.binance.com/public/stream"
BOOK_COMBINED_WS_BASE = "wss://fstream.binance.com/stream"
DEFAULT_WS_BASES = (WS_BASE, BOOK_WS_BASE, "wss://fstream.binance.com/stream")
BOOK_SUBSCRIBE_WS_BASE = 'wss://fstream.binance.com/public/ws'
MARKET_SUBSCRIBE_WS_BASE = 'wss://fstream.binance.com/market/ws'
FIRST_DATA_TIMEOUT = 15.0
MAX_SILENCE_SECONDS = 30.0
STABLE_CONNECTION_SECONDS = 30.0


def endpoint_candidates(base: str, stream_kind='aggTrade', *, subscribe=False) -> tuple[str, ...]:
    """Normalize known Binance routes without crossing public/market families."""
    if stream_kind == 'bookTicker' and base in (BOOK_WS_BASE, BOOK_SUBSCRIBE_WS_BASE, BOOK_COMBINED_WS_BASE):
        return (BOOK_SUBSCRIBE_WS_BASE if subscribe else BOOK_WS_BASE,)
    if stream_kind == 'aggTrade' and base in (WS_BASE, MARKET_SUBSCRIBE_WS_BASE):
        return (MARKET_SUBSCRIBE_WS_BASE if subscribe else WS_BASE,)
    return (base,)



def atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
    finally:
        try:
            os.unlink(name)
        except FileNotFoundError:
            pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_symbols(path: Path) -> list[str]:
    if not path.is_file():
        raise RuntimeError(f"symbols file does not exist: {path}")
    symbols = sorted({line.strip().upper() for line in path.read_text(encoding="utf-8").splitlines()
                      if line.strip() and not line.lstrip().startswith("#")})
    if not symbols:
        raise RuntimeError(f"symbols file is empty: {path}")
    for symbol in symbols:
        # Binance has listed non-ASCII symbol names; preserve them. Only
        # reject characters that would corrupt a combined-stream name.
        if any(ch.isspace() or ch in "/@" for ch in symbol):
            raise ValueError(f"invalid Binance symbol in {path}: {symbol!r}")
    return symbols


def chunks(items: list[str], size: int):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def stream_url(symbols: list[str], base: str, stream_kind='aggTrade') -> str:
    streams = "/".join(f"{symbol.lower()}@{stream_kind}" for symbol in symbols)
    return f"{base}?{urlencode({'streams': streams})}"


class SnapshotState:
    def __init__(self, symbols: list[str], output: Path, heartbeat: float, total_groups: int) -> None:
        self.symbols = tuple(symbols)
        self.allowed = set(symbols)
        self.output = output
        self.heartbeat = max(0.2, float(heartbeat))
        self.total_groups = max(1, int(total_groups))
        self.ready_groups: set[int] = set()
        self.group_errors: dict[int, str] = {}
        self.group_received_mono: dict[int, float] = {}
        self.group_received_epoch: dict[int, float] = {}
        self.prices: dict[str, dict[str, Any]] = {}
        self.dirty = False
        self.sequence = 0
        self.last_publish = 0.0
        self.last_publish_mono = 0.0
        self.last_write_mono = 0.0
        self.last_error = ""
        self.started = time.time()
        self._write("starting", error="")

    def update(self, symbol: str, price: str, exchange_time_ms: int, *,
               event_time_ms: int | None = None, trade_qty: str | None = None) -> bool:
        symbol = symbol.upper()
        if symbol not in self.allowed:
            return False
        try:
            number = float(price)
            stamp = int(exchange_time_ms)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(number) or number <= 0 or stamp <= 0:
            return False
        previous = self.prices.get(symbol)
        row = {"price": str(price), "exchange_time_ms": stamp}
        if previous == row:
            return True
        self.prices[symbol] = row
        self.dirty = True
        return True

    def _write(self, status: str, *, error: str = "") -> None:
        now = time.time()
        self.last_write_mono = time.monotonic()
        if status == "ok":
            self.last_error = ""
            self.sequence += 1
            # A file heartbeat is not a market-data receipt. Use the oldest
            # group's actual accepted message time; silence cannot renew TTL.
            self.last_publish = min(self.group_received_epoch.values())
            self.last_publish_mono = min(self.group_received_mono.values())
        payload = {
            "schema_version": 1,
            "source": "binance_futures_aggtrade_ws",
            "status": status,
            "sequence": self.sequence,
            "updated_at_utc": utc_now(),
            "last_success_epoch": self.last_publish if self.last_publish > 0 else None,
            "last_success_at_utc": (datetime.fromtimestamp(self.last_publish, timezone.utc).isoformat()
                                     if self.last_publish > 0 else None),
            "interval_seconds": 0.0,
            "consecutive_errors": 0 if status == "ok" else 1,
            "error": error,
            "count": len(self.prices),
            "prices": dict(self.prices),
            "groups_ready": len(self.ready_groups),
            "groups_total": self.total_groups,
            "group_errors": dict(self.group_errors),
        }
        atomic_json(self.output, payload)

    def group_connected(self, group_index: int) -> None:
        # Transport handshake alone does not establish data readiness.
        self.ready_groups.discard(int(group_index))
        self.group_received_mono.pop(int(group_index), None)
        self.group_received_epoch.pop(int(group_index), None)
        self.dirty = True

    def group_received(self, group_index: int) -> None:
        group_index = int(group_index)
        self.ready_groups.add(group_index)
        self.group_errors.pop(group_index, None)
        self.group_received_mono[group_index] = time.monotonic()
        self.group_received_epoch[group_index] = time.time()
        self.dirty = True

    def group_failed(self, group_index: int, message: str) -> None:
        self.ready_groups.discard(int(group_index))
        self.group_errors[int(group_index)] = str(message)[:500]
        self.last_error = self.group_errors[int(group_index)]
        try:
            self._write("error", error=self.last_error)
        except OSError:
            LOG.exception("failed to publish ticker error state")

    def _current_status(self) -> str:
        if not self.prices:
            return "starting"
        if len(self.ready_groups) < self.total_groups or self.group_errors:
            return "error"
        if any(time.monotonic() - receipt > MAX_SILENCE_SECONDS
               for receipt in self.group_received_mono.values()):
            return "error"
        return "ok"

    def publish_if_due(self, force: bool = False) -> bool:
        now = time.monotonic()
        if not force and not self.dirty and now - self.last_write_mono < self.heartbeat:
            return False
        status = self._current_status()
        self._write(status, error=self.last_error)
        self.dirty = False
        return status == "ok"


def raw_receiver(socket):
    """Bind bytes-mode recv once per connection, off the frame loop."""
    recv = socket.recv
    try:
        supports_decode = 'decode' in inspect.signature(recv).parameters
    except (TypeError, ValueError):
        supports_decode = True
    return partial(recv, decode=False) if supports_decode else recv


async def consume_group(
    group: list[str], state: SnapshotState, *, base: str, ping_interval: float,
    ping_timeout: float, read_timeout: float | None, reconnect_before: float | None,
    stop: asyncio.Event, group_index: int, stream_kind='aggTrade', subscribe=False,
    startup_done: asyncio.Event | None = None, diagnostic_observer=None,
    connect_kwargs=None, connect_limiter=None, retry_jitter=.25, max_queue=4096,
    subscriptions=None,
) -> None:
    if subscriptions is not None and not subscribe:
        raise ValueError('dynamic subscriptions require SUBSCRIBE transport')
    retry = 1.0
    endpoints = endpoint_candidates(base, stream_kind, subscribe=subscribe)
    endpoint_index = 0
    allowed = set(group) if subscriptions is None else set()
    load = getattr(state, '_socket_load', None) if subscriptions is not None else None
    traces = set()
    while not stop.is_set():
        if subscriptions is not None:
            await subscriptions.wait_nonempty()  # No startup universe subscription or polling.
            if stop.is_set():
                break
        started = time.monotonic()
        selected_base = endpoints[endpoint_index % len(endpoints)]
        received = False
        connected_at = None
        raw_count = valid_count = 0
        symbol_count = len(group) if subscriptions is None else len(subscriptions.desired)
        diagnostic = ConnectionDiagnostics(stream_kind, group_index, selected_base,
            subscribe, symbol_count, state, diagnostic_observer, traces)
        try:
            url = selected_base if subscribe else stream_url(group, selected_base, stream_kind)
            LOG.info("market stream=%s group=%s connecting symbols=%s endpoint=%s proxy=disabled/direct subscription=%s",
                     stream_kind, group_index, symbol_count, selected_base, 'SUBSCRIBE' if subscribe else 'URL')
            options = dict(binance_network.websocket_connect_kwargs(), **(connect_kwargs or {}))
            options['proxy'] = None
            async with diagnosed_connection(websockets.connect,
                url, diagnostic, connect_limiter, ping_interval=ping_interval, ping_timeout=ping_timeout,
                open_timeout=15, close_timeout=3, max_queue=max_queue, compression=None,
                **options,
            ) as socket, AsyncExitStack() as subscription_stack:
                LOG.info("market group=%s handshake complete; waiting for first valid %s endpoint=%s proxy=disabled/direct",
                         group_index, stream_kind, selected_base)
                connected_at = time.monotonic()
                recv = raw_receiver(socket)
                last_data_at = connected_at
                subscription_session = None
                if subscriptions is not None:
                    allowed.clear()
                    subscription_session = await subscription_stack.enter_async_context(
                        subscriptions.session(socket, allowed, stream_kind, group_index))
                    diagnostic.stage('SUBSCRIBE_SENT')
                elif subscribe:
                    await asyncio.wait_for(socket.send(json.dumps(dict(method='SUBSCRIBE',
                        params=[f'{symbol.lower()}@{stream_kind}' for symbol in group], id=group_index))),
                        timeout=FIRST_DATA_TIMEOUT)
                    LOG.info("market stream=%s group=%s SUBSCRIBE sent symbols=%d id=%s endpoint=%s",
                             stream_kind, group_index, len(group), group_index, selected_base)
                    diagnostic.stage('SUBSCRIBE_SENT')
                if startup_done is not None:
                    startup_done.set()  # Handshake + subscription send; not market-data readiness.
                valid_count = 0
                raw_count = 0
                rejected = {}
                check_future_timestamp = getattr(state, 'market_ingress', None) is not True
                def reject(reason):
                    rejected[reason] = rejected.get(reason, 0) + 1
                slice_clock = time.perf_counter
                yield_deadline = slice_clock()+RECEIVE_SLICE_SECONDS
                mark_group_receipt = getattr(state, 'group_received_in_update', False) is not True
                track_silence = read_timeout is not None
                while not stop.is_set():
                    # update() records the receipt on the trade market path.
                    # The time budget remains checked on every frame so a costly
                    # callback yields promptly; the 64-frame cap remains a hard
                    # bound for cheap bursts.
                    if raw_count and (raw_count % 64 == 0 or slice_clock() >= yield_deadline):
                        await asyncio.sleep(0)
                        if stop.is_set():
                            break
                        yield_deadline = slice_clock()+RECEIVE_SLICE_SECONDS
                    now_mono = time.monotonic() if reconnect_before is not None or read_timeout is not None else None
                    if reconnect_before is not None and now_mono - connected_at >= reconnect_before:
                        diagnostic.stage('SCHEDULED_RECONNECT')
                        state.group_failed(group_index, "scheduled reconnect")
                        break
                    if read_timeout is None:
                        # Trade: a quiet market is not a transport failure. The feed
                        # checks quote age separately; shutdown cancels this task.
                        diagnostic.phase = 'RECEIVING'
                        raw = await recv()
                    else:
                        deadline = (last_data_at + min(read_timeout, MAX_SILENCE_SECONDS)
                                    if received else connected_at + FIRST_DATA_TIMEOUT)
                        remaining = deadline - now_mono
                        if remaining <= 0:
                            raise TimeoutError(f"no valid {stream_kind}; received_messages={raw_count} valid={valid_count} rejected={rejected}")
                        try:
                            diagnostic.phase = 'RECEIVING'
                            if hasattr(asyncio, 'timeout'):
                                # Python 3.11+: avoid creating a separate Task for
                                # every frame on high-rate bookTicker connections.
                                async with asyncio.timeout(remaining):
                                    raw = await recv()
                            else:
                                raw = await asyncio.wait_for(recv(), timeout=remaining)
                        except asyncio.TimeoutError as exc:
                            raise TimeoutError(
                                f"no valid {stream_kind}; endpoint={selected_base} received_messages={raw_count} "
                                f"valid={valid_count} rejected={rejected} waiting_for={'next_data' if received else 'first_data'}") from exc
                    wire_ns = time.monotonic_ns()  # Application recv return, not NIC/TCP arrival.
                    raw_count += 1
                    diagnostic.wire(wire_ns)
                    diagnostic.phase = 'PARSING'
                    message = json_loads(raw)
                    parsed_ns = time.monotonic_ns() if load and raw_count % 128 == 0 else 0
                    if not isinstance(message, dict):
                        raise ValueError("expected JSON object from combined stream")
                    data = message.get("data", message)
                    if "code" in message:
                        raise ValueError(f"subscription error code={message.get('code')} msg={str(message.get('msg'))[:200]}")
                    if (subscription_session is not None and 'result' in message
                            and subscription_session.acknowledge(message)):
                        diagnostic.acked = True
                        diagnostic.stage('SUBSCRIBE_ACK')
                        continue
                    if subscription_session is None and subscribe and message.get('id') == group_index and 'result' in message:
                        if message['result'] is not None:
                            raise ValueError(f"unexpected SUBSCRIBE result={str(message['result'])[:200]}")
                        LOG.info("market stream=%s group=%s SUBSCRIBE acknowledged id=%s; waiting for valid data",
                                 stream_kind, group_index, group_index)
                        diagnostic.acked = True
                        diagnostic.stage('SUBSCRIBE_ACK')
                        continue  # An ACK must not mark ready or refresh market-data freshness.
                    if not isinstance(data, dict) or data.get("e") != stream_kind:
                        if raw_count == 1:
                            LOG.warning("market stream=%s group=%s unexpected first message keys=%s",
                                        stream_kind, group_index, list(message)[:8])
                        reject('unexpected_event')
                        continue
                    symbol = data.get("s", "")
                    if symbol not in allowed and isinstance(symbol, str):
                        symbol = symbol.upper()
                    if data.get('st', 1) != 1:
                        reject('non_um_symbol_type')
                        continue
                    try:
                        diagnostic.phase = 'PROCESSING'
                        event_stamp = int(data.get("E", 0))
                        stamp = int(data.get("T", event_stamp))
                    except (ValueError, TypeError, OverflowError):
                        reject('invalid_timestamp')
                        continue
                    if symbol not in allowed:
                        reject('unexpected_symbol')
                        continue
                    if diagnostic.ingress_clocks:
                        diagnostic.quote_clock(symbol,event_stamp,stamp,wire_ns)
                    if check_future_timestamp and time.time() - stamp / 1000 < -5:
                        reject('future_timestamp')
                        continue
                    if load is not None:
                        book = stream_kind == 'bookTicker'
                        if not load.route(symbol, group_index, data.get('u' if book else 'a'),
                                          stamp, data.get('b' if book else 'p'), subscription_session.active):
                            continue
                        load.parsed_ns = parsed_ns
                    if hasattr(state, '_last_wire_ns'):
                        state._last_wire_ns = wire_ns
                    try:
                        accepted = (state.update_book(symbol, data.get('b'), data.get('B'), stamp,
                                    data.get('u'), event_time_ms=event_stamp, ask=data.get('a'),
                                    ask_quantity=data.get('A'))
                                    if stream_kind == 'bookTicker' else state.update(
                                        symbol, str(data.get('p', '')), stamp, buyer_maker=data.get('m'),
                                        event_time_ms=event_stamp, trade_qty=data.get('q'))
                                    if load is not None else state.update(
                                        symbol, str(data.get('p', '')), stamp,
                                        event_time_ms=event_stamp, trade_qty=data.get('q')))
                    except BufferError as exc:
                        # Local overload is NOT a failed socket. The market
                        # revoked its old generation and blocks until drained.
                        # Reading must continue so TCP/ping buffers can drain.
                        diagnostic.overloads += 1
                        if diagnostic.overloads == 1:
                            diagnostic.stage('LOCAL_OVERLOAD', error=str(exc))
                        if track_silence:
                            last_data_at = time.monotonic()
                        continue
                    if not accepted:
                        reject('invalid_or_duplicate_quote')
                        continue
                    if mark_group_receipt:
                        state.group_received(group_index)
                    if track_silence:
                        last_data_at = time.monotonic()
                    valid_count += 1
                    diagnostic.valid(wire_ns)
                    if not received:
                        received = True
                        # Keep first-data readiness timing without paying a
                        # monotonic clock read for every trade frame.
                        last_data_at = time.monotonic()
                        LOG.info("market stream=%s group=%s DATA READY endpoint=%s first_symbol=%s latency=%.3fs",
                                 stream_kind, group_index, selected_base, symbol, last_data_at - started)
        except asyncio.CancelledError:
            if not diagnostic.invalidated:
                state.group_failed(group_index, "collector stopped")
            raise
        except Exception as exc:
            diagnostic.failure(exc)
            detail = f"{type(exc).__name__}: {exc}"[:700]
            lifetime = time.monotonic()-connected_at if connected_at is not None else 0.
            if lifetime >= STABLE_CONNECTION_SECONDS:
                retry = 1.0
            slot = ((group_index - 1) * 2 + int(stream_kind != 'bookTicker')) % 32
            delay = retry + slot / 32 + random.uniform(0., retry_jitter)
            LOG.warning("market stream=%s group=%s disconnected endpoint=%s proxy=disabled/direct "
                        "lifetime=%.3fs messages=%d valid=%d retry=%.1fs error=%s",
                        stream_kind, group_index, selected_base, lifetime, raw_count, valid_count, delay, detail)
            if not diagnostic.invalidated:
                state.group_failed(group_index, detail)
            if startup_done is not None:
                startup_done.set()  # A failed first attempt must not starve later groups.
            if not received:
                endpoint_index += 1
            diagnostic.stage('RECONNECTING', retry_seconds=delay)
            await asyncio.sleep(delay)
            retry = min(retry * 2.0, 30.0)


async def publish_loop(state: SnapshotState, interval: float, stop: asyncio.Event) -> None:
    interval = max(0.02, float(interval))
    while not stop.is_set():
        state.publish_if_due()
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
    state.publish_if_due(force=True)


async def run(args: argparse.Namespace) -> int:
    symbols = load_symbols(args.symbols_file)
    if args.max_symbols and len(symbols) > args.max_symbols:
        raise RuntimeError(f"symbols file has {len(symbols)} symbols, exceeds --max-symbols={args.max_symbols}")
    state = SnapshotState(symbols, args.output, args.heartbeat, total_groups=math.ceil(len(symbols) / max(1, int(args.streams_per_connection))))
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    groups = list(chunks(symbols, max(1, int(args.streams_per_connection))))
    LOG.info("ticker WS source=aggTrade symbols=%s groups=%s publish_interval=%.3fs output=%s",
             len(symbols), len(groups), args.publish_interval, args.output)
    tasks = [asyncio.create_task(consume_group(
        group, state, base=args.ws_base, ping_interval=args.ping_interval,
        ping_timeout=args.ping_timeout, read_timeout=args.read_timeout,
        reconnect_before=args.reconnect_before, stop=stop, group_index=index + 1))
        for index, group in enumerate(groups)]
    tasks.append(asyncio.create_task(publish_loop(state, args.publish_interval, stop)))
    try:
        await stop.wait()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbols-file", type=Path, default=Path(os.environ.get("SYMBOLS_FILE", str(DEFAULT_SYMBOLS))))
    parser.add_argument("--output", type=Path, default=Path(os.environ.get("PRICE_FILE", str(live_cfg.PRICE_FILE))))
    parser.add_argument("--ws-base", default=os.environ.get("TICKER_WS_BASE", WS_BASE))
    parser.add_argument("--streams-per-connection", type=int, default=int(os.environ.get("TICKER_STREAMS_PER_CONNECTION", "200")))
    parser.add_argument("--publish-interval", type=float, default=float(os.environ.get("TICKER_PUBLISH_INTERVAL", "0.1")))
    parser.add_argument("--heartbeat", type=float, default=float(os.environ.get("TICKER_HEARTBEAT", "5")))
    parser.add_argument("--ping-interval", type=float, default=float(os.environ.get("TICKER_PING_INTERVAL", "30")))
    parser.add_argument("--ping-timeout", type=float, default=float(os.environ.get("TICKER_PING_TIMEOUT", "20")))
    parser.add_argument("--read-timeout", type=float, default=float(os.environ.get("TICKER_READ_TIMEOUT", "30")))
    parser.add_argument("--reconnect-before", type=float, default=float(os.environ.get("TICKER_RECONNECT_BEFORE", str(23 * 3600))))
    parser.add_argument("--max-symbols", type=int, default=int(os.environ.get("TICKER_MAX_SYMBOLS", "1024")))
    args = parser.parse_args()
    if not 1 <= args.streams_per_connection <= 1024:
        parser.error("--streams-per-connection must be 1..1024")
    if args.publish_interval <= 0 or args.heartbeat <= 0:
        parser.error("publish interval and heartbeat must be positive")
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit('WS-direct trade owns the price output; run v9711_live.execution.runner instead')
