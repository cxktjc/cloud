"""Connection-only diagnostics. No strategy, account, disk writer or market queue."""
from __future__ import annotations

import asyncio
import logging
import math
import os
import time
import uuid
from contextlib import asynccontextmanager

from websockets.exceptions import ConnectionClosed

LOG = logging.getLogger('v9711.ticker_ws')
# Cooperative scheduling only; retain every frame and the existing 64-frame cap.
RECEIVE_SLICE_SECONDS = .001


def classify_exception(exc, phase):
    text = str(exc).lower()
    if isinstance(exc, asyncio.CancelledError):
        return 'task_cancelled'
    if isinstance(exc, BufferError):
        return 'local_overload'
    if 'subscription error' in text or 'subscribe result' in text:
        return 'subscribe_error'
    if 'ping timeout' in text:
        return 'keepalive_timeout'
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)) and phase in ('CONNECTING', 'WAIT_CONNECT_LIMIT'):
        return 'connect_timeout'
    if isinstance(exc, (ConnectionResetError, BrokenPipeError)):
        return 'connection_reset'
    if isinstance(exc, ConnectionClosed):
        return 'transport_closed'
    if phase in ('PROCESSING', 'PARSING'):
        return 'local_processing_error'
    return 'unknown'


def error_chain(exc):
    result, seen = [], set()
    while exc is not None and id(exc) not in seen and len(result) < 8:
        seen.add(id(exc))
        result.append(f'{type(exc).__name__}: {exc}')
        exc = exc.__cause__ or (None if exc.__suppress_context__ else exc.__context__)
    return result


class ConnectLimiter:
    """Per receiver loop: bound all initial and retry handshakes, never live reads."""
    def __init__(self, concurrency=2, interval=.25):
        self.semaphore = asyncio.Semaphore(concurrency)
        self.lock = asyncio.Lock()
        self.interval = interval
        self.last_start = None

    @asynccontextmanager
    async def attempt(self):
        async with self.semaphore:
            async with self.lock:
                if self.last_start is not None:
                    deadline = self.last_start+self.interval
                    while (remaining := deadline-time.perf_counter()) > 0:
                        await asyncio.sleep(remaining)
                self.last_start = time.perf_counter()
            yield


class ConnectionDiagnostics:
    def __init__(self, stream, group, endpoint, subscribe, symbols, state, observer=None, traces=None):
        self.stream, self.group, self.endpoint = stream, group, endpoint
        self.subscribe, self.symbols, self.state = subscribe, symbols, state
        self.connection_id = uuid.uuid4().hex[:16]
        self.started = time.monotonic()
        self.epoch = time.time()
        self.anchor_ns = time.monotonic_ns()
        self.connected = None
        self.peer = self.local = self.tls = self.socket = None
        self.phase, self.failure_recorded = 'CONNECTING', False
        self.raw_count = self.valid_count = self.overloads = 0
        self.last_wire_ns = self.last_valid_ns = None
        self._assembler = self._frames = None
        self.frame_queue_peak = None
        self.market_clock_latest = self.market_clock_worst = None
        self._worst_event_clock_ns = None
        self.ingress_clocks = os.environ.get('V9711_WS_INGRESS_CLOCKS','0') == '1'
        self.max_wire_gap_ns = 0
        self.first_raw_ms = self.first_valid_ms = None
        self.acked = False
        self.invalidated = False
        self.trace_mode = os.environ.get('V9711_WS_TRACEBACK', 'first').lower()
        self.lifecycle = os.environ.get('V9711_WS_DIAGNOSTICS', '1') != '0'
        self.observer, self.traces = observer, traces if traces is not None else set()

    def generation(self):
        values = vars(self.state).get('generation', {})
        return values.get(self.group) if isinstance(values, dict) else None

    @property
    def last_wire_epoch(self):
        return self.epoch+(self.last_wire_ns-self.anchor_ns)/1e9 if self.last_wire_ns is not None else None

    @property
    def last_valid_epoch(self):
        return self.epoch+(self.last_valid_ns-self.anchor_ns)/1e9 if self.last_valid_ns is not None else None

    def snapshot(self):
        sampled_ns = time.monotonic_ns()
        def age_ms(stamp):
            return round(max(0,sampled_ns-stamp)/1e6,3) if stamp is not None else None
        latency = getattr(self.socket, 'latency', None)
        latency = latency*1000 if isinstance(latency, (int, float)) and math.isfinite(latency) else None
        state = vars(self.state)
        loop = state.get('_ws_loop_lag_ms', 0.)
        decided = state.get('_last_decided_by_group', {}).get(self.group)
        def clock_view(sample):
            if sample is None:
                return None
            symbol, event, transaction, stamp = sample
            received = self.epoch*1000+(stamp-self.anchor_ns)/1e6
            return dict(symbol=symbol,event_time_ms=event,transaction_time_ms=transaction,
                app_received_epoch_ms=round(received,3),
                transaction_to_event_ms=event-transaction,event_to_app_ms=round(received-event,3),
                transaction_to_app_ms=round(received-transaction,3),
                sample_age_ms=round((time.monotonic_ns()-stamp)/1e6,3))
        try:
            pending_frames = len(self._frames) if self._frames is not None else None
        except (TypeError,AttributeError):
            pending_frames = None  # Optional library internals are diagnostics only.
        return dict(connection_id=self.connection_id, stream=self.stream, group=self.group,
            connection_phase=self.phase,
            generation=self.generation(), endpoint=self.endpoint, symbols=self.symbols,
            subscription='SUBSCRIBE' if self.subscribe else 'URL', peer=self.peer, local=self.local,
            started_epoch=self.epoch, connected_epoch=(self.epoch+self.connected-self.started if self.connected is not None else None),
            connect_ms=round((self.connected-self.started)*1000, 3) if self.connected is not None else None,
            connected_seconds=round(time.monotonic()-self.connected, 3) if self.connected is not None else None,
            raw_messages=self.raw_count, valid_messages=self.valid_count, subscription_ack=self.acked,
            first_raw_ms=self.first_raw_ms, first_valid_ms=self.first_valid_ms,
            last_wire_received=self.last_wire_epoch, last_valid_quote=self.last_valid_epoch,
            sampled_at_epoch=self.epoch+(sampled_ns-self.anchor_ns)/1e9,
            last_wire_age_ms=age_ms(self.last_wire_ns), last_valid_age_ms=age_ms(self.last_valid_ns),
            last_decided_quote=decided, ping_rtt_ms=latency, loop_lag_ms=loop,
            local_overloads=self.overloads, tls_version=self.tls,
            receive_clock_stage='application_recv_return',
            ingress_clocks_enabled=self.ingress_clocks,
            pending_ws_frames=pending_frames,pending_ws_frames_peak=self.frame_queue_peak,
            ws_reading_paused=getattr(self._assembler,'paused',None),
            market_clock_latest=clock_view(self.market_clock_latest),
            market_clock_worst_event_to_app=clock_view(self.market_clock_worst))

    def stage(self, phase, **extra):
        self.phase = phase
        row = dict(self.snapshot(), phase=phase, elapsed_ms=round((time.monotonic()-self.started)*1000, 3), **extra)
        if self.lifecycle:
            LOG.info('market WS phase=%s stream=%s group=%s connection_id=%s diagnostics=%s',
                     phase, self.stream, self.group, self.connection_id, row)
        if self.observer is not None:
            self.observer(row)

    def handshake(self, socket):
        self.socket, self.connected = socket, time.monotonic()
        if self.ingress_clocks:
            self._assembler = getattr(socket,'recv_messages',None)
            self._frames = getattr(self._assembler,'frames',None)
        self.peer, self.local = getattr(socket, 'remote_address', None), getattr(socket, 'local_address', None)
        transport = getattr(socket, 'transport', None)
        tls = transport.get_extra_info('ssl_object') if transport is not None else None
        self.tls = tls.version() if tls is not None else None
        self.state.group_connected(self.group)
        # Attach just once. Hot-path fields remain numbers; reporting reads them at low frequency.
        connections = vars(self.state).get('_ws_connections')
        if isinstance(connections, dict):
            connections[self.group] = self
        self.stage('HANDSHAKE_COMPLETE')

    def wire(self, received_ns):
        self.raw_count += 1
        if self._frames is not None:
            try:
                pending = len(self._frames)
                if self.frame_queue_peak is None or pending > self.frame_queue_peak:
                    self.frame_queue_peak = pending
            except (TypeError,AttributeError):
                self._frames = None
        # Detailed gap sampling is probe-only; production retains the latest timestamp.
        if self.observer is not None and self.last_wire_ns is not None:
            self.max_wire_gap_ns = max(self.max_wire_gap_ns, received_ns-self.last_wire_ns)
        self.last_wire_ns = received_ns
        if self.raw_count == 1:
            self.first_raw_ms = round((time.monotonic()-self.connected)*1000, 3)
            self.stage('FIRST_RAW_MESSAGE')

    def quote_clock(self, symbol, event_ms, transaction_ms, received_ns):
        """T -> E is upstream; E -> recv includes transport and local buffering."""
        if event_ms <= 0 or transaction_ms <= 0:
            return
        sample = symbol,event_ms,transaction_ms,received_ns
        self.market_clock_latest = sample
        # The monotonic/epoch anchor is constant for this connection. Compare
        # relative integer clocks here; format wall-clock segments only on a
        # low-frequency snapshot rather than on every incoming frame.
        event_clock_ns = received_ns-event_ms*1_000_000
        if self._worst_event_clock_ns is None or event_clock_ns > self._worst_event_clock_ns:
            self._worst_event_clock_ns = event_clock_ns
            self.market_clock_worst = sample

    def valid(self, received_ns):
        self.valid_count += 1
        self.last_valid_ns = received_ns
        if self.valid_count == 1:
            self.first_valid_ms = round((time.monotonic()-self.connected)*1000, 3)
            self.stage('DATA_READY')

    def failure(self, exc, *, before_cleanup=False):
        if self.failure_recorded:
            return
        self.failure_recorded = True
        category, last_phase = classify_exception(exc, self.phase), self.phase
        row = dict(self.snapshot(), phase='DISCONNECTED', last_phase=last_phase,
            classification=category, before_cleanup=before_cleanup, exceptions=error_chain(exc),
            cause=repr(exc.__cause__), context=repr(exc.__context__),
            close_sent=str(getattr(exc, 'sent', None)), close_received=str(getattr(exc, 'rcvd', None)))
        socket = self.socket
        row['transport_error'] = error_chain(getattr(socket, 'connection_exc', None) or getattr(socket, 'recv_exc', None))
        row['protocol_error'] = error_chain(getattr(getattr(socket, 'protocol', None), 'parser_exc', None))
        activity = vars(self.state).get('request_activity')
        if activity is not None:
            try:
                sample = activity.snapshot()
                row['activity'] = dict(sample['windows']['10'], inflight=sample['inflight'])
            except Exception as pressure_error:
                row['activity_error'] = repr(pressure_error)
        events = vars(self.state).get('events')
        if events is not None:
            row['owner_queue'] = events.qsize()
        signature = (category, type(exc).__name__)
        trace = self.trace_mode == 'all' or (self.trace_mode == 'first' and signature not in self.traces)
        self.traces.add(signature)
        if category != 'task_cancelled':
            LOG.warning('market WS phase=DISCONNECTED stream=%s group=%s connection_id=%s diagnostics=%s',
                self.stream, self.group, self.connection_id, row,
                exc_info=(type(exc), exc, exc.__traceback__) if trace else None)
        else:
            LOG.info('market WS phase=TASK_CANCELLED connection_id=%s diagnostics=%s', self.connection_id, row)
        self.phase = 'DISCONNECTED'
        if self.observer is not None:
            self.observer(row)


@asynccontextmanager
async def diagnosed_connection(connect, url, diagnostic, limiter=None, **kwargs):
    """Capture the first failure before websocket context cleanup can obscure it."""
    manager, socket, failure = None, None, None
    diagnostic.endpoint = url
    try:
        manager = connect(url, **kwargs)
        if limiter is None:
            diagnostic.stage('CONNECTING')
            socket = await manager.__aenter__()
        else:
            diagnostic.phase = 'WAIT_CONNECT_LIMIT'
            async with limiter.attempt():
                diagnostic.stage('CONNECTING')
                socket = await manager.__aenter__()
        diagnostic.handshake(socket)
        yield socket
    except BaseException as exc:
        failure = exc
        diagnostic.state.group_failed(diagnostic.group, 'collector stopped' if isinstance(exc, asyncio.CancelledError)
                                      else f'{type(exc).__name__}: {exc}'[:700])
        diagnostic.invalidated = True
        diagnostic.failure(exc, before_cleanup=socket is not None)
        raise
    finally:
        if socket is not None:
            if failure is None:
                diagnostic.stage('STOPPED' if diagnostic.phase != 'SCHEDULED_RECONNECT' else 'SCHEDULED_RECONNECT')
            try:
                await manager.__aexit__(type(failure) if failure else None, failure,
                                        failure.__traceback__ if failure else None)
            except BaseException as cleanup:
                if failure is None:
                    diagnostic.failure(cleanup)
                    raise
                LOG.warning('market WS cleanup secondary error connection_id=%s error=%r',
                            diagnostic.connection_id, cleanup)
