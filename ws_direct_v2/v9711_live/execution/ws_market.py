"""WS ingress -> owner decision -> committed mirror, never file -> decision.

Receiver and snapshot writer are independent of the execution state owner.
Actionable price/validity changes are queued, including crossings/rebounds.
Provably irrelevant unowned far prices may finish comparison on ingress.
Valid quote age is diagnostic; price, update order, connection generation and
explicit invalidation determine whether a cached quote remains usable.
Overflow and reconnect-generation revocation fail closed.
"""
from __future__ import annotations
import asyncio
import logging
import math
import queue
from .quote_queue import QuoteQueue
import threading
import time
from dataclasses import dataclass, replace, field
from .ws_load import SocketLoad
from .rapid_drop import DropWindow
from types import SimpleNamespace
from pathlib import Path
from .. import config as cfg
from ..contracts import atomic_write_json, utc_now_iso
from collectors import ticker_ws
from collectors.ws_diagnostics import ConnectLimiter

LOG = logging.getLogger('v9711.ws_direct.market')
RECEIVER_STARTUP_TIMEOUT = 35.
RECOVERED_ERROR_HIDE_SECONDS = 10 * 60


@dataclass(frozen=True, slots=True)
class Tick:
    symbol: str
    price: str
    exchange_ms: int
    received_ns: int
    group: int
    generation: int
    source: str = 'tick'
    valid: bool = True
    quantity: str | None = None
    received_epoch_ms: float = 0.
    receive_seq: int = 0
    event_ms: int = 0
    trade_qty: str | None = None
    ask: str | None = None
    ask_quantity: str | None = None
    relay_timing: tuple | None = None  # A receive/send, B receive epoch ms; source age at B in us
    touch: tuple | None = None  # Original ordinary bar, fixed signal limit, exact plan key.
    observation_only: bool = False  # Historical event; must never replace current/valuation prices.
    source_age_ms: float | None = None  # Exchange/event clock age at application receive.
    price_value: float | None = None  # Parsed once on ingress; price text remains exact authority.
    probe: list | None = field(default=None, compare=False, repr=False)
    rapid: tuple | None = None


@dataclass(frozen=True, slots=True)
class QuoteObservation:
    received_ns: int
    exchange_ms: int
    event_ms: int
    outcome: str
    relay_timing: tuple | None = None


@dataclass(frozen=True)
class PresentationPrices:
    """Read-only display snapshot, never admission, valuation or send authority."""
    views: tuple
    direct_book_fresh: int | None
    healthy: bool
    captured_epoch: float
    feed_healthy: tuple | None = None


@dataclass(frozen=True)
class PositionPriceView:
    owner: dict
    live: dict
    tokens: tuple
    captured_ns: int
    captured_epoch: float
    expires_ns: float
    expires_epoch: float

    def current(self, market):
        _, epoch, nano = market._quote_clock()
        if (market._closing.is_set() or -1 in market.errors
                or not self.captured_ns <= nano <= self.expires_ns
                or not self.captured_epoch <= epoch <= self.expires_epoch):
            return False
        # Validation only: immutable quote references and lifecycle flags.
        # A mismatch falls back to a fresh, locked live read, never a send.
        for feed, symbol, latest, generation, failed, overloaded in self.tokens:
            group = feed.group_for[symbol]
            if (feed.latest_ingress.get(symbol) is not latest
                    or feed.generation[group] != generation
                    or (group in feed.errors) != failed or feed.overloaded != overloaded):
                return False
        return True


class QuoteHistory:
    """Bounded process-local history of market messages near active limits."""
    def __init__(self, *, per_symbol=256, max_symbols=128, window_seconds=10.):
        from collections import OrderedDict, deque
        self._deque, self._ordered = deque, OrderedDict
        self.per_symbol, self.max_symbols = int(per_symbol), int(max_symbols)
        self.window_ns = int(float(window_seconds)*1e9)
        self.rows, self.lock = self._ordered(), threading.Lock()
        self.limits = {}

    def set_limits(self, templates):
        limits = {}
        for symbol, row in templates.items():
            try:
                price = float(row.get('limit_price') or 0)
                if price > 0 and math.isfinite(price):
                    limits[symbol] = price
            except (TypeError, ValueError, OverflowError):
                continue
        with self.lock:
            self.limits = limits

    def add(self, tick):
        limit = self.limits.get(tick.symbol)
        try:
            price = tick.price_value if tick.price_value is not None else float(tick.price)
            if limit is None or abs(price/limit-1) > .06:
                return
        except (TypeError, ValueError, OverflowError):
            return
        with self.lock:
            ring = self.rows.get(tick.symbol)
            if ring is None:
                if len(self.rows) >= self.max_symbols:
                    self.rows.popitem(last=False)
                ring = self.rows[tick.symbol] = self._deque(maxlen=self.per_symbol)
            ring.append(tick)
            self.rows.move_to_end(tick.symbol)

    def snapshot(self, symbol, *, since_ns=None, until_ns=None, limit=256, latest_per_source=False):
        with self.lock:
            ring = tuple(self.rows.get(symbol, ()))
        if since_ns is not None:
            ring = tuple(t for t in ring if t.received_ns >= since_ns)
        if until_ns is not None:
            ring = tuple(t for t in ring if t.received_ns <= until_ns)
        if latest_per_source:
            latest = {}
            for tick in reversed(ring):
                latest.setdefault(tick.source,tick)
                if len(latest) == 3:
                    break
            ring = tuple(reversed(tuple(latest.values())))
        if limit > 0:
            ring = ring[-limit:]
        return [dict(source=t.source, price=t.price, quantity=t.quantity, trade_qty=t.trade_qty,
                     bid=t.price if t.source != 'tick' else None,
                     bid_quantity=t.quantity if t.source != 'tick' else None,
                     ask=t.ask, ask_quantity=t.ask_quantity, event_time_ms=t.event_ms,
                     exchange_time_ms=t.exchange_ms, receive_time_epoch_ms=t.received_epoch_ms,
                     receive_time_monotonic_ns=t.received_ns, receive_seq=t.receive_seq,
                     relay_timing=t.relay_timing, source_age_ms=t.source_age_ms,
                     side=t.source)
                for t in ring]


class DirectMarket:
    # Marker used by the collector to skip checks already covered by update().
    market_ingress = True
    # update() records group receipt while holding the cache lock; the collector
    # skips its redundant per-frame group_received() call on this path.
    group_received_in_update = True
    def __init__(self, symbols, output: Path, *, group_size=100, queue_size=None, source='tick', dedupe_unchanged=False):
        self.source = source
        self.dedupe_unchanged = dedupe_unchanged
        self.symbols = tuple(symbols)
        self.output = Path(output)
        self.groups = [list(self.symbols[i:i+group_size]) for i in range(0, len(self.symbols), group_size)]
        if not self.groups:
            raise ValueError('WS symbol list is empty')
        self.group_for = {symbol: index for index, group in enumerate(self.groups, 1) for symbol in group}
        self.events = QuoteQueue(maxsize=cfg.WS_QUEUE_SIZE if queue_size is None else queue_size)
        self.events.refresh_quotes[source] = self.quote_tick
        self._lock = threading.RLock()
        self.generation = {index:0 for index in range(1, len(self.groups)+1)}
        self.source_epochs = dict(self.generation)  # Socket authority, not owner-queue epochs.
        self.entry_opportunities = None
        self.receipts = {}
        self.errors = {}
        self.error_history = []
        self._recovered_since = {}
        self._overflow_groups = set()
        self.latest_ingress = {}
        self.rejected_ingress = {}  # Diagnostic clocks, one per configured symbol; never price authority.
        self._price_run_start = {}
        self._last_tick_wake = {}
        self._entry_recheck_symbols = set()
        self._drop_windows = {}
        self.coalesce_equal_trades = False
        self.processed = {}  # owner thread only
        self.committed = {}
        self.committed_receipts = {}
        self.sequence = 0
        self.overloaded = False
        self.counts = dict(received=0, decided=0, rejected_old=0, rejected_backlog=0, overflow=0,
                           enqueued=0, unchanged=0, overload_discarded=0, screened_far=0,
                           source_age_observed=0)
        self._rate_keys = ('received', 'enqueued', 'decided', 'unchanged', 'rejected_backlog',
                           'rejected_old', 'overload_discarded', 'screened_far', 'source_age_observed')
        self._rate_sample = (time.monotonic(), {key: 0 for key in self._rate_keys})
        self._rates = {key: 0. for key in self._rate_keys}
        self._rate_window_seconds = 0.
        self.queue_peak = 0
        self.latencies_us = []
        self.admission_latencies_us = []
        self._closing = threading.Event()
        self._threads = []
        self._loop = self._async_stop = None
        self._subscription_symbols = None  # None preserves standalone/static collectors.
        self._subscription_cutoffs = {}
        self._subscription_controls = ()
        self._last_wire_ns = 0
        self._socket_load = None
        self._ws_connections = {}
        self._last_decided_by_group = {}
        self._ws_loop_lag_ms = 0.
        self.request_activity = None
        self.socket_failures = 0
        from collections import deque
        self._ingress_stalls = deque(maxlen=32)  # Only >=5ms spans; no per-message dictionaries.
        self._volume_bar = self._volume_bar_base = 0
        self._volume_bars = {}
        self.quote_history = QuoteHistory() if source == 'tick' else None
        self._source_age_reference_ms = cfg.WS_ENTRY_QUOTE_MAX_AGE_SECONDS*1000

    def _wake(self):
        self.events.notify_owner()

    def group_connected(self, index):
        with self._lock:
            self.source_epochs[index] = self.source_epochs.get(index, 0)+1
            if self.entry_opportunities is not None:
                self.entry_opportunities.invalidate(self.source, index)
            self.generation[index] += 1
            self._overflow_groups.discard(index)
            self.receipts.pop(index, None)
            self._recovered_since.pop(index, None)
            self.errors[index] = 'waiting_for_first_data'
        self._wake()

    def group_failed(self, index, message):
        socket_failure = (message not in ('scheduled reconnect', 'collector stopped')
                          and not str(message).startswith('WS owner queue overflow;'))
        context = None
        if socket_failure and self.request_activity is not None:
            context = self.request_activity.snapshot()
            context = dict(context['windows']['10'], inflight=context['inflight'], queue=self.events.qsize())
            LOG.warning('WS failure context source=%s group=%s prior10s=%s', self.source, index, context)
        with self._lock:
            self.source_epochs[index] = self.source_epochs.get(index, 0)+1
            if self.entry_opportunities is not None:
                self.entry_opportunities.invalidate(self.source, index)
            self._record_failure_locked(index, message, socket_failure, context)
        self._wake()

    def _record_failure_locked(self, index, message, socket_failure, context=None):
        if socket_failure:
            self.socket_failures += 1
        self.receipts.pop(index, None)
        self._recovered_since.pop(index, None)
        self.errors[index] = str(message)
        if message not in ('scheduled reconnect', 'collector stopped'):
            detail = str(message)[:700]
            previous = next((row for row in self.error_history
                             if row['group'] == index and row['error'] == detail), None)
            if previous is not None:
                self.error_history.remove(previous)
            else:
                previous = dict(group=index, error=detail, count=0, first_epoch=time.time())
            previous.update(count=previous['count']+1, last_epoch=time.time())
            if context is not None:
                previous['activity_before_failure'] = context
            self.error_history.append(previous)
            del self.error_history[:-5]

    def recent_errors(self):
        with self._lock:
            now = time.monotonic()
            visible, retained = [], []
            for row in self.error_history:
                group = row['group']
                recovered = (group in self.receipts and group not in self.errors
                             and now-self.receipts[group][0] <= ticker_ws.MAX_SILENCE_SECONDS)
                if not recovered:
                    self._recovered_since.pop(group, None)
                since = self._recovered_since.get(group)
                if recovered and since is not None and now-since >= RECOVERED_ERROR_HIDE_SECONDS:
                    continue  # Retire panel history only; the full log remains on disk.
                retained.append(row)
                visible.append(dict(row, source=getattr(self, 'error_source',
                                    'depth' if self.source == 'bid0' else self.source),
                                    recovered=recovered))
            self.error_history[:] = retained
            return visible

    def group_received(self, index):
        pass  # update() validates/marks receipt before making its event visible

    def record_quote_rejection(self, symbol, stamp, received_ns, outcome, *, event_ms=None, relay_timing=None):
        if symbol not in self.group_for:
            return
        try:
            observation = QuoteObservation(received_ns, int(stamp), int(event_ms or stamp), outcome, relay_timing)
        except (ValueError, TypeError, OverflowError):
            return
        with self._lock:
            self.rejected_ingress[symbol] = observation

    def update(self, symbol, price, exchange_time_ms, *, valid=True, quantity=None,
               event_time_ms=None, trade_qty=None, ask=None, ask_quantity=None, relay_timing=None,
               observation_only=False, numeric_price=None, buyer_maker=None):
        received_ns = self._last_wire_ns or time.monotonic_ns()
        self._last_wire_ns = 0
        if self._subscription_symbols is not None and symbol not in self._subscription_symbols:
            return False
        clock_ns = time.monotonic_ns()
        now = time.time()
        received_epoch_ms = now*1000-(clock_ns-received_ns)/1e6
        try:
            value, stamp = (float(price) if numeric_price is None else numeric_price), int(exchange_time_ms)
        except (ValueError, TypeError, OverflowError):
            return False
        value_finite = math.isfinite(value)
        touch = self.events.touch_plan(symbol, value, stamp, now*1000) if valid and value_finite else None
        if symbol not in self.group_for or not value_finite or (valid and value <= 0):
            return False
        if now-stamp/1000 < -5:
            self.record_quote_rejection(symbol, stamp, received_ns, 'future_timestamp',
                event_ms=event_time_ms, relay_timing=relay_timing)
            return False
        group = self.group_for[symbol]
        lock_requested_ns = time.monotonic_ns()
        with self._lock:
            lock_acquired_ns = time.monotonic_ns()
            try:
                if self._subscription_symbols is not None and symbol not in self._subscription_symbols:
                    return False  # Policy may have changed while waiting for the cache lock.
                # Rejection callbacks arm this flag under the same lock.
                # A receiver waiting for the cache must observe that new wake
                # before deciding whether its equal-price update can coalesce.
                # Queue policy arms one owner check per new Signal bar. Observe
                # it before either book dedupe or the equal-trade 50ms window;
                # put_quote consumes it atomically only after a successful enqueue.
                # This lock-free membership read adds no queue lock or pool scan.
                retry_wake = (symbol in self._entry_recheck_symbols
                              or symbol in self.events._force_owner_pending)
                load = self._socket_load
                if load and load.switch and load.pending and load.pending[0] == symbol:
                    group = load.switch
                    load.commit(symbol, group)
                    retry_wake = True
                generation = self.generation[group]
                old = self.latest_ingress.get(symbol)
                if old and stamp < old.exchange_ms:
                    self.counts['rejected_old'] += 1
                    self.record_quote_rejection(symbol, stamp, received_ns, 'exchange_time_regressed',
                        event_ms=event_time_ms, relay_timing=relay_timing)
                    if touch is None:
                        return False
                    observation_only = True
                if observation_only and touch is None:
                    return False
                event_stamp = int(event_time_ms or stamp)
                source_age_ms = received_epoch_ms-min(stamp, event_stamp)
                if relay_timing is None:
                    # This is the exchange/source age when the frame reached
                    # the application. Do not add time later spent in this
                    # process; local residence and processing have separate
                    # monotonic clocks and latency metrics.
                    source_age_ms = max(0., source_age_ms)
                # Keep a threshold counter for diagnosis only. It never decides
                # whether a finite, ordered, positive quote enters the cache.
                source_age_observed = source_age_ms > self._source_age_reference_ms
                if source_age_observed:
                    self.counts['source_age_observed'] += 1
                if not self._volume_bar <= now < self._volume_bar+180:
                    bar = int(now)//180*180
                    if self._volume_bar:
                        self._volume_bars[self._volume_bar] = self.counts['received']-self._volume_bar_base
                    self._volume_bars = {k: v for k, v in self._volume_bars.items() if k >= bar-59*180}
                    self._volume_bar, self._volume_bar_base = bar, self.counts['received']
                self.counts['received'] += 1
                rapid = None
                if (self.source == 'tick' and valid and not observation_only and self.entry_opportunities
                        and (policy := self.entry_opportunities.policies.get(symbol))
                        and policy.bar <= stamp < policy.bar+cfg.BAR_MS and event_stamp > 0):
                    delay = max(0., received_epoch_ms-event_stamp)
                    window = self._drop_windows.get(symbol)
                    if (window is None or window.token != policy.token or window.group != group
                            or window.generation != generation or stamp-window.last > 5000):
                        window = self._drop_windows[symbol] = DropWindow(policy, group, generation, stamp, value, delay)
                    rapid = window.push(policy, value, stamp, delay, trade_qty, buyer_maker)
                    # Neither a replay nor an expired burst gets queue priority.
                    if rapid and (delay > 250 or received_epoch_ms-stamp > 250):
                        rapid = None
                    if rapid:
                        retry_wake = True
                probe = None
                if load and (load.parsed_ns or source_age_ms > 30):
                    probe = load.trace(symbol, group, event_stamp, stamp, received_epoch_ms,
                                       received_ns, load.parsed_ns, clock_ns)
                normalized_price = price if isinstance(price, str) else str(price)
                unchanged = (old is not None and old.group == group and old.generation == generation and old.valid == valid
                             and (old.price_value if old.price_value is not None else float(old.price)) == value)
                if (self.dedupe_unchanged and not self.overloaded and old and unchanged
                        and not retry_wake and group not in self._overflow_groups
                        and not observation_only and touch is None):
                    # Same bid refreshes receipt, source age, quantity and update sequence.
                    # Elapsed age is diagnostic; a new update can matter to admission.
                    tick = Tick(symbol, normalized_price, stamp, received_ns, group, generation, self.source, valid, quantity,
                                received_epoch_ms, self.counts['received'], event_stamp,
                                None if trade_qty is None else str(trade_qty),
                                None if ask is None else str(ask),
                                None if ask_quantity is None else str(ask_quantity), relay_timing, touch, False,
                                source_age_ms, value)
                    self.latest_ingress[symbol] = tick
                    receipt_time = time.monotonic()
                    previous_receipt = self.receipts.get(group)
                    if (group in self.errors or previous_receipt is None
                            or receipt_time-previous_receipt[0] > ticker_ws.MAX_SILENCE_SECONDS):
                        self._recovered_since[group] = receipt_time
                    else:
                        self._recovered_since.setdefault(group, receipt_time)
                    self.receipts[group] = (receipt_time, now)
                    self.errors.pop(group, None)
                    if not self._capture_entry_opportunity(tick, old):
                        self.counts['unchanged'] += 1
                        return True
                    retry_wake = True
                tick = Tick(symbol, normalized_price, stamp, received_ns, group, generation, self.source, valid, quantity,
                            received_epoch_ms, self.counts['received'], event_stamp,
                            None if trade_qty is None else str(trade_qty),
                            None if ask is None else str(ask),
                            None if ask_quantity is None else str(ask_quantity), relay_timing, touch, observation_only,
                            source_age_ms, value, probe, rapid)
                if observation_only:
                    # Preserve the observed crossing without changing any live
                    # cache, receipt, generation, valuation or unchanged-price run.
                    self.counts['touch_observations'] = self.counts.get('touch_observations', 0)+1
                    self._capture_entry_opportunity(tick, old)
                else:
                    if not unchanged:
                        self._price_run_start[symbol] = tick.receive_seq
                    self.latest_ingress[symbol] = tick
                    protected = self.entry_opportunities is not None and self.entry_opportunities.enabled
                    if group in self._overflow_groups and touch is None and not protected:
                        # Keep draining this socket after explicit queue pressure.
                        watermark = min(256, self.events.maxsize//4) if self.events.maxsize else 256
                        if self.events.depth_hint() > watermark:
                            self.counts['overload_discarded'] += 1
                            if self.request_activity is not None:
                                self.request_activity.market_pressure('overload_discarded', now=now)
                            return True
                        self._overflow_groups.discard(group)
                        old = None
                        unchanged = False
                    receipt_time = time.monotonic()
                    previous_receipt = self.receipts.get(group)
                    if (group in self.errors or previous_receipt is None
                            or receipt_time-previous_receipt[0] > ticker_ws.MAX_SILENCE_SECONDS):
                        self._recovered_since[group] = receipt_time
                    else:
                        self._recovered_since.setdefault(group, receipt_time)
                    self.receipts[group] = (receipt_time, now)
                    self.errors.pop(group, None)
                    self._capture_entry_opportunity(tick, old)
                    if (self.dedupe_unchanged and not self.overloaded and old and unchanged
                            and not retry_wake and touch is None):
                        self.counts['unchanged'] += 1
                        return True
                    if self.coalesce_equal_trades:
                        if (unchanged and old is not None and not self.overloaded and valid
                                and not retry_wake and touch is None
                                and received_ns-self._last_tick_wake.get(symbol, 0) < 50_000_000):
                            self.counts['unchanged'] += 1
                            return True
                        self._last_tick_wake[symbol] = received_ns
                    history = self.quote_history or getattr(getattr(self, 'root_market', None), 'quote_history', None)
                    if history is not None:
                        history.add(tick)
                    self._entry_recheck_symbols.discard(symbol)
            finally:
                cache_done_ns = time.monotonic_ns()
                if cache_done_ns-received_ns >= 5_000_000:
                    self._record_ingress_stall(symbol, received_ns, 'cache',
                        app_to_update_ms=(clock_ns-received_ns)/1e6,
                        lock_wait_ms=(lock_acquired_ns-lock_requested_ns)/1e6,
                        lock_held_ms=(cache_done_ns-lock_acquired_ns)/1e6)
        try:
            enqueued = self.events.put_quote(tick, (lambda _: False) if observation_only else self._complete_far,
                price=value, defer_full=self.entry_opportunities is not None and self.entry_opportunities.enabled)
            if enqueued is None:
                # Local saturation is not a socket lifecycle change. A full
                # queue already wakes the owner. Do not revoke its backlog.
                self.counts['overflow'] += 1
                self.counts['overload_discarded'] += 1
                return True
        except queue.Full:
            if observation_only:
                self.counts['touch_overflow'] = self.counts.get('touch_overflow', 0)+1
                raise BufferError('touch event queue full; observation not delivered')
            with self._lock:
                self.counts['overflow'] += 1
                self.counts['overload_discarded'] += 1
                if self.request_activity is not None:
                    self.request_activity.market_pressure('overload_discarded', now=now)
                self.generation[group] += 1
                self._overflow_groups.add(group)
                self._record_failure_locked(group, 'WS owner queue overflow; old generation revoked; socket kept open', False)
            self._wake()
            raise BufferError('WS decision queue overflow; old generation revoked; draining without reconnect')
        queued_ns = time.monotonic_ns()
        if queued_ns-cache_done_ns >= 5_000_000:
            self._record_ingress_stall(symbol, received_ns, 'queue',
                cache_to_queue_ms=(queued_ns-cache_done_ns)/1e6)
        if not enqueued:
            return True
        self.counts['enqueued'] += 1
        return True

    def _capture_entry_opportunity(self, tick, previous=None):
        mailbox = self.entry_opportunities
        return bool(mailbox is not None and mailbox.enabled
                    and mailbox.offer(tick, self.source_epochs[tick.group], previous=previous))

    def _record_ingress_stall(self, symbol, received_ns, stage, **segments):
        self._ingress_stalls.append(dict(source=self.source, symbol=symbol, stage=stage,
            received_epoch_ms=round(time.time()*1000-(time.monotonic_ns()-received_ns)/1e6,3),
            **{name:round(value,3) for name,value in segments.items()}))

    def _complete_far(self, tick):
        # Called under the policy mutex; no order mutation or network/disk IO.
        # Queue residence is measured separately and never invalidates a price.
        with self._lock:
            if (self.overloaded or tick.generation != self.generation[tick.group]
                    or not DirectMarket._subscription_tick_current(self, tick)):
                return False
            self.processed[tick.symbol] = tick
            self.committed[tick.symbol] = tick
            self.committed_receipts[tick.group] = (tick.generation, tick.received_epoch_ms/1000)
            self.counts['screened_far'] += 1
        return True

    def quote_tick(self, symbol, tick):
        """Refresh unchanged book timestamps without publishing a new price."""
        latest = self.latest_ingress.get(symbol)
        if latest is tick:
            return tick
        if ((self.dedupe_unchanged or self.coalesce_equal_trades) and latest and tick
                and latest.group == tick.group and latest.generation == tick.generation and latest.valid == tick.valid
                and (latest.price_value if latest.price_value is not None else float(latest.price))
                    == (tick.price_value if tick.price_value is not None else float(tick.price))
                and tick.receive_seq >= self._price_run_start.get(symbol, 0)):
            return latest
        return tick

    def healthy(self):
        with self._lock:
            if self._subscription_symbols is not None:
                groups = {self.group_for[s] for s in self._subscription_symbols}
                return bool(groups and not self.overloaded and -1 not in self.errors
                            and all(g in self.receipts and g not in self.errors for g in groups))
            return not self.overloaded and not self.errors and len(self.receipts) == len(self.groups)

    def order_allowed(self, symbol):
        with self._lock:
            tick = self.processed.get(symbol)
            return bool(self.healthy() and tick and self.generation[tick.group] == tick.generation
                        and tick.exchange_ms/1000 <= time.time()+5)

    def quote_state(self, symbol):
        with self._lock:
            tick = self.processed.get(symbol)
            if tick is None:
                return 'quote_waiting_first_tick'
            if tick.generation != self.generation[tick.group]:
                return 'quote_waiting_reconnect_tick'
            if not self.healthy():
                return 'quote_stream_not_ready'
            return 'quote_ready'

    def prices(self, symbols=None):
        if not self.healthy():
            return {}
        now = time.time()
        with self._lock:
            items = self.processed.items() if symbols is None else ((s,self.processed.get(s)) for s in symbols)
            return {symbol:(tick.price_value if tick.price_value is not None else float(tick.price))
                    for symbol,tick in items if tick is not None
                    if self.generation[tick.group] == tick.generation
                    and tick.exchange_ms/1000 <= now+5}

    def decide(self, tick, callback):
        try:
            return self._decide(tick, callback)
        finally:
            self.events.finish(tick)

    def _decide(self, tick, callback):
        if tick is None:
            return False
        if not DirectMarket._subscription_tick_current(self, tick):
            return False
        # Owner-only boundary, immediately after the caller takes the event.
        # Keep lock validation/screening out of the queue-wait measurement.
        dequeue_ns, dequeue_epoch = time.monotonic_ns(), time.time()
        self._dequeued_context = (tick, dequeue_ns, dequeue_epoch*1000)
        queued_ms = (dequeue_ns-tick.received_ns)/1e6
        if self._socket_load and (tick.probe or queued_ms > 30):
            self._socket_load.decided(tick, dequeue_ns)
        touch = self.events.touch_valid(tick, dequeue_epoch*1000)
        if tick.observation_only or (touch and tick.generation != self.generation[tick.group]):
            if not touch:
                self.counts['touch_expired'] = self.counts.get('touch_expired', 0)+1
                return False
            admitted = bool(callback(tick))
            elapsed = (time.monotonic_ns()-tick.received_ns)/1000
            with self._lock:
                self.counts['touch_decided'] = self.counts.get('touch_decided', 0)+1
                self.counts['decided'] += 1
                self.latencies_us.append(elapsed)
                if len(self.latencies_us) > 4096:
                    del self.latencies_us[:2048]
                if admitted:
                    self.admission_latencies_us.append(elapsed)
                    if len(self.admission_latencies_us) > 4096:
                        del self.admission_latencies_us[:2048]
            return True
        with self._lock:
            if tick.generation != self.generation[tick.group]:
                self.counts['rejected_old'] += 1
                if self.request_activity is not None:
                    self.request_activity.market_pressure('generation_revoked', now=dequeue_epoch)
                return False
        if queued_ms > cfg.WS_MAX_QUEUE_AGE_SECONDS*1000 and self.request_activity is not None:
            self.request_activity.market_pressure('queue_over_budget', age_ms=queued_ms, now=dequeue_epoch)
        if queued_ms >= 10 and self.request_activity is not None:
            self.request_activity.market_pressure('queue_over_10ms', age_ms=queued_ms, now=dequeue_epoch)
        self.overloaded = False
        with self._lock:
            if tick.valid:
                self.processed[tick.symbol] = tick
            else:
                self.processed.pop(tick.symbol, None)
        # callback includes durable intent registration and network dispatch.
        # Do not expose this tick to the file writer until it returns.
        admitted = bool(callback(tick))
        elapsed = (time.monotonic_ns()-tick.received_ns)/1000
        with self._lock:
            self.counts['decided'] += 1
            self._last_decided_by_group[tick.group] = tick.received_epoch_ms/1000 + elapsed/1e6
            self.latencies_us.append(elapsed)
            if admitted:
                self.admission_latencies_us.append(elapsed)
                if len(self.admission_latencies_us) > 4096:
                    del self.admission_latencies_us[:2048]
            if len(self.latencies_us) > 4096:
                del self.latencies_us[:2048]
            if tick.valid:
                self.committed[tick.symbol] = tick
            else:
                self.committed.pop(tick.symbol, None)
            self.committed_receipts[tick.group] = (tick.generation, time.time()-(time.monotonic_ns()-tick.received_ns)/1e9)
        return True

    def snapshot(self):
        with self._lock:
            self.sequence += 1
            sequence = self.sequence
            committed = dict(self.committed)
            committed_receipts = dict(self.committed_receipts)
            state = SimpleNamespace(generation=dict(self.generation), receipts=dict(self.receipts),
                errors=dict(self.errors), overloaded=self.overloaded,
                latest_ingress=dict(self.latest_ingress), _price_run_start=dict(self._price_run_start),
                dedupe_unchanged=self.dedupe_unchanged, coalesce_equal_trades=self.coalesce_equal_trades,
                _subscription_symbols=self._subscription_symbols,
                _subscription_cutoffs=dict(self._subscription_cutoffs))
        if state._subscription_symbols is not None:
            active_groups = {self.group_for[s] for s in state._subscription_symbols}
            state.generation = {g: v for g, v in state.generation.items() if g in active_groups}
            state.receipts = {g: v for g, v in state.receipts.items() if g in active_groups}
            state.errors = {g: v for g, v in state.errors.items() if g in active_groups or g == -1}
            committed_receipts = {g: v for g, v in committed_receipts.items() if g in active_groups}
        # The mirror is a file consumer, not a price authority. Never retain
        # an ingress lock while filtering/formatting the pool, or call virtual
        # healthy() here: DualMarket's implementation also reads book locks.
        mono = time.monotonic()
        ready = (bool(state.generation) and not state.overloaded and not state.errors
            and len(state.receipts) == len(state.generation)
            and all(mono-row[0] <= ticker_ws.MAX_SILENCE_SECONDS for row in state.receipts.values())
            and all(index in committed_receipts and committed_receipts[index][0] == generation
                    for index,generation in state.generation.items()))
        success = min((row[1] for row in committed_receipts.values()), default=0)
        return dict(schema_version=1, source='trade_internal_aggTrade_after_decision',
            status='ok' if ready else 'error', sequence=sequence,
            updated_at_utc=utc_now_iso(), last_success_epoch=success or None,
            prices=self._mirror_prices(state, committed),
            groups_total=len(state.generation), groups_ready=len(state.receipts),
            error='; '.join(state.errors.values()), decision_before_mirror=True)

    def _mirror_prices(self, state, committed):
        return {symbol:dict(price=tick.price, exchange_time_ms=tick.exchange_ms)
                for symbol,tick in committed.items()
                if tick.generation == state.generation[tick.group]}

    def write_mirror(self):
        atomic_write_json(self.output, self.snapshot())

    def bar_volume(self):
        with self._lock:
            rows = dict(self._volume_bars)
            if self._volume_bar:
                rows[self._volume_bar] = self.counts['received']-self._volume_bar_base
            return rows

    def metrics(self, *, fresh_prices=None, decision_percentiles=True, stream_healthy=None, checkpoint=None):
        with self._lock:
            now = time.monotonic()
            previous, counts = self._rate_sample
            if now-previous >= 1:
                self._rates = {key: (self.counts[key]-counts[key])/(now-previous) for key in self._rate_keys}
                self._rate_window_seconds = now-previous
                self._rate_sample = (now, {key: self.counts[key] for key in self._rate_keys})
            counts, rates = dict(self.counts), dict(self._rates)
            ingress_stalls = list(self._ingress_stalls)
            counts['enqueued'] += self.events.replayed.get(self.source, 0)
            counts['screened_replayed'] = self.events.replayed.get(self.source, 0)
            samples = list(self.latencies_us) if decision_percentiles else ()
            admissions = list(self.admission_latencies_us[-64:])
            received_symbols, peak = len(self.processed), max(self.queue_peak, self.events.peak)
        # Diagnostics must not hold the ingress lock while sorting samples or
        # evaluating the quote map. Receivers keep draining during this work.
        values = sorted(samples)
        percentile = lambda p: values[min(len(values)-1, int((len(values)-1)*p))] if values else None
        connections = []
        for index, row in enumerate(tuple(self._ws_connections.values()), 1):
            connections.append(row.snapshot())
            if checkpoint is not None and index % 8 == 0:
                checkpoint()  # Outside the receiver lock; display work only.
        if self._socket_load:
            counts['ws_load'] = self._socket_load.snapshot()
        return dict(counts, ingress_stalls=ingress_stalls, queue=self.events.qsize(), queue_peak=peak,
                        receive_per_second=rates['received'], decide_per_second=rates['decided'],
                        enqueue_per_second=rates['enqueued'], unchanged_per_second=rates['unchanged'],
                        rate_window_seconds=self._rate_window_seconds,
                        expired_per_second=rates['rejected_backlog'], old_per_second=rates['rejected_old'],
                        source_age_observed_per_second=rates['source_age_observed'],
                        discarded_per_second=rates['overload_discarded'],
                        healthy=self.healthy() if stream_healthy is None else stream_healthy,
                        screened_far_per_second=rates['screened_far'],
                        subscribed=len(self.symbols) if self._subscription_symbols is None else len(self._subscription_symbols),
                        received_symbols=received_symbols,
                        fresh_symbols=len(self.prices() if fresh_prices is None else fresh_prices),
                        receive_to_decision_us_p50=percentile(.5),
                        receive_to_decision_us_p95=percentile(.95),
                        receive_to_decision_us_p99=percentile(.99),
                        receive_to_decision_us_max=values[-1] if values else None,
                        admission_dispatch_us_samples=admissions,
                        connections=connections,
                        note='includes decision+durable intent+dispatch, not exchange ACK; rolling samples')

    async def _receive(self):
        await self._receive_feeds(((self, 'aggTrade', ticker_ws.MARKET_SUBSCRIBE_WS_BASE, True),))

    @staticmethod
    def _subscription_tick_current(feed, tick):
        symbols = getattr(feed, '_subscription_symbols', None)
        return (symbols is None or (tick.symbol in symbols
                and tick.receive_seq > feed._subscription_cutoffs.get(tick.symbol, 0)))

    def set_signal_subscriptions(self, symbols):
        """Owner publishes an immutable set only when Signal/owned membership changes.

        Relay sockets and market-machine subscriptions are deliberately untouched.
        WS connections receive incremental changes, including load handoffs.
        """
        symbols = frozenset(s for s in symbols if s in self.group_for)
        feeds = [self]
        if hasattr(self, 'book'):
            feeds.append(self.direct_book if self.direct_book is not None else self.book)
        changed = False
        for feed in feeds:
            with feed._lock:
                previous = feed._subscription_symbols
                if previous == symbols:
                    continue
                removed = (set(feed.symbols) if previous is None else previous) - symbols
                feed._subscription_symbols = symbols
                for symbol in removed:
                    if feed.entry_opportunities is not None:
                        feed.entry_opportunities.forget_source_symbol(feed.source, symbol)
                    # Fence old queued events even after remove -> resubscribe.
                    feed._subscription_cutoffs[symbol] = feed.counts['received']
                    for cache in (feed.latest_ingress, feed.processed, feed.committed,
                                  feed.rejected_ingress, feed._price_run_start, feed._last_tick_wake):
                        cache.pop(symbol, None)
                    feed._entry_recheck_symbols.discard(symbol)
                    feed._drop_windows.pop(symbol, None)
                changed = True
        if changed:
            LOG.info('trade Signal subscriptions eligible_or_managed=%d universe=%d', len(symbols), len(self.symbols))
            loop = self._loop
            if loop is not None and not loop.is_closed():
                loop.call_soon_threadsafe(self._refresh_subscription_controls)

    def _refresh_subscription_controls(self):
        for feed in {f for f, _, _ in self._subscription_controls}:
            feed._socket_load.startup()
            feed._socket_load.refresh()

    async def _startup_pause(self):
        deadline = time.perf_counter()+1.
        while (remaining := deadline-time.perf_counter()) > 0:
            await asyncio.sleep(remaining)  # Windows event-loop clocks may wake a timer early.

    async def _launch_receivers(self, feeds, tasks):
        specs = [(feed, stream, base, subscribe, index, group)
                 for feed, stream, base, subscribe in feeds
                 for index, group in enumerate(feed.groups, 1)]
        LOG.info('market receiver configuration total_connections=%s feeds=%s', len(specs),
                 [dict(stream=stream, endpoint=base, subscribe=subscribe, groups=len(feed.groups),
                       group_sizes=[len(g) for g in feed.groups]) for feed, stream, base, subscribe in feeds])
        for offset, (feed, stream, base, subscribe, index, group) in enumerate(specs):
            if self._async_stop.is_set():
                break
            startup_done = asyncio.Event()
            tasks.append(asyncio.create_task(self._supervise_receiver(feed, stream, base, subscribe,
                index, group, startup_done)))
            if feed._subscription_symbols is not None:
                continue  # Dormant shards must not delay other newly eligible symbols.
            await startup_done.wait()
            if offset+1 < len(specs) and not self._async_stop.is_set():
                await self._startup_pause()

    async def _supervise_receiver(self, feed, stream, base, subscribe, index, group, startup_done):
        retry = 1.
        options = {}
        if feed._subscription_symbols is not None:
            from collectors.ws_subscriptions import DynamicSubscriptions
            if feed._socket_load is None:
                feed._socket_load = SocketLoad(feed)
            feed._socket_load.startup()
            control = DynamicSubscriptions(s for s in group if s in feed._subscription_symbols)
            feed._socket_load.controls[index] = control
            self._subscription_controls += ((feed, group, control),)
            options['subscriptions'] = control
            startup_done.set()  # Signal, not a 35s handshake timer, gates dormant shards.
        while not self._async_stop.is_set():
            attempt_done = asyncio.Event()
            receiver = asyncio.create_task(ticker_ws.consume_group(group, feed,
                base=base, stream_kind=stream, ping_interval=30, ping_timeout=20, read_timeout=None,
                reconnect_before=None, stop=self._async_stop, group_index=index,
                subscribe=subscribe, startup_done=attempt_done, connect_limiter=self._connect_limiter,
                max_queue=cfg.WS_RECEIVE_MAX_QUEUE, **options))
            waiting = asyncio.create_task(attempt_done.wait())
            try:
                completed, _ = await asyncio.wait((receiver, waiting), timeout=None if options else RECEIVER_STARTUP_TIMEOUT,
                                                 return_when=asyncio.FIRST_COMPLETED)
                if not completed:
                    raise TimeoutError(f'receiver startup handshake/subscription exceeded {RECEIVER_STARTUP_TIMEOUT}s')
                startup_done.set()
                await receiver
                if not self._async_stop.is_set():
                    raise RuntimeError('market receiver exited unexpectedly')
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                feed.group_failed(index, f'receiver_task_failure: {type(exc).__name__}: {exc}')
                LOG.exception('market receiver task failed stream=%s group=%s; independent restart', stream, index)
            finally:
                startup_done.set()  # A failed group must not block remaining groups.
                receiver.cancel()
                waiting.cancel()
                await asyncio.gather(receiver, waiting, return_exceptions=True)
            if not self._async_stop.is_set():
                await asyncio.sleep(retry)
                retry = min(retry*2, 30.)

    async def _receive_feeds(self, feeds, *, auxiliary=()):
        self._loop = asyncio.get_running_loop()
        self._async_stop = asyncio.Event()
        self._subscription_controls = ()
        self._connect_limiter = ConnectLimiter(concurrency=2, interval=.25)
        tasks = []
        if self._closing.is_set():
            self._async_stop.set()
        for feed, *_ in feeds:
            feed._socket_load = None
        startup = asyncio.create_task(self._launch_receivers(feeds, tasks))
        stopping = asyncio.create_task(self._async_stop.wait())
        monitor = asyncio.create_task(self._monitor_loop())
        auxiliaries = [asyncio.create_task(factory(self._async_stop)) for factory in auxiliary]
        tasks.extend(auxiliaries)
        try:
            watched = {startup, stopping, *auxiliaries}
            while not stopping.done():
                completed, _ = await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
                for task in completed:
                    if task is stopping:
                        continue
                    await task  # Propagate bind/launch failures; never silently lose an ingress task.
                    watched.remove(task)
                    if task in auxiliaries and not self._async_stop.is_set():
                        raise RuntimeError('auxiliary market ingress exited unexpectedly')
        finally:
            startup.cancel()
            stopping.cancel()
            monitor.cancel()
            await asyncio.gather(startup, stopping, monitor, return_exceptions=True)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _monitor_loop(self):
        # One probe per receiver loop, ten times/second, never per market frame.
        samples = []
        next_balance = 0.
        while not self._async_stop.is_set():
            expected = time.monotonic()+.1
            await asyncio.sleep(.1)
            lag = max(0., time.monotonic()-expected)
            if expected >= next_balance:
                next_balance = expected+1
                for feed in {f for f, _, _ in self._subscription_controls}:
                    feed._socket_load.poll(time.monotonic())
            samples.append(lag)
            del samples[:-100]
            self._ws_loop_lag_ms = max(samples)*1000
            if hasattr(self, 'book') and getattr(self, 'depth_relay', None) is None:
                self.book._ws_loop_lag_ms = self._ws_loop_lag_ms
            if getattr(self, 'direct_book', None) is not None:
                self.direct_book._ws_loop_lag_ms = self._ws_loop_lag_ms
            if self.request_activity is not None:
                self.request_activity.observe_loop_lag(lag)

    def start(self):
        def receive():
            try:
                asyncio.run(self._receive())
            except Exception:
                LOG.exception('market receiver stopped; admissions disabled')
                with self._lock:
                    self.errors[-1] = 'market receiver stopped'
                self._wake()
        def writer():
            while not self._closing.is_set():
                try:
                    self.write_mirror()
                except Exception:
                    LOG.exception('price mirror write failed; internal decision path remains independent')
                self._closing.wait(max(.02, cfg.WS_MIRROR_SECONDS))
        for name, target in (('direct-market-ws', receive), ('direct-price-mirror', writer)):
            thread = threading.Thread(target=target, name=name, daemon=True)
            self._threads.append(thread)
            thread.start()

    def close(self):
        self._closing.set()
        if self._loop and self._async_stop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._async_stop.set)
        for thread in self._threads:
            thread.join(timeout=20)
        with self._lock:
            self.errors[-1] = 'trade stopped'
        try:
            self.write_mirror()
        except Exception:
            LOG.exception('cannot publish stopped market state')

    def entry_prices(self, symbols=None):
        return self.prices(symbols)

    def entry_price(self, symbol):
        return self.entry_prices([symbol]).get(symbol)

    def entry_quote(self, symbol):
        price = self.entry_prices([symbol]).get(symbol)
        return dict(tick=price, bid0=None, selected=price, source='tick' if price is not None else None)


class DualMarket(DirectMarket):
    """Independent aggTrade/bookTicker feeds; only aggTrade values mark positions."""
    def __init__(self, symbols, output, *, group_size=100, book_group_size=135,
                 relay_group_size=50, book_source=None, relay_options=None, **kwargs):
        super().__init__(symbols, output, group_size=group_size, **kwargs)
        self.book_source = cfg.WS_BOOK_SOURCE if book_source is None else book_source
        if self.book_source not in ('direct', 'relay'):
            raise ValueError('V9711_BOOK_SOURCE must be direct or relay')
        # Relay shard/group IDs are produced upstream using the configured
        # relay group size; local direct bookTicker has its own 135-symbol map.
        book_cache_group_size = relay_group_size if self.book_source == 'relay' else book_group_size
        self.book = DirectMarket(symbols, output, group_size=book_cache_group_size,
                                 source='bid0', dedupe_unchanged=True, **kwargs)
        self.book.events = self.events  # one owner, distinct per-feed generations
        self.book.root_market = self
        self.events.refresh_quotes['bid0'] = self.book.quote_tick
        self.book.update_book = self.update_book
        self._book_ids = {}
        self._entry_reject_cutoffs = {}  # Owner-only, process-local; never a valuation cutoff.
        self.depth_relay = None
        self.direct_book = None
        if self.book_source == 'relay':
            from .depth_relay import DepthRelayServer
            self.depth_relay = (DepthRelayServer(self, **relay_options) if relay_options is not None
                                else DepthRelayServer.configured(self))
            self.book.relay_age_diagnostic_ms = self.depth_relay.max_age_ms
            self.book.error_source = 'relay'
            self.direct_book = DirectMarket(symbols, output, group_size=book_group_size,
                                            source='bookTicker', dedupe_unchanged=True, **kwargs)
            self.direct_book.events = self.events
            self.direct_book.root_market = self
            self.events.refresh_quotes['bookTicker'] = self.direct_book.quote_tick
            self.direct_book.update_book = self.update_direct_book
        self.book_feeds = (self.book,) if self.direct_book is None else (self.book, self.direct_book)
        self.quote_feeds = (self, *self.book_feeds)
        from .entry_opportunities import EntryOpportunities
        self.entry_opportunities = EntryOpportunities()
        for feed in self.book_feeds:
            feed.entry_opportunities = self.entry_opportunities
        self._direct_book_ids = {}
        self.depth_backlog_resets = 0
        self.depth_backlog_discarded = 0

    def feed_for(self, source):
        if source == 'bookTicker' and self.direct_book is not None:
            return self.direct_book
        return self.book if source == 'bid0' else self

    def diagnostics_bar_load(self):
        ticks, bids = self.bar_volume(), {}
        for feed in self.book_feeds:
            for bar, count in feed.bar_volume().items():
                bids[bar] = bids.get(bar, 0)+count
        return {bar: dict(tick_received=ticks.get(bar, 0), depth_received=bids.get(bar, 0))
                for bar in ticks.keys() | bids.keys()}

    def reject_entry_quotes(self, symbol, watermarks=None):
        """Require evidence newer than the ingress view that rejected a send."""
        if watermarks is None:
            watermarks = {}
            for feed in self.quote_feeds:
                with feed._lock:
                    latest = feed.latest_ingress.get(symbol)
                    watermarks[feed.source] = latest.receive_seq if latest else 0
        previous = self._entry_reject_cutoffs.get(symbol, {})
        self._entry_reject_cutoffs[symbol] = {
            source: max(previous.get(source, 0), int(watermarks.get(source) or 0))
            for source in (feed.source for feed in self.quote_feeds)}
        for feed in self.quote_feeds:
            with feed._lock:
                feed._entry_recheck_symbols.add(symbol)
        self.entry_opportunities.reject_through(symbol, self._entry_reject_cutoffs[symbol])
        self._replay_newer_entry_quote(symbol)

    def _replay_newer_entry_quote(self, symbol):
        """Wake for an equal-price refresh coalesced before its reject callback.

        Reuse the real ingress object and the queue's bounded deferred-replay
        mechanism. No new receipt/time/sequence or owner price is published.
        Queue then feed is the same lock order as ingress far completion.
        """
        events = self.events
        with events.not_full:
            clock, latest, selected_feed = self._quote_clock(), None, None
            cutoffs = self._entry_reject_cutoffs[symbol]
            for feed in self.quote_feeds:
                with feed._lock:
                    tick = feed.latest_ingress.get(symbol)
                    if (tick is None or tick.receive_seq <= cutoffs.get(feed.source, 0)
                            or self._locked_quote_price(feed, tick, clock) is None):
                        continue
                    if latest is None or (tick.received_ns, -(tick.price_value if tick.price_value is not None else float(tick.price))) > (
                            latest.received_ns, -(latest.price_value if latest.price_value is not None else float(latest.price))):
                        latest, selected_feed = tick, feed
            if latest is None:
                return
            bucket = events.queue.get(symbol)
            if bucket is not None:
                tail = bucket[0][-1][1]
                with selected_feed._lock:
                    if (tail.source == latest.source and
                            (tail is latest or selected_feed.quote_tick(symbol, tail) is latest)):
                        # A second paired rejection can re-arm this flag after
                        # the first already queued its causal equal-price run.
                        selected_feed._entry_recheck_symbols.discard(symbol)
                return
            # One pending re-evaluation suffices for all three same-symbol
            # sources. Only deferred snapshots are replaced, never queued
            # transitions or a remembered exact-bar touch.
            for feed in self.quote_feeds:
                events._rescreen.pop((symbol, feed.source), None)
            if (symbol in events._inflight
                    or events.maxsize > 0 and events._qsize() >= events.maxsize):
                events._rescreen[symbol, latest.source] = latest
                selected_feed._entry_recheck_symbols.discard(symbol)
                return
            events._put(latest)
            events.unfinished_tasks += 1
            events.replayed[latest.source] = events.replayed.get(latest.source, 0)+1
            selected_feed._entry_recheck_symbols.discard(symbol)
            events.not_empty.notify()

    def _post_rejection_price(self, feed, symbol, price, cutoff):
        if price is not None:
            with feed._lock:
                tick = feed.quote_tick(symbol, feed.processed.get(symbol))
                if tick is None or tick.receive_seq <= cutoff:
                    return None
        return price

    def update_book(self, symbol, bid, quantity, stamp, update_id, *, event_time_ms=None,
                    ask=None, ask_quantity=None, relay_timing=None, observation_only=False):
        return self._update_book(self.book, self._book_ids, symbol, bid, quantity, stamp, update_id,
            event_time_ms=event_time_ms, ask=ask, ask_quantity=ask_quantity, relay_timing=relay_timing,
            observation_only=observation_only)

    def update_direct_book(self, symbol, bid, quantity, stamp, update_id, **kwargs):
        return self._update_book(self.direct_book, self._direct_book_ids,
                                 symbol, bid, quantity, stamp, update_id, **kwargs)

    def _update_book(self, feed, ids, symbol, bid, quantity, stamp, update_id, *, event_time_ms=None,
                     ask=None, ask_quantity=None, relay_timing=None, observation_only=False):
        # Keep exchange decimal text in the cache; float conversion is only
        # for finite/positive price validation and must not rewrite source data.
        bid_text = bid if isinstance(bid, str) else str(bid)
        quantity_text = quantity if isinstance(quantity, str) else str(quantity)
        try:
            bid_value, update_id = float(bid_text), int(update_id)
        except (ValueError, TypeError, OverflowError):
            return False
        if (symbol not in feed.group_for or update_id <= 0
                or not math.isfinite(bid_value)):
            return False
        group = feed.group_for[symbol]
        protected = feed.entry_opportunities is not None and feed.entry_opportunities.enabled
        # Local queue epoch changes are not a new exchange book stream.
        # Keep duplicate/update ordering intact across a pressure burst.
        key = ((feed.source_epochs if protected else feed.generation)[group], update_id)
        old = ids.get(symbol)
        if old and key[0] == old[0] and key[1] <= old[1]:
            feed.record_quote_rejection(symbol, stamp, feed._last_wire_ns or time.monotonic_ns(),
                'duplicate_or_old_update', event_ms=event_time_ms, relay_timing=relay_timing)
            return False
        # Entry decisions compare prices. Quantity is retained as depth
        # context, but an age/size threshold must not hide a positive bid.
        # An absent book price (zero) still invalidates the cached bid.
        valid = bid_value > 0
        accepted = feed.update(symbol, bid_text, stamp, valid=valid,
                                    quantity=quantity_text, event_time_ms=event_time_ms or stamp,
                                    ask=ask, ask_quantity=ask_quantity, relay_timing=relay_timing,
                                    observation_only=observation_only, numeric_price=bid_value)
        if accepted:
            if feed.group_for[symbol] != group:
                key = ((feed.source_epochs if protected else feed.generation)[feed.group_for[symbol]], update_id)
            ids[symbol] = key
        return accepted

    @staticmethod
    def _quote_clock():
        return time.monotonic(), time.time(), time.monotonic_ns()

    def _quote(self, feed, symbol, tick=None, *, clock=None, refresh=True):
        clock = self._quote_clock() if clock is None else clock
        with feed._lock:
            tick = feed.processed.get(symbol) if tick is None else tick
            if refresh:
                tick = feed.quote_tick(symbol, tick)
            return self._locked_quote_price(feed, tick, clock)

    def _entry_tick_price(self, feed, symbol, clock, cutoff=0):
        """Read ordered, live-generation evidence; quote age is diagnostic only."""
        with feed._lock:
            tick = feed.quote_tick(symbol, feed.processed.get(symbol))
            if tick is None or tick.receive_seq <= cutoff:
                return None
            return self._locked_quote_price(feed, tick, clock)

    def _locked_quote_price(self, feed, tick, clock):
        mono, epoch, nano = clock
        if self._closing.is_set() or feed.overloaded or -1 in self.errors or not tick or not tick.valid:
            return None
        if not DirectMarket._subscription_tick_current(feed, tick):
            return None
        receipt = feed.receipts.get(tick.group)
        if (receipt is None or tick.group in feed.errors or tick.generation != feed.generation[tick.group]
                or tick.exchange_ms/1000 > epoch+5 or tick.received_ns > nano):
            return None
        try:
            price = tick.price_value if tick.price_value is not None else float(tick.price)
        except (TypeError, ValueError, OverflowError):
            return None
        return price if math.isfinite(price) and price > 0 else None

    def healthy(self):
        clock = self._quote_clock()
        return any(self._quote(feed, symbol, clock=clock) is not None
                   for symbol in self.symbols for feed in self.quote_feeds)

    def _book_evidence(self, symbol, clock, *, mode='owner', event=None, watermarks=None,
                       received_after_epoch_ms=0.):
        """Select the newest valid book across independently fenced sources.

        A lower, older relay bid cannot override a newer bookTicker rebound.
        Each source retains its own update IDs, generations and retry watermark.
        """
        best_price, best_tick, expired = None, None, False
        cutoffs = self._entry_reject_cutoffs.get(symbol, {})
        for feed in self.book_feeds:
            if mode == 'admission':
                price, tick, old = self._admission_evidence(
                    feed, symbol, cutoffs.get(feed.source, 0), clock, event)
                expired = expired or old
            else:
                with feed._lock:
                    tick = (feed.latest_ingress.get(symbol) if mode == 'send' else
                            feed.quote_tick(symbol, feed.processed.get(symbol)))
                    if watermarks is not None:
                        watermarks[feed.source] = tick.receive_seq if tick else 0
                    price = self._locked_quote_price(feed, tick, clock)
                    if tick is not None and mode == 'owner' and tick.receive_seq <= cutoffs.get(feed.source, 0):
                        price = None
            if (price is not None and received_after_epoch_ms
                    and tick.received_epoch_ms < received_after_epoch_ms):
                continue
            if price is not None and (best_tick is None or
                    (tick.exchange_ms, tick.received_ns) > (best_tick.exchange_ms, best_tick.received_ns)):
                best_price, best_tick = price, tick
        return best_price, best_tick, expired

    def order_allowed(self, symbol):
        return self.entry_price(symbol) is not None

    def entry_price(self, symbol):
        clock = self._quote_clock()
        tick = self._entry_tick_price(self, symbol, clock,
            self._entry_reject_cutoffs.get(symbol, {}).get('tick', 0))
        bid, _, _ = self._book_evidence(symbol, clock)
        return bid if tick is None else tick if bid is None else min(tick, bid)

    def prices(self, symbols=None):
        # Deliberately keep tick-only valuation and the signal price mirror.
        clock = self._quote_clock()
        return {symbol: price for symbol in (self.symbols if symbols is None else symbols)
                if (price := self._quote(self, symbol, clock=clock)) is not None}

    def price_maps(self, symbols=None, *, admissions=None, admission_events=None):
        """One owner-cycle view; send guards always re-read live feed health."""
        clock = self._quote_clock()
        ticks, bids, entries = {}, {}, {}
        for symbol in self.symbols if symbols is None else symbols:
            tick = self._quote(self, symbol, clock=clock)
            bid, _, _ = self._book_evidence(symbol, clock)
            if tick is not None:
                ticks[symbol] = tick
            cutoffs = self._entry_reject_cutoffs.get(symbol)
            entry_tick = self._entry_tick_price(self, symbol, clock,
                cutoffs.get('tick', 0) if cutoffs else 0)
            if bid is not None:
                bids[symbol] = bid
            if admissions is not None and symbol in admissions:
                quote = admissions[symbol] = self.admission_quote(symbol, clock=clock,
                    event=admission_events.get(symbol) if admission_events else None)
                selected = quote['selected']
            else:
                selected = bid if entry_tick is None else entry_tick if bid is None else min(entry_tick, bid)
            if selected is not None:
                entries[symbol] = selected
        return ticks, bids, entries

    def presentation_prices(self, *, checkpoint=None):
        """Copy feed references under three short locks; calculate outside them.

        This replaces thousands of lock acquisitions in each full feedback
        scan. It deliberately leaves live owner/admission/send reads alone.
        Frozen quote references preserve each feed's processed-price ordering,
        equal-price refresh, generations, health, TTL and retry watermarks.
        """
        clock = self._quote_clock()
        feeds = []
        for feed in self.quote_feeds:
            with feed._lock:
                feeds.append(SimpleNamespace(source=feed.source,
                    processed=dict(feed.processed), latest_ingress=dict(feed.latest_ingress),
                    generation=dict(feed.generation), errors=dict(feed.errors),
                    receipts=dict(feed.receipts), overloaded=feed.overloaded,
                    _subscription_symbols=feed._subscription_symbols,
                    _subscription_cutoffs=dict(feed._subscription_cutoffs),
                    dedupe_unchanged=feed.dedupe_unchanged, coalesce_equal_trades=feed.coalesce_equal_trades,
                    _price_run_start=dict(feed._price_run_start),
                    relay_age_reference_ms=getattr(feed,'relay_age_diagnostic_ms',cfg.WS_ENTRY_QUOTE_MAX_AGE_SECONDS*1000)))
        ticks, bids, entries = {}, {}, {}
        healthy, fresh_direct = False, 0 if self.direct_book is not None else None
        feed_healthy = [False]*len(feeds)
        reject_cutoffs = {s: dict(v) for s, v in self._entry_reject_cutoffs.items()}
        for symbol_index, symbol in enumerate(self.symbols, 1):
            cutoffs = reject_cutoffs.get(symbol, {})
            best_tick, best_bid, entry_tick = None, None, None
            for index, feed in enumerate(feeds):
                tick = DirectMarket.quote_tick(feed,symbol,feed.processed.get(symbol))
                price = self._locked_quote_price(feed,tick,clock)
                healthy = healthy or price is not None
                feed_healthy[index] |= price is not None
                if index == 0:
                    if price is not None:
                        ticks[symbol] = price
                        if tick.receive_seq > cutoffs.get(feed.source,0):
                            entry_tick = price
                elif price is not None and tick.receive_seq > cutoffs.get(feed.source,0):
                    if best_tick is None or (tick.exchange_ms,tick.received_ns) > (best_tick.exchange_ms,best_tick.received_ns):
                        best_tick, best_bid = tick, price
                if feed.source == 'bookTicker':
                    latest = feed.latest_ingress.get(symbol)
                    fresh_direct += int(latest is not None and latest.receive_seq > 0
                        and self._locked_quote_price(feed,latest,clock) is not None)
            if best_bid is not None:
                bids[symbol] = best_bid
            selected = best_bid if entry_tick is None else entry_tick if best_bid is None else min(entry_tick,best_bid)
            if selected is not None:
                entries[symbol] = selected
            if checkpoint is not None and symbol_index % 32 == 0:
                checkpoint()  # Only frozen display references, no feed lock.
        return PresentationPrices((ticks,bids,entries),fresh_direct,healthy,clock[1],tuple(feed_healthy))

    def entry_quote(self, symbol):
        clock = self._quote_clock()
        tick = self._entry_tick_price(self, symbol, clock,
            self._entry_reject_cutoffs.get(symbol, {}).get('tick', 0))
        bid, book_tick, _ = self._book_evidence(symbol, clock)
        candidates = [(price, source) for price, source in ((tick, 'tick'), (bid, 'bid0')) if price is not None]
        selected, source = min(candidates, default=(None, None))
        quantity = float(book_tick.quantity or 0) if book_tick is not None else None
        return dict(tick=tick, bid0=bid, selected=selected, source=source,
                    bid_quantity=quantity)

    def send_quote(self, symbol):
        """Final guard reads ingress, without advancing ordered owner state.

        A rebound/invalidation already received must revoke an older decision.
        Quote age never invalidates a cached positive price. Actual feed
        lifecycle, quote ordering and price validity are still checked here.
        """
        clock = self._quote_clock()
        watermarks = {}
        with self._lock:
            latest = self.latest_ingress.get(symbol)
            watermarks['tick'] = latest.receive_seq if latest else 0
            tick = self._locked_quote_price(self, latest, clock)
        bid, book_tick, _ = self._book_evidence(symbol, clock, mode='send', watermarks=watermarks)
        prices = dict(tick=tick, bid0=bid)
        quantity = float(book_tick.quantity or 0) if book_tick is not None else None
        selected, source = min(((p, s) for s, p in prices.items() if p is not None), default=(None, None))
        return dict(prices, selected=selected, source=source, bid_quantity=quantity,
                    bid_origin=('depth5_relay' if book_tick.relay_timing else 'bookTicker') if book_tick else None,
                    observed_watermarks=watermarks)

    def opportunity_evidence_valid(self, evidence):
        """Historical observation authority is not an owner queue generation."""
        symbol = evidence['symbol']
        policy = self.entry_opportunities.policies.get(symbol)
        now = time.time()*1000
        if (not policy or policy.token != evidence['policy_token']
                or not policy.bar <= now < policy.bar+cfg.BAR_MS):
            return False
        feed = self.feed_for(evidence['source'])
        clock = self._quote_clock()
        with feed._lock:
            latest = feed.latest_ingress.get(symbol)
            cutoff = self._entry_reject_cutoffs.get(symbol, {}).get(feed.source, 0)
            return bool(evidence['source_epoch'] == feed.source_epochs.get(evidence['group'])
                and self._locked_quote_price(feed, latest, clock) is not None
                and evidence['receive_seq'] > feed._subscription_cutoffs.get(symbol, 0)
                and (evidence['kind'].startswith('touch') or evidence['receive_seq'] > cutoff))

    def opportunity_quote(self, claim):
        symbol, policy, _, proofs = claim
        best = None
        # Several stages can point to the SAME physical frame. Prefer touch
        # authority, then price/time; validate each frame only once and stop at
        # the first valid one. No repeated source locks/clocks for four stages.
        ranked = sorted(proofs, key=lambda p: (
            p[0].price_value if p[0].price_value is not None else float(p[0].price),
            not p[2].startswith('touch'), p[0].received_ns))
        seen = set()
        for tick, epoch, kind in ranked:
            if kind == 'rapid' and not 0 <= claim.attempt_epoch_ms-tick.event_ms <= 250:
                continue
            identity = tick.source, tick.receive_seq
            if identity in seen:
                continue
            seen.add(identity)
            evidence = dict(symbol=symbol, policy_token=policy.token, source=tick.source,
                source_epoch=epoch, group=tick.group, receive_seq=tick.receive_seq, kind=kind)
            if self.opportunity_evidence_valid(evidence):
                price = tick.price_value if tick.price_value is not None else float(tick.price)
                best = price, tick, evidence
                break
        if best is None:
            return None, None
        price, tick, evidence = best
        touch = self.touch_quote(symbol, tick) if evidence['kind'].startswith('touch') else None
        if touch:
            quote = touch
        else:
            key = 'tick' if tick.source == 'tick' else 'bid0'
            quote = dict(tick=price if key == 'tick' else None, bid0=price if key == 'bid0' else None,
                selected=price, source=key, missing_reason=None,
                timing=dict(quote_source='tick' if key == 'tick' else 'depth', quote_origin='ingress_opportunity',
                    exchange_time_ms=tick.exchange_ms, event_time_ms=tick.event_ms,
                    received_epoch_ms=tick.received_epoch_ms, _received_ns=tick.received_ns))
        quote['opportunity_evidence'] = evidence
        first_ns, first_ms = claim.first_owner[tick.source, evidence['kind']]
        quote['timing'].update(
            opportunity_first_owner_epoch_ms=first_ms, _opportunity_first_owner_ns=first_ns,
            opportunity_attempt_epoch_ms=claim.attempt_epoch_ms,
            _opportunity_attempt_ns=claim.attempt_ns, opportunity_attempts=claim.attempts)
        if tick.source != 'tick':
            quote['bid_origin'] = 'depth5_relay' if tick.relay_timing else 'bookTicker'
        if tick.relay_timing:
            quote['timing'].update(relay_origin_received_ms=tick.relay_timing[0],
                relay_sent_ms=tick.relay_timing[1], relay_received_ms=tick.relay_timing[2],
                relay_source_age_ms=tick.relay_timing[3]/1000)
        return quote, tick

    def _admission_evidence(self, feed, symbol, cutoff, clock, event):
        with feed._lock:
            latest = feed.latest_ingress.get(symbol)
            if (event is not None and event.symbol == symbol and event.source == feed.source
                    and event.receive_seq > cutoff and event.generation == feed.generation[event.group]):
                # Preserve ordered crossings even if a later rebound is already
                # waiting on ingress. Age does not revoke positive evidence;
                # lifecycle, validity, future clocks and cutoffs still do.
                latest = feed.quote_tick(symbol, event)
            if latest is None or latest.receive_seq <= cutoff:
                return None, None, False
            price = self._locked_quote_price(feed, latest, clock)
            return price, latest, False

    def admission_price(self, symbol, *, event=None):
        clock = self._quote_clock()
        touch = self.touch_quote(symbol, event, clock=clock)
        if touch is not None:
            return touch['selected']
        cutoffs = self._entry_reject_cutoffs.get(symbol, {})
        tick, _, _ = self._admission_evidence(self, symbol, cutoffs.get('tick', 0), clock, event)
        bid, _, _ = self._book_evidence(symbol, clock, mode='admission', event=event)
        return bid if tick is None else tick if bid is None else min(tick, bid)

    def admission_quote(self, symbol, *, clock=None, event=None, received_after_epoch_ms=0.):
        """Capture the price and its evidence together, before selecting a new ordinary order."""
        if clock is None:
            clock = self._quote_clock()
        touch = self.touch_quote(symbol, event, clock=clock)
        if touch is not None and (not received_after_epoch_ms or
                touch['timing']['received_epoch_ms'] >= received_after_epoch_ms):
            return touch
        cutoffs = self._entry_reject_cutoffs.get(symbol, {})
        tick_price, trade, trade_expired = self._admission_evidence(self, symbol, cutoffs.get('tick', 0), clock, event)
        if (tick_price is not None and received_after_epoch_ms
                and trade.received_epoch_ms < received_after_epoch_ms):
            tick_price = None
        bid_price, bid, bid_expired = self._book_evidence(symbol, clock, mode='admission', event=event,
            received_after_epoch_ms=received_after_epoch_ms)
        if bid_price is not None and (tick_price is None or bid_price < tick_price
                or bid_price == tick_price and bid.received_ns >= trade.received_ns):
            selected, source, tick = bid_price, 'bid0', bid
        elif tick_price is not None:
            selected, source, tick = tick_price, 'tick', trade
        else:
            selected, source, tick = None, None, None
        timing = (dict(quote_source='depth' if source == 'bid0' else 'tick',
                       exchange_time_ms=tick.exchange_ms, event_time_ms=tick.event_ms,
                       received_epoch_ms=tick.received_epoch_ms,
                       _received_ns=tick.received_ns) if tick is not None else {})
        if tick is not None and source == 'bid0':
            timing['quote_origin'] = 'bookTicker'
        if tick is not None and tick.relay_timing is not None:
            timing.update(quote_origin='depth5_relay', relay_origin_received_ms=tick.relay_timing[0],
                          relay_sent_ms=tick.relay_timing[1], relay_received_ms=tick.relay_timing[2],
                          relay_source_age_ms=tick.relay_timing[3]/1000)
        if tick is not None:
            reason = None
        elif cutoffs:
            reason = 'quote_waiting_after_send_rejection'
        elif trade is None and bid is None:
            reason = 'quote_waiting_first_tick'
        else:
            reason = 'quote_unavailable_both_sources'
        result = dict(tick=tick_price, bid0=bid_price, selected=selected, source=source, timing=timing,
                      missing_reason=reason,
                      bid_origin=('depth5_relay' if bid.relay_timing else 'bookTicker') if bid else None)
        if bid is not None and bid_price is not None and bid.relay_timing is not None:
            result['relay_evidence'] = dict(group=bid.group, generation=bid.generation,
                received_ns=bid.received_ns, source_age_us=bid.relay_timing[3])
        return result

    def touch_quote(self, symbol, event, *, clock=None):
        if event is None or event.symbol != symbol or not event.valid:
            return None
        event_price = event.price_value if event.price_value is not None else float(event.price)
        proof = event.touch or self.events.touch_plan(symbol,event_price,
            event.exchange_ms,event.received_epoch_ms)
        if proof is None:
            return None
        clock = self._quote_clock() if clock is None else clock
        if not self.events.touch_valid(event, clock[1]*1000):
            return None
        source = 'tick' if event.source == 'tick' else 'bid0'
        bar, limit, key = proof
        price = event_price
        evidence = dict(symbol=symbol, bar_ms=bar, limit=limit, plan_key=key,
                        price=price, exchange_ms=event.exchange_ms, received_epoch_ms=event.received_epoch_ms)
        return dict(tick=price if source == 'tick' else None, bid0=price if source == 'bid0' else None,
            selected=price, source=source, touch_evidence=evidence, missing_reason=None,
            bid_origin=('depth5_relay' if event.relay_timing else 'bookTicker') if source == 'bid0' else None,
            timing=dict(quote_source='tick' if source == 'tick' else 'depth',
                quote_origin='same_bar_touch', exchange_time_ms=event.exchange_ms,event_time_ms=event.event_ms,
                received_epoch_ms=event.received_epoch_ms, _received_ns=event.received_ns))

    def quote_diagnostics(self, symbol):
        """Presentation only: distinguish reception, source age and socket health."""
        clock, rows = self._quote_clock(), {}
        for feed in self.quote_feeds:
            with feed._lock:
                tick = feed.latest_ingress.get(symbol)
                rejected = feed.rejected_ingress.get(symbol)
                origin = ('relay' if feed is self.book and self.depth_relay is not None else
                          'bookTicker' if feed.source != 'tick' else 'tick')
                if tick is None:
                    row = dict(reason='no_live_quote' if rejected else 'no_quote',
                        receive_age_ms=None, effective_age_ms=None)
                else:
                    local = (clock[2]-tick.received_ns)/1e6
                    source_age = (tick.relay_timing[3]/1000 if tick.relay_timing is not None else
                                  tick.source_age_ms if tick.source_age_ms is not None else
                                  tick.received_epoch_ms-min(tick.exchange_ms,tick.event_ms))
                    total = local+max(0.,source_age)
                    reason = ('disconnected' if tick.group in feed.errors else
                              'generation_revoked' if tick.generation != feed.generation[tick.group] else
                              'invalid_book' if not tick.valid else
                              'available' if self._locked_quote_price(feed,tick,clock) is not None else 'unavailable')
                    row = dict(reason=reason, receive_age_ms=round(local,3),
                        effective_age_ms=round(total,3), exchange_age_ms=round(clock[1]*1000-tick.exchange_ms,3),
                        exchange_time_ms=tick.exchange_ms, receive_seq=tick.receive_seq)
                row['diagnostic_reference_ms'] = cfg.WS_ENTRY_QUOTE_MAX_AGE_SECONDS*1000
                observed = rejected if rejected and (tick is None or rejected.received_ns > tick.received_ns) else tick
                if observed is not None:
                    elapsed = (clock[2]-observed.received_ns)/1e6
                    timing = observed.relay_timing
                    source_age = (timing[3]/1000 if timing else
                        clock[1]*1000-elapsed-min(observed.exchange_ms, observed.event_ms))
                    row.update(last_message_age_ms=round(elapsed,3),
                        last_message_source_age_ms=round(source_age,3),
                        last_message_event_time_ms=observed.event_ms,
                        last_message_transaction_time_ms=observed.exchange_ms,
                        last_message_app_received_epoch_ms=round(clock[1]*1000-elapsed,3),
                        last_message_outcome=(observed.outcome if isinstance(observed,QuoteObservation) else
                            'source_age_observed' if observed.source_age_ms is not None and
                                observed.source_age_ms > cfg.WS_ENTRY_QUOTE_MAX_AGE_SECONDS*1000 else
                            'cache_updated' if observed.valid else 'invalid_book'))
                    if timing:
                        row.update(exchange_to_sender_ms=round(timing[0]-min(observed.exchange_ms,observed.event_ms),3),
                            sender_queue_ms=round(timing[1]-timing[0],3),
                            sender_to_receiver_ms=round(timing[2]-timing[1],3))
                rows[origin] = row
        return rows

    def relay_evidence_valid(self, evidence):
        """A frozen near-price admission still needs its original source authority.

        No secondary price read: check immutable receipt age and current group
        generation/health only, including time spent making an intent durable.
        """
        with self.book._lock:
            group = evidence.get('group')
            elapsed = (time.monotonic_ns()-evidence.get('received_ns',0))/1e9
            return (not self._closing.is_set() and not self.book.overloaded and -1 not in self.errors
                and group not in self.book.errors and evidence.get('generation') == self.book.generation.get(group)
                and elapsed >= 0)

    def entry_prices(self, symbols=None):
        if self.direct_book is not None and symbols is not None and hasattr(symbols, '__len__') and len(symbols) <= 16:
            return self._hybrid_owner_prices(symbols, entries=True)
        if (self.direct_book is not None or symbols is None
                or not hasattr(symbols, '__len__') or len(symbols) > 16):
            return self.price_maps(symbols)[2]
        # Dual positions and pending groups can reference more than eight
        # symbols. Take each feed lock once, never nest them; rejection
        # watermarks and prices refer to the very same tick.
        clock, entries = self._quote_clock(), {}
        for feed in self.quote_feeds:
            with feed._lock:
                for symbol in symbols:
                    tick = feed.quote_tick(symbol, feed.processed.get(symbol))
                    cutoffs = self._entry_reject_cutoffs.get(symbol)
                    if tick is None or (cutoffs and tick.receive_seq <= cutoffs.get(feed.source, 0)):
                        continue
                    value = self._locked_quote_price(feed, tick, clock)
                    if value is not None and (symbol not in entries or value < entries[symbol]):
                        entries[symbol] = value
        return entries

    def admission_lower_bound(self, symbol, event):
        # Include the ordered event AND all live feeds, even sources that
        # exact admission might exclude. A lower floor never hides a trade.
        price = event.price_value
        if price is None or event.symbol != symbol:
            return None
        for feed in self.quote_feeds:
            with feed._lock:
                latest = feed.latest_ingress.get(symbol)
            if latest is not None:
                if latest.price_value is None:
                    return None
                if latest.price_value < price:
                    price = latest.price_value
        return price

    def incumbent_trade_bound(self, anchors, *, live):
        # A valid trade caps min(trade, newest book). Recheck its lifecycle
        # and rejection watermark under the feed lock on every use.
        clock = self._quote_clock()
        bound = -1.
        with self._lock:
            for symbol, limit in anchors:
                frame = (self.latest_ingress.get(symbol) if live else
                         self.quote_tick(symbol, self.processed.get(symbol)))
                if not live and (cutoffs := self._entry_reject_cutoffs.get(symbol)):
                    if frame is None or frame.receive_seq <= cutoffs.get(self.source, 0):
                        return None
                value = self._locked_quote_price(self, frame, clock)
                if value is None:
                    return None
                gap = value/limit - 1
                if gap > bound:
                    bound = gap
        return bound

    def incumbent_upper_gap(self, anchors, *, live):
        # One bounded snapshot per view. quote_tick only substitutes equal
        # prices. All exact checks (including generation) remain on admission.
        cache = getattr(self, '_gap_bounds', None)
        if cache is None:
            cache = self._gap_bounds = {}
        prior = cache.get(live)
        if prior and prior[0] is anchors:
            symbols, snapshots, bound = prior[1:]
        else:
            symbols = tuple(s for s, _ in anchors)
            snapshots = bound = None
        current = []
        for feed in self.quote_feeds:
            with feed._lock:
                view = feed.latest_ingress if live else feed.processed
                current.append(tuple(map(view.get, symbols)))
        if snapshots == current:
            return bound
        bound = None
        for frames in current:
            for frame, (_, limit) in zip(frames, anchors):
                if frame is None:
                    continue
                if not limit or frame.price_value is None:
                    return None
                gap = frame.price_value/limit - 1
                if bound is None or gap > bound:
                    bound = gap
        cache[live] = anchors, symbols, current, bound
        return bound

    def _hybrid_owner_prices(self, symbols, *, entries=False):
        """Small risk/entry view: one lock per feed, with newest-book fencing.

        Keep the same tick OR newest valid book rule as per-symbol selection.
        Only small active subsets use this path, so bulk presentation cannot
        hold a receiver lock across the full market universe.
        """
        clock, prices, books = self._quote_clock(), {}, {}
        for feed in self.quote_feeds:
            with feed._lock:
                for symbol in symbols:
                    tick = feed.quote_tick(symbol, feed.processed.get(symbol))
                    if tick is None:
                        continue
                    if (entries and (cutoffs := self._entry_reject_cutoffs.get(symbol))
                            and tick.receive_seq <= cutoffs.get(feed.source, 0)):
                        continue
                    value = self._locked_quote_price(feed, tick, clock)
                    if value is None:
                        continue
                    if feed is self:
                        prices[symbol] = value
                    else:
                        previous = books.get(symbol)
                        if previous is None or (tick.exchange_ms, tick.received_ns) > previous[:2]:
                            books[symbol] = tick.exchange_ms, tick.received_ns, value
        for symbol, (_, _, value) in books.items():
            if symbol not in prices or value < prices[symbol]:
                prices[symbol] = value
        return prices

    def position_price_views(self, symbols):
        """One three-feed read for capacity valuation and immediate exit checks.

        Owner valuation and latest-ingress exit prices retain their different
        freshness/order rules. This view is local to one owner event; send
        guards continue reading ingress independently.
        """
        symbols = tuple(symbols)
        if len(symbols) > 16:
            raise ValueError('position view is limited to small active subsets')
        clock = self._quote_clock()
        owner, live, owner_books, live_books = {}, {}, {}, {}
        tokens, expires_ns, expires_epoch = [], float('inf'), float('inf')
        for feed in self.quote_feeds:
            with feed._lock:
                for symbol in symbols:
                    if symbol not in feed.group_for:
                        continue
                    processed = feed.quote_tick(symbol,feed.processed.get(symbol))
                    latest = feed.latest_ingress.get(symbol)
                    group = feed.group_for[symbol]
                    tokens.append((feed,symbol,latest,feed.generation[group],group in feed.errors,feed.overloaded))
                    value = self._locked_quote_price(feed,processed,clock)
                    current = value if latest is processed else self._locked_quote_price(feed,latest,clock)
                    if current is None and latest is not None and latest.exchange_ms/1000 > clock[1]+5:
                        expires_epoch = min(expires_epoch,latest.exchange_ms/1000-5)
                    if feed is self:
                        if value is not None:
                            owner[symbol] = value
                        if current is not None:
                            live[symbol] = current
                    else:
                        if value is not None:
                            prior = owner_books.get(symbol)
                            if prior is None or (processed.exchange_ms,processed.received_ns) > prior[:2]:
                                owner_books[symbol] = processed.exchange_ms,processed.received_ns,value
                        if current is not None:
                            prior = live_books.get(symbol)
                            if prior is None or (latest.exchange_ms,latest.received_ns) > prior[:2]:
                                live_books[symbol] = latest.exchange_ms,latest.received_ns,current,feed,latest,feed.receipts[group][0]
        for prices, books in ((owner,owner_books),(live,live_books)):
            for symbol, row in books.items():
                value = row[2]
                if symbol not in prices or value < prices[symbol]:
                    prices[symbol] = value
        # Source updates and lifecycle changes invalidate the view, not elapsed age.
        return PositionPriceView(owner,live,tuple(tokens),clock[2],clock[1],expires_ns,expires_epoch)

    def risk_prices(self, symbols=None):
        symbols = self.symbols if symbols is None else symbols
        if self.direct_book is not None and hasattr(symbols, '__len__') and len(symbols) <= 16:
            return self._hybrid_owner_prices(symbols)
        clock, prices = self._quote_clock(), {}
        if self.direct_book is not None:
            for symbol in symbols:
                tick = self._quote(self, symbol, clock=clock)
                bid, _, _ = self._book_evidence(symbol, clock, mode='risk')
                value = bid if tick is None else tick if bid is None else min(tick, bid)
                if value is not None:
                    prices[symbol] = value
            return prices
        for feed in self.quote_feeds:
            with feed._lock:
                for symbol in symbols:
                    tick = feed.quote_tick(symbol, feed.processed.get(symbol))
                    value = self._locked_quote_price(feed, tick, clock)
                    if value is not None and (symbol not in prices or value < prices[symbol]):
                        prices[symbol] = value
        return prices

    def entry_timing(self, symbol, source):
        feed = self.feed_for(source)
        with feed._lock:
            tick = feed.quote_tick(symbol, feed.processed.get(symbol))
            if tick is None or self._quote(feed, symbol, tick) is None:
                return {}
            return dict(quote_source='tick' if source == 'tick' else 'depth',
                        exchange_time_ms=tick.exchange_ms,event_time_ms=tick.event_ms,
                        received_epoch_ms=tick.received_epoch_ms,
                        _received_ns=tick.received_ns)

    def quote_state(self, symbol):
        if self.order_allowed(symbol):
            return 'quote_ready'
        if symbol in self._entry_reject_cutoffs:
            return 'quote_waiting_after_send_rejection'
        if all(symbol not in feed.processed for feed in self.quote_feeds):
            return 'quote_waiting_first_tick'
        return 'quote_unavailable_both_sources'

    def _mirror_prices(self, state, committed):
        clock = self._quote_clock()
        return {s:dict(price=tick.price, exchange_time_ms=tick.exchange_ms)
                for s,tick in committed.items()
                if self._locked_quote_price(state, DirectMarket.quote_tick(state,s,tick),clock) is not None}

    def decide(self, tick, callback):

        if tick is not None and tick.source != 'tick':
            return self.feed_for(tick.source).decide(tick, callback)
        return super().decide(tick, callback)

    def _reset_depth_backlog(self, age_ms):
        feed = self.book
        removed = self.events.discard_source('bid0', preserve_touch=True)
        with feed._lock:
            for group in feed.generation:
                feed.generation[group] += 1
            feed.processed.clear()
            feed.committed.clear()
            feed.committed_receipts.clear()
            feed.overloaded = True
            feed.counts['rejected_backlog'] += 1
            feed.counts['depth_backlog_resets'] = feed.counts.get('depth_backlog_resets', 0)+1
            feed.counts['depth_backlog_discarded'] = feed.counts.get('depth_backlog_discarded', 0)+removed+1
        self.depth_backlog_resets += 1
        self.depth_backlog_discarded += removed+1
        if feed.request_activity is not None:
            feed.request_activity.market_pressure('depth_queue_over_100ms', age_ms=age_ms)

    def metrics(self, *, price_views=None, presentation=None, checkpoint=None):
        # A feedback cycle already values the full candidate pool. Reuse that
        # presentation snapshot instead of locking and scanning every feed a
        # second time. Admission and send guards never consume this argument.
        ticks, bids, entries = (presentation.views if presentation is not None else
                               self.price_maps() if price_views is None else price_views)
        result = super().metrics(fresh_prices=ticks, decision_percentiles=False,
            stream_healthy=presentation.healthy if presentation is not None else None, checkpoint=checkpoint)
        if presentation is not None:
            result['price_snapshot_epoch'] = presentation.captured_epoch
        values = sorted(self.latencies_us + [v for feed in self.book_feeds for v in feed.latencies_us])
        for suffix, fraction in (('p50', .5), ('p95', .95), ('p99', .99)):
            result['receive_to_decision_us_'+suffix] = values[int((len(values)-1)*fraction)] if values else None
        result['receive_to_decision_us_max'] = values[-1] if values else None
        books = []
        for index, feed in enumerate(self.book_feeds, 1):
            books.append(feed.metrics(fresh_prices=bids, decision_percentiles=False,
                stream_healthy=(presentation.feed_healthy[index] if presentation is not None
                    and presentation.feed_healthy is not None else None), checkpoint=checkpoint))
            if checkpoint is not None:
                checkpoint()
        rate_windows = [result.get('rate_window_seconds', 0.)]
        for book_metrics in books:
            rate_windows.append(book_metrics.get('rate_window_seconds', 0.))
            for key in ('received', 'decided', 'rejected_old', 'rejected_backlog', 'overflow',
                        'enqueued', 'unchanged', 'overload_discarded', 'screened_far',
                        'receive_per_second', 'decide_per_second', 'enqueue_per_second', 'unchanged_per_second',
                        'expired_per_second', 'old_per_second', 'discarded_per_second',
                        'source_age_observed_per_second',
                        'screened_replayed', 'screened_far_per_second'):
                result[key] += book_metrics[key]
            result['connections'] += book_metrics.get('connections', [])
            result['ingress_stalls'] += book_metrics['ingress_stalls']
        nonzero_windows = [window for window in rate_windows if window > 0]
        result['rate_window_seconds'] = (sum(nonzero_windows)/len(nonzero_windows) if nonzero_windows else 0.)
        result['rate_window_min_seconds'] = min(nonzero_windows) if nonzero_windows else 0.
        result['rate_window_max_seconds'] = max(nonzero_windows) if nonzero_windows else 0.
        flow_keys = ('receive_per_second', 'enqueue_per_second', 'decide_per_second',
                     'unchanged_per_second', 'screened_far_per_second', 'discarded_per_second',
                     'source_age_observed_per_second', 'rate_window_seconds')
        result['market_load_sources'] = {'tick': {key: result.get(key, 0.) for key in flow_keys}}
        if self.depth_relay is not None:
            result['market_load_sources']['depth5'] = {key: books[0].get(key, 0.) for key in flow_keys}
            if self.direct_book is not None:
                result['market_load_sources']['bookTicker'] = {
                    key: books[1].get(key, 0.) for key in flow_keys}
        else:
            result['market_load_sources']['bookTicker'] = {key: books[0].get(key, 0.) for key in flow_keys}
        result['ws_load'] = dict(tick=result.get('ws_load'), bookTicker=books[-1].get('ws_load'))
        result['ws_receive_max_queue'] = cfg.WS_RECEIVE_MAX_QUEUE
        result['depth_backlog_resets'] = self.depth_backlog_resets
        result['depth_backlog_discarded'] = self.depth_backlog_discarded
        result['queue_peak'] = max(self.queue_peak, *(feed.queue_peak for feed in self.book_feeds), self.events.peak)
        result['compacted_far'] = self.events.compacted_far
        result.update(bid0_symbols=len(bids), entry_symbols=len(entries),
                      touch_decided=sum(feed.counts.get('touch_decided',0) for feed in self.quote_feeds),
                      touch_overflow=sum(feed.counts.get('touch_overflow',0) for feed in self.quote_feeds),
                      book_received=sum(feed.counts['received'] for feed in self.book_feeds),
                      book_decided=sum(feed.counts['decided'] for feed in self.book_feeds),
                      book_rejected_backlog=sum(feed.counts['rejected_backlog'] for feed in self.book_feeds),
                      book_overflow=sum(feed.counts['overflow'] for feed in self.book_feeds))
        with self._lock:
            result['tick_errors'] = dict(self.errors)
        with self.book._lock:
            result['depth_errors'] = dict(self.book.errors)
        result['proxy'] = 'disabled/direct'
        result['depth_source'] = 'depth5_relay' if self.depth_relay is not None else 'bookTicker'
        result['depth_endpoint'] = (f'tcp://{self.depth_relay.host}:{self.depth_relay.port}'
                                    if self.depth_relay is not None else ticker_ws.BOOK_SUBSCRIBE_WS_BASE)
        if self.depth_relay is not None:
            result['depth_relay'] = self.depth_relay.metrics()
            result['depth_relay'].update(book_received=self.book.counts['received'],
                                         book_decided=self.book.counts['decided'])
        if self.direct_book is not None:
            feed = self.direct_book
            clock = self._quote_clock()
            with feed._lock:
                result['bookTicker_errors'] = dict(feed.errors)
            result['bookTicker'] = dict(received=feed.counts['received'], decided=feed.counts['decided'],
                fresh_symbols=(presentation.direct_book_fresh if presentation is not None else
                    sum(self._admission_evidence(feed,s,0,clock,None)[0] is not None for s in self.symbols)),
                endpoint=ticker_ws.BOOK_SUBSCRIBE_WS_BASE)
        result['recent_errors'] = sorted(self.recent_errors()+[r for feed in self.book_feeds for r in feed.recent_errors()],
                                         key=lambda row: row['last_epoch'], reverse=True)[:5]
        result['socket_failures'] = dict(tick=self.socket_failures,
                                        depth=sum(feed.socket_failures for feed in self.book_feeds))
        return result

    async def _receive(self):
        if self.depth_relay is not None:
            # Launch aggTrade first so a slow direct book handshake cannot hold
            # up valuation; the relay listener starts independently of both.
            await self._receive_feeds(((self, 'aggTrade', ticker_ws.MARKET_SUBSCRIBE_WS_BASE, True),
                (self.direct_book, 'bookTicker', ticker_ws.BOOK_SUBSCRIBE_WS_BASE, True)),
                auxiliary=(self._run_depth_relay_threaded,))
            return
        await self._receive_feeds(((self.book, 'bookTicker', ticker_ws.BOOK_SUBSCRIBE_WS_BASE, True),
                                   (self, 'aggTrade', ticker_ws.MARKET_SUBSCRIBE_WS_BASE, True)))

    async def _run_depth_relay_threaded(self, stop):
        """Keep TCP reads independent of local WS/TLS ready-callback bursts.

        Ingress caches and the ordered owner queue already support threads.
        Only the listener loop moves; no second strategy/order owner is made.
        """
        halt, finished = threading.Event(), threading.Event()
        state = {}
        async def receive():
            relay_stop = asyncio.Event()
            state.update(loop=asyncio.get_running_loop(), stop=relay_stop)
            if halt.is_set():
                relay_stop.set()
            await self._run_depth_relay(relay_stop)
        def worker():
            try:
                asyncio.run(receive())
            except BaseException as exc:
                state['error'] = exc
            finally:
                finished.set()
        thread = threading.Thread(target=worker, name='direct-relay-tcp', daemon=True)
        self._threads.append(thread)
        thread.start()
        try:
            while not stop.is_set():
                if finished.is_set():
                    raise RuntimeError('relay receiver thread exited unexpectedly') from state.get('error')
                await asyncio.sleep(.05)
        finally:
            halt.set()
            loop, relay_stop = state.get('loop'), state.get('stop')
            if loop is not None and loop.is_running():
                try:
                    loop.call_soon_threadsafe(relay_stop.set)
                except RuntimeError:
                    pass  # It finished between the is_running check and stop.
            await asyncio.to_thread(thread.join, 5.)
            if thread.is_alive():
                raise RuntimeError('relay receiver thread did not stop within 5s')

    async def _run_depth_relay(self, stop):
        retry = 1.
        while not stop.is_set():
            try:
                await self.depth_relay.run(stop)
                if not stop.is_set():
                    raise RuntimeError('depth relay listener exited unexpectedly')
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.depth_relay.counts['listener_failures'] += 1
                self.depth_relay.last_disconnect = dict(shard=None, error=f'{type(exc).__name__}: {exc}',
                                                        epoch_ms=time.time()*1000)
                self.depth_relay.invalidate(tuple(self.book.generation), 'relay listener unavailable: '+str(exc))
                LOG.exception('depth relay listener stopped; direct bookTicker/aggTrade remain active; retry=%ss', retry)
                try:
                    await asyncio.wait_for(stop.wait(), retry)
                except TimeoutError:
                    pass
                retry = min(retry*2, 30.)
