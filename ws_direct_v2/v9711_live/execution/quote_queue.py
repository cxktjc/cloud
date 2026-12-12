"""Bounded quote queue with per-symbol ordering and an admission fast lane.

Actionable transitions are retained. Unrelated unowned far prices can finish
their stateless comparison on ingress. A symbol's queued/in-flight updates
always run before its crossing. Consumers retain all final admission guards.
"""
from collections import OrderedDict, deque
import heapq
import itertools
import queue
import time


class QuoteQueue(queue.Queue):
    def _init(self, maxsize):
        self.queue = {}
        self._fifo = []
        self._urgent = []
        self._crossings = []
        self._sequence = itertools.count()
        self._length = 0
        self.peak = 0
        self._templates = None
        self._thresholds = {}
        self._limits = {}
        self._touch_plans = {}  # Immutable owner publication; never a latest-price cache.
        self._watched = frozenset()
        self._enabled = False
        self._urgent_run = 0
        self._crossing_run = 0
        self.priority_taken = self.background_taken = 0
        self._screen_ingress = False
        self._inflight = {}
        self._queued_at_ns = {}
        self._screened = {}
        self._rescreen = {}
        self._pressure_latest = OrderedDict()
        self.pressure_replayed = self.pressure_replaced = 0
        self._force_owner_epochs = {}
        self._force_owner_pending = set()
        self._admission_gaps = {}
        self.replayed = {'tick': 0, 'bid0': 0}
        self.refresh_quotes = {}
        self.compacted_far = 0
        self._bar_peaks = {}
        self._bar = None

    def enable_ingress_screening(self):
        with self.mutex:
            self._screen_ingress = True

    def touch_plan(self, symbol, price, exchange_ms, now_ms):
        """A real touch may authorize the original limit within its own bar.

        Read one immutable mapping without taking the hot queue mutex. Only
        dual ordinary templates carry these exact identities and bar bounds.
        """
        plan = self._touch_plans.get(symbol)
        if (plan is not None and 0 < price <= plan[1]
                and plan[0] <= exchange_ms < plan[0]+180000
                and plan[0] <= now_ms < plan[0]+180000):
            return plan
        return None

    def touch_valid(self, item, now_ms):
        if not self._touch_plans:
            return False
        proof = getattr(item, 'touch', None) or self.touch_plan(
            item.symbol, item.price_value if item.price_value is not None else float(item.price),
            item.exchange_ms, now_ms)
        price = item.price_value if item.price_value is not None else float(item.price)
        return bool(proof and self.touch_plan(item.symbol, price,
                                             item.exchange_ms, now_ms) == proof)

    def notify_owner(self):
        # Notifications carry no payload: flags and exact results stay in their
        # respective stores. One pending wake suffices; a wake after dequeue
        # creates a new ticket even while the owner handles the previous one.
        with self.not_full:
            if None in self.queue or (self.maxsize > 0 and self._length >= self.maxsize):
                return
            self._put(None)
            self.unfinished_tasks += 1
            self.not_empty.notify()

    def put_quote(self, item, complete_far, *, price=None, defer_full=False):
        """Stateless comparison, atomic with policy and symbol ownership.

        Both sources share a symbol bucket. Pending/in-flight updates retain
        order; no crossing, rebound or owned-order update is filtered here.
        """
        with self.not_full:
            priority = self._priority(item, price=price)
            force_owner = item.symbol in self._force_owner_pending
            if force_owner:
                priority = max(priority, 1)
            if (self._screen_ingress and self._enabled and self._thresholds and item.valid
                    and item.symbol not in self._watched and not force_owner
                    and not priority and not (self._pressure_latest and any(
                        (item.symbol, source) in self._pressure_latest
                        for source in ('tick', 'bid0', 'bookTicker', *self.refresh_quotes)))):
                bucket = self.queue.get(item.symbol)
                if bucket is None and item.symbol not in self._inflight and complete_far(item):
                    key = item.symbol, item.source
                    self._screened[key] = item
                    self._rescreen.pop(key, None)
                    return False
                if bucket is not None:
                    seq, old, near = bucket[0][-1]
                    if (not near and old.valid and old.source == item.source
                            and old.generation == item.generation):
                        # Only shrink an adjacent same-source far run. Keep every
                        # crossing, rebound boundary, invalidation and owned update.
                        bucket[0][-1] = (seq, item, False)
                        if item.source == 'bid0':
                            self._queued_at_ns.pop(id(old), None)
                            self._queued_at_ns[id(item)] = time.monotonic_ns()
                        self.compacted_far += 1
                        self._observe_bar_peak(item)
                        return False
            if self.maxsize > 0 and self._qsize() >= self.maxsize:
                if not defer_full:
                    raise queue.Full
                # The mailbox already holds qualifying lows/touches. Also
                # restore the last live state (including rebound/invalidation)
                # after saturation, in arrival order across sources.
                if not getattr(item, 'observation_only', False):
                    key = item.symbol, item.source
                    self._screened.pop(key, None)
                    self._rescreen.pop(key, None)
                    if key in self._pressure_latest:
                        self.pressure_replaced += 1
                        self._pressure_latest.move_to_end(key)
                    self._pressure_latest[key] = item
                return None
            self._put(item, priority=priority)
            if force_owner:
                self._force_owner_pending.discard(item.symbol)
            if item.source == 'bid0':
                self._queued_at_ns[id(item)] = time.monotonic_ns()
            self.unfinished_tasks += 1
            self.not_empty.notify()
            return True

    def finish(self, item):
        if item is None:
            return
        with self.mutex:
            self._queued_at_ns.pop(id(item), None)
            count = self._inflight.get(item.symbol, 0)
            if count <= 1:
                self._inflight.pop(item.symbol, None)
            else:
                self._inflight[item.symbol] = count - 1
            if self._rescreen:
                self._replay_screened()

    def discard_source(self, source, *, preserve_touch=False):
        with self.not_full:
            removed = 0
            for key, frame in tuple(self._pressure_latest.items()):
                if frame.source == source and not (preserve_touch and frame.touch):
                    del self._pressure_latest[key]
            for key, bucket in tuple(self.queue.items()):
                for _, item, _ in bucket[0]:
                    if (item is not None and item.source == source
                            and not (preserve_touch and getattr(item, 'touch', None) is not None)):
                        self._queued_at_ns.pop(id(item), None)
                kept = deque(row for row in bucket[0] if row[1] is None or row[1].source != source
                             or preserve_touch and getattr(row[1], 'touch', None) is not None)
                removed += len(bucket[0]) - len(kept)
                if not kept:
                    del self.queue[key]
                else:
                    self.queue[key] = (kept, deque(seq for seq, _, p in kept if p),
                                      deque(seq for seq, _, p in kept if p == 2))
            if removed:
                self._length -= removed
                self.unfinished_tasks -= removed
                self._fifo, self._urgent, self._crossings = [], [], []
                for key in self.queue:
                    self._push_head(key)
                self._compact()
                while self._pressure_latest and self._length < self.maxsize:
                    self._restore_pressure_frame()
                self.not_full.notify_all()
            return removed

    def _replay_screened(self):
        # A template/watch change can make completed far quotes relevant.
        # Retain deferred replay when full; bounded by two quotes per symbol.
        for key, item in tuple(self._rescreen.items()):
            if item.symbol in self.queue or item.symbol in self._inflight:
                continue
            if self.maxsize > 0 and self._qsize() >= self.maxsize:
                break
            refresh = self.refresh_quotes.get(item.source)
            if refresh is not None:
                item = refresh(item.symbol, item)
            self._put(item)
            self.unfinished_tasks += 1
            self.replayed[item.source] = self.replayed.get(item.source, 0) + 1
            self.not_empty.notify()

    def depth_hint(self):
        # Watermark hint only. Never acquire queue.mutex while holding a feed
        # lock: ingress screening takes them in the opposite order. put_quote
        # still enforces the exact capacity under the queue mutex.
        return self._length

    def _qsize(self):
        return self._length

    def _priority(self, item, *, price=None):
        if not self._enabled:
            return 0
        if item is None:
            return 1  # Exact-account/network completions must reach owner.
        if getattr(item, 'rapid', None):
            return 2
        threshold = self._thresholds.get(item.symbol)
        if threshold is None or not item.valid:
            return 0
        try:
            if price is None:
                price_value = getattr(item, 'price_value', None)
                price = price_value if price_value is not None else float(item.price)
            return (2 if price <= self._limits[item.symbol] else 1) if 0 < price <= threshold else 0
        except (ValueError, TypeError):
            return 0

    def _near(self, item):
        return bool(self._priority(item))

    def _ticket(self, key, bucket):
        head = bucket[0][0][0]
        if key in self._watched:
            return head, head, key
        if bucket[1]:
            return bucket[1][0], head, key
        return None

    def _push_head(self, key):
        bucket = self.queue[key]
        heapq.heappush(self._fifo, (bucket[0][0][0], key))
        ticket = self._ticket(key, bucket)
        if ticket is not None:
            heapq.heappush(self._urgent, ticket)
        if bucket[2]:
            heapq.heappush(self._crossings, (bucket[2][0], bucket[0][0][0], key))

    def _compact(self):
        if max(len(self._fifo), len(self._urgent), len(self._crossings)) <= max(64, 4*len(self.queue)):
            return
        self._fifo, self._urgent, self._crossings = [], [], []
        for key in self.queue:
            self._push_head(key)

    def _put(self, item, *, priority=None):
        key = item.symbol if item is not None else None
        if item is not None:
            identity = item.symbol, item.source
            self._screened.pop(identity, None)
            self._rescreen.pop(identity, None)
        bucket = self.queue.get(key)
        if bucket is None:
            bucket = self.queue[key] = (deque(), deque(), deque())
        seq = next(self._sequence)
        if priority is None:
            priority = self._priority(item)
        if item is not None and (probe := getattr(item, 'probe', None)) and not probe[1]:
            probe[1] = time.monotonic_ns()
            if probe[0]:
                probe[2][6] = round((probe[1]-probe[0])/1e6, 3)
        bucket[0].append((seq, item, priority))
        if item is not None and item.source == 'bid0':
            self._queued_at_ns[id(item)] = time.monotonic_ns()
        if priority:
            bucket[1].append(seq)
        if priority == 2:
            bucket[2].append(seq)
        self._length += 1
        self.peak = max(self.peak, self._length)
        self._observe_bar_peak(item)
        if len(bucket[0]) == 1:
            self._push_head(key)
        else:
            if priority and len(bucket[1]) == 1 and key not in self._watched:
                heapq.heappush(self._urgent, self._ticket(key, bucket))
            if priority == 2 and len(bucket[2]) == 1:
                heapq.heappush(self._crossings, (seq, bucket[0][0][0], key))
        self._compact()

    def _observe_bar_peak(self, item):
        stamp = getattr(item, 'received_epoch_ms', 0)
        if stamp:
            bar = int(stamp) // 180000 * 180
            if bar != self._bar:
                if self._bar is None or bar > self._bar:
                    self._bar = bar
                    self._bar_peaks = {k: v for k, v in self._bar_peaks.items() if k >= bar-59*180}
                elif bar < self._bar-59*180:
                    return
            if self._length > self._bar_peaks.get(bar, 0):
                self._bar_peaks[bar] = self._length

    def bar_peaks(self):
        with self.mutex:
            return dict(self._bar_peaks)

    def _urgent_key(self):
        while self._urgent:
            ticket = self._urgent[0]
            bucket = self.queue.get(ticket[2])
            if bucket is not None and self._ticket(ticket[2], bucket) == ticket:
                return ticket[2]
            heapq.heappop(self._urgent)
        return None,  # Distinct from the real None/wake bucket.

    def _fifo_key(self):
        while self._fifo:
            seq, key = self._fifo[0]
            bucket = self.queue.get(key)
            if bucket is not None and bucket[0][0][0] == seq:
                return key
            heapq.heappop(self._fifo)
        raise RuntimeError('quote queue head missing')

    def _next_priority_key(self):
        if not self._enabled:
            return (None,), False
        if self._screen_ingress and None in self.queue:
            return None, False  # Account and exact wire completion wakes.
        if self._urgent_run >= 16:
            return (None,), False
        if self._screen_ingress and self._crossing_run < 8:
            while self._crossings:
                seq, head, key = self._crossings[0]
                bucket = self.queue.get(key)
                if bucket is not None and bucket[2] and (bucket[2][0], bucket[0][0][0]) == (seq, head):
                    return key, True
                heapq.heappop(self._crossings)
        return self._urgent_key(), False

    def _restore_pressure_frame(self):
        _, frame = self._pressure_latest.popitem(last=False)
        self._put(frame)
        self.unfinished_tasks += 1
        self.pressure_replayed += 1
        self.not_empty.notify()

    def _get(self):
        key, crossing = self._next_priority_key()
        self._crossing_run = self._crossing_run + 1 if crossing else 0
        if key == (None,):
            key = self._fifo_key()
            self._urgent_run = 0
            self.background_taken += 1
        else:
            self._urgent_run += 1
            self.priority_taken += 1
        bucket = self.queue[key]
        seq, item, priority = bucket[0].popleft()
        if item is not None:
            self._inflight[item.symbol] = self._inflight.get(item.symbol, 0) + 1
        if priority:
            bucket[1].popleft()
        if priority == 2:
            bucket[2].popleft()
        self._length -= 1
        if bucket[0]:
            self._push_head(key)
        else:
            del self.queue[key]
        if self._pressure_latest:
            self._restore_pressure_frame()
        self._compact()
        return item

    def set_policy(self, templates, watched, force_epochs=None, admission_gaps=None):
        """Owner publishes immutable limits and the current protected symbols."""
        watched = frozenset(watched)
        force_epochs = force_epochs if isinstance(force_epochs, dict) else dict(force_epochs or ())
        admission_gaps = admission_gaps if isinstance(admission_gaps, dict) else dict(admission_gaps or ())
        # Only the owner publishes policy/watch changes. Unchanged quotes
        # must not compete with receivers for the shared queue mutex.
        if (templates is self._templates and watched == self._watched
                and force_epochs is self._force_owner_epochs
                and admission_gaps is self._admission_gaps and self._enabled):
            return
        # Single policy writer. Build immutable tables before taking the
        # receiver mutex; swap and re-rank queued frames atomically below.
        if templates is not self._templates or admission_gaps is not self._admission_gaps:
            from .. import config as cfg
            limits, touch_plans, thresholds = {}, {}, {}
            for symbol, row in templates.items():
                limit = float(row.get('limit_price') or 0)
                if not limit > 0:
                    continue
                limits[symbol] = limit
                gap = max(cfg.CANCEL_GAP, admission_gaps.get(symbol, 0.))
                thresholds[symbol] = limit*(1+gap+1e-12)
                if (row.get('strategy_leg') in ('NEW', 'BASE') and row.get('plan_key')
                        and isinstance(row.get('order_bar_open_ms'), int)):
                    touch_plans[symbol] = row['order_bar_open_ms'], limit, row['plan_key']
        with self.mutex:
            changed_limits = templates is not self._templates
            changed_watch = watched ^ self._watched
            changed_admission = admission_gaps is not self._admission_gaps
            changed_force = (force_epochs is not self._force_owner_epochs
                             or changed_admission)
            if not changed_limits and not changed_watch and not changed_force and self._enabled:
                return
            self._enabled = True
            self._templates, self._watched = templates, watched
            newly_forced = {symbol for symbol, epoch in force_epochs.items()
                            if self._force_owner_epochs.get(symbol) != epoch}
            self._force_owner_pending.intersection_update(force_epochs)
            self._force_owner_pending.update(newly_forced)
            self._force_owner_epochs = force_epochs
            self._admission_gaps = admission_gaps
            if changed_limits or changed_admission:
                self._touch_plans, self._limits, self._thresholds = touch_plans, limits, thresholds
                for key, bucket in self.queue.items():
                    rows = deque((seq, item, self._priority(item)) for seq, item, _ in bucket[0])
                    self.queue[key] = (rows, deque(seq for seq, _, p in rows if p),
                                      deque(seq for seq, _, p in rows if p == 2))
                self._fifo, self._urgent, self._crossings = [], [], []
                for key in self.queue:
                    self._push_head(key)
            else:
                for key in changed_watch:
                    bucket = self.queue.get(key)
                    if bucket is not None and (ticket := self._ticket(key, bucket)) is not None:
                        heapq.heappush(self._urgent, ticket)
                self._compact()

            if self._screen_ingress:
                if changed_limits:
                    self._rescreen = {key: item for key, item in self._screened.items()
                        if self._near(item) or item.symbol in self._watched}
                else:
                    for symbol in changed_watch & watched:
                        for key in ((symbol, source) for source in {'tick', 'bid0', *self.refresh_quotes}):
                            if key in self._screened:
                                self._rescreen[key] = self._screened[key]
                self._replay_screened()

    def watch(self, symbol, active):
        # One owner publishes/changes the watch set; ingress only reads it.
        # Avoid contending for the queue mutex on every unchanged membership.
        if (symbol in self._watched) == active:
            return
        with self.mutex:
            if (symbol in self._watched) == active:
                return
            self._watched = (self._watched | {symbol}) if active else (self._watched - {symbol})
            bucket = self.queue.get(symbol)
            if bucket is not None and (ticket := self._ticket(symbol, bucket)) is not None:
                heapq.heappush(self._urgent, ticket)
            self._compact()

            if self._screen_ingress and active:
                for key in ((symbol, source) for source in {'tick', 'bid0', *self.refresh_quotes}):
                    if key in self._screened:
                        self._rescreen[key] = self._screened[key]
                self._replay_screened()

    def take_distinct_candidate(self, excluded):
        """Take only the next normal queue head, if it is a new near symbol.

        Never scan past a wake, a protected update, a far predecessor or a
        repeated symbol. A later A->B->A update stays for its ordinary turn.
        The owner must still validate generation/age and call task_done().
        """
        with self.not_empty:
            if not self._length or not self._enabled:
                return None
            key, _ = self._next_priority_key()
            if key == (None,):
                key = self._fifo_key()
            bucket = self.queue[key]
            _, item, near = bucket[0][0]
            if item is None or key in excluded or not near:
                return None
            item = self._get()
            self.not_full.notify()
            return item
