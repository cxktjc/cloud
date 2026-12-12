"""Bounded ingress evidence, independent of the ordinary quote queue.

One record per current symbol/plan, at most four stages per source. Claims
carry a version so an owner acknowledgement cannot erase a newer touch.
No ledger, disk I/O or trading decisions run on reception threads.
"""
from collections import OrderedDict
from dataclasses import dataclass, replace
import heapq
import itertools
import threading
import time

from .. import config as cfg


@dataclass(frozen=True, slots=True)
class OpportunityPolicy:
    token: int
    signature: tuple
    bar: int
    cutoff_ns: int
    keys: frozenset
    limits: tuple
    ordinary: float
    rotation: float


@dataclass(frozen=True, slots=True)
class OpportunityClaim:
    symbol: str
    policy: OpportunityPolicy
    version: int
    proofs: tuple
    first_owner: dict
    attempt_ns: int
    attempt_epoch_ms: float
    attempts: int

    def __iter__(self):
        # Keep the four-field evidence/acknowledgement protocol unchanged.
        return iter((self.symbol, self.policy, self.version, self.proofs))


class EntryOpportunities:
    def __init__(self):
        self.enabled = False
        self.policies = {}
        self._plan_symbols = {}
        self._publication = None
        self._lock = threading.Lock()
        self._sequence = itertools.count()
        self._records = {}
        self._ready = OrderedDict()
        self._urgent = OrderedDict()
        self._heap = []
        self._waiting = OrderedDict()
        self._released = OrderedDict()
        self._opening = {}
        self._opening_ready = {}
        self.watch = {}
        self._owners = {}
        self._owner_state = None
        self._terminal_keys = set()
        self._settled_symbols = frozenset()
        self._paused_until = 0.
        self.pending_hint = 0
        self.captured = self.claimed = self.completed = self.invalidated = 0

    def publish(self, templates, session, ready, outcomes=None, *, base_extra=False):
        publication = self._publication
        if publication and publication[0] is templates and publication[1:] == (session, ready, base_extra):
            return
        self.enabled = True
        if not ready:
            self._publication = templates, session, ready, base_extra
            return  # No new capture; owner may retain an original unexpired claim.
        policies, cutoff = {}, time.monotonic_ns()
        for symbol, plans in templates.items():
            rows = tuple(sorted((r['strategy_leg'], r['plan_key'], r['order_bar_open_ms'],
                                 float(r['limit_price']), float(r['exit_due_epoch'])) for r in plans.values()))
            if not rows or len({r[2] for r in rows}) != 1:
                continue
            signature = session, rows, base_extra
            old = self.policies.get(symbol)
            if old and old.signature == signature:
                policies[symbol] = old
                continue
            anchor = plans.get('NEW') or plans['BASE']
            gap = cfg.SIGNAL_DISCOVERY_GAP if 'NEW' in plans else cfg.DUAL_BASE_BOOTSTRAP_PLACE_GAP
            ordinary = anchor['limit_price']*(1+gap+1e-12)
            if base_extra and 'BASE' in plans:
                ordinary = max(ordinary, plans['BASE']['limit_price']*(1+cfg.DUAL_BASE_BOOTSTRAP_PLACE_GAP+1e-12))
            policies[symbol] = OpportunityPolicy(next(self._sequence), signature, rows[0][2], cutoff,
                frozenset(r[1] for r in rows), tuple((r[0], r[3]) for r in rows),
                ordinary, anchor['limit_price']*(1+cfg.CANCEL_GAP+1e-12))
        plan_symbols = {key: symbol for symbol, p in policies.items() for key in p.keys}
        outcomes = outcomes or {}
        terminal = {k for k in plan_symbols if outcomes.get(k) and not outcomes[k].get('retry')}
        with self._lock:
            self._paused_until = 0.  # A fresh ready publication deserves a prompt guard recheck.
            self._publication = templates, session, ready, base_extra
            previous = self.policies
            self.policies = policies
            opening, self._opening = self._opening, {}
            self._plan_symbols = plan_symbols
            self._terminal_keys = terminal
            self._refresh_settled()
            for symbol, record in tuple(self._records.items()):
                if policies.get(symbol) is not record['policy'] or symbol in self._settled_symbols:
                    self._drop(symbol)

        # Only the owner consumes opening hints. Do not hold the receiver
        # lock while inspecting the old bar's per-source latest frames.
        for key, pair in opening.items():
            symbol = key[0]
            old, new = previous.get(symbol), policies.get(symbol)
            if (old and new and old.signature[0] == session and old.bar < new.bar
                    and new.bar <= pair[0].exchange_ms < new.bar+cfg.BAR_MS):
                self._opening_ready[key] = (*pair, new)

    def _drop(self, symbol):
        self._records.pop(symbol, None)
        self._waiting.pop(symbol, None)
        self._released.pop(symbol, None)
        self._ready.pop(symbol, None)
        self._urgent.pop(symbol, None)
        self.pending_hint = len(self._records)
        self._compact()

    def _compact(self):
        if len(self._heap) > 2*len(self._records)+32:
            self._heap = [(r['due'], r['version'], s) for s, r in self._records.items()
                          if r['due'] > 0 and r['due'] != float('inf')]
            heapq.heapify(self._heap)

    def _schedule(self, symbol, record, due=0.):
        self._waiting.pop(symbol, None)
        self._released.pop(symbol, None)
        record['version'] = next(self._sequence)
        record['due'] = due
        self._ready.pop(symbol, None)
        self._urgent.pop(symbol, None)
        if due == 0:
            target = self._urgent if any(k[1].startswith('touch') for k in record['proofs']) else self._ready
            target[symbol] = None
        elif due != float('inf'):
            heapq.heappush(self._heap, (due, record['version'], symbol))
        self._compact()

    def sync_owners(self, owners, *, state=None):
        if owners == self._owners and state == self._owner_state:
            return
        with self._lock:
            self._paused_until = 0.  # Slot/source ownership changed; do not impose an old 250ms pause.
            changed = {k for k in self._owners.keys() | owners.keys() if self._owners.get(k) != owners.get(k)}
            prior = self._owner_state
            if prior and state and self._waiting and (state[0] < prior[0] or state[1] < prior[1]
                    or state[2] and not prior[2] or state[3] != prior[3]):
                # Only examine the small order set on changes. Drain deferred
                # claims lazily, without walking candidates on a slot release.
                current = {cid: cancel and retiring for cid, cancel, retiring in state[3]}
                if (state[0] < prior[0] or state[1] < prior[1] or state[2] and not prior[2]
                        or any(cid not in current or current[cid] and not (cancel and retiring)
                               for cid, cancel, retiring in prior[3])):
                    if not self._released:
                        self._released, self._waiting = self._waiting, self._released
            self._owners = owners
            self._owner_state = state
            self._refresh_settled()
            # At most the small physical order/position set, not all candidates.
            symbols = {self._plan_symbols.get(k) for k in changed}
            for symbol in symbols:
                record = self._records.get(symbol)
                if not record:
                    continue
                states = [owners.get(k) for k in record['policy'].keys]
                if 'settled' in states:
                    self._drop(symbol)
                elif 'pending' in states:
                    self._schedule(symbol, record, float('inf'))
                else:
                    self._schedule(symbol, record)

    def _refresh_settled(self):
        keys = self._terminal_keys | {k for k, state in self._owners.items() if state == 'settled'}
        self._settled_symbols = frozenset(self._plan_symbols[k] for k in keys if k in self._plan_symbols)

    def contains(self, symbol):
        # Membership only; callers never read/mutate the receiver-owned proof
        # dict. Publication/invalidation and the actual claim retain the lock.
        return symbol in self._records

    def settle_plan(self, key):
        with self._lock:
            symbol = self._plan_symbols.get(key)
            if symbol is not None:
                self._terminal_keys.add(key)
                self._refresh_settled()
                self._drop(symbol)

    def rearm_plan(self, key):
        """A proven zero-fill rotation cancel needs NEW evidence, not old hits.

        Owner-only call; changing the token also invalidates any in-flight
        claim. Other filled/terminal siblings must remain settled.
        """
        with self._lock:
            symbol = self._plan_symbols.get(key)
            if symbol is None:
                return
            policy = self.policies[symbol]
            self.policies[symbol] = replace(policy, token=next(self._sequence),
                                            cutoff_ns=time.monotonic_ns())
            self._terminal_keys.discard(key)
            self._refresh_settled()
            self._drop(symbol)

    def observe(self, tick):
        raw = tick.price if tick.source == 'tick' else tick.ask
        if not raw:
            return
        try:
            value = float(raw)
        except (ValueError, TypeError, OverflowError):
            return
        if not 0 < value < float('inf'):
            return
        for row, minima in self.watch.get(tick.symbol, ()):
            ns = tick.received_ns
            if ns < row.get('_registered_ns', ns):
                continue
            phase = ('after' if ns >= row.get('_response_ns', row.get('_owner_ack_ns', ns+1))
                     else 'wire' if ns >= row.get('_send_ns', ns+1) else 'before')
            key = phase, tick.source
            previous = minima.get(key)
            if previous is None or value < previous[0]:
                minima[key] = value, tick.received_epoch_ms, tick.exchange_ms

    @property
    def opening_pending(self):
        return bool(self._opening_ready)

    def opening(self, limit=8):
        return [self._opening_ready.popitem()[1] for _ in range(min(limit, len(self._opening_ready)))]

    def offer(self, tick, source_epoch, *, opening_policy=None):
        policy = self.policies.get(tick.symbol)
        if self.watch and tick.symbol in self.watch and tick.valid and not tick.observation_only and opening_policy is None:
            self.observe(tick)
        if (policy and tick.valid and not tick.observation_only and opening_policy is None
                and tick.received_epoch_ms >= policy.bar+cfg.BAR_MS):
            # Only a wake hint. Recheck the exact live frame after publication.
            with self._lock:
                if self.policies.get(tick.symbol) is policy:
                    self._opening[tick.symbol, tick.source] = tick, source_epoch
                    return False
                policy = self.policies.get(tick.symbol)
        if (not self.enabled or not self._publication[2] or not policy or not tick.valid
                or (tick.received_ns < policy.cutoff_ns and opening_policy is not policy)
                or not policy.bar <= tick.received_epoch_ms < policy.bar+cfg.BAR_MS
                or tick.symbol in self._settled_symbols):
            return False
        price = tick.price_value if tick.price_value is not None else float(tick.price)
        if not 0 < price <= max(policy.ordinary, policy.rotation):
            return False
        stages = (('rotation',) if price > policy.ordinary else
                  ('ordinary',) if price > policy.rotation else ('ordinary', 'rotation'))
        if policy.bar <= tick.exchange_ms < policy.bar+cfg.BAR_MS:
            for leg, limit in policy.limits:
                if price <= limit:
                    stages += ('touch_'+leg,)
        with self._lock:
            if self.policies.get(tick.symbol) is not policy or tick.symbol in self._settled_symbols:
                return False
            # _settled_symbols already includes all settled owner keys.
            record = self._records.get(tick.symbol)
            if record is None:
                record = dict(policy=policy, proofs={}, first_owner={}, attempts=0, version=0, due=0.,
                              first=tick, ordinary=None, low=price, wake_price=price, blocked=None)
                self._records[tick.symbol] = record
            if record['ordinary'] is None and price <= policy.ordinary:
                record['ordinary'] = tick
            added = False
            improved = price < record['low']
            if improved:
                record['low'] = price
            for stage in stages:
                key = tick.source, stage
                old = record['proofs'].get(key)
                if old is None:
                    added = True
                elif price >= (old[0].price_value if old[0].price_value is not None else float(old[0].price)):
                    continue
                record['proofs'][key] = tick, source_epoch, stage
                record['first_owner'].pop(key, None)
            if improved and price <= record['wake_price']*.9995:
                added = True
            if added:
                record['wake_price'] = record['low']
                self.captured += 1
                pending = any(self._owners.get(k) == 'pending' for k in policy.keys)
                self._schedule(tick.symbol, record, float('inf') if pending else 0.)
                self.pending_hint = len(self._records)
            return added

    def blocked(self, symbol, reason):
        record = self._records.get(symbol)
        if not record or record['blocked']:
            return
        with self._lock:
            if self._records.get(symbol) is record and not record['blocked']:
                record['blocked'] = reason

    def evidence(self, symbol):
        with self._lock:
            record = self._records.get(symbol)
            if not record:
                return {}
            tick = record['ordinary'] or record['first']
            return dict(first_range_kind='ordinary' if record['ordinary'] else 'rotation', first_range_ms=tick.received_epoch_ms, first_range_price=float(tick.price),
                        first_range_source=tick.source, range_low=record['low'], first_range_block=record['blocked'])

    def _promote(self, now):
        for _ in range(16):
            if not self._heap or self._heap[0][0] > now:
                break
            due, version, symbol = heapq.heappop(self._heap)
            record = self._records.get(symbol)
            if record and record['version'] == version and record['due'] == due:
                self._schedule(symbol, record)

    def next_due(self):
        if self._opening_ready:
            return 0.
        if not self.pending_hint:
            return float('inf')
        with self._lock:
            while self._heap:
                due, version, symbol = self._heap[0]
                record = self._records.get(symbol)
                if record and record['version'] == version and record['due'] == due:
                    break
                heapq.heappop(self._heap)
            due = 0. if self._urgent or self._ready or self._released else self._heap[0][0] if self._heap else float('inf')
            return max(due, self._paused_until)

    def claim(self, now):
        with self._lock:
            if now < self._paused_until:
                return None
            self._promote(now)
            target = self._urgent or self._released or self._ready
            if not target:
                return None
            symbol, _ = target.popitem(last=False)
            record = self._records[symbol]
            self.claimed += 1
            stamp_ns, epoch_ms = time.monotonic_ns(), time.time()*1000
            for key in record['proofs']:
                record['first_owner'].setdefault(key, (stamp_ns, epoch_ms))
            record['attempts'] += 1
            return OpportunityClaim(symbol, record['policy'], record['version'],
                tuple(record['proofs'].values()), dict(record['first_owner']),
                stamp_ns, epoch_ms, record['attempts'])

    def finish(self, claim, *, retry_at=None):
        symbol, policy, version, _ = claim
        with self._lock:
            record = self._records.get(symbol)
            if record is None or record['policy'] is not policy or record['version'] != version:
                return  # New ingress / ownership change owns the newer version.
            if retry_at is None:
                self.completed += 1
                self._drop(symbol)
            else:
                self._schedule(symbol, record, retry_at)
                self._waiting[symbol] = None
                if any(k[1].startswith('touch') for k in record['proofs']):
                    self._waiting.move_to_end(symbol, last=False)

    def pause(self, until):
        self._paused_until = until

    def defer_symbol(self, symbol, until):
        with self._lock:
            record = self._records.get(symbol)
            if record is not None:
                held = any(self._owners.get(k) == 'pending' for k in record['policy'].keys)
                self._schedule(symbol, record, float('inf') if held else until)

    def invalidate(self, source, group):
        with self._lock:
            for symbol, record in tuple(self._records.items()):
                proofs = record['proofs']
                keys = [k for k, p in proofs.items() if p[0].source == source and p[0].group == group]
                for key in keys:
                    del proofs[key]
                    record['first_owner'].pop(key, None)
                    self.invalidated += 1
                if not proofs:
                    self._drop(symbol)
                elif keys:
                    held = any(self._owners.get(k) == 'pending' for k in record['policy'].keys)
                    self._schedule(symbol, record, float('inf') if held else 0.)

    def forget_source_symbol(self, source, symbol):
        with self._lock:
            record = self._records.get(symbol)
            if record is None:
                return
            for key in tuple(record['proofs']):
                if key[0] == source:
                    record['proofs'].pop(key)
                    record['first_owner'].pop(key, None)
            if not record['proofs']:
                self._drop(symbol)
            else:
                held = any(self._owners.get(k) == 'pending' for k in record['policy'].keys)
                self._schedule(symbol, record, float('inf') if held else 0.)
