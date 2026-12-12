"""Socket-loop owned counters and make-before-break Trade subscriptions."""
from collections import deque
import logging
import time

LOG = logging.getLogger('v9711.ws.load')


class SocketLoad:
    def __init__(self, feed):
        self.feed = feed
        self.controls = {}
        self.started = False
        self.counts = {}
        self.sequence = {}
        self.pending = None
        self.switch = None
        self.last = time.monotonic()
        self.hot = None
        self.streak = 0
        self.moves = self.timeouts = 0
        self.cooldown = {}
        self.limit = max(map(len, feed.groups)) + 1
        self.rates = {}
        self.samples = deque(maxlen=256)
        self.slow = deque(maxlen=16)
        self.next_slow = 0
        self.parsed_ns = 0

    def startup(self):
        # No measurements exist on cold start. Stripe eligible contracts once
        # before opening sockets; never reshuffle live routes on Signal changes.
        f = self.feed
        if self.started or not f._subscription_symbols:
            return
        self.started = True
        if len(f.groups) < 2 or f.latest_ingress or any(c.desired for c in self.controls.values()):
            return
        with f._lock:
            eligible = f._subscription_symbols
            ordered = sorted(f.symbols, key=lambda s: s not in eligible)
            for index, group in enumerate(f.groups):
                group[:] = ordered[index::len(f.groups)]
                for s in group:
                    f.group_for[s] = index+1

    def refresh(self):
        eligible = self.feed._subscription_symbols
        if self.pending and self.pending[0] not in eligible:
            self.pending = None
        for index, control in self.controls.items():
            desired = eligible.intersection(self.feed.groups[index-1])
            if self.pending and self.pending[1] == index:
                desired = desired | {self.pending[0]}
            control.update(desired)

    def route(self, symbol, group, seq, stamp, price, active):
        # Called synchronously on the socket loop. The old route is authoritative
        # until the target ACK and a newer, valid exchange event are both seen.
        self.switch = None
        if group != self.feed.group_for[symbol]:
            if not self.pending or self.pending[:2] != (symbol, group) or symbol not in active:
                return False
            old = self.feed.latest_ingress.get(symbol)
            try:
                if (not isinstance(seq, int) or seq <= self.sequence.get(symbol, 0)
                        or (old and stamp < old.exchange_ms) or not 0 < float(price) < float('inf')):
                    return False
            except (TypeError, ValueError):
                return False
            self.switch = group
        self.counts[symbol] = self.counts.get(symbol, 0) + 1
        if isinstance(seq, int):
            if seq > self.sequence.get(symbol, 0):
                self.sequence[symbol] = seq
        return True

    def commit(self, symbol, group):
        # Called under feed lock after validation. Never wait for network I/O.
        f = self.feed
        old = f.group_for[symbol]
        f.groups[old-1].remove(symbol)
        f.groups[group-1].append(symbol)
        f.group_for[symbol] = group
        self.pending = self.switch = None
        self.moves += 1
        self.cooldown[symbol] = time.monotonic()+180
        # Target is already subscribed. Only the donor needs an update.
        self.controls[old].update(self.controls[old].desired - {symbol})
        LOG.info('WS moved source=%s symbol=%s group=%s->%s', f.source, symbol, old, group)

    def poll(self, now):
        if self.pending and now >= self.pending[2]:
            self.timeouts += 1
            self.cooldown[self.pending[0]] = now+180
            self.pending = None
            self.refresh()
        elapsed = now-self.last
        if elapsed < 10:
            return
        self.last = now
        counts, self.counts = self.counts, {}
        f = self.feed
        if len(self.controls) < 2 or len(self.controls) != len(f.groups):
            return
        rates = {i: round(sum(counts.get(s, 0) for s in g)/elapsed, 1)
                 for i, g in enumerate(f.groups, 1)}
        self.rates = rates
        hot = max(rates, key=rates.get)
        targets = [i for i in rates if i != hot and len(f.groups[i-1]) < self.limit
                   and i not in f.errors]
        if not targets or self.pending or rates[hot] < 500 or hot in f.errors:
            self.streak = 0
            return
        cold = min(targets, key=rates.get)
        if rates[hot] < 2*max(1, rates[cold]):
            self.streak = 0
            return
        self.streak = self.streak+1 if self.hot == hot else 1
        self.hot = hot
        if self.streak < 3:
            return
        self.streak = 0
        # Move only when predicted peak for this pair falls by at least 10%.
        choices = []
        for s in f.groups[hot-1]:
            if s not in f._subscription_symbols or self.cooldown.get(s, 0) > now:
                continue
            rate = counts.get(s, 0)/elapsed
            peak = max(rates[hot]-rate, rates[cold]+rate)
            if peak <= .9*rates[hot]:
                choices.append((peak, s))
        if choices:
            symbol = min(choices)[1]
            self.pending = symbol, cold, now+10
            self.refresh()

    def trace(self, symbol, group, event, stamp, epoch, received, parsed, now):
        # Unqueued frames have no queue or owner measurements.
        upstream = event-stamp
        network = epoch-event
        slow = max(upstream, network, (now-received)/1e6) > 30
        if not parsed and (not slow or now < self.next_slow):
            return None
        row = [symbol, group, event, upstream, round(network, 3),
               round((parsed-received)/1e6, 3) if parsed else None, None, None, None]
        if parsed:
            self.samples.append(row)
        if slow:
            self.anomaly(row, now)
        return [parsed, 0, row]

    def decided(self, tick, now):
        if tick.probe:
            parsed, queued, row = tick.probe
            if queued and row[7] is None:
                row[8] = round((now-tick.received_ns)/1e6, 3)
                row[7] = round((now-queued)/1e6, 3)
                if max(row[6] or 0, row[7]) > 30:
                    self.anomaly(row, now)
        elif now >= self.next_slow:
            late = self.trace(tick.symbol, tick.group, tick.event_ms, tick.exchange_ms,
                              tick.received_epoch_ms, tick.received_ns, 0, now)
            if late:
                late[2][8] = round((now-tick.received_ns)/1e6, 3)

    def anomaly(self, row, now):
        if now >= self.next_slow:
            self.next_slow = now+100_000_000
            self.slow.append(row)

    def snapshot(self):
        rows = self.samples.copy()
        stages = {}
        for i, name in enumerate(('T_E','E_recv','recv_parse','parse_enqueue','enqueue_owner'), 3):
            vals = sorted(r[i] for r in rows if r[i] is not None)
            if vals:
                stages[name] = dict(n=len(vals), p99=vals[int(.99*(len(vals)-1))], maximum=vals[-1])
        return dict(sample_ms=stages, slow_columns='symbol group E T_E E_recv recv_parse parse_enqueue enqueue_owner recv_owner',
                    slow_ms=[list(r) for r in self.slow.copy()], frames_per_s=self.rates,
                    moving=self.pending and self.pending[:2], moves=self.moves, timeouts=self.timeouts)
