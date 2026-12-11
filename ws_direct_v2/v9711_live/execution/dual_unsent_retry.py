"""Owner-only deadline tickets for proven-unsent ordinary plans, not quotes.

One ticket per configured symbol, two small leg signatures at most. No market
frame retention, worker sleeps, per-tick pool scans or retries of unknown CIDs.
"""
import heapq
import itertools
import time

from .. import config as cfg
from .submit_errors import EntrySendGateRejection

PLAN_FIELDS = ('symbol', 'strategy_leg', 'plan_key', 'order_bar_open_ms', 'limit_price')
LOCAL_RETRY_REASONS = EntrySendGateRejection.RECOVERABLE_ORDINARY | {'dual_entry_gate_changed'}


class DualUnsentRetryMixin:
    def _init_unsent_retries(self):
        self._dual_unsent_pending = {}
        self._dual_unsent_heap = []
        self._dual_unsent_sequence = itertools.count()
        self._dual_unsent_pause_until = 0.
        self._dual_unsent_restore_pending = True

    def _compact_unsent_retries(self):
        # Lazy heap invalidation must not accumulate over repeated failures.
        if len(self._dual_unsent_heap) > 2*len(self._dual_unsent_pending)+32:
            self._dual_unsent_heap = [(r['due'], r['sequence'], s)
                for s, r in self._dual_unsent_pending.items()]
            heapq.heapify(self._dual_unsent_heap)

    def _put_unsent_retry(self, ticket, due):
        ticket['due'] = due
        ticket['sequence'] = next(self._dual_unsent_sequence)
        symbol = ticket['symbol']
        self._dual_unsent_pending[symbol] = ticket
        heapq.heappush(self._dual_unsent_heap, (due, ticket['sequence'], symbol))
        self._compact_unsent_retries()

    def _remember_unsent_retry(self, row, session, due):
        symbol = row['symbol']
        if row.get('signal_follow') or symbol not in self.market.group_for:
            return  # Follow orders already have a bounded maintenance retry.
        bar = row['order_bar_open_ms']
        payload, status = self._io_signal
        if (payload.get('signal_session_id', session) != session
                or status == 'valid' and payload.get('signal_ready') and not self._plan_retained(row)):
            return
        old = self._dual_unsent_pending.get(symbol)
        if old and old['bar'] > bar:
            return  # A late old callback cannot erase the new bar's ticket.
        if old and old['bar'] == bar and old['session'] == session:
            ticket = dict(old, plans=dict(old['plans']))
            due = max(due, old['due'])
        else:
            ticket = dict(symbol=symbol, bar=bar, session=session, plans={})
        ticket['plans'][row['strategy_leg']] = {k: row[k] for k in PLAN_FIELDS}
        self._put_unsent_retry(ticket, due)

    def _discard_unsent_retry(self, symbol):
        self._dual_unsent_pending.pop(symbol, None)
        self._compact_unsent_retries()

    def _next_unsent_retry_epoch(self):
        while self._dual_unsent_heap:
            due, sequence, symbol = self._dual_unsent_heap[0]
            row = self._dual_unsent_pending.get(symbol)
            if row is not None and row['sequence'] == sequence:
                return max(due, self._dual_unsent_pause_until)
            heapq.heappop(self._dual_unsent_heap)
        return float('inf')

    def _restore_unsent_retries(self, payload, status):
        if (not self._dual_unsent_restore_pending or status != 'valid'
                or not payload.get('signal_ready')):
            return
        self._dual_unsent_restore_pending = False
        session = payload.get('signal_session_id', '')
        # Once per startup, within already loaded current candidates; never
        # scan historical outcomes or all candidates on each market message.
        outcomes = self.ledger.state['dual_entry_outcomes']
        for plans in self._dual_templates.values():
            for row in plans.values():
                past = outcomes.get(row['plan_key']) or {}
                if (past.get('local_unsent_retry') and past.get('retry')
                        and past.get('retry_session') == session
                        and past.get('retry_plan') == {k: row[k] for k in PLAN_FIELDS}):
                    self._remember_unsent_retry(row, session, past['retry_after'])

    def _retry_dual_unsent(self, now, *, limit=8, budget_seconds=.001):
        if self._next_unsent_retry_epoch() > now:
            return
        payload, status = self._io_signal
        guard = getattr(self.client, 'entry_signal_guard', None)
        if (status != 'valid' or not payload.get('signal_ready')
                or callable(guard) and not guard()):
            # One global deadline while Signal is unavailable, not N failed
            # registrations / disk writes or a past-due timer busy loop.
            self._dual_unsent_pause_until = now+.25
            return
        self._dual_unsent_pause_until = 0.
        started = time.perf_counter()
        for _ in range(limit):
            if self._next_unsent_retry_epoch() > now:
                break
            _, _, symbol = heapq.heappop(self._dual_unsent_heap)
            ticket = self._dual_unsent_pending.pop(symbol)
            plans = ticket['plans'].values()
            if (payload.get('signal_session_id', '') != ticket['session']
                    or not ticket['bar'] <= now*1000 < ticket['bar']+cfg.BAR_MS+cfg.ENTRY_BAR_ADMISSION_GRACE_MS
                    or not all(self._plan_retained(row) for row in plans)):
                continue
            keys = {row['plan_key'] for row in self._dual_templates[symbol].values()}
            if any(r.get('plan_key') in keys for r in (*self.tracked.values(), *self.positions.values())):
                continue  # Accepted, partial or UNKNOWN: exact reconciliation owns it.
            delay = self.client._broker_rate_limit_until_mono-time.monotonic()
            if delay > 0:
                self._put_unsent_retry(ticket, now+delay)
            else:
                try:
                    admitted = self._admit_symbol(symbol, None, now)
                except Exception:
                    if symbol not in self._dual_unsent_pending:
                        self._put_unsent_retry(ticket, now+.25)
                    raise
                # A synchronous failure may already have scheduled a newer
                # ticket. Never overwrite that exact callback's cooldown.
                if not admitted and symbol not in self._dual_unsent_pending:
                    self._put_unsent_retry(ticket, now+.25)
            if time.perf_counter()-started >= budget_seconds:
                break
