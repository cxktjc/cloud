"""Distance-ranked entry cancellations without sleeps or worker reservation.

Only entry-order cancels opt in. Exit/QUEUE safety cancels, queries and entries
keep their own network lanes. Ordinary cancels have one request in flight then
1.5s quiet AFTER its response. Expired ordinary entries instead use serial
same-symbol batches without that quiet period.
All shared scheduler metadata is protected by NetworkIO's condition lock.
"""
from __future__ import annotations

import heapq
import math
import time
from typing import Any, Callable, Mapping

ENTRY_CANCEL_INTERVAL_SECONDS = 1.5
ENTRY_CANCEL_MIN_AGE_SECONDS = 15.0


def exact_entry_cancel_key(symbol: str, client_order_id: Any, order_id: Any) -> tuple:
    # A deterministic CID can be reused after confirmed absence. An old queued
    # cancel must not cancel a later exchange order that happens to reuse it.
    return ('cancel', symbol, str(client_order_id or ''), str(order_id or ''))


class EntryCancelPacing:
    """Small scheduler mixin; caller owns _jobs and _condition, not trade state."""

    def _init_entry_cancels(self, *, interval: float,
                            clock: Callable[[], float] | None = None) -> None:
        if not math.isfinite(interval) or interval < 0:
            raise ValueError('Entry cancel interval must be finite and nonnegative')
        self._entry_cancel_interval = float(interval)
        self._entry_cancel_clock = clock or time.monotonic
        self._entry_cancel_after = float('-inf')
        self._entry_cancel_hold = 0
        self._entry_cancel_orders: dict[tuple, dict[str, Any]] | None = None

    def hold_entry_cancels(self) -> None:
        self._assert_owner()
        with self._condition:
            self._entry_cancel_hold += 1

    def release_entry_cancels(self) -> None:
        self._assert_owner()
        with self._condition:
            if self._entry_cancel_hold <= 0:
                raise RuntimeError('Unbalanced entry cancel collection')
            self._entry_cancel_hold -= 1
            self._wake_queued()

    def update_entry_cancels(self, orders: Mapping[tuple, Mapping[str, Any]]) -> None:
        """Owner publishes immutable exact identities + already-fresh local quotes.

        Prune an unsent cancel if its entry has filled/retired/replaced. This is
        not a successful cancellation and never consumes the 1.5s rate budget.
        """
        self._assert_owner()
        with self._condition:
            self._entry_cancel_orders = {key: dict(row) for key, row in orders.items()}
            for job in self._jobs.values():
                if (job.entry_cancel and job.state == 'queued'
                        and job.key not in self._entry_cancel_orders):
                    job.state = 'done'
                    job.value = {'_cancel_not_sent': True}
                    if job.done is not None:
                        self._completed_callbacks.set()
            self._heap = [ticket for ticket in self._heap
                          if self._jobs.get(ticket[2]) is not None
                          and self._jobs[ticket[2]].state == 'queued']
            # Filtering a heap preserves its partial ordering, not necessarily
            # its array shape; rebuild before the dispatcher's next pop.
            heapq.heapify(self._heap)
            self._wake_queued()

    def expedite_entry_cancel(self, key: tuple) -> bool:
        """Upgrade an unsent exact cancel to the urgent lane without duplicating it."""
        self._assert_owner()
        with self._condition:
            job = self._jobs.get(key)
            if job is None or job.state != 'queued' or not job.entry_cancel:
                return False
            job.entry_cancel = False
            job.cancel_batch_work = job.cancel_batch_request = None
            job.priority = 0
            job.cancel_not_before = float('-inf')
            self._heap = [(0 if ticket[2] == key else ticket[0], ticket[1], ticket[2])
                          for ticket in self._heap]
            heapq.heapify(self._heap)
            self._wake_queued()
            return True

    def _entry_cancel_distance(self, job) -> float:
        row = (self._entry_cancel_orders or {}).get(job.key) or {}
        try:
            price, limit = float(row['price']), float(row['limit_price'])
            if math.isfinite(price) and price > 0 and math.isfinite(limit) and limit > 0:
                return abs(price / limit - 1.0)
        except (KeyError, TypeError, ValueError, OverflowError):
            pass
        return float('inf')

    def _entry_cancel_key(self, job) -> tuple:
        row = (self._entry_cancel_orders or {}).get(job.key, {})
        if row.get('expired_ordinary_slot'):
            # Free a real ordinary slot at the new bar before draining up to
            # eight retired groups. Keep a symbol's pair adjacent: cancelling
            # only one leg from every group would release no group capacity.
            return (0, 0., str(job.key[1]), str(job.key[2]))
        # Then drain retirement credits before other ordinary cancellations.
        # Ordinary jobs keep the 1.5s gate; expiry batches use the same ranking.
        return (1 if row.get('rotation_retiring') else 2,
                self._entry_cancel_distance(job), str(job.key[1]), str(job.key[2]))

    @staticmethod
    def _is_expiry_cancel(job):
        return getattr(job, 'cancel_batch_request', None) is not None

    def promote_expiry_cancel(self, key, work, request):
        """Promote only queued work; a running exact cancel is never duplicated."""
        self._assert_owner()
        with self._condition:
            job = self._jobs.get(key)
            if job is None or job.state != 'queued' or not job.entry_cancel:
                return False
            job.cancel_batch_work, job.cancel_batch_request = work, dict(request)
            job.cancel_not_before = float('-inf')
            self._wake_queued()
            return True

    def _expiry_cancel_members(self, job):
        if not self._is_expiry_cancel(job):
            return [job]
        now = self._entry_cancel_clock()
        others = [j for j in self._jobs.values() if j is not job and j.entry_cancel
                  and j.state == 'queued' and self._is_expiry_cancel(j) and j.key[1] == job.key[1]
                  and j.cancel_not_before <= now and (j.ready is None or j.ready.done())]
        return [job, *sorted(others, key=self._entry_cancel_key)[:9]]

    def _next_entry_cancel(self, *, busy=frozenset()):
        if self._entry_cancel_hold:
            return None
        now = self._entry_cancel_clock()
        # One expiry HTTP request at a time, at most ten same-symbol members.
        # It bypasses only the ordinary 1.5s interval, not symbol ownership or
        # owner accounting of the previous batch. Entries/closes keep workers.
        expiry_running = any(j.entry_cancel and self._is_expiry_cancel(j)
                             and j.state in {'running', 'done'} for j in self._jobs.values())
        if not expiry_running:
            expiry = [j for j in self._jobs.values() if j.entry_cancel and j.state == 'queued'
                      and self._is_expiry_cancel(j) and j.cancel_not_before <= now
                      and (j.ready is None or j.ready.done()) and not j.symbols & busy]
            if expiry:
                return min(expiry, key=self._entry_cancel_key)
        if any(job.entry_cancel and job.state in {'running', 'done'}
               for job in self._jobs.values()):
            return None  # wait only this cancel lane, never unrelated network work
        if now < self._entry_cancel_after:
            return None
        queued = [job for job in self._jobs.values()
                  if job.entry_cancel and not self._is_expiry_cancel(job)
                  and job.state == 'queued' and job.cancel_not_before <= now]
        return min(queued, key=self._entry_cancel_key) if queued else None

    def _entry_cancel_timeout(self) -> float | None:
        if self._entry_cancel_hold:
            return None
        if any(job.entry_cancel and job.state in {'running', 'done'}
               for job in self._jobs.values()):
            return None
        earliest = min((job.cancel_not_before for job in self._jobs.values()
                        if job.entry_cancel and not self._is_expiry_cancel(job)
                        and job.state == 'queued'), default=None)
        if earliest is None:
            return None
        delay = max(self._entry_cancel_after, earliest) - self._entry_cancel_clock()
        return delay if delay > 0 else None

    def _entry_cancel_completed(self, job) -> None:
        if job.entry_cancel and not self._is_expiry_cancel(job):
            self._entry_cancel_after = self._entry_cancel_clock() + self._entry_cancel_interval

    def _entry_cancel_health(self) -> dict[str, Any]:
        now = self._entry_cancel_clock()
        queued = sorted((j for j in self._jobs.values()
                         if j.entry_cancel and j.state == 'queued'),
                        key=lambda job: (max(0., job.cancel_not_before - now), self._entry_cancel_key(job)))
        return {
            'interval_seconds': self._entry_cancel_interval,
            'policy': 'expired_ordinary_group_first_then_rotation_retiring_then_distance; serial; interval_after_response',
            'expiry_policy': 'same_symbol_max10; serial_batches; no_ordinary_interval; exact_member_outcomes',
            'active': [str(j.key[1]) for j in self._jobs.values()
                       if j.entry_cancel and j.state in {'running', 'done'}],
            'queued': [dict(symbol=str(j.key[1]), client_order_id=str(j.key[2]),
                            min_age_wait_seconds=max(0., j.cancel_not_before - now),
                            distance_pct=(100 * self._entry_cancel_distance(j)
                                          if math.isfinite(self._entry_cancel_distance(j)) else None))
                       for j in queued],
        }
