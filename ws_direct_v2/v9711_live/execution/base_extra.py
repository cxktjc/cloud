"""Two trade-only ordinary BASE credits; no confirmed-fill/follow prerequisite."""
import math
import time

from .. import config as cfg
from ..dual_model import MAX_LEGS, request_weight

BASE_EXTRA_CAP = 2


class BaseExtraBookMixin:
    def ordinary_slots(self):
        if not self.positions and not self.ledger.state.get('dual_slot_locks'):
            return 0
        return sum(not p.get('base_extra') for p in self.positions.values()) + sum(
            due > time.time() for due in self.ledger.state.get('dual_slot_locks', {}).values())

    def base_extra_keys(self):
        # Pending, unknown, cancelling and partially filled CIDs consume the
        # SAME credit until exact terminal evidence. No cancel-time borrowing.
        return {cid for rows in (self.orders, self.positions) for cid, row in rows.items()
                if row.get('base_extra')} | {cid for cid, due in
                    self.ledger.state.get('dual_base_extra_locks', {}).items() if due > time.time()}

    def base_extra_ready(self, bar=None, *, now=None):
        now = time.time() if now is None else now
        state = getattr(self, 'base_extra_signal', {})
        return bool(state.get('ready') and now <= state.get('expires', 0)
                    and state.get('bar', 0) <= now*1000 < state.get('bar', 0)+cfg.BAR_MS
                    and (bar is None or bar == state['bar']))

    def base_extra_weight(self, bar):
        # The original second BASE funding tier: 30% while the youngest
        # ordinary leg is <4 bars old, otherwise 50%. Never use 4-leg weight=0.
        age = min(((bar-p['entry_bar_open_ms'])//cfg.BAR_MS for p in self.positions.values()
                   if not p.get('base_extra')), default=0)
        return request_weight(1, age)


class BaseExtraTradeMixin:
    def _refresh_base_extra_signal(self, payload, status, now):
        previous = getattr(self, '_base_extra_publication', None)
        if (previous and previous[0] is payload and previous[1] == status
                and previous[2] <= now < previous[3]):
            return
        targets = payload.get('target_positions')
        valid = status == 'valid' and bool(payload.get('signal_ready')) and isinstance(targets, list)
        count, boundary = 0, float('inf')
        if valid:
            for row in targets:
                try:
                    due = float(row['exit_due_epoch'])
                    if row['strategy_leg'] not in ('NEW', 'BASE') or not math.isfinite(due):
                        raise ValueError('invalid Signal position')
                    if due > now:
                        count += 1
                        boundary = min(boundary, due)
                except (KeyError, TypeError, ValueError, OverflowError):
                    valid = False
                    break
        self.dual_book.base_extra_signal = dict(ready=valid and count < MAX_LEGS,
            positions=count, bar=int(payload.get('bar_open_ms') or 0),
            expires=float(payload.get('expires_at_epoch') or 0))
        self._base_extra_publication = payload, status, now, boundary

    def _base_extra_plans(self, plans, now, *, force=False):
        base = plans.get('BASE')
        if not base or not self.dual_book.base_extra_ready(base['order_bar_open_ms'], now=now):
            return None
        used = len(self.dual_book.base_extra_keys())
        if used >= BASE_EXTRA_CAP:
            return None
        ordinary = self.dual_book.ordinary_slots()
        if ordinary+used >= MAX_LEGS+BASE_EXTRA_CAP:
            return None  # A real racing ordinary fill also consumes physical capacity.
        blocked = ordinary+len(plans) > MAX_LEGS
        if len(plans) == 1 and ordinary >= 3:
            blocked = True  # Original BASE fourth-leg funding tier is zero.
        if not (force or blocked):
            return None
        return {'BASE': dict(base, base_extra=True, signal_follow=False)}

    def _base_extra_feedback(self, prices):
        keys = self.dual_book.base_extra_keys()
        return dict(cap=BASE_EXTRA_CAP, used=len(keys), ordinary_slots=self.dual_book.ordinary_slots(),
            positions=sum(bool(p.get('base_extra')) for p in self.positions.values()),
            pending=sum(bool(r.get('base_extra')) for r in self.tracked.values()),
            signal_ready=self.dual_book.base_extra_ready(),
            signal_positions=getattr(self.dual_book, 'base_extra_signal', {}).get('positions'),
            ordinary_exposure=self.dual_book.exposure(prices, ordinary_only=True),
            total_exposure=self.dual_book.exposure(prices), funding='original_second_leg',
            ordinary_gross_exempt=True)
