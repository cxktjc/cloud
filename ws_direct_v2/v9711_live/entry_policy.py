"""Tiered pending-entry admission; gaps are signed fractions of frozen limit.

Signal and trade keep independent three-position books. Trade owns eight
ordinary pending orders plus the separately managed signal-follow entries;
during the final pre-exit bar, ordinary admission ignores the position limit.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from . import config as cfg


def at_most(value: float, ceiling: float) -> bool:
    return value <= ceiling or math.isclose(value, ceiling, rel_tol=0, abs_tol=1e-12)


def strictly_above(value: float, floor: float) -> bool:
    return value > floor and not math.isclose(value, floor, rel_tol=0, abs_tol=1e-12)


@dataclass(frozen=True)
class GapPolicy:
    bootstrap_gap: float = cfg.BOOTSTRAP_PLACE_GAP
    fill_gap: float = cfg.FILL_PLACE_GAP
    strict_gap: float = cfg.PLACE_GAP
    bootstrap_orders: int = cfg.BOOTSTRAP_PENDING_ORDERS
    improvement: float = cfg.SWITCH_TOLERANCE
    crowded_improvement: float = cfg.CROWDED_SWITCH_TOLERANCE
    similar_order_band: float = cfg.CROWDED_SWITCH_TOLERANCE
    similar_order_improvement: float = 0.002
    cancel_gap: float = cfg.CANCEL_GAP
    minimum_groups_for_rotation: int = 1

    def __post_init__(self):
        if not (all(math.isfinite(v) for v in (self.bootstrap_gap, self.fill_gap,
                 self.strict_gap, self.improvement, self.crowded_improvement,
                 self.similar_order_band, self.similar_order_improvement, self.cancel_gap))
                and 0 <= self.strict_gap <= self.fill_gap <= self.bootstrap_gap < 1
                and 0 <= self.similar_order_improvement <= self.crowded_improvement <= self.improvement < 1
                and 0 <= self.similar_order_band < 1
                and self.bootstrap_gap <= self.cancel_gap < 1 and self.bootstrap_orders >= 1
                and self.minimum_groups_for_rotation >= 1):
            raise ValueError('Invalid tiered pending-order policy')

    def admission_gap(self, count: int) -> float:
        return self.bootstrap_gap if count < self.bootstrap_orders else self.fill_gap

    def rotation_gap(self, count: int, capacity: int) -> float:
        # Replacement is independent of initial/fill admission tiers.
        return self.cancel_gap

    def minimum_improvement(self, count: int) -> float:
        return self.crowded_improvement if count >= self.bootstrap_orders else self.improvement

    def rotation_improvement(self, old_gap: float, count: int, other_gaps=()) -> tuple[float, bool]:
        """Use the relaxed margin when another active order is similarly priced."""
        base = self.minimum_improvement(count)
        similar = any(math.isfinite(gap) and abs(gap - old_gap) <= self.similar_order_band
                      for gap in other_gaps)
        return (self.similar_order_improvement if similar and count >= self.bootstrap_orders else base,
                similar and count >= self.bootstrap_orders)

    def beats(self, old_gap: float, new_gap: float, *, count: int = 0, other_gaps=()) -> bool:
        # Inclusive 0.30pp at every count; inclusive 0.22pp with >=5 orders.
        improvement, _ = self.rotation_improvement(old_gap, count, other_gaps)
        return at_most(improvement, old_gap - new_gap)

    def replacement_allowed(self, old_gap: float, new_gap: float, *, ceiling: float,
                            count: int = 0, other_gaps=(), minimum_improvement=None) -> bool:
        improvement = (self.rotation_improvement(old_gap, count, other_gaps)[0]
                       if minimum_improvement is None else minimum_improvement)
        return at_most(new_gap, ceiling) and at_most(improvement, old_gap-new_gap)

    def describe(self) -> dict:
        return dict(version=7, bootstrap_order_count=self.bootstrap_orders,
                    bootstrap_gap=self.bootstrap_gap, fill_gap=self.fill_gap,
                    full_rotation_gap=self.cancel_gap,
                    improvement_at_least=self.improvement,
                    crowded_improvement_at_least=self.crowded_improvement,
                    similar_order_band=self.similar_order_band,
                    similar_order_improvement_at_least=self.similar_order_improvement,
                    cancel_gap=self.cancel_gap, cancel_gap_strict=True,
                    rotation_ignores_admission_tiers=True,
                    underfilled_rotation_before_vacancy_fill=self.minimum_groups_for_rotation == 1,
                    minimum_groups_for_rotation=self.minimum_groups_for_rotation,
                    fill_vacancies_first=self.minimum_groups_for_rotation > 1,
                    rotation_before_vacancy_fill=self.minimum_groups_for_rotation == 1,
                    rotation_independent_of_group_capacity=True,
                    cancel_terminal_before_replacement=False,
                    cancel_terminal_before_slot_reuse=False,
                    cancel_terminal_before_retire=True,
                    cancel_backlog_may_exceed_pending_cap=True,
                    underfilled_replacement_uses_free_slot=True,
                    cancel_queue_blocks_independent_entries=False)
