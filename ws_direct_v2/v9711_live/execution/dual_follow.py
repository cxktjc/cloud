"""Three separate, exact-leg follow orders for still-active Signal positions."""
from __future__ import annotations

import math
import time

from .. import config as cfg
from .dual_book import MAX_FOLLOW_ORDERS
from .entry_quotes import qualify_quote


class DualFollowMixin:
    def _refresh_dual_follow_targets(self, payload, status, now):
        targets = {}
        next_change = float('inf')
        if status == 'valid' and payload.get('signal_ready'):
            for raw in payload.get('target_positions') or ():
                try:
                    row = dict(raw)
                    bar = int(row['entry_bar_open_ms'])
                    price = float(row['limit_price'])
                    due = float(row['exit_due_epoch'])
                    quantity = float(row['quantity'])
                    for boundary in (bar/1000+cfg.BAR_MS/1000,due):
                        if math.isfinite(boundary) and boundary > now:
                            next_change = min(next_change,boundary)
                    if (row['strategy_leg'] not in ('NEW', 'BASE') or not row['symbol']
                            or not row['position_id'] or not row['plan_key']
                            or bar <= 0 or bar % cfg.BAR_MS or now*1000 < bar+cfg.BAR_MS
                            or not all(math.isfinite(v) and v > 0 for v in (price, due, quantity))
                            or now >= due):
                        continue
                    row.update(order_bar_open_ms=bar, signal_follow=True,
                               signal_follow_position_id=row['position_id'])
                    targets[row['plan_key']] = row
                except (KeyError, TypeError, ValueError, OverflowError):
                    continue
        self._dual_follow_targets = targets
        return next_change

    def _follow_plan_retained(self, row):
        target = self._dual_follow_targets.get(row.get('plan_key'))
        return bool(target and target['position_id'] == row.get('signal_follow_position_id')
                    and target['symbol'] == row['symbol']
                    and target['strategy_leg'] == row['strategy_leg']
                    and target['entry_bar_open_ms'] == row['order_bar_open_ms']
                    and target['limit_price'] == row['limit_price'])

    def _dual_follow_filled(self, target):
        past = self.ledger.state['dual_entry_outcomes'].get(target['plan_key']) or {}
        cid = past.get('cid')
        return (past.get('status') == 'FILLED' or float(past.get('executed_qty') or 0) > 0
                or any(p.get('plan_key') == target['plan_key'] for p in self.positions.values())
                or cid in self.ledger.state['dual_external_history']
                or bool(cid and any(r.get('entry_client_order_id') == cid for r in
                                    self.ledger.state['dual_close_history'].values())))

    def _maintain_dual_follows(self, now):
        # Promote a matching resting order without cancel/replacing its CID,
        # price or quantity. Partial fills retain their original exit handling.
        count = self.dual_book.follow_count()
        for row in list(self.tracked.values()):
            target = self._dual_follow_targets.get(row.get('plan_key'))
            if (not row.get('signal_follow') and not row.get('cancel_requested')
                    and row['book_key'] not in self.positions and target
                    and count < MAX_FOLLOW_ORDERS
                    and target['symbol'] == row['symbol']
                    and target['strategy_leg'] == row['strategy_leg']
                    and target['entry_bar_open_ms'] == row['order_bar_open_ms']
                    and target['limit_price'] == row['limit_price']):
                row.update(signal_follow=True, signal_follow_position_id=target['position_id'])
                count += 1
                self.ledger.save()
        follows_seen = 0
        payload, status = self._io_signal
        for cid, row in list(self.tracked.items()):
            follows_seen += bool(row.get('signal_follow'))
            if not row.get('signal_follow'):
                continue
            reason = ('signal_follow_due' if now >= row['exit_due_epoch']
                else 'dual_signal_invalid' if status != 'valid' and not self._dual_retention_only
                else 'dual_signal_not_ready' if not payload.get('signal_ready')
                else 'signal_follow_target_ended' if row.get('plan_key') not in self._dual_follow_targets
                else 'signal_follow_target_changed' if not self._follow_plan_retained(row)
                else 'signal_follow_overflow' if follows_seen > MAX_FOLLOW_ORDERS else None)
            if reason:
                self._cancel_entry(cid, reason)
        if (status != 'valid' or not payload.get('signal_ready')
                or not self._new_entry_risk_ready() or not self._precision_ready):
            return
        for target in sorted(self._dual_follow_targets.values(),
                             key=lambda r: (r['order_bar_open_ms'], r['symbol'], r['strategy_leg'])):
            if self._dual_follow_filled(target) or any(
                    r.get('plan_key') == target['plan_key'] for r in self.tracked.values()):
                continue
            past = self.ledger.state['dual_entry_outcomes'].get(target['plan_key']) or {}
            if (past.get('signal_follow') or past.get('status') == 'REJECTED') and (
                    not past.get('retry') or now < past.get('retry_after', 0)):
                continue
            quote = self.market.admission_quote(target['symbol'])
            price = quote.get('selected')
            if price is None:
                continue
            prices = self._dual_prices()
            prices[target['symbol']] = price
            if any(r['symbol'] not in prices for r in self.positions.values()):
                continue
            symbol = target['symbol']
            with self.ledger.dispatch_group():
                row = self.dual_book.reserve(target, prices=prices, prepare=self.client.prepare_limit)
                if row is None:
                    self._record_dual_reservation_failure(target, prices)
                    continue
                row.update(qualify_quote(quote, row['limit_price'], None, following=True),
                           entry_quote_policy='tiered_admission')
                cid = row['client_order_id']
                context = dict(quote.get('timing') or {}, decision_epoch_ms=now*1000,
                    _decision_ns=time.monotonic_ns(), admission_price=price,
                    evaluation_source='follow_maintenance')
                self.session_entries.timings.register(symbol, cid, dict(row,_entry_timing_context=context),
                    session_id=self._io_signal[0].get('signal_session_id', ''))
                self.session_entries.timings.mark(cid, 'registered')
                self.ledger.save()
                request = {k: row[k] for k in
                           ('symbol', 'client_order_id', 'limit_price', 'notional', 'order_bar_open_ms')}
                self._run_network(('entry', symbol, cid),
                    lambda request=request: self.client.place_limit_for_bar(**request),
                    lambda value, error, cid=cid: self._entry_complete(cid, value, error), priority=1)
