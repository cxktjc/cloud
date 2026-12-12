"""Restore distance comparison for exact ordinary NEW/BASE order groups."""
import logging

from .. import config as cfg
from ..entry_policy import GapPolicy, at_most
from .dual_book import pending_group_key, MAX_PENDING_GROUPS, MAX_ROTATION_RETIRING_GROUPS

LOG = logging.getLogger('v9711.dual.trade')
TERMINAL = {'FILLED','CANCELED','CANCELLED','EXPIRED','EXPIRED_IN_MATCH','REJECTED'}
MIN_ROTATION_GROUPS = 4
POLICY = GapPolicy(minimum_groups_for_rotation=MIN_ROTATION_GROUPS)


class DualRotationMixin:
    @staticmethod
    def _dual_first_admission_gap(plans, active_group_count):
        if 'NEW' in plans or len(plans) != 1 or 'BASE' not in plans:
            return cfg.DUAL_NEW_PLACE_GAP
        return (cfg.DUAL_BASE_BOOTSTRAP_PLACE_GAP
                if active_group_count < cfg.BOOTSTRAP_PENDING_ORDERS
                else cfg.DUAL_BASE_FILL_PLACE_GAP)

    def _rotation_layout(self):
        """Only immutable grouping inputs, never order eligibility or risk."""
        tracked = self.tracked
        cached = getattr(self, '_rotation_layout_cache', None)
        # Symbol, bar, leg and extra allocation are immutable for an exact CID.
        # Promotion and retirement can change grouping without a CID change.
        if cached and cached[0] == tuple(tracked):
            for row, (original, limit, follow, retiring, canceled) in zip(tracked.values(), cached[1]):
                if (row is not original or row.get('limit_price') != limit
                        or row.get('signal_follow') != follow or row.get('rotation_retiring') != retiring
                        or retiring and row.get('cancel_requested') != canceled):
                    break
            else:
                return cached[2]
        signature = tuple((r, r.get('limit_price'), r.get('signal_follow'),
                           r.get('rotation_retiring'), r.get('cancel_requested')) for r in tracked.values())
        groups = self.dual_book.pending_groups()
        backlog = len(self.dual_book.rotation_backlog_groups()) >= MAX_ROTATION_RETIRING_GROUPS
        anchors = {}
        for row in self.tracked.values():
            if row.get('signal_follow') or row.get('base_extra'):
                continue
            key = pending_group_key(row)
            if key in groups and (key not in anchors or row.get('strategy_leg') == 'NEW'):
                anchors[key] = row.get('limit_price')
        layout = groups, backlog, tuple((key[0], limit) for key, limit in anchors.items())
        self._rotation_layout_cache = (tuple(tracked), signature, layout)
        return layout

    def _cannot_improve(self, symbol, gap, anchors, live):
        # The chosen price cannot exceed the maximum of ALL feed prices.
        # Include even stale/invalid sources in this upper bound: they can
        # only force the slower exact check. No cached price can approve.
        if not anchors or gap <= 0:
            return False
        bound = self.market.incumbent_upper_gap(anchors, live=live)
        if bound is None:
            return False
        minimum = POLICY.minimum_improvement(len(anchors))
        if len(anchors) >= POLICY.bootstrap_orders:
            minimum = min(minimum, POLICY.similar_order_improvement)
        if at_most(minimum, bound-gap):
            bound = self.market.incumbent_trade_bound(anchors, live=live)
            if bound is None or at_most(minimum, bound-gap):
                return False
        self._rotation_note('insufficient_improvement', challenger=symbol,
            challenger_gap=gap, minimum_improvement=minimum,
            victim_gap=bound, maximum_possible_gap=bound, improvement_upper_bound=True)
        return True

    def _rotation_plans(self, symbol, now):
        plans = self._dual_templates.get(symbol, {})
        return plans if plans and len({r["order_bar_open_ms"] for r in plans.values()}) == 1 and all(
            r["order_bar_open_ms"] <= now*1000 < r["order_bar_open_ms"]+cfg.BAR_MS
            for r in plans.values()) else {}

    def _rotation_note(self, reason, **details):
        self._dual_rotation_last = dict(reason=reason, **details)

    @staticmethod
    def _rotation_plan_signature(plans):
        return [dict(plan_key=r['plan_key'],limit_price=r['limit_price'],exit_due_epoch=r['exit_due_epoch'])
                for r in sorted(plans.values(),key=lambda r:r['plan_key'])]

    def _advance_dual_rotation(self, now):
        pending = self.ledger.state.get('dual_pending_rotation')
        if not pending:
            return None
        if int(pending.get('original_group_count') or 0) < MIN_ROTATION_GROUPS:
            # Old any-capacity reservations cannot authorize a replacement
            # below the four-group floor. Exact cancels already issued remain
            # owned and reconciled by CID.
            victim_cids = {victim.get('client_order_id') for victim in pending.get('victims', [])}
            for cid in victim_cids:
                row = self.tracked.get(cid)
                if row is not None and row.get('rotation_retiring') and not row.get('cancel_requested'):
                    row.pop('rotation_retiring', None)
            victim = pending.get('victim') or '-'
            challenger = pending.get('challenger') or '-'
            self._rotation_note('below_minimum_groups', victim=victim, challenger=challenger,
                original_group_count=int(pending.get('original_group_count') or 0),
                minimum_groups=MIN_ROTATION_GROUPS)
            self.ledger.state['dual_pending_rotation'] = None
            self.ledger.save()
            LOG.info('dual rotation cleared victim=%s challenger=%s reason=below_minimum_groups '
                     'original_groups=%s minimum_groups=%s', victim, challenger,
                     pending.get('original_group_count'), MIN_ROTATION_GROUPS)
            return None
        payload,status = self._io_signal
        plans = self._rotation_plans(pending['challenger'],now)
        reason = None
        if now*1000 >= pending['expires_at_ms']:
            reason = 'order_bar_expired'
        elif ((status != 'valid' and not self._dual_retention_only)
              or not payload.get('signal_ready')):
            reason = 'signal_unavailable'
        elif self._rotation_plan_signature(plans) != pending['challenger_plans']:
            reason = 'challenger_plan_changed'
        pending_cids = {victim['client_order_id'] for victim in pending['victims']}
        older_backlog = {pending_group_key(row) for cid,row in self.tracked.items()
                         if row.get('rotation_retiring') and cid not in pending_cids}
        unmarked_victims = [self.tracked[cid] for cid in pending_cids
                            if cid in self.tracked and not self.tracked[cid].get('rotation_retiring')]
        if len(older_backlog) >= MAX_ROTATION_RETIRING_GROUPS and unmarked_victims:
            reason = 'retiring_backlog'
        terminal = []
        for victim in pending['victims']:
            cid = victim['client_order_id']
            row = self.tracked.get(cid)
            past = self.ledger.state['dual_entry_outcomes'].get(victim['plan_key']) or {}
            if (cid in self.positions or (row and float(row.get('confirmed_filled_qty') or
                    row.get('accounted_entry_qty') or 0) > 0)
                    or past.get('cid') == cid and float(past.get('executed_qty') or 0) > 0):
                reason = 'victim_filled'
            terminal.append(not row and past.get('cid') == cid and past.get('status') in TERMINAL
                            and float(past.get('executed_qty') or 0) == 0)
        if reason:
            self._rotation_note(reason,victim=pending['victim'],challenger=pending['challenger'],
                retiring_groups=len(older_backlog) if reason == 'retiring_backlog' else None)
            self.ledger.state['dual_pending_rotation'] = None
            self.ledger.save()
            LOG.info('dual rotation cleared victim=%s challenger=%s reason=%s',
                     pending['victim'],pending['challenger'],reason)
            return None
        ready = all(terminal)
        if pending.get('victim_terminal') != ready:
            pending['victim_terminal'] = ready
            self.ledger.save()
        return pending

    def _rotation_preflight(self, plans, prices):
        paired = 'NEW' in plans and 'BASE' in plans
        checks = [self.dual_book.check_entry(r,prices=prices,prepare=self.client.prepare_limit,
                    paired=paired,ignore_pending_capacity=True) for r in plans.values()]
        blockers = [c for c in checks if not c['ok'] and c['reason'] != 'filled_plus_entry_gross_cap']
        allowed = not blockers and any(c['ok'] for c in checks)
        if not allowed:
            self._rotation_note('challenger_not_executable',challenger=next(iter(plans.values()))['symbol'],
                blocking_reason=(blockers or checks)[0]['reason'])
        return allowed

    def _dual_admission_ceiling(self, symbol, plans, quote, prices, now, *, active_groups=None):
        """Compare at most eight incumbents; no pool scan, network or new identity."""
        if active_groups is None:
            active_groups = self.dual_book.pending_groups()
        anchor = plans.get('NEW') or plans['BASE']
        gap = quote['selected']/anchor['limit_price']-1
        rapid = quote.get('rapid_drop', False)
        ordinary_gap = cfg.DUAL_RAPID_GAP if rapid else self._dual_first_admission_gap(plans, len(active_groups))
        rotation_gap = cfg.DUAL_RAPID_GAP if rapid else POLICY.cancel_gap
        pending = self._advance_dual_rotation(now)
        if pending and any((row := self.tracked.get(v['client_order_id'])) is not None
                           and (not row.get('rotation_retiring') or not row.get('cancel_requested'))
                           for v in pending['victims']):
            # WS/mailbox admission can precede the maintenance recovery turn.
            # Retire the exact reserved victim BEFORE registering replacement
            # CIDs; a partly marked pair still owns its ordinary slot.
            self._resume_dual_rotation_cancels(pending, now)
            pending = self._advance_dual_rotation(now)  # A cancel reply may reveal a fill.
            if pending is None:
                return None  # Revalue new risk on a new owner turn, not the pre-cancel prices.
            active_groups = self.dual_book.pending_groups()
        if pending:
            if len(active_groups) >= MAX_PENDING_GROUPS and pending_group_key(anchor) not in active_groups:
                self._rotation_note('rotation_slot_unavailable', challenger=symbol,
                    challenger_gap=gap, original_group_count=len(active_groups))
                return None
            ceiling = min(rotation_gap,pending['victim_gap']-pending['minimum_improvement'])
            if symbol != pending['challenger']:
                if (anchor['order_bar_open_ms'] == pending['order_bar_open_ms']
                        and gap < float(pending['challenger_gap'])
                        and at_most(gap,ceiling)
                        and self._rotation_preflight(plans,prices)):
                    previous = pending['challenger']
                    pending.update(challenger=symbol,
                        challenger_plan_keys=sorted(r['plan_key'] for r in plans.values()),
                        challenger_plans=self._rotation_plan_signature(plans),
                        challenger_gap=gap)
                    self.ledger.save()
                    self._rotation_note('challenger_replaced',victim=pending['victim'],
                        previous_challenger=previous,challenger=symbol,
                        victim_gap=pending['victim_gap'],challenger_gap=gap,
                        minimum_improvement=pending['minimum_improvement'])
                    LOG.info('dual group rotation challenger replaced victim=%s previous=%s challenger=%s '
                             'old_gap=%.6f new_gap=%.6f minimum_improvement=%.6f cids=%s',
                             pending['victim'],previous,symbol,pending['victim_gap'],gap,
                             pending['minimum_improvement'],
                             ','.join(v['client_order_id'] for v in pending['victims']))
                    return ceiling
                return ordinary_gap if at_most(gap,ordinary_gap) else None
            if not at_most(gap,ceiling):
                self._rotation_note('challenger_rebounded',victim=pending['victim'],challenger=symbol,
                    victim_gap=pending['victim_gap'],challenger_gap=gap,
                    minimum_improvement=pending['minimum_improvement'],ceiling=ceiling)
                return None
            return ceiling
        retiring = self.dual_book.rotation_backlog_groups()
        if len(retiring) >= MAX_ROTATION_RETIRING_GROUPS:
            self._rotation_note('retiring_backlog',challenger=symbol,
                retiring_groups=len(retiring),challenger_gap=gap)
            # Keep ordinary first-entry admission available in a real vacancy,
            # while preventing retirement credits from growing without bound.
            return ordinary_gap if len(active_groups) < MAX_PENDING_GROUPS and at_most(gap,ordinary_gap) else None
        policy = POLICY
        if rapid and len(active_groups) < MAX_PENDING_GROUPS:
            return ordinary_gap if at_most(gap, ordinary_gap) else None
        if not at_most(gap,rotation_gap):
            if len(active_groups) < MAX_PENDING_GROUPS and at_most(gap,ordinary_gap):
                return ordinary_gap
            self._rotation_note('above_admission_range',challenger=symbol,challenger_gap=gap,
                ordinary_gap_ceiling=ordinary_gap,rotation_gap_ceiling=rotation_gap)
            return None
        if len(active_groups) < MIN_ROTATION_GROUPS:
            self._rotation_note('below_minimum_groups', challenger=symbol, challenger_gap=gap,
                original_group_count=len(active_groups), minimum_groups=MIN_ROTATION_GROUPS)
            return ordinary_gap if at_most(gap,ordinary_gap) else None
        grouped = {}
        for row in self.tracked.values():
            if not row.get('signal_follow') and not row.get('base_extra'):
                key = pending_group_key(row)
                if key in active_groups:
                    grouped.setdefault(key, []).append(row)
        # Necessary, not sufficient: even an unsafe incumbent is an upper
        # bound for possible improvement. If none can beat the smallest
        # policy margin, skip repeated identity/retention/slot-lock scans.
        # No memoized decision: every call uses current prices and exact rows.
        minimum = policy.minimum_improvement(len(grouped))
        if len(grouped) >= policy.bootstrap_orders:
            minimum = min(minimum, policy.similar_order_improvement)
        upper = None
        for key, rows in grouped.items():
            incumbent = prices.get(key[0])
            if key[0] != symbol and incumbent is not None:
                old_anchor = rows[0]
                if old_anchor['strategy_leg'] != 'NEW' and len(rows) > 1:
                    old_anchor = next((r for r in rows if r['strategy_leg'] == 'NEW'), old_anchor)
                candidate = incumbent/old_anchor['limit_price']-1, key
                if upper is None or candidate > upper:
                    upper = candidate
        if upper and not at_most(minimum, upper[0]-gap):
            old_gap, key = upper
            self._rotation_note('insufficient_improvement', victim=key[0], challenger=symbol,
                victim_gap=old_gap, challenger_gap=gap, minimum_improvement=minimum,
                improvement_upper_bound=True)
            return ordinary_gap if len(active_groups) < MAX_PENDING_GROUPS and at_most(gap,ordinary_gap) else None
        # Unsafe identities keep their own slots, but cannot freeze healthy
        # groups. Rank only exact, acknowledged, unfilled, locally priced groups.
        ranked, blocked = [], {}
        for key,rows in grouped.items():
            reason = ('cancel_pending' if any(r.get('cancel_requested') for r in rows) else
                'outcome_unknown' if any(r.get('fate_unknown') for r in rows) else
                'ack_pending' if any(not r.get('entry_ack_observed') for r in rows) else None)
            if reason:
                blocked[key[0]] = reason
                continue
            old_anchor = next((r for r in rows if r['strategy_leg']=='NEW'),rows[0])
            # Match legacy _rank_price: resting orders use available local OR
            # prices; source age never changes price eligibility.
            old_price = prices.get(key[0])
            if old_price is None:
                blocked[key[0]] = 'quote_unavailable'
                continue
            old_gap = old_price/old_anchor['limit_price']-1
            eligible = all(self._plan_retained(r) and r['client_order_id'] not in self.positions
                and float(r.get('accounted_entry_qty') or 0) == 0
                and float(r.get('confirmed_filled_qty') or 0) == 0 for r in rows)
            members = {cid for r in rows for cid in (r.get('pair_members') or [r['client_order_id']])}
            eligible = eligible and not any(cid in self.ledger.state.get('dual_slot_locks',{})
                or cid in self.ledger.state['dual_external_history'] for cid in members)
            # A filled sibling may already have left the ordinary order map.
            eligible = eligible and not any(pending_group_key(p)==key for p in self.positions.values())
            if not eligible:
                blocked[key[0]] = 'owned_or_plan_not_retained'
                continue
            ranked.append((old_gap,key,rows,eligible))
        victims = [r for r in ranked if r[3] and r[1][0] != symbol]
        if not victims:
            self._rotation_note('no_rotatable_incumbent',challenger=symbol,
                challenger_gap=gap,blocked_groups=blocked)
            return ordinary_gap if len(active_groups) < MAX_PENDING_GROUPS and at_most(gap,ordinary_gap) else None
        old_gap,key,rows,_ = max(victims,key=lambda r:(r[0],r[1]))
        improvement,similar = policy.rotation_improvement(old_gap,len(grouped),
            [r[0] for r in ranked if r[1] != key])
        self._rotation_note('insufficient_improvement',victim=key[0],challenger=symbol,
            victim_gap=old_gap,challenger_gap=gap,minimum_improvement=improvement,
            similar_order_rule=similar,blocked_groups=blocked)
        if (not policy.replacement_allowed(old_gap,gap,ceiling=rotation_gap,
                count=len(grouped),minimum_improvement=improvement)
                or not self._rotation_preflight(plans,prices)):
            return ordinary_gap if len(active_groups) < MAX_PENDING_GROUPS and at_most(gap,ordinary_gap) else None
        pending = dict(victim=key[0],victim_bar_open_ms=key[1],
            victims=[dict(client_order_id=r['client_order_id'],plan_key=r['plan_key']) for r in rows],
            challenger=symbol,challenger_plan_keys=sorted(r['plan_key'] for r in plans.values()),
            challenger_plans=self._rotation_plan_signature(plans),
            order_bar_open_ms=anchor['order_bar_open_ms'],expires_at_ms=anchor['order_bar_open_ms']+cfg.BAR_MS,
            original_group_count=len(grouped),victim_gap=old_gap,challenger_gap=gap,
            minimum_improvement=improvement,similar_order_rule=similar,
            requested_at_epoch=now,victim_terminal=False)
        self.ledger.state['dual_pending_rotation'] = pending
        self.ledger.save()  # Reservation survives ACK loss and restart before either cancel.
        self._rotation_note('reserved',**{k:pending[k] for k in
            ('victim','challenger','victim_gap','challenger_gap','minimum_improvement','similar_order_rule')})
        LOG.info('dual group rotation reserved victim=%s challenger=%s groups=%s old_gap=%.6f '
                 'new_gap=%.6f minimum_improvement=%.6f similar=%s cids=%s',
                 key[0],symbol,len(grouped),old_gap,gap,improvement,similar,
                 ','.join(r['client_order_id'] for r in rows))
        with self.entry_cancel_plan():
            for row in rows:
                row['rotation_retiring'] = True
                self._cancel_entry(row['client_order_id'],'replaced_by_closer')
        # The entire marked victim group is now a separate cancel backlog.
        # Its physical identity survives, but the challenger sends immediately.
        return min(rotation_gap,old_gap-improvement)

    def _resume_dual_rotation_cancels(self, pending, now):
        """Recover at most two exact victims; no ACK wait or worker sleep."""
        due = []
        marked = False
        for victim in pending['victims']:
            cid = victim['client_order_id']
            row = self.tracked.get(cid)
            if row is not None and not row.get('rotation_retiring'):
                row['rotation_retiring'] = True
                marked = True
            if row is not None and (not row.get('cancel_requested') or now >= max(
                    float(row.get('cancel_not_before_epoch') or 0),float(row.get('cancel_retry_after') or 0))):
                if self._network_io is None or not self._network_io.contains(('cancel',row['symbol'],cid)):
                    due.append(cid)
        if due:
            # Keep the existing 15s age and response-based 1.5s pacing.
            with self.entry_cancel_plan():
                for cid in due:
                    self._cancel_entry(cid,'replaced_by_closer')
        if marked:
            self.ledger.save()
            self._publish_entry_gate()

    def _continue_dual_rotation(self, now):
        pending = self._advance_dual_rotation(now)
        payload,status = self._io_signal
        if pending:
            self._resume_dual_rotation_cancels(pending, now)
            if status == 'valid' and payload.get('signal_ready'):
                self._admit_symbol(pending['challenger'],None,now)

    def _consume_dual_rotation(self, symbol, entries):
        pending = self.ledger.state.get('dual_pending_rotation')
        if pending and pending['challenger'] == symbol and entries:
            for row in entries:
                row['rotation_origin'] = dict(pending)
            self.ledger.state['dual_pending_rotation'] = None
            self._rotation_note('replacement_registered',victim=pending['victim'],challenger=symbol,
                victim_gap=pending['victim_gap'],challenger_gap=pending['challenger_gap'],
                minimum_improvement=pending['minimum_improvement'])
            self.ledger.save()
            LOG.info('dual group rotation replacement registered victim=%s challenger=%s cids=%s',
                     pending['victim'],symbol,','.join(r['client_order_id'] for r in entries))

    def _dual_rotation_feedback(self):
        pending = self.ledger.state.get('dual_pending_rotation')
        backlog = self.dual_book.rotation_backlog_groups()
        return dict(enabled=True,comparison='signed_gap_to_NEW_anchor_or_BASE_only',
            minimum_groups=MIN_ROTATION_GROUPS,fill_vacancies_first=True,rotation_before_vacancy_fill=False,
            improvement=POLICY.improvement,crowded_improvement=POLICY.crowded_improvement,
            similar_improvement=POLICY.similar_order_improvement,
            pending=dict(pending) if pending else None,last=getattr(self,'_dual_rotation_last',{}),
            cancel_terminal_before_slot_reuse=False,max_groups=MAX_PENDING_GROUPS,
            retiring_groups=len(self.dual_book.rotation_retiring_groups()),
            rotation_backlog_groups=len(backlog),
            max_retiring_groups=MAX_ROTATION_RETIRING_GROUPS,
            rotation_blocked_by_backlog=len(backlog) >= MAX_ROTATION_RETIRING_GROUPS,
            max_physical_groups=MAX_PENDING_GROUPS+MAX_ROTATION_RETIRING_GROUPS,
            physical_groups=len(self.dual_book.physical_pending_groups()))

    def _restore_dual_rotation(self, rejected):
        origin = rejected.get('rotation_origin')
        if (not origin or self.ledger.state.get('dual_pending_rotation')):
            return
        if int(origin.get('original_group_count') or 0) < MIN_ROTATION_GROUPS:
            LOG.info('dual rotation retry skipped challenger=%s reason=below_minimum_groups '
                     'original_groups=%s minimum_groups=%s', origin.get('challenger'),
                     origin.get('original_group_count'), MIN_ROTATION_GROUPS)
            return
        members = rejected.get('pair_members') or [rejected['client_order_id']]
        outcomes = {row['cid']:row for key in origin['challenger_plan_keys']
                    if (row := self.ledger.state['dual_entry_outcomes'].get(key)) and row.get('cid') in members}
        if any(cid in self.tracked or cid in self.positions or not outcomes.get(cid,{}).get('retry')
               or outcomes[cid].get('status') != 'REJECTED' for cid in members):
            return  # Accepted, unknown and filled siblings must never be resent.
        self.ledger.state['dual_pending_rotation'] = dict(origin)
        self.ledger.save()
        LOG.info('dual rotation restored after locally rejected replacement challenger=%s',origin['challenger'])
