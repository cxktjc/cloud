"""Single-owner dual execution with independent exact NEW/BASE identities.

The existing v2 WS, account reader, journal, transport lanes and startup locks
are reused. Legacy exposure drains under its original rules before the dual
book activates. A paired REST request never implies atomic acceptance/fills.
"""
from __future__ import annotations

import hashlib
import json
import logging
import math
import time
from collections import OrderedDict, deque
from datetime import datetime, timezone

from .. import config as cfg
from ..contracts import atomic_write_json
from ..dual_model import update_floor, MAX_LEGS, GROSS_CAP, STOP, TP
from ..dual_signal import EXECUTION_MODE
from ..local_poll import CachedJsonFile
from .dual_book import DualBook, MAX_PENDING_GROUPS, MAX_FOLLOW_ORDERS, MAX_ROTATION_RETIRING_GROUPS
from .dual_follow import DualFollowMixin
from .dual_expiry import DualExpiryCancelMixin
from .base_extra import BaseExtraTradeMixin, BASE_EXTRA_CAP
from .new_signal_exit import NewSignalExitMixin, NEW_SIGNAL_ABSENT
from .dual_fill_evidence import DualFillEvidenceMixin
from .dual_rotation import DualRotationMixin, POLICY as DUAL_GAP_POLICY, MIN_ROTATION_GROUPS
from .dual_unsent_retry import DualUnsentRetryMixin, LOCAL_RETRY_REASONS, PLAN_FIELDS
from .dual_diagnostics import pair_diagnostics
from .reservation_log import ReservationLog
from .cancel_pacing import ENTRY_CANCEL_MIN_AGE_SECONDS, ENTRY_CANCEL_INTERVAL_SECONDS
from .entry_quotes import qualify_quote, QUOTE_FIELDS
from .order_identity import matches_order_identity
from .stream import StreamUnavailable
from .stats import compute_comparison
from .entry_diagnostics import submission_diagnostic
from .submit_errors import (submit_error_is_ambiguous, EntryQuoteUnavailable,
                            EntrySendGateRejection, ConfirmedSubmitRejection)
from .ws_direct import DirectTrade

LOG = logging.getLogger('v9711.dual.trade')
TERMINAL = {'FILLED', 'CANCELED', 'CANCELLED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED'}


class DualTrade(NewSignalExitMixin, BaseExtraTradeMixin, DualUnsentRetryMixin, DualRotationMixin, DualExpiryCancelMixin, DualFillEvidenceMixin, DualFollowMixin, DirectTrade):
    def __init__(self, **kwargs):
        self._init_unsent_retries()
        self._dual_active = False
        self._dual_fill_price_ready = True
        self._dual_last_feedback = 0.
        self._dual_risk = CachedJsonFile(cfg.STATE_DIR/'dual_risk_bars.json')
        self._dual_risk_revision = -1
        self._dual_templates = {}
        self._dual_follow_targets = {}
        self._dual_follow_publication = None
        self._dual_follow_refresh_after = float('-inf')
        self._dual_follow_refresh_clock = float('-inf')
        self._dual_follow_policy_templates = {}
        self._dual_owned_admission = {}
        self._distance_repeats = {}
        self._dual_last_signal_revision = -1
        self._dual_last_valid_signal = None
        self._dual_retention_only = False
        self._dual_policy_template_source = None
        self._dual_policy_follow_key = None
        self._dual_policy_follow_source = None
        self._dual_policy_owned_keys = None
        self._dual_policy_watched = frozenset()
        self._dual_queue_templates = {}
        self._dual_force_owner_epochs = {}
        self._dual_force_owner_signature = None
        self._dual_force_owner_template_source = None
        self._dual_subscription_sources = None
        self._dual_admission_gaps = {}
        self._dual_error = ''
        self._dual_external_barriers = {}
        self._dual_reservation_log = ReservationLog(LOG)
        self._dual_sync_cancel_after = float('-inf')
        self._dual_opportunity_bars = OrderedDict()
        self._dual_opportunity_seen = OrderedDict()
        self._dual_capacity_wait = OrderedDict()
        self._dual_touch_events = OrderedDict()
        self._dual_capacity_retry_queue = deque()
        self._dual_capacity_release_seq = 0
        self._dual_capacity_last_slots = MAX_LEGS
        self._dual_capacity_available = 0
        self._dual_admission_blocked_this_turn = False
        self._servicing_opportunities = False
        self._dual_cleanup_bar_ms = 0
        super().__init__(**kwargs)
        # Before market.start(): never subscribe the full universe while waiting
        # for the first ready Signal. Restarted owned orders still need quotes.
        self.market.set_signal_subscriptions(
            r['symbol'] for r in (*self.tracked.values(), *self.positions.values()))
        self._runtime_source['build'] = '20261212-dual-rapid-v56'
        self._gap_policy = DUAL_GAP_POLICY
        self._runtime_source['strategy'] = cfg.DUAL_VERSION
        if (self.ledger.state.get('strategy_version') == cfg.DUAL_VERSION
                or not self.tracked and not self.positions):
            self._activate_dual()

    def _activate_dual(self):
        self.dual_book = DualBook(self.ledger)
        self._dual_active = True
        self._dual_capacity_last_slots = self.dual_book.ordinary_slots()
        self.ledger.state.setdefault('dual_entry_outcomes', {})
        self.ledger.state.setdefault('dual_close_history', {})
        self.ledger.state.setdefault('dual_retired_closes', {})
        self.ledger.state.setdefault('dual_external_history', {})
        self.ledger.state.setdefault('dual_external_flat_seen', {})
        self.ledger.state.setdefault('dual_pending_rotation', None)
        self.session_entries.leg_aware = True
        self._publish_entry_gate()

    def enable_nonblocking_io(self):
        super().enable_nonblocking_io()

    def _next_exit_wake_delay(self, *, now):
        if not self._dual_active:
            return super()._next_exit_wake_delay(now=now)
        times = []
        times.append(self._next_unsent_retry_epoch())
        times.append(self.market.entry_opportunities.next_due())
        times.extend(max(float(row.get('cancel_not_before_epoch') or 0),
                         float(row.get('cancel_retry_after') or 0),
                         now+max(0.,self._dual_sync_cancel_after-time.monotonic())
                             if self._network_io is None and row.get('cancel_urgent_reason') in (None, 'order_bar_expired') else 0.)
                     for cid, row in self.tracked.items() if row.get('cancel_requested')
                     and not (self._network_io is not None and
                              self._network_io.contains(('cancel', row['symbol'], cid))))
        for key, pos in self.positions.items():
            if pos.get('close_client_order_id'):
                continue
            if key in self.tracked and pos.get('exit_reason'):
                times.append(now+.25)
            else:
                times.append(max(now if pos.get('exit_reason') else pos['exit_due_epoch'],
                                 float(pos.get('close_retry_after') or 0)))
        return max(0., min(times, default=float('inf'))-now)

    @staticmethod
    def _valid_dual_signal(payload, now):
        return (isinstance(payload, dict) and payload.get('execution_mode') == EXECUTION_MODE
                and payload.get('contract_version') == 3
                and isinstance(payload.get('candidate_templates'), list)
                and 0 <= now-float(payload.get('generated_at_epoch') or 0) <= cfg.DESIRED_TTL_SECONDS
                and now <= float(payload.get('expires_at_epoch') or 0))

    def _load_dual_signal(self, now):
        payload = self._desired_reader.read()
        status = 'invalid_dual_signal'
        previously_retained = self._dual_retention_only
        self._dual_retention_only = False
        if self._valid_dual_signal(payload, now):
            status = 'valid'
            self._dual_last_valid_signal = payload if payload.get('signal_ready') else None
            # Reader and TTL checked on every turn. Only skip unchanged
            # immutable policy work, never a follow/extra boundary or restore.
            stable = getattr(self, '_stable_dual_policy', None)
            if (stable and not previously_retained and stable[0] is payload
                    and self._desired_reader.revision == self._dual_last_signal_revision
                    and stable[1] is self.market and stable[2] <= now < stable[3]
                    and self.market.entry_opportunities._publication is stable[5]
                    and not self._dual_unsent_restore_pending
                    and self.dual_book.base_extra_ready(now=now) == stable[4]
                    and (tuple(self.tracked), tuple(self.positions)) == self._dual_policy_owned_keys):
                self._io_signal = payload, status
                return self._io_signal
        elif (payload is None and getattr(self._desired_reader,'last_read_status',None) in ('reader_stale','source_changing')
                and self._valid_dual_signal(self._dual_last_valid_signal,now)):
            # Reader scheduling freshness gates NEW sends, not the lifetime
            # of an accepted order whose last real plan remains valid.
            # Never extend the file TTL, original order bar or leg deadline.
            payload = self._dual_last_valid_signal
            status = ('signal_source_changing' if self._desired_reader.last_read_status == 'source_changing'
                      else 'signal_reader_stale')
            self._dual_retention_only = True
        else:
            payload = {}
            self._dual_last_valid_signal = None
        if self._dual_retention_only and not previously_retained:
            LOG.warning('dual Signal input temporarily unavailable reason=%s; new entries paused, '
                        'existing exact orders retained within original plan expiry=%s and leg deadlines',
                        status,payload['expires_at_epoch'])
        elif previously_retained and not self._dual_retention_only:
            LOG.info('dual Signal reader retention ended status=%s',status)
        self._stable_dual_policy = None
        self._io_signal = payload, status
        self._refresh_base_extra_signal(payload, status, now)
        self._refresh_new_signal_exit(payload, status)
        follow_status = 'valid' if self._dual_retention_only else status
        publication = self._dual_follow_publication
        revision = self._desired_reader.revision
        # Readers publish immutable payloads; only status, publication or a
        # confirmation/expiry boundary can change the normalized follow set.
        if (publication is None or publication[0] is not payload or publication[1:] != (revision, follow_status)
                or not self._dual_follow_refresh_clock <= now < self._dual_follow_refresh_after):
            self._dual_follow_refresh_after = self._refresh_dual_follow_targets(payload,follow_status,now)
            self._dual_follow_refresh_clock = now
            self._dual_follow_publication = payload, revision, follow_status
            self._dual_follow_policy_templates = {r['symbol']: r for r in self._dual_follow_targets.values()}
        ready = (status == 'valid' or self._dual_retention_only) and bool(payload.get('signal_ready'))
        # A retained payload belongs to the last consumed revision, not a
        # newer publication that the owner has only observed while stale.
        if ready and not self._dual_retention_only and self._desired_reader.revision != self._dual_last_signal_revision:
            groups = {}
            for row in payload.get('candidate_templates', ()):
                if row.get('strategy_leg') not in ('NEW', 'BASE') or not row.get('symbol'):
                    continue
                groups.setdefault(row['symbol'], {})[row['strategy_leg']] = dict(row)
            self._distance_repeats.clear()
            self._dual_templates = groups
            self.session_entries.timings.range_evidence = self.market.entry_opportunities.evidence
            self._dual_owned_admission.clear()
            self._dual_capacity_wait = OrderedDict(
                (symbol, waiter) for symbol, waiter in self._dual_capacity_wait.items()
                if symbol in groups and all(
                    int(row['order_bar_open_ms']) == waiter['bar_open_ms']
                    for row in groups[symbol].values()))
            active_waiters = set(self._dual_capacity_wait)
            self._dual_capacity_retry_queue = deque(
                symbol for symbol in self._dual_capacity_retry_queue if symbol in active_waiters)
            self._dual_last_signal_revision = self._desired_reader.revision
            templates = {symbol: max(rows.values(), key=lambda r: r['limit_price'])
                         for symbol, rows in groups.items()}
            if templates != self._templates:
                self._templates = templates
        if not ready:
            self._dual_templates = {}
            self._dual_owned_admission.clear()
            self._dual_capacity_wait.clear()
            self._dual_capacity_retry_queue.clear()
            if self._templates:
                self._templates = {}
            self._dual_last_signal_revision = -1  # Revalidate same bytes after a transient gate.
        # Candidates are immutable between publications: no all-symbol sorting
        # on every market tick just to discover an unchanged Signal bar.
        if self._dual_force_owner_template_source is not self._dual_templates:
            self._dual_force_owner_template_source = self._dual_templates
            force_signature = {symbol: tuple(sorted(row['order_bar_open_ms'] for row in rows.values()
                                      if isinstance(row.get('order_bar_open_ms'), int)))
                for symbol, rows in self._dual_templates.items()}
            if force_signature != self._dual_force_owner_signature:
                self._dual_force_owner_signature = force_signature
                self._dual_force_owner_epochs = {
                    symbol: epoch for symbol, epoch in force_signature.items() if epoch}
                self._dual_admission_gaps = {
                    symbol: max((cfg.DUAL_BASE_BOOTSTRAP_PLACE_GAP
                                 if row.get('strategy_leg') == 'BASE'
                                 else cfg.DUAL_NEW_PLACE_GAP) for row in rows.values())
                    for symbol, rows in self._dual_templates.items()}
        follow_templates = self._dual_follow_policy_templates
        if follow_templates is self._dual_policy_follow_source:
            follow_key = self._dual_policy_follow_key
        else:
            follow_key = tuple(sorted((s, r['limit_price']) for s, r in follow_templates.items()))
            self._dual_policy_follow_source = follow_templates
        if (self._dual_policy_template_source is not self._templates
                or self._dual_policy_follow_key != follow_key):
            # QuoteQueue detects limit changes by mapping identity. A fresh
            # equal dict on every tick re-ranked the entire backlog under the
            # receiver's queue lock, even when no strategy state had changed.
            self._dual_queue_templates = dict(follow_templates, **self._templates)
            self._dual_policy_template_source = self._templates
            self._dual_policy_follow_key = follow_key
            self.market.quote_history.set_limits(self._dual_queue_templates)
        # Exact CID keys cannot change symbol. Quote/quantity updates need
        # neither another walk of all order rows nor another watch-set build.
        owned_keys = tuple(self.tracked), tuple(self.positions)
        if owned_keys != self._dual_policy_owned_keys:
            self._dual_policy_watched = frozenset(r['symbol']
                for r in (*self.tracked.values(), *self.positions.values()))
            self._dual_policy_owned_keys = owned_keys
        self.market.events.set_policy(self._dual_queue_templates, self._dual_policy_watched,
                                      self._dual_force_owner_epochs, self._dual_admission_gaps)
        sources = self._dual_subscription_sources
        if (sources is None or sources[0] is not self._dual_queue_templates
                or sources[1] is not self._dual_policy_watched):
            self._dual_subscription_sources = self._dual_queue_templates, self._dual_policy_watched
            self.market.set_signal_subscriptions(
                self._dual_queue_templates.keys() | self._dual_policy_watched)
        self._restore_unsent_retries(payload, status)
        self.market.entry_opportunities.publish(self._dual_templates,
            payload.get('signal_session_id', ''), status == 'valid' and bool(payload.get('signal_ready')),
            self.ledger.state['dual_entry_outcomes'], base_extra=self.dual_book.base_extra_ready(now=now))
        if status == 'valid' and ready:
            self._stable_dual_policy = (payload, self.market, now,
                min(self._dual_follow_refresh_after, self._base_extra_publication[3]),
                self.dual_book.base_extra_ready(now=now), self.market.entry_opportunities._publication)
        return payload, status

    def _dual_prices(self):
        symbols = {r['symbol'] for r in (*self.tracked.values(), *self.positions.values())}
        price_view = getattr(self.market, 'risk_prices', self.market.entry_prices)
        prices = price_view(symbols)
        if self.market.entry_opportunities.enabled:
            # A local queue epoch may revoke owner mirrors while the same
            # socket's newest ingress remains valid. Only fill missing marks
            # for the bounded physical book; never use historical hit prices.
            prices.update(self._dual_live_prices(symbols-prices.keys()))
        return prices

    def _dual_live_prices(self, symbols):
        return {s: q['selected'] for s in symbols
                for q in (self.market.send_quote(s),) if q.get('selected') is not None}

    def _risk_prices(self):
        return {symbol: quote['selected'] for symbol in {p['symbol'] for p in self.positions.values()}
                for quote in (self.market.send_quote(symbol),) if quote.get('selected') is not None}

    def _plan_retained(self, row):
        plan = self._dual_templates.get(row['symbol'], {}).get(row['strategy_leg'])
        return (plan is not None and plan.get('plan_key') == row.get('plan_key')
                and plan.get('order_bar_open_ms') == row.get('order_bar_open_ms')
                and plan.get('limit_price') == row.get('limit_price'))

    def _publish_entry_gate(self):
        if not self._dual_active:
            return super()._publish_entry_gate()
        payload, status = self._io_signal
        rows = self.tracked
        prices = self._dual_prices()
        equity = self.dual_book.equity(prices)
        gross = self.dual_book.exposure(prices, ordinary_only=True)
        self._dual_fill_price_ready = not self._pending_fill_prices()
        valuation_ok = (equity > 0
            and all(row['symbol'] in prices for row in self.positions.values())
            and self._dual_fill_price_ready)
        capacity_ok = valuation_ok and gross <= GROSS_CAP*equity+1e-10
        extra_keys = self.dual_book.base_extra_keys()
        ordinary_slots = self.dual_book.ordinary_slots()
        extra_ok = (valuation_ok and self.dual_book.base_extra_ready()
                    and len(extra_keys) <= BASE_EXTRA_CAP
                    and ordinary_slots+len(extra_keys) <= MAX_LEGS+BASE_EXTRA_CAP)
        allowed = {cid for cid, row in rows.items()
                            if not row.get('cancel_requested') and
                            (extra_ok if row.get('base_extra') else
                             gross+self.dual_book.remaining_entry_notional(row,prices) <= GROSS_CAP*equity+1e-10) and
                            (self._follow_plan_retained(row) if row.get('signal_follow') else self._plan_retained(row))}
        for row in rows.values():
            members = row.get('pair_members') or []
            if len(members) != 2 or row.get('signal_follow'):
                continue
            pair = [rows.get(cid) for cid in members]
            if all(r and not r.get('signal_follow') and not r.get('cancel_requested')
                   and self._plan_retained(r) and r.get('pair_members') == members for r in pair) and (
                    len({(r['symbol'],r['order_bar_open_ms']) for r in pair}) == 1
                    and {r['strategy_leg'] for r in pair} == {'NEW','BASE'}):
                if any(cid in allowed for cid in members):
                    allowed.update(members)
            else:
                allowed.difference_update(members)
        allowed = frozenset(allowed)
        gate = dict(dual_contract=True, ready=status == 'valid' and bool(payload.get('signal_ready'))
                    and self._dual_fill_price_ready,
            signal_status=status, expires=float(payload.get('expires_at_epoch') or 0),
            capacity_ok=capacity_ok,
            reserved_legs=ordinary_slots, allowed=allowed,
            base_extra_ok=extra_ok, base_extra_signal=dict(getattr(self.dual_book, 'base_extra_signal', {})),
            base_extra_keys=frozenset(extra_keys), base_extra_cap=BASE_EXTRA_CAP,
            pending_group_count=len(self.dual_book.pending_groups()),
            follow_order_count=self.dual_book.follow_count(),
            dual_entries={cid: dict(symbol=r['symbol'], bar_ms=r['order_bar_open_ms'],
                qty=r['prepared_qty_text'], price=r['prepared_price_text'],
                base_extra=bool(r.get('base_extra')), strategy_leg=r['strategy_leg'],
                signal_follow=bool(r.get('signal_follow')), exit_due_epoch=r['exit_due_epoch']) for cid, r in rows.items()},
            admitted_entry_quotes={cid: dict(symbol=r['symbol'], signal_follow=bool(r.get('signal_follow')),
                signal_limit_price=r['limit_price'], **{k: r[k] for k in QUOTE_FIELDS if k in r}) for cid, r in rows.items()},
            entry_gap_limits={cid: r.get('entry_gap_ceiling', cfg.CANCEL_GAP)
                              for cid, r in rows.items()})
        gate['dual_close_allowed'] = frozenset(p['close_client_order_id'] for p in self.positions.values()
            if p.get('close_client_order_id') and p['symbol'] not in self.ledger.state['dual_external_flat_seen'])
        self.client.entry_gate = gate
        self._sync_opportunity_owners()
        if self._network_io is not None:
            self._network_io.set_entry_gate(gate)
            self._refresh_entry_cancel_plan(prices=prices)

    def _sync_opportunity_owners(self):
        rows = self.tracked
        owners = {r['plan_key']: ('settled' if r.get('entry_ack_observed') or r.get('fate_unknown')
                  or float(r.get('confirmed_filled_qty') or 0) > 0 else 'pending')
                  for r in rows.values() if r.get('plan_key')}
        owners.update({r['plan_key']: 'settled' for r in self.positions.values() if r.get('plan_key')})
        # Slot locks and cancellation/retirement transitions can change global
        # eligibility without changing a plan's pending/settled classification.
        state = (self.dual_book.ordinary_slots(), len(self.dual_book.base_extra_keys()),
                 self.dual_book.base_extra_ready(), tuple(
            (cid, bool(r.get('cancel_requested')), bool(r.get('rotation_retiring')))
            for cid, r in rows.items()))
        self.market.entry_opportunities.sync_owners(owners, state=state)

    def _refresh_entry_cancel_plan(self, *, prices=None):
        if not self._dual_active:
            return super()._refresh_entry_cancel_plan()
        if self._network_io is not None:
            prices = self._dual_prices() if prices is None else prices
            now_ms = time.time()*1000
            # Physical dual CIDs are unique across submissions and restarts.
            self._network_io.update_entry_cancels({('cancel',row['symbol'],cid): dict(
                price=prices.get(row['symbol']), limit_price=row['submitted_limit_price'],
                rotation_retiring=bool(row.get('rotation_retiring')),
                expired_ordinary_slot=not row.get('rotation_retiring') and not row.get('signal_follow')
                    and now_ms >= row['order_bar_open_ms']+cfg.BAR_MS)
                for cid,row in self.tracked.items() if row.get('cancel_requested')})

    def _drain_network(self):
        if not self._dual_active:
            return super()._drain_network()
        if self._network_io is None:
            return 0
        with self.ledger.batch_saves():
            completed = self._network_io.drain()
        # Query pruning is housekeeping. Exact results still drain on every
        # quote; an unchanged outstanding query set needs no per-quote scan.
        if self._network_io._query_keys and (completed or self._maintenance_mark is not None
                or getattr(self._network_io,'_valid_query_keys',None) is None):
            valid = set()
            for row, field, oid_field in [(r, 'client_order_id', 'order_id') for r in self.tracked.values()] + [
                    (p, 'close_client_order_id', 'close_order_id') for p in self.positions.values()]:
                cid = row.get(field)
                if cid:
                    valid.add(('query', 'get_order_by_client_order_id', row['symbol'], cid))
                if row.get(oid_field):
                    valid.add(('query', 'get_order', row['symbol'], str(row[oid_field])))
            self._network_io.prune_queries(valid)
        return completed

    @staticmethod
    def _fee(result, notional):
        if not math.isfinite(notional):
            raise RuntimeError('non-finite exact fill notional')
        fills = result.get('_user_fills')
        complete = fills and math.isclose(sum(float(r.get('qty') or 0) for r in fills),
            float(result.get('executedQty') or 0), rel_tol=1e-9, abs_tol=1e-12)
        if complete and all(str(r.get('commissionAsset') or r.get('commission_asset') or '') == 'USDT'
                         and r.get('commission') is not None for r in fills):
            fee = sum(float(r['commission']) for r in fills)
            if not math.isfinite(fee):
                raise RuntimeError('non-finite exact fill fee')
            return fee
        return notional*cfg.TRADE_FEE_RATE

    def _remember_oid(self, symbol, cid, oid):
        if oid not in (None, '', 0, '0'):
            intent = self.ledger.intents.get('c:'+cid)
            if intent:
                intent['order_id'] = str(oid)
                self.ledger.intents[f'o:{symbol}:{oid}'] = intent

    def _entry_result(self, cid, result):
        row = self.tracked.get(cid)
        if row is None:
            return
        if not matches_order_identity(result, symbol=row['symbol'], client_order_id=cid, order_id=row.get('order_id')):
            raise RuntimeError('dual entry evidence identity conflict; reservation retained')
        status = str(result.get('status') or '').upper()
        qty = float(result.get('executedQty') or 0.)
        accounted = float(row.get('accounted_entry_qty') or 0.)
        if not math.isfinite(qty) or qty < 0 or qty > row['qty']+1e-8:
            raise RuntimeError('dual entry cumulative quantity conflict; reservation retained')
        if qty < accounted-1e-10:
            LOG.warning('dual stale entry cumulative quantity ignored symbol=%s leg=%s cid=%s '
                        'reported=%s accounted=%s status=%s', row['symbol'], row['strategy_leg'],
                        cid, qty, accounted, status)
            return
        if (status == 'NEW' and qty == accounted == 0.
                and row.get('last_status') == 'NEW' and row.get('entry_ack_observed')
                and not row.get('fate_unknown') and row.get('order_id')
                and not row.get('entry_fill_pending') and not row.get('confirmed_filled_qty')
                and str(row['order_id']) == str(result.get('orderId') or '')):
            # Exact account queries repeat unchanged resting ACKs every owner
            # maintenance turn. Identity/quantity checks above still run; no
            # fill, first ACK, changed ID, unknown outcome or partial is cached.
            # Reapplying this ACK used to rebuild the entire send/cancel gate
            # once per order and request a journal comparison with no mutation.
            # The maintenance turn publishes one current gate after its checks.
            return
        result = self._priced_fill_result(row,result,phase='entry')
        if result is None:
            return
        status = str(result.get('status') or '').upper()
        avg = float(result.get('avgPrice') or 0.)
        if not math.isfinite(qty) or qty < accounted-1e-10 or qty > row['qty']+1e-8:
            raise RuntimeError('dual entry cumulative quantity conflict; reservation retained')
        if qty > 0:
            if not math.isfinite(avg) or avg <= 0:
                raise RuntimeError('dual fill lacks exact average price; reservation retained')
            notional = float(row['accounted_entry_notional']) if result.get('_reuse_accounted_cost') else qty*avg
            fee = (float(row.get('accounted_entry_fees') or 0.)
                   if result.get('_reuse_accounted_fee') else self._fee(result,notional))
            delta = qty-accounted
            delta_cost = notional-float(row.get('accounted_entry_notional') or 0.)
            delta_fee = fee-float(row.get('accounted_entry_fees') or 0.)
            pos = self.positions.get(cid)
            if pos is None:
                pos = self.positions[cid] = dict(row, entry_client_order_id=cid,
                    entry_bar_open_ms=row['order_bar_open_ms'], entry_price=avg, quantity=0.,
                    entry_notional=0., entry_fees=0., mark_price=avg, floor=0.,
                    peak_high=avg, peak_close=avg, entry_epoch=time.time())
            pos['quantity'] += delta
            pos['entry_notional'] += delta_cost
            pos['entry_fees'] += delta_fee
            pos['entry_price'] = pos['entry_notional']/max(qty, 1e-30)
            pos['stop'] = pos['entry_price']*(1-STOP)
            pos['target'] = pos['entry_price']*(1+TP) if row['strategy_leg'] == 'NEW' else 0.
            self.ledger.state['realized_balance'] -= delta_fee
            row.update(accounted_entry_qty=qty, accounted_entry_notional=notional, accounted_entry_fees=fee)
            self.session_entries.observe_fill(row['symbol'], row, quantity=qty)
        if status == 'FILLED' and qty <= 0:
            raise RuntimeError('dual FILLED evidence has no positive quantity')
        row.update(last_status=status, fate_unknown=False)
        if status in ('NEW', 'PARTIALLY_FILLED') and not row.get('entry_ack_observed'):
            row.update(entry_confirmed_at_epoch=time.time(), entry_ack_observed=True)
            if row.get('cancel_requested') and not row.get('cancel_urgent_reason'):
                row['cancel_not_before_epoch'] = time.time()+ENTRY_CANCEL_MIN_AGE_SECONDS
        self.session_entries.timings.exchange_order_times(cid, result, status)
        self.session_entries.timings.mark(cid,'owner_ack')
        self.session_entries.timings.outcome(cid,status=status,executed_qty=qty,order_id=result.get('orderId'))
        if result.get('orderId'):
            row['order_id'] = str(result['orderId'])
            self._remember_oid(row['symbol'], cid, row['order_id'])
        if status in TERMINAL:
            self.session_entries.timings.mark(cid, 'terminal')
            self.session_entries.timings.finish_watch(row['symbol'], cid)
            self.tracked.pop(cid)
            following = bool(row.get('signal_follow'))
            terminal_epoch = time.time()
            rotation_retry = (not following and status in ('CANCELED', 'CANCELLED') and qty == 0
                and accounted == 0 and not row.get('confirmed_filled_qty')
                and row.get('rotation_retiring') and row.get('cancel_reason') == 'replaced_by_closer'
                and not row.get('cancel_urgent_reason') and cid not in self.positions
                and row['order_bar_open_ms'] <= terminal_epoch*1000 < row['order_bar_open_ms']+cfg.BAR_MS
                and terminal_epoch < row['exit_due_epoch'])
            entry_session = None
            if rotation_retry:
                entry_session = row.get('entry_signal_session_id',
                    self.session_entries.timings.order(cid).get('signal_session_id'))
                rotation_retry = entry_session is not None
            self.ledger.state['dual_entry_outcomes'][row['plan_key']] = dict(cid=cid, status=status,
                executed_qty=qty,signal_follow=following,
                retry=bool(rotation_retry or following and qty <= 0
                    and status in ('CANCELED','CANCELLED','EXPIRED','EXPIRED_IN_MATCH')),
                retry_after=terminal_epoch if rotation_retry else terminal_epoch+5.)
            if rotation_retry:
                # Re-evaluate a new quote under ordinary distance/risk rules;
                # never restore this victim's obsolete replacement permission.
                outcome = self.ledger.state['dual_entry_outcomes'][row['plan_key']]
                outcome.update(rotation_zero_fill_retry=True, retry_quote_after_epoch_ms=terminal_epoch*1000,
                    retry_session=entry_session,
                    retry_plan={k: row[k] for k in (*PLAN_FIELDS, 'exit_due_epoch')})
                self._dual_touch_events.pop(row['symbol'], None)
                self.market.entry_opportunities.rearm_plan(row['plan_key'])
                LOG.info('dual rotation victim rearmed symbol=%s leg=%s bar=%s cid=%s '
                         'reason=confirmed_zero_fill_cancel waiting=new_quote',
                         row['symbol'], row['strategy_leg'], row['order_bar_open_ms'], cid)
            elif not self.ledger.state['dual_entry_outcomes'][row['plan_key']]['retry']:
                self.market.entry_opportunities.settle_plan(row['plan_key'])
            LOG.info('dual entry terminal symbol=%s leg=%s bar=%s cid=%s status=%s '
                     'executed_qty=%s avg_price=%s limit=%s follow=%s cancel_reason=%s order_id=%s',
                row['symbol'], row['strategy_leg'], row['order_bar_open_ms'], cid, status,
                qty, avg, row['submitted_limit_price'], following, row.get('cancel_reason') or '-',
                row.get('order_id') or '-')
            # An entry CID remains owned while its filled leg exists.
            if cid not in self.positions:
                self.ledger.forget(symbol=row['symbol'], client_order_id=cid, order_id=row.get('order_id'))
        self.ledger.save()
        # Publish promptly after exact fills so queued workers see the filled
        # position cap, without confusing resting orders with positions.
        self._publish_entry_gate()

    def _entry_complete(self, cid, value, error):
        row = self.tracked.get(cid)
        if row is None:
            return
        timing = self.session_entries.timings.order(cid)
        history = self.market.quote_history.snapshot(row['symbol'],
            since_ns=timing.get('quote_history_start_ns'), limit=96)
        if history:
            prior = {}
            registered = timing.get('registered_epoch_ms')
            for sample in history:
                received = sample['receive_time_epoch_ms']
                if not registered or not row['order_bar_open_ms'] <= received < registered:
                    continue
                source = sample['source']
                raw = sample['price'] if source == 'tick' else sample.get('ask')
                if not raw:
                    continue
                try:
                    observed = float(raw)
                except (TypeError, ValueError, OverflowError):
                    continue
                if 0 < observed < prior.get(source, (float('inf'),))[0]:
                    prior[source] = observed, received, sample.get('exchange_time_ms'), sample.get('event_time_ms')
            self.session_entries.timings.outcome(cid, quote_history=history,
                prior_minima=[dict(phase='sample', price=p, received_ms=ms, source=s, exchange_ms=t, event_ms=event)
                              for s,(p,ms,t,event) in prior.items()])
        if error is None:
            self._entry_result(cid, value)
            LOG.info('dual entry ack symbol=%s leg=%s cid=%s status=%s executed_qty=%s '
                     'order_id=%s transport=%s', row['symbol'], row['strategy_leg'], cid,
                     str(value.get('status') or '').upper(), value.get('executedQty') or 0,
                     value.get('orderId') or '', timing.get('transport') or 'unknown')
            return
        ambiguous = (submit_error_is_ambiguous(error) or cid in self.positions
                     or float(row.get('confirmed_filled_qty') or 0.) > 0)
        self.session_entries.timings.mark(cid,'owner_ack')
        absent = (not ambiguous and isinstance(error, EntrySendGateRejection)
                  and error.reason == 'confirmed_absent_before_retry')
        diagnostic = (dict(submit_error_category='confirmed_absent',
            submit_error_reason='confirmed_absent_before_retry',
            submit_error='原委托结果不明，经重复交易所查询及更新后的账户流确认不存在；允许重试')
            if absent else submission_diagnostic(error,rejected=not ambiguous))
        self.session_entries.timings.outcome(cid,status='CONFIRMED_ABSENT' if absent else (
            'UNKNOWN' if ambiguous else 'SUBMIT_REJECTED'), **diagnostic)
        if absent:
            self.session_entries.timings.mark(cid, 'terminal')
        row.update(fate_unknown=ambiguous, last_status='UNKNOWN' if ambiguous else 'REJECTED',
                   submit_error=str(error), submit_failed_at_epoch=time.time())
        if not ambiguous:
            self.session_entries.timings.finish_watch(row['symbol'], cid)
            self.tracked.pop(cid)
            retry = isinstance(error, (EntryQuoteUnavailable, EntrySendGateRejection))
            bar_ended = (isinstance(error, EntrySendGateRejection)
                and error.reason == 'entry_bar_ended_at_send' and not row.get('signal_follow'))
            quote_retry = isinstance(error, EntryQuoteUnavailable) and error.retry_gate == 'quote'
            retry_after = time.time()+max(.25,
                getattr(error, 'retry_at_mono', 0)-time.monotonic())
            if bar_ended:
                retry_after = 0.  # Only a subsequently confirmed follow may use this plan.
            local_retry = (isinstance(error, EntrySendGateRejection)
                and error.reason in LOCAL_RETRY_REASONS and timing.get('send_epoch_ms') is None)
            if quote_retry:
                # A confirmed unsent quote rejection invalidates only the
                # observed ingress view. New evidence may retry immediately;
                # elapsed wall time cannot re-authorize an old queued crossing.
                self.market.reject_entry_quotes(row['symbol'], error.quote_watermarks)
            self.ledger.state['dual_entry_outcomes'][row['plan_key']] = dict(
                cid=cid, status='REJECTED', retry=retry,
                retry_after=0. if quote_retry else retry_after, error=str(error),
                signal_follow=bool(row.get('signal_follow')))
            if not retry:
                self.market.entry_opportunities.settle_plan(row['plan_key'])
            if local_retry:
                session = timing.get('signal_session_id', '')
                self.ledger.state['dual_entry_outcomes'][row['plan_key']].update(
                    local_unsent_retry=True, retry_session=session,
                    retry_plan={k: row[k] for k in PLAN_FIELDS})
                self._remember_unsent_retry(row, session, retry_after)
            self.ledger.forget(symbol=row['symbol'], client_order_id=cid, order_id=row.get('order_id'))
            if bar_ended:
                self.market.entry_opportunities.settle_plan(row['plan_key'])
            else:
                self._restore_dual_rotation(row)
        self.ledger.save()
        self._sync_opportunity_owners()
        if not ambiguous and local_retry:
            self.market.entry_opportunities.defer_symbol(row['symbol'], retry_after)
        LOG.warning('dual entry leg=%s cid=%s unknown=%s error=%s symbol=%s bar=%s code=%s',
                    row['strategy_leg'], cid, ambiguous, diagnostic['submit_error'],
                    row['symbol'], row['order_bar_open_ms'], diagnostic.get('submit_error_code'))

    def _cancel_entry(self, cid, reason):
        row = self.tracked.get(cid)
        if row is None:
            return
        key = ('cancel', row['symbol'], cid)
        now = time.time()
        urgent = reason in ('signal_follow_due', 'signal_follow_overflow',
            'position_cap_reached', 'actual_gross_cap_reached', 'close_partial_entry_first',
            'external_flat_pending_entry')
        deadline_reason = ('order_bar_expired' if reason == 'order_bar_expired' else
            'signal_follow_due' if now >= row['exit_due_epoch'] else
            'order_bar_expired' if not row.get('signal_follow') and
                now*1000 >= row['order_bar_open_ms']+cfg.BAR_MS else None)
        urgent_reason = reason if urgent else deadline_reason
        first_request = not row.get('cancel_requested')
        reason = row.get('cancel_reason') or reason
        if first_request:
            delay = 0. if urgent_reason else self._entry_cancel_delay(row)
            row.update(cancel_requested=True, cancel_reason=reason,
                       cancel_not_before_epoch=now+delay)
            payload, status = self._io_signal
            row.update(cancel_requested_epoch_ms=now*1000,
                       cancel_signal_status=status, cancel_signal_ready=bool(payload.get('signal_ready')))
            self.session_entries.timings.mark(cid, 'cancel_requested')
            LOG.info('dual entry cancel requested symbol=%s leg=%s cid=%s follow=%s reason=%s '
                     'bar=%s due=%s signal_status=%s signal_ready=%s qty=%s price=%s min_rest_wait=%.3fs',
                     row['symbol'], row['strategy_leg'], cid, bool(row.get('signal_follow')), reason,
                     row['order_bar_open_ms'], row['exit_due_epoch'], status,
                     bool(payload.get('signal_ready')), row['qty'], row['submitted_limit_price'], delay)
        previous = row.get('cancel_urgent_reason')
        urgent_changed = bool(urgent_reason and (not previous or
            previous == 'order_bar_expired' and urgent_reason != previous))
        if urgent_changed:
            row.update(cancel_not_before_epoch=now, cancel_urgent_reason=urgent_reason)
            if urgent_reason == 'order_bar_expired':
                row.pop('cancel_retry_after', None)  # First expiry overrides a pre-bar ordinary retry timer.
            self.session_entries.timings.outcome(cid, cancel_override_reason=urgent_reason)
        if first_request:
            self.session_entries.timings.outcome(cid,cancel_reason=reason)
        paced = row.get('cancel_urgent_reason') in (None, 'order_bar_expired')
        expiry = row.get('cancel_urgent_reason') == 'order_bar_expired' and not row.get('signal_follow')
        request = (dict(symbol=row['symbol'],client_order_id=cid,order_id=row.get('order_id'),
                        qty=row['qty'], rotation_retiring=bool(row.get('rotation_retiring'))) if expiry else None)
        if first_request or urgent_changed:
            self.ledger.save()
            self._publish_entry_gate()
        if expiry and not self.ledger.owns_client(cid):
            LOG.error('refusing expiry batch for unowned CID symbol=%s cid=%s', row['symbol'], cid)
            return
        if self._network_io is not None and self._network_io.contains(key):
            if expiry:
                self._network_io.promote_expiry_cancel(key, self._send_expiry_cancel_batch, request)
            elif urgent_changed and not paced:
                self._network_io.expedite_entry_cancel(key)
            return
        if now < max(float(row.get('cancel_not_before_epoch') or 0),
                     float(row.get('cancel_retry_after') or 0)):
            return  # Owner timer; no sleeping worker and no new registration/send permission.
        if paced and not expiry and self._network_io is None and time.monotonic() < self._dual_sync_cancel_after:
            return
        row['cancel_retry_after'] = now+5.
        self.ledger.save()
        if expiry and self._network_io is None:
            self._queue_sync_expiry_cancel(request)
            return
        def complete(value, error):
            self._complete_entry_cancel(cid, value, error)
        def send():
            self.session_entries.timings.mark(cid, 'cancel_send')
            try:
                return self.client.cancel(symbol=row['symbol'], order_id=row.get('order_id'), client_order_id=cid)
            finally:
                if paced and self._network_io is None:
                    self._dual_sync_cancel_after = time.monotonic()+ENTRY_CANCEL_INTERVAL_SECONDS
        self._run_network(key, send, complete, priority=30 if paced else 0, entry_cancel=paced,
            cancel_batch_work=self._send_expiry_cancel_batch if expiry else None, cancel_batch_request=request)

    def _enforce_position_cap(self, *, prices=None):
        # Pending orders have no actual exposure. Never revalue all resting
        # groups on every market event just to check the four filled legs.
        if not self.tracked:
            # No registered/queued/unknown entry can need revocation or cancel.
            # Exact fills/close callbacks and new dispatches still publish gates;
            # live position exits are checked separately on this same turn.
            return
        slots = self.dual_book.ordinary_slots()
        extra_rows = [cid for cid, row in self.tracked.items() if row.get('base_extra')]
        if not self.positions and slots < MAX_LEGS and not extra_rows:
            return
        if prices is None:
            symbols = {p['symbol'] for p in self.positions.values()}
            prices = self.market.risk_prices(symbols) if symbols else {}
        equity = self.dual_book.equity(prices)
        gross_full = (equity > 0 and self.dual_book.exposure(prices, ordinary_only=True) >= GROSS_CAP*equity-1e-10)
        extra_closed = not self.dual_book.base_extra_ready()
        if slots < MAX_LEGS and not gross_full and not (extra_rows and extra_closed):
            return
        self._publish_entry_gate()
        # Actual fills/exit locks, rather than unfilled reservations, stop
        # entry work. Reconcile every racing fill normally; never discard it
        # or initiate an unsolicited liquidation.
        for cid in list(self.tracked):
            row = self.tracked.get(cid)
            if row is None:
                continue  # A synchronous exact callback may have removed it.
            if row.get('base_extra'):
                if time.time()*1000 >= row['order_bar_open_ms']+cfg.BAR_MS:
                    self._cancel_entry(cid, 'order_bar_expired')
                elif extra_closed and not self._dual_retention_only:
                    self._cancel_entry(cid, 'base_extra_signal_full_or_unavailable')
            elif slots >= MAX_LEGS or gross_full:
                self._cancel_entry(cid, 'actual_gross_cap_reached' if gross_full else 'position_cap_reached')

    def _close_result(self, key, result):
        pos = self.positions.get(key)
        if pos is None:
            return
        cid, symbol = pos['close_client_order_id'], pos['symbol']
        if not matches_order_identity(result, symbol=symbol, client_order_id=cid, order_id=pos.get('close_order_id')):
            raise RuntimeError('dual close identity conflict; original close retained')
        try:
            qty = float(result.get('executedQty') or 0.)
        except (ValueError, TypeError, OverflowError):
            qty = float('nan')
        accounted = float(pos.get('close_accounted_qty') or 0.)
        if not math.isfinite(qty) or qty < 0 or qty > pos['close_quantity']+1e-8:
            status = str(result.get('status') or '').upper()
            pending = pos.get('close_integrity_pending')
            evidence = dict(quantity=qty if math.isfinite(qty) else str(result.get('executedQty')),
                status=status,
                requested_quantity=float(pos['close_quantity']),
                first_seen_epoch=pending['first_seen_epoch'] if pending else time.time(),
                reason='cumulative_quantity_out_of_bounds')
            if pending and all(pending.get(field) == evidence.get(field)
                               for field in ('quantity', 'status', 'requested_quantity', 'reason')):
                return
            pos['close_integrity_pending'] = evidence
            pos['close_status'] = 'FILL_QUANTITY_PENDING'
            self._dual_fill_price_ready = False
            self.ledger.save()
            LOG.error('dual close cumulative quantity requires exact review symbol=%s leg=%s cid=%s '
                      'reported=%r requested=%s accounted=%s status=%s; retained without accounting',
                      symbol, pos['strategy_leg'], cid, result.get('executedQty'),
                      pos['close_quantity'], accounted, status)
            self._publish_entry_gate()
            return
        if qty < accounted-1e-10:
            LOG.warning('dual stale close cumulative quantity ignored symbol=%s leg=%s cid=%s '
                        'reported=%s accounted=%s status=%s', symbol, pos['strategy_leg'], cid,
                        qty, accounted, str(result.get('status') or '').upper())
            return
        result = self._priced_fill_result(pos,result,phase='close')
        if result is None:
            return
        avg = float(result.get('avgPrice') or 0.)
        if not math.isfinite(qty) or qty < accounted-1e-10 or qty > pos['close_quantity']+1e-8:
            raise RuntimeError('dual close cumulative quantity conflict')
        pos.pop('close_integrity_pending', None)
        if qty > 0:
            if not math.isfinite(avg) or avg <= 0:
                raise RuntimeError('dual close fill lacks average price')
            notional = float(pos['close_accounted_notional']) if result.get('_reuse_accounted_cost') else qty*avg
            fee = (float(pos.get('close_accounted_fees') or 0.)
                   if result.get('_reuse_accounted_fee') else self._fee(result,notional))
            delta, delta_cost = qty-accounted, notional-float(pos.get('close_accounted_notional') or 0.)
            delta_fee = fee-float(pos.get('close_accounted_fees') or 0.)
            self.ledger.state['realized_balance'] += delta_cost-delta*pos['entry_price']-delta_fee
            pos['quantity'] = max(0., pos['quantity']-delta)
            pos.update(close_accounted_qty=qty, close_accounted_notional=notional, close_accounted_fees=fee)
        status = str(result.get('status') or '').upper()
        pos['close_status'] = status
        if result.get('orderId'):
            pos['close_order_id'] = str(result['orderId'])
            self._remember_oid(symbol, cid, pos['close_order_id'])
        if status in TERMINAL:
            if status == 'FILLED' and qty <= 0:
                raise RuntimeError('dual close FILLED has no quantity')
            self.ledger.state['dual_close_history'][cid] = dict(symbol=symbol, strategy_leg=pos['strategy_leg'],
                entry_client_order_id=key, quantity=qty, average_price=avg,
                reason=pos.get('exit_reason'), terminal_status=status, terminal_epoch=time.time())
            if pos.get('new_signal_exit_evidence'):
                self.ledger.state['dual_close_history'][cid]['new_signal_exit_evidence'] = pos['new_signal_exit_evidence']
            self.ledger.forget(symbol=symbol, client_order_id=cid, order_id=pos.get('close_order_id'))
            if pos['quantity'] <= 1e-10:
                if pos.get('exit_reason') not in ('base_next_bar', 'new_max_6_bars', NEW_SIGNAL_ABSENT):
                    until = (int(time.time()*1000)//cfg.BAR_MS+1)*cfg.BAR_MS/1000
                    lock_section = 'dual_base_extra_locks' if pos.get('base_extra') else 'dual_slot_locks'
                    self.ledger.state.setdefault(lock_section, {})[key] = until
                    self.ledger.state.setdefault('dual_entry_block_until', {})[symbol] = until
                self.positions.pop(key)
                intent = self.ledger.intents.get('c:'+key) or {}
                self.ledger.forget(symbol=symbol, client_order_id=key, order_id=intent.get('order_id'))
            else:
                for field in ('close_client_order_id', 'close_order_id', 'close_status'):
                    pos.pop(field, None)
                pos['close_retry_after'] = time.time()+.25
        self.ledger.save()
        self._publish_entry_gate()

    def _request_exit(self, key, reason):
        pos = self.positions.get(key)
        if pos is None:
            return
        pos.setdefault('exit_reason', reason)
        if key in self.tracked:
            self._cancel_entry(key, 'close_partial_entry_first')
            if pos['exit_reason'] != NEW_SIGNAL_ABSENT or key in self.tracked:
                return
            # An exact synchronous terminal reply may include a racing fill.
            # Close its final accounted quantity, not the pre-cancel amount.
            pos = self.positions.get(key)
            if pos is None:
                return
        if pos.get('close_client_order_id') or time.time() < float(pos.get('close_retry_after') or 0):
            return
        sequence = int(self.ledger.state.get('dual_close_sequence') or 0)+1
        self.ledger.state['dual_close_sequence'] = sequence
        digest = hashlib.sha1(f'{key}:{sequence}'.encode()).hexdigest()[:20]
        cid = cfg.ORDER_CLIENT_PREFIX+'_close_'+digest
        symbol, quantity = pos['symbol'], float(pos['quantity'])
        pos.update(close_client_order_id=cid, close_order_id='', close_quantity=quantity,
            close_status='SUBMITTING', close_requested_epoch=time.time(), close_phase='MARKET',
            close_accounted_qty=0., close_accounted_notional=0., close_accounted_fees=0.)
        self.ledger.register(symbol=symbol, client_order_id=cid, kind='close', qty=quantity)
        self.ledger.save()
        def complete(value, error):
            current = self.positions.get(key)
            if current is None or current.get('close_client_order_id') != cid:
                return
            if error is None:
                self._close_result(key, value)
            elif submit_error_is_ambiguous(error) or current.get('close_fill_pending'):
                current.update(close_status='UNKNOWN', close_submit_failed_at_epoch=time.time(), close_error=str(error))
                self.ledger.save()
            else:
                self.ledger.forget(symbol=symbol, client_order_id=cid)
                current.pop('close_client_order_id', None)
                current['close_retry_after'] = time.time()+5.
                current['close_error'] = str(error)
                self.ledger.save()
        def guard():
            if cid not in self.client.entry_gate.get('dual_close_allowed', ()):
                raise ConfirmedSubmitRejection('dual close no longer owned/allowed; request never sent')
        self._run_network(('close', symbol, cid),
            lambda: self.client.place_market_close(symbol=symbol, qty=quantity, client_order_id=cid, before_send=guard),
            complete, priority=0)

    def _external_flats(self, now):
        if not self.client.enabled or self.client.dry_run:
            return
        stream = self.client.stream
        for symbol in sorted({p['symbol'] for p in self.positions.values()}):
            rows = [(key, p) for key, p in self.positions.items() if p['symbol'] == symbol]
            quantity = sum(float(p['quantity']) for _, p in rows)
            since = max(int(float(p.get('placed_at_epoch') or p.get('entry_epoch') or 0)*1000) for _, p in rows)
            closes = tuple(p['close_client_order_id'] for _, p in rows if p.get('close_client_order_id'))
            try:
                evidence = stream.forced_flat_evidence(symbol=symbol, since_ms=since, owned_qty=quantity)
                reason = 'confirmed_forced_flat'
                if not isinstance(evidence, dict):
                    evidence = stream.manual_flat_evidence(symbol=symbol, since_ms=since,
                        owned_qty=quantity, excluded_client_ids=closes)
                    reason = 'confirmed_manual_flat'
                if (not isinstance(evidence, dict)
                        or not math.isfinite(float(evidence.get('average_price') or 0))
                        or not float(evidence.get('average_price') or 0) > 0):
                    continue
                self.ledger.state['dual_external_flat_seen'][symbol] = reason
                self._publish_entry_gate()  # Queued close guards revoke before send.
                if any(r['symbol'] == symbol for r in self.tracked.values()):
                    for cid, row in list(self.tracked.items()):
                        if row['symbol'] == symbol:
                            self._cancel_entry(cid, 'external_flat_pending_entry')
                    continue
                if self._network_io is not None and any(self._network_io.contains(('close', symbol, cid)) for cid in closes):
                    continue
                barrier = self._dual_external_barriers.setdefault(symbol, time.perf_counter_ns())
                changed = False
                for key, p in rows:
                    cid = p.get('close_client_order_id')
                    if not cid:
                        continue
                    after = getattr(type(stream), 'lookup_order_after', None)
                    lookup = (stream.lookup_order_after(after_ns=barrier, symbol=symbol,
                        order_id=p.get('close_order_id'), client_order_id=cid) if callable(after) else
                        stream.lookup_order(symbol=symbol, order_id=p.get('close_order_id'), client_order_id=cid))
                    if lookup and float(lookup.get('executedQty') or 0) > float(p.get('close_accounted_qty') or 0):
                        self._close_result(key, lookup)
                        changed = True
                if changed:
                    self._dual_external_barriers.pop(symbol, None)
                    continue  # Recompute remaining owned quantity/evidence after exact own fills.
                price = float(evidence['average_price'])
                for key, p in rows:
                    cid = p.get('close_client_order_id')
                    if cid:
                        self.ledger.state['dual_retired_closes'][cid] = dict(symbol=symbol,
                            client_order_id=cid, order_id=p.get('close_order_id'), reason=reason,
                            retired_at_epoch=now)
                    qty = float(p['quantity'])
                    pnl = qty*(price-p['entry_price'])-qty*price*cfg.TRADE_FEE_RATE
                    self.ledger.state['realized_balance'] += pnl
                    self.ledger.state['dual_external_history'][key] = dict(p, evidence=evidence,
                        resolution=reason, booked_exit_pnl=pnl, resolved_epoch=now)
                    self.positions.pop(key)
                    intent = self.ledger.intents.get('c:'+key) or {}
                    self.ledger.forget(symbol=symbol, client_order_id=key, order_id=intent.get('order_id'))
                    self.ledger.state['reopen_until_epoch'][symbol] = max(now+60., p['exit_due_epoch'],
                        self.ledger.state['reopen_until_epoch'].get(symbol, 0))
                self.ledger.state['dual_external_flat_seen'].pop(symbol, None)
                self._dual_external_barriers.pop(symbol, None)
                self.ledger.save()
            except StreamUnavailable:
                continue

    @staticmethod
    def _prune_history_limit(history, keep):
        if not isinstance(history, dict):
            return 0
        removed = 0
        keep = max(0, int(keep))
        for key in list(history)[:-keep] if keep else list(history):
            history.pop(key, None)
            removed += 1
        return removed

    def _prune_dual_process_state(self, *, bar_ms: int, now: float) -> None:
        """Bound terminal diagnostics when a new 3m execution plan starts."""
        if bar_ms <= 0 or bar_ms == self._dual_cleanup_bar_ms:
            return
        self._dual_cleanup_bar_ms = int(bar_ms)
        for symbol, ticket in tuple(self._dual_unsent_pending.items()):
            if ticket['bar'] < bar_ms:
                self._discard_unsent_retry(symbol)
        self.session_entries.prune_before_bar(bar_ms)
        active_cids = set(self.tracked) | set(self.positions)
        active_cids.update(str(p.get('close_client_order_id')) for p in self.positions.values()
                           if p.get('close_client_order_id'))
        pending = self.ledger.state.get('dual_pending_rotation') or {}
        active_plan_keys = {str(r.get('plan_key')) for r in (*self.tracked.values(), *self.positions.values())
                            if r.get('plan_key')}
        active_plan_keys.update(str(k) for k in (pending.get('challenger_plan_keys') or ()))
        active_plan_keys.update(str(k) for k in (pending.get('victim_plan_keys') or ()))
        active_plan_keys.update(str(k) for k in self._dual_follow_targets)
        state = self.ledger.state
        changed = False
        outcomes = state.get('dual_entry_outcomes') or {}
        for key, record in list(outcomes.items()):
            cid = str((record or {}).get('cid') or '')
            parts = str(key).split(':')
            plan_bar = int(parts[1]) if len(parts) >= 3 and parts[1].isdigit() else 0
            if (key not in active_plan_keys and cid not in active_cids and plan_bar and plan_bar < bar_ms):
                outcomes.pop(key, None)
                changed = True
        for name, keep in (('dual_close_history', 128), ('dual_external_history', 128),
                           ('manual_close_history', 256), ('forced_close_history', 256),
                           ('forced_close_cleanup_history', 256)):
            changed |= bool(self._prune_history_limit(state.setdefault(name, {}), keep))
        # Retired close records are kept while they are still referenced by
        # cleanup/query state. Once they are old and unreferenced, remove the
        # compact audit row together with its exact intent/query entry.
        retired = state.setdefault('dual_retired_closes', {})
        protected_retired = {str(r.get('client_order_id'))
                             for r in state.get('forced_close_cleanup', {}).values()
                             if r.get('client_order_id')}
        protected_retired.update(str(k)[2:] for k in state.get('unknown_since_epoch', {})
                                 if str(k).startswith('c:'))
        protected_retired.update(str(k)[2:] if str(k).startswith('c:') else str(k)
                                 for k in getattr(self.client, '_order_queries', {}))
        protected_retired.update(active_cids)
        def drop_retired(cid, record):
            symbol = str((record or {}).get('symbol') or '').upper()
            self.ledger.intents.pop('c:' + cid, None)
            order_id = (record or {}).get('order_id')
            if order_id not in (None, '', 0, '0'):
                self.ledger.intents.pop('o:' + symbol + ':' + str(order_id), None)
            state.get('unknown_since_epoch', {}).pop('c:' + cid, None)
            getattr(self.client, '_order_queries', {}).pop('c:' + cid, None)
        retired_age = 6 * 3600.0
        for cid in list(retired):
            if cid in protected_retired:
                continue
            record = retired.get(cid) or {}
            stamp = float(record.get('retired_at_epoch') or 0)
            if stamp and now - stamp > retired_age:
                retired.pop(cid, None)
                drop_retired(cid, record)
                changed = True
        if len(retired) > 128 + len(protected_retired):
            for cid in list(retired):
                if len(retired) <= 128 + len(protected_retired):
                    break
                if cid not in protected_retired:
                    drop_retired(cid, retired.pop(cid, None) or {})
                    changed = True
        # Once there is no position, order, pending rotation or orphan close
        # query, completed diagnostics can be dropped in one pass at the bar
        # boundary. The signal and market feed caches remain live inputs.
        idle = (not self.tracked and not self.positions and not pending
                and not self._dual_follow_targets
                and not state.get('forced_close_cleanup') and not protected_retired)
        if idle:
            for name in ('dual_close_history', 'dual_external_history',
                         'manual_close_history', 'forced_close_history',
                         'forced_close_cleanup_history'):
                history = state.get(name) or {}
                if history:
                    history.clear()
                    changed = True
        external = state.get('dual_external_history') or {}
        for key, record in list(external.items()):
            if key in active_cids or key in active_plan_keys:
                continue
            stamp = float((record or {}).get('resolved_epoch') or 0)
            if stamp and now - stamp > 3 * cfg.BAR_MS / 1000:
                external.pop(key, None)
                changed = True
        for name in ('reopen_until_epoch', 'dual_entry_block_until', 'forced_close_blocks', 'dual_slot_locks', 'dual_base_extra_locks'):
            mapping = state.get(name) or {}
            for key, value in list(mapping.items()):
                due = value.get('until_epoch') if isinstance(value, dict) else value
                try:
                    if float(due or 0) <= now:
                        mapping.pop(key, None)
                except (TypeError, ValueError, OverflowError):
                    mapping.pop(key, None)
        unknown = state.get('unknown_since_epoch') or {}
        valid_unknown = {'c:' + cid for cid in active_cids}
        valid_unknown.update('c:' + str(r.get('client_order_id'))
                             for r in state.get('forced_close_cleanup', {}).values()
                             if r.get('client_order_id'))
        for key in list(unknown):
            if key not in valid_unknown:
                unknown.pop(key, None)
        self._dual_touch_events = OrderedDict(
            (symbol, tick) for symbol, tick in self._dual_touch_events.items()
            if symbol in self._dual_templates)
        self._dual_capacity_wait = OrderedDict(
            (symbol, waiter) for symbol, waiter in self._dual_capacity_wait.items()
            if int(waiter.get('bar_open_ms') or 0) >= bar_ms)
        self._dual_capacity_retry_queue = deque(
            symbol for symbol in self._dual_capacity_retry_queue if symbol in self._dual_capacity_wait)
        self._dual_owned_admission = {symbol: value for symbol, value in self._dual_owned_admission.items()
                                      if symbol in self._dual_templates}
        if hasattr(self.session_entries.timings, 'prune_before_bar'):
            self.session_entries.timings.prune_before_bar(bar_ms, keep_cids=active_cids,
                keep_plans=self.session_entries.active_evidence_plans())
        self._plan_evidence_indexes.clear()
        if changed:
            self.ledger.save()
    def _cleanup_dual_retired(self, now):
        # Retired records belong to the operator. No queries, cancels, inferred
        # completion or entry gating is driven by these historical rows.
        return

    def _cleanup_forced_close_orders(self, *, now):
        # Applies during legacy-position draining too. Actual positions/orders
        # retain exact reconciliation; orphan cleanup is manual only.
        return

    def _update_risk(self):
        data = self._dual_risk.read()
        if not isinstance(data, dict) or self._dual_risk.revision == self._dual_risk_revision:
            return
        through = int(data.get('through_ms') or 0)
        # Do not arm a floor from an unfinished/future candle.
        if through+cfg.BAR_MS > time.time()*1000:
            return
        for pos in self.positions.values():
            for bar in (data.get('bars') or {}).get(pos['symbol'], ()):
                stamp = int(bar['open_time_ms'])
                if stamp+cfg.BAR_MS > time.time()*1000:
                    continue
                if stamp <= int(pos.get('last_risk_bar_ms') or 0):
                    continue
                update_floor(pos, stamp, float(bar['high']), float(bar['close']))
                pos['last_risk_bar_ms'] = stamp
        self._dual_risk_revision = self._dual_risk.revision
        self.ledger.save()

    def _check_exits(self, prices, now):
        for key, pos in list(self.positions.items()):
            reason = pos.get('exit_reason')
            price = prices.get(pos['symbol'])
            entry_bar = int(pos['entry_bar_open_ms'])
            if price is not None and price <= pos.get('stop', 0):
                reason = 'hard_stop_25'
            elif now >= float(pos['exit_due_epoch']):
                reason = reason or ('base_next_bar' if pos['strategy_leg'] == 'BASE' else 'new_max_6_bars')
            elif (price is not None and now*1000 >= int(pos.get('floor_active_from_ms') or 0)
                  and pos.get('floor', 0) > 0 and price <= pos['floor']):
                reason = reason or 'previous_bar_high_trailing_6'
            elif (price is not None and now*1000 >= entry_bar+cfg.BAR_MS
                  and pos.get('target', 0) > 0 and price >= pos['target']):
                reason = reason or 'new_take_profit_4'
            if not reason:
                reason = self._new_signal_exit_reason(key, pos, now)
            if reason:
                self._request_exit(key, reason)

    def _reconcile_dual(self, now):
        for cid, row in list(self.tracked.items()):
            result, known = self.client.query_exact_order(self.ledger, symbol=row['symbol'],
                order_id=row.get('order_id'), client_order_id=cid, now=now)
            if known and result:
                self._entry_result(cid, result)
            elif known and result == {}:
                self._entry_complete(cid, None, EntrySendGateRejection('confirmed_absent_before_retry'))
        for key, pos in list(self.positions.items()):
            cid = pos.get('close_client_order_id')
            if cid:
                result, known = self.client.query_exact_order(self.ledger, symbol=pos['symbol'],
                    order_id=pos.get('close_order_id'), client_order_id=cid, now=now)
                if known and result:
                    self._close_result(key, result)

    def _admit_symbol(self, symbol, tick, now, *, opportunity=None, base_extra=False):
        payload, status = self._io_signal
        if status != 'valid' or not payload.get('signal_ready') or not self._dual_templates.get(symbol):
            return False
        self.market.entry_opportunities.reviewed(symbol)
        touches = self._dual_touch_events
        if opportunity is None and self.market.touch_quote(symbol,tick) is not None:
            touches[symbol] = tick
        remembered = touches.get(symbol) if opportunity is None else None
        if remembered is not None:
            if self.market.touch_quote(symbol,remembered) is not None:
                tick = remembered
            else:
                touches.pop(symbol,None)
        if not self._new_entry_risk_ready():
            self._record_dual_admission_failure(symbol,'entry_fill_price_pending_before_registration')
            return False
        if not self._precision_ready:
            self._record_dual_admission_failure(symbol,'dual_metadata_not_ready')
            return False
        # Every event is reviewed. A repeated distance failure can only
        # short-circuit when even the best possible price cannot replace
        # anyone. A touch, vacancy or any uncertainty takes the full route.
        if (tick is not None and opportunity is None and not base_extra and not self.positions
                and not self.ledger.state.get('dual_pending_rotation') and not tick.touch and not tick.rapid
                and symbol not in touches and symbol in self._distance_repeats
                and self._repeat_distance_block(symbol, tick, now)):
            return False
        # The three feeds can revisit the same incumbent hundreds of times.
        # Reuse only its exact identity; a removed/replaced row immediately
        # falls through. Price and expiry decisions are not cached.
        owned = self._dual_owned_admission.get(symbol)
        owned_row = None
        if owned is not None and owned[0] is self._dual_templates.get(symbol):
            row = owned[1]
            cid = row['client_order_id']
            if (row.get('plan_key') == owned[2]
                    and (self.tracked.get(cid) is row or self.positions.get(cid) is row)):
                owned_row = row
            if owned_row is not None and (row.get('strategy_leg') == 'BASE'
                    or 'BASE' not in self._dual_templates[symbol]
                    or not self.dual_book.base_extra_ready(now=now)):
                # An exact BASE already owns the only extra route; without
                # an eligible BASE lane the original NEW also needs no scan.
                return False
        extra_plans = self._base_extra_plans(self._dual_templates[symbol], now, force=base_extra)
        if base_extra and extra_plans is None:
            return False
        if extra_plans is not None:
            base_extra = True
        if owned_row is not None and (not base_extra or owned_row.get('strategy_leg') == 'BASE'):
            return False
        plans = extra_plans if base_extra else self._rotation_plans(symbol,now)
        if not plans:
            self._record_dual_admission_failure(symbol, 'entry_bar_expired_before_admission')
            return False
        # An accepted/unknown member already blocks a second ordinary pair.
        # Resolve that exact identity before reading three feeds or valuing
        # unrelated incumbents; the original CID still receives all updates.
        if symbol in self._dual_policy_watched or self._dual_policy_owned_keys != (tuple(self.tracked), tuple(self.positions)):
            plan_keys = {r['plan_key'] for r in plans.values()}
            owned_row = next((row for row in (*self.tracked.values(),*self.positions.values())
                              if row.get('plan_key') in plan_keys),None)
        if owned_row is not None:
            self._dual_owned_admission[symbol] = self._dual_templates.get(symbol), owned_row, owned_row['plan_key']
            return False
        if not base_extra and self.dual_book.ordinary_slots() >= MAX_LEGS:
            if any(past and (not past.get('retry') or now < past.get('retry_after', 0))
                   for candidate in plans.values()
                   for past in (self.ledger.state['dual_entry_outcomes'].get(candidate['plan_key']),)):
                return False  # Completed/non-retryable identities are not capacity waiters.
            # Distance/price cannot create a filled-leg slot, and extra_plans
            # above has already checked the separate BASE escape route.
            # Retain exact capacity wait/evidence, without reading all feeds,
            # comparing rotation victims or preparing quantities on every tick.
            self.dual_book.last_entry_check = dict(ok=False, reason='position_slots_full',
                required_slots=len(plans), available_slots=0)
            for candidate in plans.values():
                self._record_dual_reservation_failure(candidate)
            return False
        reentries = [(r, past) for r in plans.values()
                     if (past := self.ledger.state['dual_entry_outcomes'].get(r['plan_key']))
                     and past.get('rotation_zero_fill_retry')]
        quote_fence = 0.
        if reentries:
            if any(past.get('retry_session') != payload.get('signal_session_id', '')
                    or past.get('retry_plan') != {k: r[k] for k in (*PLAN_FIELDS, 'exit_due_epoch')}
                    for r, past in reentries):
                for row, _ in reentries:
                    self.market.entry_opportunities.settle_plan(row['plan_key'])
                return False
            # Persist wall-clock visibility across restart; the mailbox also
            # uses a new monotonic cutoff/token within this process.
            quote_fence = max(past['retry_quote_after_epoch_ms'] for _, past in reentries)
            if remembered is not None and remembered.received_epoch_ms < quote_fence:
                touches.pop(symbol, None)
            if tick is not None and tick.received_epoch_ms < quote_fence:
                tick = None
        if quote_fence:
            quote = opportunity if opportunity is not None else self.market.admission_quote(
                symbol, event=tick, received_after_epoch_ms=quote_fence)
            live_quote = self.market.admission_quote(symbol, received_after_epoch_ms=quote_fence)
        else:
            quote = opportunity if opportunity is not None else self.market.admission_quote(symbol, event=tick)
            live_quote = self.market.admission_quote(symbol) if opportunity is not None else quote
        if quote_fence and float(quote.get('timing', {}).get('received_epoch_ms') or 0) < quote_fence:
            return False
        if (opportunity is not None or quote_fence) and live_quote.get('selected') is None:
            return False
        price = quote.get('selected')
        plan_bar = next(iter(plans.values()))['order_bar_open_ms']
        if any(t['symbol'] == symbol and t['entry_bar_open_ms'] != plan_bar
               for t in self._dual_follow_targets.values()):
            self._record_dual_admission_failure(symbol,'dual_other_bar_follow_active',quote)
            return False  # Active Signal legs follow their original entry, not a newer bar.
        anchor = plans.get('NEW') or plans.get('BASE')
        if price is None:
            self._record_dual_admission_failure(symbol,quote.get('reason') or 'dual_no_admission_quote',quote)
            return False
        rapid = False
        if tick is not None and tick.rapid and not base_extra and tick.symbol == symbol:
            policy = self.market.entry_opportunities.policies.get(symbol)
            rapid = bool(policy and policy.bar == plan_bar and policy.token == tick.rapid[0]
                and plan_bar <= tick.exchange_ms < plan_bar+cfg.BAR_MS
                and tick.generation == self.market.generation[tick.group]
                and tick.group not in self.market.errors
                and tick.receive_seq > self.market._entry_reject_cutoffs.get(symbol, {}).get('tick',0)
                and 0 <= now*1000-tick.event_ms <= 250
                and tick.received_epoch_ms >= quote_fence
                and tick.price_value <= anchor['limit_price']*(1+cfg.DUAL_RAPID_GAP+1e-12))
        if rapid:
            live_quote = dict(live_quote, rapid_drop=True)
        paired = 'NEW' in plans and 'BASE' in plans
        if paired:
            candidates = [plans[leg] for leg in ('NEW','BASE')]
            if any(not r['order_bar_open_ms'] <= now*1000 < r['order_bar_open_ms']+cfg.BAR_MS
                   for r in candidates):
                return False
            if any(past and (not past.get('retry') or now < past.get('retry_after',0))
                   for r in candidates for past in (self.ledger.state['dual_entry_outcomes'].get(r['plan_key']),)):
                return False
        else:
            past = self.ledger.state['dual_entry_outcomes'].get(anchor['plan_key'])
            if past and (not past.get('retry') or now < past.get('retry_after',0)):
                return False
        # Compare relative distance at every occupancy level. If no replacement
        # qualifies, an available slot uses the leg-specific ordinary gate.
        if not base_extra and self.ledger.state.get('dual_pending_rotation'):
            self._advance_dual_rotation(now)
        if not base_extra and self.ledger.state.get('dual_pending_rotation'):
            active_groups, rotation_backlog, anchors = None, False, ()
        else:
            active_groups, rotation_backlog, anchors = self._rotation_layout()
        vacancy = active_groups is not None and len(active_groups) < MAX_PENDING_GROUPS
        if (not base_extra and not vacancy and active_groups is not None
                and not self.ledger.state.get('dual_pending_rotation')
                and rotation_backlog):
            self._dual_admission_ceiling(symbol,plans,quote,{},now,active_groups=active_groups)
            self._record_dual_admission_failure(symbol,'dual_admission_distance_rejected',quote)
            return False
        if (not vacancy and active_groups is not None and not base_extra and not self.positions
                and not quote_fence and price > anchor['limit_price']):
            gap = live_quote['selected']/anchor['limit_price']-1
            rotation_gap = cfg.DUAL_RAPID_GAP if rapid else DUAL_GAP_POLICY.cancel_gap
            above = gap > rotation_gap+1e-12
            if above:
                self._rotation_note('above_admission_range', challenger=symbol, challenger_gap=gap,
                    ordinary_gap_ceiling=self._dual_first_admission_gap(plans, len(active_groups)),
                    rotation_gap_ceiling=rotation_gap)
            if above or self._cannot_improve(symbol, gap, anchors, opportunity is not None):
                self._record_dual_admission_failure(symbol,'dual_admission_distance_rejected',quote)
                return False
        position_symbols = {row['symbol'] for row in self.positions.values()}
        prices = ((self._dual_live_prices(position_symbols) if opportunity is not None else
                   self.market.risk_prices(position_symbols)) if position_symbols else {})
        if not base_extra and active_groups and not rotation_backlog:
            incumbent_symbols = {key[0] for key in active_groups}
            if opportunity is None:
                prices.update(self.market.entry_prices(incumbent_symbols))
            else:
                prices.update(self._dual_live_prices(incumbent_symbols))
        prices[symbol] = live_quote['selected'] if opportunity is not None or quote_fence else price
        if any(row['symbol'] not in prices for row in self.positions.values()):
            self._record_dual_admission_failure(symbol,'dual_position_valuation_unavailable',quote)
            return False  # No new risk while an existing leg cannot be valued.
        if (not base_extra and self._base_extra_plans(plans,now,force=True) is not None
                and self.dual_book.exposure(prices,ordinary_only=True) >= GROSS_CAP*self.dual_book.equity(prices)):
            return self._admit_symbol(symbol,tick,now,opportunity=opportunity,base_extra=True)
        if base_extra:
            ceiling = self._dual_first_admission_gap(plans, len(active_groups))
            if not vacancy or price > anchor['limit_price']*(1+ceiling+1e-12):
                self._record_dual_admission_failure(symbol,'dual_admission_distance_rejected',quote)
                return False
        else:
            ceiling = self._dual_admission_ceiling(symbol,plans,live_quote,prices,now,active_groups=active_groups)
        if opportunity is not None or quote_fence:
            pending = self.ledger.state.get('dual_pending_rotation')
            rotating = bool(not base_extra and pending and pending['challenger'] == symbol and pending['order_bar_open_ms'] == plan_bar)
            if rotating or quote_fence and opportunity is None:
                # Freeze the same live view that authorized a replacement,
                # including post-cancel reentry with no mailbox opportunity.
                # Never label a qualified live comparison with an older,
                # wider-gap event (or mix its evidence with live valuation).
                quote, price = live_quote, live_quote['selected']
            elif opportunity is not None:
                count = len(self.dual_book.pending_groups()) if active_groups is None else len(active_groups)
                ordinary = cfg.DUAL_RAPID_GAP if rapid else self._dual_first_admission_gap(plans, count)
                ceiling = ordinary if count < MAX_PENDING_GROUPS and price <= anchor['limit_price']*(1+ordinary+1e-12) else ceiling
        if ceiling is None:
            self._record_dual_admission_failure(symbol,'dual_admission_distance_rejected',quote)
            return False
        # Capture the actual admission route, not pre-comparison occupancy:
        # distance rotation may start with only four of eight groups in use.
        # Persist this exact-CID permission before consuming the reservation.
        rotation = self.ledger.state.get('dual_pending_rotation')
        authorized_rotation = bool(not base_extra and rotation and rotation['challenger'] == symbol
            and rotation['order_bar_open_ms'] == plan_bar)
        admission_mode = 'distance_rotation' if authorized_rotation else 'ordinary_vacancy'
        pair_checks = None
        if paired:
            # A rotation preflight may ignore capacity BEFORE its old group
            # retires. Actual CID registration must never borrow that bypass.
            pair_checks = [self.dual_book.check_entry(row,prices=prices,
                prepare=self.client.prepare_limit,paired=True) for row in candidates]
            blockers = [check for check in pair_checks
                        if not check['ok'] and check['reason'] != 'filled_plus_entry_gross_cap']
            if blockers or not any(check['ok'] for check in pair_checks):
                if (self._base_extra_plans(plans, now, force=True) is not None
                        and all(c.get('reason') in ('filled_plus_entry_gross_cap', 'position_slots_full',
                            'position_weight_zero') for c in pair_checks if not c['ok'])):
                    return self._admit_symbol(symbol,tick,now,opportunity=opportunity,base_extra=True)
                self.dual_book.last_entry_check = dict((blockers or pair_checks)[0],
                    paired_blocking_leg=candidates[(blockers or pair_checks).index((blockers or pair_checks)[0])]['strategy_leg'])
                for candidate in candidates:
                    self._record_dual_reservation_failure(candidate,prices)
                return False
        entries = []
        source_clocks = None
        with self.ledger.dispatch_group():
            pair_rows = {}
            if paired:
                reserved = self.dual_book.reserve_pair(candidates,prices=prices,
                    prepare=self.client.prepare_limit,checks=pair_checks)
                if reserved is None:
                    for candidate in candidates:
                        self._record_dual_reservation_failure(candidate,prices)
                    return False
                pair_rows = {r['strategy_leg']:r for r in reserved}
                LOG.info('dual pair admitted symbol=%s bar=%s admitted_by=%s cids=%s transport=REST_BATCH',
                    symbol,plan_bar,','.join(reserved[0]['pair_admitted_by']),','.join(reserved[0]['pair_members']))
            for leg in ('NEW', 'BASE'):
                candidate = plans.get(leg)
                if not candidate or not candidate['order_bar_open_ms'] <= now*1000 < candidate['order_bar_open_ms']+cfg.BAR_MS:
                    continue
                past = self.ledger.state['dual_entry_outcomes'].get(candidate['plan_key'])
                if past and (not past.get('retry') or now < past.get('retry_after', 0)):
                    continue
                row = pair_rows[leg] if paired else self.dual_book.reserve(
                    candidate, prices=prices, prepare=self.client.prepare_limit)
                if row is None:
                    # Existing own orders are normal incumbents, not failed new
                    # registrations. Do not overwrite their earlier evidence.
                    if any(r.get('plan_key') == candidate['plan_key']
                           for r in (*self.tracked.values(),*self.positions.values())):
                        continue
                    if (not base_extra and self.dual_book.last_entry_check.get('reason') in
                            ('filled_plus_entry_gross_cap', 'position_slots_full', 'position_weight_zero')
                            and self._base_extra_plans(plans, now, force=True) is not None):
                        return self._admit_symbol(symbol,tick,now,opportunity=opportunity,base_extra=True)
                    self._record_dual_reservation_failure(candidate, prices)
                    continue
                # Paired BASE follows NEW's envelope; standalone BASE uses its
                # own distance ceiling for the asynchronous send-time check.
                leg_ceiling = (anchor['limit_price']*(1+ceiling)-row['limit_price'])/row['limit_price']
                row.update(qualify_quote(quote, row['limit_price'], leg_ceiling),
                    entry_quote_policy='tiered_admission', entry_admission_mode=admission_mode,
                    entry_signal_session_id=payload.get('signal_session_id', ''))
                if rapid:
                    row['rapid_drop'] = dict(zip(('token','delay_ms','average_ms','drop','prints',
                                                  'consecutive_sells','sell_qty','total_qty'),tick.rapid))
                context = dict(quote.get('timing') or {})
                if rapid:
                    context['rapid_drop'] = row['rapid_drop']
                context.update(self.market.entry_opportunities.evidence(symbol))
                if opportunity is not None:
                    # Rotation uses live pricing, but its scheduling evidence
                    # still belongs to the claim that caused this owner turn.
                    context.update({k: v for k, v in opportunity['timing'].items()
                        if k.startswith('opportunity_') or k.startswith('_opportunity_')})
                if source_clocks is None:
                    source_clocks = self.market.quote_diagnostics(symbol)
                decision_ns = time.monotonic_ns()
                decision_epoch_ms = time.time()*1000
                stage_context = getattr(self, '_event_stage_timing_context', None) or {}
                decision_ns = stage_context.get('_decision_ns', decision_ns)
                decision_epoch_ms = stage_context.get('decision_epoch_ms', decision_epoch_ms)
                context.update(decision_epoch_ms=decision_epoch_ms, _decision_ns=decision_ns,
                    admission_price=price,source_clocks_at_registration=source_clocks,
                    evaluation_source='ws_event' if tick is not None else 'rotation_maintenance')
                context['quote_history_start_ns'] = time.monotonic_ns()-self.market.quote_history.window_ns
                if tick is not None:
                    feed = self.market.feed_for(tick.source)
                    dequeued = getattr(feed, '_dequeued_context', None)
                    dequeued_ns, dequeued_ms = ((dequeued[1], dequeued[2])
                        if dequeued and dequeued[0] is tick else (decision_ns, decision_epoch_ms))
                    if opportunity is not None:
                        # Original evidence age remains quote/trigger -> send.
                        # Only receive -> FIRST owner claim is queue residence;
                        # subsequent capacity/rule/retry waiting is separate.
                        dequeued_ns = context.get('_opportunity_attempt_ns', dequeued_ns)
                        dequeued_ms = context.get('opportunity_attempt_epoch_ms', dequeued_ms)
                    context.update(getattr(self, '_event_stage_timing_context', {}) or {})
                    context.update(event_received_epoch_ms=tick.received_epoch_ms, _event_received_ns=tick.received_ns,
                        dequeued_epoch_ms=dequeued_ms, _dequeued_ns=dequeued_ns,
                        trigger_source=tick.source, trigger_symbol=symbol,
                        trigger_price=float(tick.price), trigger_exchange_time_ms=tick.exchange_ms,
                        trigger_event_time_ms=tick.event_ms)
                self.session_entries.timings.register(symbol, row['client_order_id'],
                    dict(row, _entry_timing_context=context), session_id=payload.get('signal_session_id', ''))
                self.session_entries.timings.mark(row['client_order_id'], 'registered')
                self.session_entries.timings.watch_order(row['client_order_id'])
                self.market.entry_opportunities.watch = self.session_entries.timings.market_watch
                entries.append(row)
                self.ledger.save()
            if not base_extra:
                self._consume_dual_rotation(symbol,entries)
            elif entries and rotation and rotation['challenger'] == symbol:
                # This CID is BASE-only, not the saved NEW+BASE replacement.
                # Do not leave a dead challenger retrying until bar expiry or
                # attach rotation permission to an unrelated extra credit.
                self.ledger.state['dual_pending_rotation'] = None
                self._rotation_note('extra_base_registered',challenger=symbol)
                self.ledger.save()
            if entries:
                self._discard_unsent_retry(symbol)
                # Failed single-leg reservation may just have queued this
                # candidate. Keep it for slot-release retry and avoid adding
                # the same waiter again on every subsequent quote.
                self._dual_capacity_wait.pop(symbol, None)
        # Submit the complete pair's immutable durability snapshot before
        # publishing the send gate. Disk work can run during gate preparation;
        # the network job still waits for a positive exact-CID receipt.
        fields = ('symbol', 'client_order_id', 'limit_price', 'notional', 'order_bar_open_ms')
        if len(entries) == 2:
            requests = [dict({k: r[k] for k in fields}, strategy_leg=r['strategy_leg']) for r in entries]
            aliases = tuple(('entry', r['symbol'], r['client_order_id']) for r in entries)
            def complete(values, error):
                for r in entries:
                    cid = r['client_order_id']
                    value, failure = ((None, error) if error else values.get(cid,
                        (None, RuntimeError('dual batch member result missing; exact fate unknown'))))
                    self._entry_complete(cid, value, failure)
            self._run_network(('entry_batch', aliases),
                lambda: self.client.place_dual_limit_pair(requests), complete, priority=1, aliases=aliases)
        elif entries:
            row = entries[0]
            cid = row['client_order_id']
            request = {k: row[k] for k in fields}
            self._run_network(('entry', symbol, cid), lambda: self.client.place_limit_for_bar(**request),
                lambda value, error: self._entry_complete(cid, value, error), priority=1)
        if entries and self._network_io is not None:
            time.sleep(0)
        return bool(entries)

    def _remember_dual_capacity_wait(self, candidate):
        symbol = candidate['symbol']
        existing = self._dual_capacity_wait.get(symbol)
        if existing and existing['bar_open_ms'] == candidate['order_bar_open_ms']:
            return
        self._dual_capacity_wait[symbol] = dict(
            bar_open_ms=int(candidate['order_bar_open_ms']),
            release_seq=self._dual_capacity_release_seq)
        self._dual_capacity_wait.move_to_end(symbol)
        LOG.info('dual capacity waiter added symbol=%s bar=%s waiters=%s',
                 symbol, candidate['order_bar_open_ms'], len(self._dual_capacity_wait))

    def _retry_dual_touches(self, now):
        # Bounded maintenance retry: no next market message is required after
        # an actual touch. Do not resubmit existing exact legs or an unknown CID.
        for _ in range(min(8,len(self._dual_touch_events))):
            symbol, tick = self._dual_touch_events.popitem(last=False)
            if self.market.touch_quote(symbol,tick) is None:
                continue
            self._dual_touch_events[symbol] = tick
            if self.market.entry_opportunities.contains(symbol):
                continue  # One retained opportunity, not two competing retry loops.
            plans = self._dual_templates.get(symbol) or {}
            identities = {r.get('plan_key') for r in (*self.tracked.values(),*self.positions.values())}
            if plans and any(r.get('plan_key') not in identities for r in plans.values()):
                self._admit_symbol(symbol,tick,now)

    def _retry_dual_capacity_waiters(self, now):
        """Retry capacity-blocked current-bar candidates only after a real slot release."""
        if not self._dual_capacity_wait and not self._dual_capacity_last_slots and not self._dual_capacity_available:
            return
        slots = self.dual_book.ordinary_slots()
        previous = self._dual_capacity_last_slots
        self._dual_capacity_last_slots = slots
        if slots < previous:
            self._dual_capacity_release_seq += 1
            self._dual_capacity_available += previous - slots
            self._dual_capacity_retry_queue = deque(
                symbol for symbol, waiter in self._dual_capacity_wait.items()
                if waiter['release_seq'] < self._dual_capacity_release_seq)
        elif slots > previous:
            self._dual_capacity_available = max(0, self._dual_capacity_available-(slots-previous))
        self._dual_capacity_available = min(self._dual_capacity_available, MAX_LEGS-slots)
        if slots >= MAX_LEGS or self._dual_capacity_available <= 0 or not self._dual_capacity_wait:
            self._dual_capacity_retry_queue.clear()
            return

        payload, status = self._io_signal
        if status != 'valid' or not payload.get('signal_ready'):
            self._dual_capacity_wait.clear()
            self._dual_capacity_retry_queue.clear()
            self._dual_capacity_available = 0
            return

        scanned = 0
        while self._dual_capacity_retry_queue and scanned < 16:
            symbol = self._dual_capacity_retry_queue.popleft()
            waiter = self._dual_capacity_wait.get(symbol)
            if waiter is None:
                continue
            plans = self._dual_templates.get(symbol) or {}
            if (not plans or any(int(row['order_bar_open_ms']) != waiter['bar_open_ms']
                                 for row in plans.values())
                    or now * 1000 >= waiter['bar_open_ms'] + cfg.BAR_MS):
                self._dual_capacity_wait.pop(symbol, None)
                continue
            waiter['release_seq'] = self._dual_capacity_release_seq
            scanned += 1
            if self._dual_capacity_available < 2 and len(plans) > 1:
                continue
            admitted = self._admit_symbol(symbol, None, now)
            if admitted:
                admitted_plans = self._rotation_plans(symbol, now)
                self._dual_capacity_available = max(0, self._dual_capacity_available-len(admitted_plans))
            # Rejections do not consume a released slot. Work in small batches
            # so a large full-capacity queue cannot stall the market owner.
            if self._dual_capacity_available <= 0 or self.dual_book.ordinary_slots() >= MAX_LEGS:
                self._dual_capacity_retry_queue.clear()
                break

    def _repeat_distance_block(self, symbol, tick, now):
        rows, version, bar, session = self._distance_repeats[symbol]
        if (self._dual_templates.get(symbol) is not rows or not bar <= now*1000 < bar+cfg.BAR_MS
                or self.session_entries.timings.plan_version(symbol, bar, session) != version
                or not version or symbol in self._dual_policy_watched
                or self._dual_policy_owned_keys != (tuple(self.tracked), ())
                or self.ledger.state.get('dual_slot_locks')):
            return False
        groups, backlog, anchors = self._rotation_layout()
        if backlog or len(groups) < MAX_PENDING_GROUPS:
            return False
        anchor = rows.get('NEW') or rows['BASE']
        floor = self.market.admission_lower_bound(symbol, tick)
        if floor is None or floor <= anchor['limit_price']:
            return False
        gap = floor / anchor['limit_price'] - 1
        if gap > DUAL_GAP_POLICY.cancel_gap+1e-12:
            self._rotation_note('above_admission_range', challenger=symbol,
                challenger_gap=gap, rotation_gap_ceiling=DUAL_GAP_POLICY.cancel_gap)
        elif not self._cannot_improve(symbol, gap, anchors, False):
            return False
        self._dual_admission_blocked_this_turn = True
        self.market.entry_opportunities.blocked(symbol, self._dual_rotation_last['reason'])
        self._count_dual_opportunity(anchor, 'blocked:dual_admission_distance_rejected', len(rows))
        return True

    def _record_dual_admission_failure(self, symbol, reason, quote=None):
        """First per-plan evidence for owner decisions that precede reservation.

        Does not invent evidence for ingress-screened/never-received quotes,
        allocate IDs, prepare quantities, or persist a market-frame history.
        """
        quote = quote or {}
        self._dual_admission_blocked_this_turn = True
        rotation = getattr(self, '_dual_rotation_last', {})
        block = (rotation.get('reason') if reason == 'dual_admission_distance_rejected'
                 and rotation.get('challenger') == symbol else None)
        self.market.entry_opportunities.blocked(symbol, block or reason)
        owned = ()
        if symbol in self._dual_policy_watched or self._dual_policy_owned_keys != (tuple(self.tracked), tuple(self.positions)):
            owned = {r.get('plan_key') for r in (*self.tracked.values(), *self.positions.values())
                     if r.get('symbol') == symbol}
        shared = None
        for candidate in self._dual_templates.get(symbol,{}).values():
            if candidate['plan_key'] in owned:
                continue
            def details():
                nonlocal shared
                if shared is not None:
                    return dict(shared, strategy_leg=candidate['strategy_leg'],
                                signal_limit_price=candidate['limit_price'])
                rotation = getattr(self,'_dual_rotation_last',{})
                full_history = LOG.isEnabledFor(logging.DEBUG)
                plans = self._dual_templates[symbol]
                anchor = plans.get('NEW') or plans['BASE']
                count = len(self.dual_book.pending_groups())
                ordinary_gap = self._dual_first_admission_gap(plans, count)
                gap = (quote['selected']/anchor['limit_price']-1
                       if quote.get('selected') is not None else None)
                shared = dict(stage='admission',reason=reason,symbol=symbol,
                    strategy_leg=candidate['strategy_leg'],order_bar_open_ms=candidate['order_bar_open_ms'],
                    signal_limit_price=candidate['limit_price'],
                    tick=quote.get('tick'),bid0=quote.get('bid0'),selected=quote.get('selected'),
                    quote_reason=quote.get('reason'),quote_time_ms=(quote.get('timing') or {}).get('exchange_time_ms'),
                    quote_received_ms=(quote.get('timing') or {}).get('received_epoch_ms'),
                    pending_groups=count,pending_group_cap=MAX_PENDING_GROUPS,
                    admission_anchor_leg=anchor['strategy_leg'],admission_anchor_limit=anchor['limit_price'],
                    admission_anchor_gap=gap,ordinary_gap_ceiling=ordinary_gap,
                    ordinary_price_ceiling=anchor['limit_price']*(1+ordinary_gap),
                    ordinary_distance_passed=gap is not None and gap <= ordinary_gap+1e-12,
                    follow_orders=self.dual_book.follow_count(),follow_order_cap=MAX_FOLLOW_ORDERS,
                    quote_history=self.market.quote_history.snapshot(symbol,
                        since_ns=time.monotonic_ns()-self.market.quote_history.window_ns, limit=96,
                        latest_per_source=not full_history),
                    quote_history_scope='full_window' if full_history else 'latest_per_source',
                    rotation=(dict(rotation) if reason == 'dual_admission_distance_rejected'
                              and rotation.get('challenger') == symbol else {}))
                return shared
            evidence = self.session_entries.timings.skipped(symbol,candidate,
                self._io_signal[0].get('signal_session_id',''),reason,details_factory=details,readonly=True)
            self._count_dual_opportunity(candidate, 'blocked:'+reason)
            if evidence is not None:
                self._dual_reservation_log.record(evidence,now=time.time())

        if reason == 'dual_admission_distance_rejected' and not owned:
            rows = self._dual_templates.get(symbol)
            if rows:
                bar = next(iter(rows.values()))['order_bar_open_ms']
                session = self._io_signal[0].get('signal_session_id','')
                version = self.session_entries.timings.plan_version(symbol, bar, session)
                self._distance_repeats[symbol] = rows, version, bar, session

    def _count_dual_opportunity(self, candidate, key, amount=1):
        """Keep bounded owner-stage counts for current Signal candidates only."""
        bar = int(candidate.get('order_bar_open_ms') or 0)
        if not bar:
            return
        row = self._dual_opportunity_bars.get(bar)
        if row is None:
            row = self._dual_opportunity_bars[bar] = {'owner_events': 0, 'registered': 0, 'blocked': {}}
        if key == 'owner_events':
            seen = self._dual_opportunity_seen.setdefault(bar, set())
            symbol = candidate.get('symbol')
            if symbol in seen:
                return
            seen.add(symbol)
        if key.startswith('blocked:'):
            reason = key[8:]
            row['blocked'][reason] = row['blocked'].get(reason, 0) + amount
        else:
            row[key] = row.get(key, 0) + amount
        self._dual_opportunity_bars.move_to_end(bar)
        while len(self._dual_opportunity_bars) > 60:
            old_bar, _ = self._dual_opportunity_bars.popitem(last=False)
            self._dual_opportunity_seen.pop(old_bar, None)

    def _dual_opportunity_snapshot(self, now):
        current = int(now * 1000) // cfg.BAR_MS * cfg.BAR_MS
        return {bar: dict(row, blocked=dict(row['blocked']))
                for bar, row in self._dual_opportunity_bars.items()
                if current - 59 * cfg.BAR_MS <= bar <= current}

    def _record_dual_reservation_failure(self, candidate, prices=None):
        self._dual_admission_blocked_this_turn = True
        reason = str(self.dual_book.last_entry_check.get('reason') or 'unknown')
        self.market.entry_opportunities.blocked(candidate['symbol'], reason)
        if reason == 'position_slots_full':
            slots = self.dual_book.ordinary_slots()
            if slots > self._dual_capacity_last_slots:
                self._dual_capacity_available = max(0, self._dual_capacity_available-(slots-self._dual_capacity_last_slots))
            self._dual_capacity_last_slots = slots
            self._remember_dual_capacity_wait(candidate)
        self._count_dual_opportunity(candidate, 'blocked:reservation_'+reason)
        evidence = self.session_entries.timings.skipped(
            candidate['symbol'],candidate,self._io_signal[0].get('signal_session_id',''),
            'dual_reservation_unavailable:'+self.dual_book.last_entry_check['reason'],
            details_factory=lambda:self.dual_book.rejection_snapshot(candidate,
                prices=self._dual_prices() if prices is None else prices))
        if evidence is not None:
            self._dual_reservation_log.record(evidence, now=time.time())

    def on_tick(self, tick):
        if not self._dual_active:
            return super().on_tick(tick)
        started = time.perf_counter_ns()
        self._quote_mark, self._quote_segments = started, {}
        try:
            now = time.time()
            with self.ledger.batch_saves():
                completed = self._drain_network()
                callbacks_done_ns = time.monotonic_ns()
                callbacks_done_ms = time.time()*1000
                self._event_stage_timing_context = dict(
                    callbacks_done_epoch_ms=callbacks_done_ms, _callbacks_done_ns=callbacks_done_ns)
                self._quote_checkpoint('network_callbacks')
                previous_signal = self._io_signal
                previous_revision = self._dual_last_signal_revision
                self._load_dual_signal(now)
                self._event_stage_timing_context.update(
                    signal_loaded_epoch_ms=time.time()*1000, _signal_loaded_ns=time.monotonic_ns())
                self._quote_checkpoint('signal_queue_policy')
                decision_ns = time.monotonic_ns()
                decision_epoch_ms = time.time()*1000
                self._event_stage_timing_context.update(
                    decision_epoch_ms=decision_epoch_ms, _decision_ns=decision_ns)
                # Reserve a qualifying current-symbol entry before per-position
                # marks, exit checks, and capacity retries.
                candidates = tuple(self._dual_templates.get(tick.symbol, {}).values())
                if tick.valid and candidates:
                    self._count_dual_opportunity(candidates[0], 'owner_events')
                self._dual_admission_blocked_this_turn = False
                admitted = bool(tick.valid and self._admit_symbol(tick.symbol, tick, now))
                if admitted:
                    for candidate in candidates:
                        self._count_dual_opportunity(candidate, 'registered')
                elif tick.valid and candidates and not self._dual_admission_blocked_this_turn:
                    self._count_dual_opportunity(candidates[0], 'blocked:owner_no_registration_reason')
                self._quote_checkpoint('entry_admission')
                symbols = {p['symbol'] for p in self.positions.values()}
                if symbols and len(symbols) <= 16:
                    view = self.market.position_price_views(symbols)
                    self._enforce_position_cap(prices=view.owner)
                    # A synchronous exact cancel reply can reveal a fill.
                    # A newly owned coin must be valued before its exit check.
                    if symbols != {p['symbol'] for p in self.positions.values()} or not view.current(self.market):
                        prices = self._risk_prices()
                    else:
                        prices = view.live
                else:
                    self._enforce_position_cap()
                    prices = self._risk_prices() if self.positions else {}
                self._check_exits(prices, now)
                self._quote_checkpoint('risk_exits')
                pending = self.ledger.state.get('dual_pending_rotation')
                if pending and (completed or tick.symbol in symbols
                        or tick.symbol in (pending['challenger'],pending['victim'])
                        or self._io_signal[0] is not previous_signal[0]
                        or self._io_signal[1] != previous_signal[1]
                        or self._dual_last_signal_revision != previous_revision):
                    # Unrelated market activity does not change this pending
                    # challenger. Exact callbacks, relevant quotes and the
                    # maintenance/expiry timer still retry it independently.
                    self._continue_dual_rotation(now)
                self._retry_dual_capacity_waiters(now)
                self._quote_checkpoint('post_admission')
                return admitted
        finally:
            self._event_stage_timing_context = None
            self._quote_checkpoint('complete')
            self._owner_work.finish('quote',started,self._quote_segments)

    def step(self, *, now=None):
        if not self._dual_active:
            result = super().step(now=now)
            if not self.tracked and not self.positions:
                self._activate_dual()
            return result
        started = time.perf_counter_ns()
        self._maintenance_mark, self._maintenance_segments = started, {}
        try:
            return self._dual_step(now=now)
        finally:
            self._maintenance_checkpoint('remaining')
            self._owner_work.finish('maintenance',started,self._maintenance_segments)
            self._maintenance_mark = None

    def _service_entry_opportunities(self, *, limit=8, budget_seconds=.001):
        if (not self._dual_active or limit <= 0 or budget_seconds <= 0
                or not (self.market.entry_opportunities.pending_hint or self.market.entry_opportunities.opening_pending)
                or getattr(self, '_servicing_opportunities', False)):
            return 0
        started, now = time.perf_counter(), time.time()
        box = self.market.entry_opportunities
        if box.opening_pending:
            for tick, epoch, previous, policy in box.opening():
                feed = self.market.feed_for(tick.source)
                with feed._lock:
                    if (feed.latest_ingress.get(tick.symbol) is tick
                            and feed.source_epochs.get(tick.group) == epoch
                            and box.policies.get(tick.symbol) is policy
                            and self.market._locked_quote_price(feed, tick, self.market._quote_clock()) is not None):
                        box.offer(tick, epoch, opening_policy=policy, previous=previous)
            if not box.pending_hint or time.perf_counter()-started >= budget_seconds:
                return 0
        if box.next_due() > now:
            return 0  # Paused/future work does not open a save batch on each quote turn.
        previous = getattr(self, '_event_stage_timing_context', None)
        self._servicing_opportunities = True
        self._event_stage_timing_context = None
        try:
            with self.ledger.batch_saves():
                return self._service_opportunity_turn(limit=limit, budget_seconds=budget_seconds,
                    started=started, now=now)
        finally:
            self._event_stage_timing_context = previous
            self._servicing_opportunities = False

    def _service_opportunity_turn(self, *, limit, budget_seconds, started, now):
        count = 0
        mailbox = self.market.entry_opportunities
        self._drain_network()
        payload, status = self._load_dual_signal(now)
        guard = getattr(self.client, 'entry_signal_guard', None)
        if status != 'valid' or not payload.get('signal_ready') or callable(guard) and not guard():
            mailbox.pause(now+.25)
            return 0
        mailbox.pause(0.)
        cooldown = self.client._broker_rate_limit_until_mono-time.monotonic()
        if cooldown > 0:
            mailbox.pause(now+cooldown)
            return 0
        slots = self.dual_book.ordinary_slots()
        if (slots >= MAX_LEGS and not (self.dual_book.base_extra_ready(now=now)
                and len(extra_keys := self.dual_book.base_extra_keys()) < BASE_EXTRA_CAP
                and slots+len(extra_keys) < MAX_LEGS+BASE_EXTRA_CAP
                and len(self.dual_book.pending_groups()) < MAX_PENDING_GROUPS)):
            # Keep claims, but do not re-evaluate every candidate while the
            # account-wide filled-leg cap alone already forbids new entries.
            mailbox.pause(float('inf'))  # Exact slot/owner changes wake it.
            return 0
        if (not self.ledger.state.get('dual_pending_rotation')
                and len(self.dual_book.pending_groups()) >= MAX_PENDING_GROUPS
                and len(self.dual_book.rotation_backlog_groups()) >= MAX_ROTATION_RETIRING_GROUPS):
            # No candidate can enter while all ordinary slots AND all bounded
            # retirement credits are occupied. Retain every proof,
            # but don't perform N full admissions every 250ms. Exact terminal,
            # slot/owner changes or a new publication clear this global pause.
            mailbox.pause(float('inf'))
            return 0
        while count < limit and time.perf_counter()-started < budget_seconds:
            now = time.time()
            claim = mailbox.claim(now)
            if claim is None:
                break
            count += 1
            symbol, policy, _, _ = claim
            retry_at = None
            try:
                quote, event = self.market.opportunity_quote(claim)
                if quote is not None:
                    # Rotation-only range is not ordinary admission evidence.
                    # Below the rotation floor it cannot authorize an entry;
                    # do not duplicate an ordinary queue's rejected calculation.
                    if (quote['selected'] > policy.ordinary and not event.rapid
                            and not self.ledger.state.get('dual_pending_rotation')
                            and len(self.dual_book.pending_groups()) < MIN_ROTATION_GROUPS):
                        continue
                    candidates = tuple(self._dual_templates.get(symbol, {}).values())
                    if candidates:
                        self._count_dual_opportunity(candidates[0], 'owner_events')
                    self._event_stage_timing_context = dict(
                        callbacks_done_epoch_ms=claim.attempt_epoch_ms, _callbacks_done_ns=claim.attempt_ns,
                        signal_loaded_epoch_ms=claim.attempt_epoch_ms, _signal_loaded_ns=claim.attempt_ns,
                        decision_epoch_ms=time.time()*1000, _decision_ns=time.monotonic_ns())
                    admitted = self._admit_symbol(symbol, event, now, opportunity=quote)
                    if admitted:
                        for candidate in candidates:
                            self._count_dual_opportunity(candidate, 'registered')
                    outcomes = [self.ledger.state['dual_entry_outcomes'].get(k) or {} for k in policy.keys]
                    permanent = any(r.get('status') == 'REJECTED' and not r.get('retry') for r in outcomes)
                    owned = [r for r in (*self.tracked.values(), *self.positions.values())
                             if r.get('plan_key') in policy.keys]
                    if not permanent and not owned and any(kind != 'rapid' for _,_,kind in claim.proofs):
                        retry_at = max(time.time()+.25, *(float(r.get('retry_after') or 0) for r in outcomes))
            except Exception:
                retry_at = time.time()+.25
                raise
            finally:
                mailbox.finish(claim, retry_at=retry_at)
        return count

    def _service_pending_quotes(self, *, limit=32, budget_seconds=.002):
        if limit <= 0 or budget_seconds <= 0:
            return 0
        started = time.perf_counter()
        # Reserve one ordinary dequeue whenever this is a multi-item turn.
        # A single non-preemptible mailbox callback may exceed its soft time
        # budget; it must not monopolize every subsequent owner turn as well.
        count = self._service_entry_opportunities(limit=min(8, max(1, limit-1)), budget_seconds=budget_seconds/2)
        remaining = budget_seconds-(time.perf_counter()-started)
        if count < limit and (remaining > 0 or self.market.events.depth_hint()):
            count += super()._service_pending_quotes(limit=limit-count,
                budget_seconds=max(0., remaining), minimum=1)
        return count

    def _dual_step(self, *, now=None):
        now = time.time() if now is None else now
        with self.ledger.batch_saves():
            self._drain_network()
            health = self._stream_health()
            self._account_health_snapshot = health
            self._refresh_precision_readiness()
            self._maintenance_checkpoint('callbacks_account_metadata')
            payload, status = self._load_dual_signal(now)
            cleanup_bar = int(payload.get('bar_open_ms') or (int(now * 1000) // cfg.BAR_MS) * cfg.BAR_MS)
            self._maintenance_checkpoint('signal_publish')
            if cleanup_bar != self._dual_cleanup_bar_ms:
                self._maintenance_admission_turn()
                payload, status = self._io_signal
                cleanup_bar = int(payload.get('bar_open_ms') or cleanup_bar)
            self.session_entries.observe_signal(payload,status=status,now=now)
            self._maintenance_checkpoint('signal_observe')
            # Archive old entry evidence before diagnostic timing rows are pruned.
            self._prune_dual_process_state(bar_ms=cleanup_bar, now=now)
            self._maintenance_checkpoint('signal_prune')
            self.session_entries.observe_owned_state(self.positions,self.tracked)
            self._maintenance_checkpoint('signal_session')
            self._reconcile_dual(now)
            self._maintenance_checkpoint('exact_reconcile')
            self._external_flats(now)
            self._update_risk()
            self._enforce_position_cap()
            self._maintenance_checkpoint('risk_capacity')
            self._service_entry_opportunities()
            # A cooperative owner turn may have consumed a newer publication.
            payload, status = self._io_signal
            with self.entry_cancel_plan():
                self._maintain_dual_follows(now)
                self._maintenance_checkpoint('follow_orders')
                for index, (cid, row) in enumerate(tuple(self.tracked.items()), 1):
                    if row.get('signal_follow'):
                        reason = row.get('cancel_reason') if row.get('cancel_requested') else None
                    else:
                        reason = ('order_bar_expired' if now*1000 >= row['order_bar_open_ms']+cfg.BAR_MS
                            else 'dual_signal_invalid' if status != 'valid' and not self._dual_retention_only
                            else 'dual_signal_not_ready' if not payload.get('signal_ready')
                            else 'dual_plan_withdrawn' if not self._plan_retained(row)
                            else row.get('cancel_reason') if row.get('cancel_requested') else None)
                    if reason:
                        self._cancel_entry(cid, reason)
                    if index % 16 == 0:
                        time.sleep(0)  # Let quote/network threads run during a large expiry wave.
            self._check_exits(self._risk_prices(), now)
            self._retry_dual_capacity_waiters(now)
            self._retry_dual_touches(now)
            self._retry_dual_unsent(now)
            self._continue_dual_rotation(now)
            self._publish_entry_gate()
            self._maintenance_checkpoint('entry_cancels_exits_gate')
        self._maintenance_checkpoint('durability_capture')
        if now-self._dual_last_feedback >= 15 or self.once:
            self._dual_reservation_log.flush(now=now,
                session=payload.get('signal_session_id', ''), bar_ms=payload.get('bar_open_ms', 0))
            # Terminal history is diagnostic; unresolved orders/retired closes
            # are never pruned. Bound snapshots and restart JSON over time.
            for name, keep in (('dual_entry_outcomes', 8192), ('dual_close_history', 512),
                               ('dual_external_history', 512)):
                history = self.ledger.state[name]
                for key in list(history)[:-keep]:
                    history.pop(key)
            self._maintenance_admission_turn()
            # Full-pool presentation diagnostics match the 15s trade display cadence.
            # Order, risk, cancellation and quote maintenance above remain per-loop.
            presentation = self.market.presentation_prices(checkpoint=self._maintenance_admission_turn)
            presentation_views = presentation.views
            self._maintenance_checkpoint('feedback_prices')
            self._maintenance_admission_turn()
            ws = self.market.metrics(presentation=presentation, checkpoint=self._maintenance_admission_turn)
            self._maintenance_checkpoint('feedback_market_metrics')
            self._maintenance_admission_turn()
            ws.update(runtime=self._runtime_source,entry_latency=self.session_entries.timings.summary(),
                owner_work=self._owner_work.snapshot(),
                dual_opportunity_bars=self._dual_opportunity_snapshot(now),
                request_activity=self.client.request_activity.snapshot(queue_peaks=self.market.events.bar_peaks(),
                    market_load=self.market.diagnostics_bar_load()))
            if self.ledger._background is not None:
                ws['durability_writer'] = self.ledger._background.health()
            if self._feedback_writer is not None:
                ws['feedback_writer'] = self._feedback_writer.health()
            if self._account_reader is not None:
                ws['account_reader'] = self._account_reader.diagnostics()
            self._maintenance_checkpoint('feedback_activity_timing')
            # All full-pool display work above may be slow. Give queued
            # transitions a turn before capturing any order/position fields;
            # never interleave mutations inside the coherent feedback tree.
            self._maintenance_admission_turn()
            payload, status = self._io_signal
            templates = payload.get('candidate_templates') or []
            position_prices = self._dual_prices()
            prices = dict(position_prices)
            prices.update(self.market.entry_prices({p['symbol'] for p in (payload.get('portfolio') or {}).get('positions',{}).values()}))
            template_symbols = {r['symbol'] for r in templates}
            template_prices = {s:p for s,p in presentation_views[2].items() if s in template_symbols}
            priced = sum(r['symbol'] in template_prices for r in templates)
            groups = self.dual_book.pending_groups()
            near = sum(len(legs) for symbol,legs in self._dual_templates.items()
                       if symbol in template_prices and template_prices[symbol] <=
                           (legs.get('NEW') or legs['BASE'])['limit_price']*(
                               1+self._dual_first_admission_gap(legs,len(groups)))+1e-12)
            comparison = compute_comparison(actual_positions=self.positions,open_orders=self.tracked,
                signal_portfolio=payload.get('portfolio') or {},target_positions=payload.get('target_positions') or [],
                price_map=prices,realized_balance=self.ledger.state['realized_balance'],
                equity0=self._book_initial_equity(),signal_desired_count=len(templates),priced_desired_count=priced,
                near_place_count=near,max_pending_orders=MAX_PENDING_GROUPS,max_positions=MAX_LEGS+BASE_EXTRA_CAP,leg_aware=True)
            ordinary = [r for r in self.tracked.values() if not r.get('signal_follow')]
            cancel_groups = {g for g in groups if all(r.get('cancel_requested') for r in ordinary
                if (r['symbol'],r['order_bar_open_ms']) == g)}
            pending_counts = dict(total_pending_order_count=len(groups),
                pending_order_count=len(groups)-len(cancel_groups),
                cancel_pending_order_count=len(cancel_groups),
                signal_follow_order_count=self.dual_book.follow_count())
            comparison['actual'].update(pending_counts)
            comparison['capacity'].update(pending_counts, pending_group_count=len(groups),
                physical_pending_group_count=len(self.dual_book.physical_pending_groups()),
                rotation_retiring_group_count=len(self.dual_book.rotation_retiring_groups()),
                rotation_backlog_group_count=len(self.dual_book.rotation_backlog_groups()),
                pending_order_leg_count=len(ordinary),
                pending_cancel_leg_count=sum(bool(r.get('cancel_requested')) for r in ordinary),
                signal_follow_max_pending_orders=MAX_FOLLOW_ORDERS,signal_follow_position_stop=MAX_LEGS,
                signal_follow_cancel_order_count=sum(bool(r.get('signal_follow') and r.get('cancel_requested'))
                                                    for r in self.tracked.values()),
                pending_cap_unit='symbol_entry_bar',total_entry_order_leg_count=len(self.tracked))
            extra_feedback = self._base_extra_feedback(position_prices)
            self._maintenance_checkpoint('feedback_comparison')
            diagnostics = dict(desired_status=status,signal_ready=status=='valid' and bool(payload.get('signal_ready')),
                plan_ready=status=='valid' and bool(payload.get('signal_ready')),published=len(templates),
                template_total=len(templates),priced_executable=priced,ws_direct=ws,
                blockers=[] if status=='valid' and payload.get('signal_ready') else [
                    status if status!='valid' else payload.get('readiness_reason') or status],
                selected_to_place=[r['symbol']+'['+r['strategy_leg']+']' for r in self.tracked.values()])
            pending_fill_prices = self._pending_fill_prices()
            if pending_fill_prices:
                diagnostics['plan_ready'] = False
                diagnostics['blockers'].append('fill_price_pending')
            orders = {key:dict(row,quantity=row['qty'],mark_price=prices.get(row['symbol']),
                              entry_timing=self.session_entries.timings.order(key)) for key,row in self.tracked.items()}
            closes = {p['symbol']+'['+p['strategy_leg']+']':dict(phase=p.get('close_phase'),status=p.get('close_status'),
                remaining_owned_qty=p['quantity'],deadline_epoch=p['exit_due_epoch'],
                close_quantity=p.get('close_quantity'),close_accounted_qty=p.get('close_accounted_qty'),
                integrity_pending=p.get('close_integrity_pending')) for p in self.positions.values()
                if p.get('close_client_order_id') or p.get('exit_reason')}
            self._maintenance_checkpoint('feedback_order_details')
            session_stats = self.session_entries.snapshot(max_rows=12)
            self._maintenance_checkpoint('feedback_session_stats')
            pairs = pair_diagnostics(self,payload,status,now=now,
                prices=dict(prices,**template_prices))
            self._maintenance_checkpoint('feedback_pair_diagnostics')
            feedback = dict(schema_version=1, strategy_version=cfg.DUAL_VERSION,dual_mode=True,
                clock_utc=datetime.fromtimestamp(now,timezone.utc).isoformat(timespec='seconds'),
                enabled=self.client.enabled,dry_run=self.client.dry_run,
                signal_session_id=payload.get('signal_session_id'),signal_revision=payload.get('signal_revision'),
                comparison=comparison,session_entry_stats=session_stats,
                forced_close_history=self.ledger.state.get('forced_close_history') or {},
                manual_close_history=self.ledger.state.get('manual_close_history') or {},
                forced_close_cleanup=self.ledger.state.get('forced_close_cleanup') or {},
                retired_manual_records=self.ledger.state.get('dual_retired_closes') or {},
                entry_diagnostics=diagnostics,stream_health=self._account_health_snapshot,close_orders=closes,
                dual_pair_diagnostics=pairs,
                warmup_file=payload.get('warmup_file'),warmup_error=payload.get('warmup_error'),
                price_reference=payload.get('price_reference'),
                runtime=self._runtime_source, updated_at_epoch=now, readiness=status,
                realized_balance=self.ledger.state['realized_balance'],
                equity=self.dual_book.equity(position_prices),
                positions=self.positions, open_orders=orders,
                pending_fill_evidence=pending_fill_prices,
                dual_rotation=self._dual_rotation_feedback(),
                close_history=self.ledger.state['dual_close_history'],
                reserved_legs=self.dual_book.reserved_slots(), max_position_legs=MAX_LEGS+BASE_EXTRA_CAP,
                base_extra=extra_feedback,
                pending_group_count=len(self.dual_book.pending_groups()),max_pending_groups=MAX_PENDING_GROUPS,
                physical_pending_group_count=len(self.dual_book.physical_pending_groups()),
                rotation_retiring_group_count=len(self.dual_book.rotation_retiring_groups()),
                follow_order_count=self.dual_book.follow_count(),max_follow_orders=MAX_FOLLOW_ORDERS,
                gross_reserved=self.dual_book.exposure(position_prices), gross_cap=GROSS_CAP,
                gross_exposure=self.dual_book.exposure(position_prices),
                gross_exposure_basis='filled_positions_only',
                entry_latency=self.session_entries.timings.summary(),
                signal_portfolio=payload.get('portfolio') or {},
                external_flat_pending=dict(self.ledger.state['dual_external_flat_seen']),
                ws_direct=ws,
                network_io=self._network_io.health() if self._network_io else dict(enabled=False))
            encoded = self._write_feedback_payload(feedback)
            self._maintenance_checkpoint('feedback_encode_submit')
            if (self._background_terminal is not None and self.view is self._background_terminal
                    and isinstance(encoded,str)):
                self.view.render_encoded(encoded,force=self.once)
            else:
                self.view.render(force=self.once, **feedback)
            self._maintenance_checkpoint('feedback_diagnostics_publish')
            self._dual_last_feedback = now
