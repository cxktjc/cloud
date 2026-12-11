"""Exact per-leg ownership; only filled position quantities count as exposure."""
from __future__ import annotations

import copy
import math
import time

from .. import config as cfg
from ..dual_model import MAX_LEGS, GROSS_CAP, entry_weight
from .base_extra import BaseExtraBookMixin, BASE_EXTRA_CAP

MAX_PENDING_GROUPS = 8
MAX_ROTATION_RETIRING_GROUPS = 8
MAX_FOLLOW_ORDERS = 3


def pending_group_key(row):
    """Only NEW/BASE of the same symbol and entry bar share an order slot."""
    if row.get('strategy_leg') in ('NEW', 'BASE'):
        return row['symbol'], int(row['order_bar_open_ms'])
    return row['symbol'], row.get('client_order_id')


class DualBook(BaseExtraBookMixin):
    def __init__(self, ledger):
        self.ledger = ledger
        state = ledger.state
        if state.get('strategy_version') == cfg.DUAL_VERSION:
            return
        # Convert existing slots in memory in one complete durable snapshot.
        # Existing CIDs, quantities, due times, close phases and PnL survive.
        original = copy.deepcopy(state)
        try:
            for section in ('tracked_orders', 'owned_positions'):
                converted = {}
                for symbol, original_row in state[section].items():
                    row = dict(original_row)
                    key = str(row.get('client_order_id') if section == 'tracked_orders' else
                              row.get('entry_client_order_id') or row.get('position_id') or 'legacy:'+symbol)
                    if not key or key == 'None' or key in converted:
                        raise RuntimeError('ambiguous legacy dual-book identity; original ledger retained')
                    row.update(book_key=key, symbol=symbol, strategy_leg='LEGACY',
                               entry_bar_open_ms=int(row.get('order_bar_open_ms') or row.get('entry_bar_open_ms') or 0))
                    if section == 'owned_positions':
                        row.setdefault('floor', 0.)
                        row.setdefault('target', 0.)
                        row.setdefault('stop', 0.)
                    converted[key] = row
                state[section] = converted
            state['strategy_version'] = cfg.DUAL_VERSION
            state['dual_book_schema'] = 1
            ledger.save()
        except BaseException:
            ledger.state = original
            raise

    @property
    def positions(self):
        return self.ledger.state['owned_positions']

    @property
    def orders(self):
        return self.ledger.state['tracked_orders']

    def occupied(self):
        # A partially filled order and its position reserve one leg, not two.
        rows = {}
        for key, row in self.orders.items():
            rows[key] = dict(row, entry_bar_open_ms=row['order_bar_open_ms'])
        for key, row in self.positions.items():
            rows.setdefault(key, dict(row))
        return rows

    def exposure(self, prices, *, ordinary_only=False):
        gross = []
        for row in self.positions.values():
            if ordinary_only and row.get('base_extra'):
                continue
            price = float(prices.get(row['symbol']) or row.get('entry_price') or row.get('limit_price') or 0.)
            # A partial entry's actual position counts once; its unfilled
            # remainder, cancellation and unknown-order records count zero.
            gross.append(float(row.get('quantity') or 0.)*price)
        return math.fsum(gross)

    @staticmethod
    def remaining_entry_notional(row, prices):
        """Single-order fill projection, never a reservation of other orders."""
        remaining = max(0.,float(row['qty'])-float(row.get('accounted_entry_qty') or 0.))
        mark = max(float(row['submitted_limit_price']),
                   float(prices.get(row['symbol']) or row['submitted_limit_price']))
        return remaining*mark

    def reserved_slots(self):
        count = len(self.positions)
        for section in ('dual_slot_locks', 'dual_base_extra_locks'):
            locks = self.ledger.state.setdefault(section, {})
            for key, due in list(locks.items()):
                if due <= time.time():
                    locks.pop(key)
            count += len(locks)
        return count

    def pending_groups(self):
        # An explicitly rotated-out group releases admission capacity while
        # its original exact identities stay tracked. A partly marked pair
        # still counts; other cancels/unknowns retain their original slot.
        return {pending_group_key(row) for row in self.orders.values() if not row.get('signal_follow')
                and not (row.get('rotation_retiring') and row.get('cancel_requested'))}

    def physical_pending_groups(self):
        return {pending_group_key(row) for row in self.orders.values() if not row.get('signal_follow')}

    def rotation_retiring_groups(self):
        return self.physical_pending_groups()-self.pending_groups()

    def rotation_backlog_groups(self):
        # A partly marked pair is not yet credited out of the active limit,
        # but it still consumes one bounded retirement-group credit.
        return {pending_group_key(row) for row in self.orders.values()
                if not row.get('signal_follow') and row.get('rotation_retiring')}

    def follow_count(self):
        return sum(bool(row.get('signal_follow')) for row in self.orders.values())

    def equity(self, prices):
        return float(self.ledger.state['realized_balance']) + math.fsum(
            float(p['quantity'])*(float(prices.get(p['symbol']) or p['entry_price'])-float(p['entry_price']))
            for p in self.positions.values())

    def check_entry(self, candidate, *, prices, prepare, paired=False, ignore_pending_capacity=False):
        """Read-only sizing/risk assessment shared by reservation and diagnostics."""
        symbol, leg, bar_ms = candidate['symbol'], candidate['strategy_leg'], int(candidate['order_bar_open_ms'])
        state = self.ledger.state
        if symbol in state.get('dual_external_flat_seen', {}):
            return dict(ok=False,reason='external_flat_unconfirmed')
        if time.time() < float(state.get('reopen_until_epoch', {}).get(symbol) or 0):
            return dict(ok=False,reason='reopen_cooldown')
        occupied = self.occupied()
        # Do not prune locks from this read-only check.
        slots = self.ordinary_slots()
        extra = bool(candidate.get('base_extra'))
        if extra and (leg != 'BASE' or paired or candidate.get('signal_follow')):
            return dict(ok=False,reason='base_extra_base_only')
        if extra and not self.base_extra_ready(bar_ms):
            return dict(ok=False,reason='base_extra_signal_full_or_unavailable')
        credits = len(self.base_extra_keys()) if extra else 0
        if extra and (credits >= BASE_EXTRA_CAP or slots+credits >= MAX_LEGS+BASE_EXTRA_CAP):
            return dict(ok=False,reason='base_extra_credits_full')
        if not extra and slots >= MAX_LEGS:
            return dict(ok=False,reason='position_slots_full')
        if paired and slots + 2 > MAX_LEGS:
            return dict(ok=False,reason='position_slots_full',required_slots=2,available_slots=MAX_LEGS-slots)
        groups = self.pending_groups()
        if candidate.get('signal_follow') and self.follow_count() >= MAX_FOLLOW_ORDERS:
            return dict(ok=False,reason='follow_orders_full')
        if (not ignore_pending_capacity and not candidate.get('signal_follow')
                and pending_group_key(candidate) not in groups):
            rotation = state.get('dual_pending_rotation')
            reserved = bool(rotation and (rotation['victim'],rotation['victim_bar_open_ms']) not in groups
                and pending_group_key(candidate) != (rotation['challenger'],rotation['order_bar_open_ms']))
            if len(groups)+reserved >= MAX_PENDING_GROUPS:
                return dict(ok=False,reason='rotation_slot_reserved' if reserved else 'pending_groups_full')
        if time.time() < state.get('dual_entry_block_until', {}).get(symbol, 0):
            return dict(ok=False,reason='same_bar_exit_lock')
        if any(r['symbol'] == symbol and r.get('exit_reason') for r in occupied.values()):
            return dict(ok=False,reason='same_symbol_exiting')
        if any(row['strategy_leg'] == 'LEGACY' for row in occupied.values()):
            return dict(ok=False,reason='legacy_exposure')
        # Pending entries do not consume filled-position slots or the BASE
        # sizing ladder. Still reject duplicate/cross-bar legs in either book.
        held = [r for r in occupied.values() if r['symbol'] == symbol]
        if len(held) >= 2:
            return dict(ok=False,reason='same_symbol_two_legs')
        if any(r['entry_bar_open_ms'] != bar_ms for r in held):
            return dict(ok=False,reason='cross_bar_same_symbol')
        if any(r['strategy_leg'] == leg for r in held):
            return dict(ok=False,reason='same_leg_already_occupied')
        weight = (.5 if leg == 'BASE' and (paired or any(r['strategy_leg'] == 'NEW' for r in held))
                  else self.base_extra_weight(bar_ms) if extra else entry_weight(
                      (p for p in self.positions.values() if not p.get('base_extra')),
                      symbol=symbol, leg=leg, bar_ms=bar_ms))
        equity = self.equity(prices)
        if not weight:
            return dict(ok=False,reason='position_weight_zero')
        if not math.isfinite(equity) or equity <= 0:
            return dict(ok=False,reason='equity_invalid')
        prepared = prepare(symbol, float(candidate['limit_price']), equity*weight)
        if not prepared.get('ok'):
            return dict(ok=False,reason='precision_or_minimum',equity=equity,weight=weight,
                        requested_notional=equity*weight,
                        detail=str(prepared.get('reason') or prepared.get('error') or 'sizing failed'))
        quantity, wire_price = float(prepared['qty']), float(prepared['price'])
        mark = max(wire_price, float(prices.get(symbol) or wire_price))
        reserve = quantity*mark
        if not extra and self.exposure(prices, ordinary_only=True)+reserve > GROSS_CAP*equity+1e-10:
            return dict(ok=False,reason='filled_plus_entry_gross_cap',requested=reserve,gross_cap_multiple=GROSS_CAP,
                        available=max(0.,GROSS_CAP*equity-self.exposure(prices, ordinary_only=True)),
                        requested_notional=equity*weight,quantity=quantity,wire_price=wire_price,
                        prepared=prepared,reserve=reserve,equity=equity,weight=weight)
        return dict(ok=True,prepared=prepared,quantity=quantity,wire_price=wire_price,
                    reserve=reserve,equity=equity,weight=weight)

    def rejection_snapshot(self, candidate, *, prices):
        """Capture at failure time, only once per plan/reason; no IDs or writes."""
        check = self.last_entry_check
        def number(value):
            try:
                value = float(value)
                return value if math.isfinite(value) else None
            except (ValueError, TypeError, OverflowError):
                return None
        now = time.time()
        occupied = self.occupied()
        equity, gross = self.equity(prices), self.exposure(prices, ordinary_only=True)
        locks = {str(k):v for k,v in self.ledger.state.get('dual_slot_locks',{}).items() if v > now}
        rows = []
        for key,row in occupied.items():
            rows.append(dict(symbol=row['symbol'],strategy_leg=row['strategy_leg'],
                entry_bar_open_ms=row['entry_bar_open_ms'],client_order_id=key,
                pending=key in self.orders,position=key in self.positions,
                signal_follow=bool(row.get('signal_follow')),
                base_extra=bool(row.get('base_extra')),
                cancel_requested=bool(row.get('cancel_requested')),exit_reason=row.get('exit_reason'),
                entry_ack_observed=bool(row.get('entry_ack_observed')),
                fate_unknown=bool(row.get('fate_unknown')),
                rotation_retiring=bool(row.get('rotation_retiring')),
                last_status=row.get('last_status'),cancel_reason=row.get('cancel_reason'),
                quantity=number(row.get('qty') if key in self.orders else row.get('quantity')),
                entry_price=number(row.get('entry_price')),limit_price=number(row.get('limit_price')),
                mark_price=number(prices.get(row['symbol'])),
                reserved_notional=number(row.get('reserved_notional'))))
        return dict(symbol=candidate['symbol'],strategy_leg=candidate['strategy_leg'],
            order_bar_open_ms=candidate['order_bar_open_ms'],plan_key=candidate['plan_key'],
            limit_price=candidate['limit_price'],reason=check['reason'],
            check_detail={k:v for k,v in check.items() if k not in ('ok','prepared')},
            reserved_slots=(len(self.base_extra_keys()) if candidate.get('base_extra') else self.ordinary_slots()),
            slot_cap=BASE_EXTRA_CAP if candidate.get('base_extra') else MAX_LEGS,
            base_extra=bool(candidate.get('base_extra')),total_actual_exposure=number(self.exposure(prices)),
            position_legs=len(self.positions),pending_groups=len(self.pending_groups()),
            pending_group_cap=MAX_PENDING_GROUPS,
            pending_order_legs=sum(not r.get('signal_follow') for r in self.orders.values()),
            follow_orders=self.follow_count(),follow_order_cap=MAX_FOLLOW_ORDERS,
            occupied_legs=rows,slot_locks=locks,
            realized_balance=number(self.ledger.state['realized_balance']),
            equity=number(equity),gross_reserved=number(gross),gross_cap=number(GROSS_CAP*equity),
            gross_exposure=number(gross),gross_exposure_basis='filled_positions_only',
            available_gross=number(max(0.,GROSS_CAP*equity-gross)),
            requested_notional=number(check.get('requested_notional')),
            prepared_quantity=number(check.get('quantity')),prepared_price=number(check.get('wire_price')),
            quantity_preparation_attempted=check['reason'] in ('precision_or_minimum','filled_plus_entry_gross_cap'),
            gross_cap_multiple=GROSS_CAP,
            external_flat_pending=candidate['symbol'] in self.ledger.state.get('dual_external_flat_seen',{}),
            requested_gross=number(check.get('requested')),
            reopen_until_epoch=self.ledger.state.get('reopen_until_epoch',{}).get(candidate['symbol']),
            entry_block_until_epoch=self.ledger.state.get('dual_entry_block_until',{}).get(candidate['symbol']))

    def reserve(self, candidate, *, prices, prepare):
        """Persist exact quantity/identity; pending orders reserve no gross room."""
        check = self.check_entry(candidate,prices=prices,prepare=prepare)
        self.last_entry_check = check
        if not check['ok']:
            return None
        return self._register_checked(candidate, check)

    def reserve_pair(self, candidates, *, prices, prepare, checks=None):
        """One admission decision, two prepared identities, no singleton fallback."""
        if (len(candidates) != 2 or {r['strategy_leg'] for r in candidates} != {'NEW','BASE'}
                or len({(r['symbol'],r['order_bar_open_ms']) for r in candidates}) != 1):
            raise ValueError('dual pair must share symbol and entry bar')
        checks = (list(checks) if checks is not None else
                  [self.check_entry(r,prices=prices,prepare=prepare,paired=True) for r in candidates])
        if len(checks) != 2:
            raise ValueError('dual pair requires two admission checks')
        # Identity, account/slot locks and valid exchange quantities remain
        # mandatory. Admission/risk is shared: either leg passing admits both.
        blockers = [(r,c) for r,c in zip(candidates,checks)
                    if not c['ok'] and c['reason'] != 'filled_plus_entry_gross_cap']
        if blockers or not any(c['ok'] for c in checks):
            candidate,check = blockers[0] if blockers else (candidates[0],checks[0])
            self.last_entry_check = dict(check,paired_blocking_leg=candidate['strategy_leg'])
            return None
        with self.ledger.batch_saves():
            rows = [self._register_checked(r,c) for r,c in zip(candidates,checks)]
            members = [r['client_order_id'] for r in rows]
            admitted_by = [r['strategy_leg'] for r,c in zip(candidates,checks) if c['ok']]
            for row in rows:
                row.update(pair_members=members,pair_admission='any_leg',pair_admitted_by=admitted_by)
            self.ledger.save()
        return rows

    def _register_checked(self, candidate, check):
        symbol, leg, bar_ms = candidate['symbol'], candidate['strategy_leg'], int(candidate['order_bar_open_ms'])
        prepared, quantity, wire_price = check['prepared'], check['quantity'], check['wire_price']
        reserve, equity, weight = check['reserve'], check['equity'], check['weight']
        cid = self.ledger.reserve_entry_client_id(symbol, bar_ms)
        row = dict(candidate, book_key=cid, client_order_id=cid, order_id='', qty=quantity,
                   submitted_limit_price=wire_price, notional=equity*weight,
                   prepared_qty_text=str(prepared['qty']), prepared_price_text=str(prepared['price']),
                   submitted_notional=quantity*wire_price,
                   reserved_notional=reserve, sizing_equity=equity, sizing_weight=weight,
                   accounted_entry_qty=0., accounted_entry_notional=0.,
                   accounted_entry_fees=0., last_status='SUBMITTING', fate_unknown=False,
                   entry_identity_version=2, placed_at_epoch=time.time())
        self.orders[cid] = row
        self.ledger.register(symbol=symbol, client_order_id=cid, kind='entry',
            limit_price=wire_price, qty=quantity, exit_due_epoch=float(row['exit_due_epoch']))
        self.ledger.intents['c:'+cid]['strategy_leg'] = leg
        self.ledger.save()
        return row
