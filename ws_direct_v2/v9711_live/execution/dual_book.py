"""Per-leg exact execution ownership and conservative paired reservations."""
from __future__ import annotations

import copy
import math
import time

from .. import config as cfg
from ..dual_model import MAX_LEGS, GROSS_CAP, entry_weight


class DualBook:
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

    def exposure(self, prices):
        gross = 0.
        for key, row in self.occupied().items():
            price = float(prices.get(row['symbol']) or row.get('entry_price') or row.get('limit_price') or 0.)
            if key in self.orders:
                # Include the entire outstanding entry reservation, including
                # already-filled units. Cancel requests do not release it.
                gross += max(float(row.get('qty') or 0.)*price, float(row.get('reserved_notional') or 0.))
            else:
                gross += float(row.get('quantity') or 0.)*price
        return gross

    def reserved_slots(self):
        locks = self.ledger.state.setdefault('dual_slot_locks', {})
        for key, due in list(locks.items()):
            if due <= time.time():
                locks.pop(key)
        return len(self.occupied())+len(locks)

    def equity(self, prices):
        return float(self.ledger.state['realized_balance']) + math.fsum(
            float(p['quantity'])*(float(prices.get(p['symbol']) or p['entry_price'])-float(p['entry_price']))
            for p in self.positions.values())

    def check_entry(self, candidate, *, prices, prepare):
        """Read-only sizing/risk assessment shared by reservation and diagnostics."""
        symbol, leg, bar_ms = candidate['symbol'], candidate['strategy_leg'], int(candidate['order_bar_open_ms'])
        state = self.ledger.state
        if symbol in state.get('dual_external_flat_seen', {}):
            return dict(ok=False,reason='external_flat_unconfirmed')
        if time.time() < float(state.get('reopen_until_epoch', {}).get(symbol) or 0):
            return dict(ok=False,reason='reopen_cooldown')
        occupied = self.occupied()
        # Do not prune locks from this read-only check.
        slots = len(occupied)+sum(due > time.time() for due in state.get('dual_slot_locks', {}).values())
        if slots >= MAX_LEGS:
            return dict(ok=False,reason='four_slots_reserved')
        if time.time() < state.get('dual_entry_block_until', {}).get(symbol, 0):
            return dict(ok=False,reason='same_bar_exit_lock')
        if any(r['symbol'] == symbol and r.get('exit_reason') for r in occupied.values()):
            return dict(ok=False,reason='same_symbol_exiting')
        if any(row['strategy_leg'] == 'LEGACY' for row in occupied.values()):
            return dict(ok=False,reason='legacy_exposure')
        weight = entry_weight(occupied.values(), symbol=symbol, leg=leg, bar_ms=bar_ms)
        equity = self.equity(prices)
        if not weight:
            return dict(ok=False,reason='leg_or_position_weight_blocked')
        if not math.isfinite(equity) or equity <= 0:
            return dict(ok=False,reason='equity_invalid')
        prepared = prepare(symbol, float(candidate['limit_price']), equity*weight)
        if not prepared.get('ok'):
            return dict(ok=False,reason='precision_or_minimum',detail=str(prepared.get('reason') or prepared.get('error') or 'sizing failed'))
        quantity, wire_price = float(prepared['qty']), float(prepared['price'])
        mark = max(wire_price, float(prices.get(symbol) or wire_price))
        reserve = quantity*mark
        if self.exposure(prices)+reserve > GROSS_CAP*equity+1e-10:
            return dict(ok=False,reason='gross_cap_1p6',requested=reserve,
                        available=max(0.,GROSS_CAP*equity-self.exposure(prices)))
        return dict(ok=True,prepared=prepared,quantity=quantity,wire_price=wire_price,
                    reserve=reserve,equity=equity,weight=weight)

    def reserve(self, candidate, *, prices, prepare):
        """Full preflight quantity and minimum uplift must fit before any send."""
        check = self.check_entry(candidate,prices=prices,prepare=prepare)
        self.last_entry_check = check
        if not check['ok']:
            return None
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
