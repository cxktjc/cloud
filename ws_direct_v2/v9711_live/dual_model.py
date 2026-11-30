"""Independent retained-leg signal book for the delivered dual_final rules.

Each symbol may hold one NEW plus one BASE from the same entry bar. Positions
are keyed by leg identity, never by aggregate exchange symbol. Model fills are
completed-bar confirmations, independent of the executor's actual fills.
"""
from __future__ import annotations

import copy
import math
from pathlib import Path
import time
import uuid

from . import config as cfg
from .contracts import atomic_write_json, read_json

MODEL = 'dual_final_retained_legs_v1'
MAX_LEGS = 4
GROSS_CAP = 3.0
OFFSETS = {'NEW': .025, 'BASE': .03}
FEE = .0005
STOP = .25
TRAIL = .06
TP = .04


def request_weight(used, age):
    if used == 0:
        return .5
    if used == 1:
        return .3 if age < 4 else .5
    return .2 if used == 2 else 0.


def entry_weight(positions, *, symbol, leg, bar_ms):
    rows = list(positions)
    held = [p for p in rows if p['symbol'] == symbol]
    if len(rows) >= MAX_LEGS or len(held) >= 2:
        return 0.
    if held and (any(p['entry_bar_open_ms'] != bar_ms for p in held)
                 or any(p['strategy_leg'] == leg for p in held)):
        return 0.
    if leg == 'NEW' and not held:
        return .5
    if leg == 'BASE' and len(held) == 1 and held[0]['strategy_leg'] == 'NEW':
        return .5
    age = min((bar_ms-p['entry_bar_open_ms'])//cfg.BAR_MS for p in rows) if rows else 0
    return request_weight(len(rows), age)


def open_exit(position, bar_ms, price):
    if not math.isfinite(price) or price <= 0:
        return None
    if position['strategy_leg'] == 'LEGACY':
        return ('LEGACY_TIME', price) if bar_ms >= position['exit_due_ms'] else None
    if price <= position['stop']:
        return 'STOP_GAP_OPEN', price
    age = (bar_ms-position['entry_bar_open_ms'])//cfg.BAR_MS
    if position['strategy_leg'] == 'BASE' and age >= 1:
        return 'BASE_FAST_NEXT_OPEN', price
    if position['floor'] > 0 and price <= position['floor']:
        return 'POLICY_FLOOR_GAP', price
    if age >= 6:
        return 'POLICY_TIME_NEXT_OPEN', price
    if age >= 1 and price >= position['target'] > 0:
        return 'POLICY_TP_GAP_OPEN', price
    return None


def intrabar_exit(position, bar_ms, low, high):
    if position['strategy_leg'] == 'LEGACY':
        return None
    if math.isfinite(low) and low <= position['stop']:
        return 'STOP_LIMIT_INTRABAR', position['stop']
    if position['floor'] > 0 and math.isfinite(low) and low <= position['floor']:
        return 'POLICY_FLOOR_LIMIT', position['floor']
    if (bar_ms > position['entry_bar_open_ms'] and position['target'] > 0
            and math.isfinite(high) and high >= position['target']):
        return 'POLICY_TP_LIMIT', position['target']
    return None


def update_floor(position, bar_ms, high, close):
    if position['strategy_leg'] != 'NEW' or bar_ms < position['entry_bar_open_ms']+cfg.BAR_MS:
        return
    if math.isfinite(high) and high > 0:
        position['peak_high'] = max(position['peak_high'], high)
    if math.isfinite(close) and close > 0:
        position['peak_close'] = max(position['peak_close'], close)
    position['floor'] = max(position['floor'], position['peak_high']*(1-TRAIL))
    position['floor_active_from_ms'] = bar_ms+cfg.BAR_MS


class DualModel:
    def __init__(self, path: Path, *, initial_equity=cfg.EQUITY0, gross_cap=GROSS_CAP):
        self.path = Path(path)
        self.gross_cap = float(gross_cap)
        if not math.isfinite(self.gross_cap) or self.gross_cap <= 0:
            raise ValueError('gross cap must be positive and finite')
        self.state = dict(schema_version=1, model=MODEL, session_id=uuid.uuid4().hex,
            initial_equity=initial_equity, cash=initial_equity, positions={}, recent_trades=[],
            total_entries=0, total_exits=0, fees=0., revision=0,
            blocked_until={}, last_processed_bar_open_ms=None)
        if self.path.exists():
            payload = read_json(self.path)
            if isinstance(payload, dict) and str(payload.get('model', '')).startswith('v9712_previous_close_'):
                self._import_legacy(payload)
            elif not isinstance(payload, dict) or payload.get('model') != MODEL:
                raise RuntimeError('incompatible dual signal book; existing state retained')
            else:
                self.state = payload

    def _import_legacy(self, payload):
        original = self.path.read_bytes()
        backup = self.path.with_name(self.path.name+'.pre_dual_final.bak')
        if backup.exists() and backup.read_bytes() != original:
            raise RuntimeError('dual upgrade backup conflict; original signal book retained')
        if not backup.exists():
            with backup.open('xb') as stream:
                stream.write(original)
                stream.flush()
                __import__('os').fsync(stream.fileno())
        self.state.update(session_id=payload['session_id'], initial_equity=payload['initial_equity'],
            cash=float(payload['realized_balance']),
            last_processed_bar_open_ms=payload.get('last_processed_bar_open_ms'),
            legacy_import=dict(model=payload['model'], backup=str(backup)))
        for symbol, row in payload['positions'].items():
            p = dict(row)
            key = p['position_id']
            due_ms = int(p.get('exit_due_ms') or p['exit_due_epoch']*1000)
            p.update(strategy_leg='LEGACY', entry_fee_deferred=True,
                entry_fee=float(p['quantity'])*float(p['entry_price'])*FEE,
                stop=0., floor=0., target=0., exit_due_ms=due_ms,
                mark_price=p.get('last_close') or p['entry_price'])
            self.positions[key] = p
            self.state['cash'] -= float(p['quantity'])*float(p['entry_price'])
        self.save()

    @property
    def positions(self):
        return self.state['positions']

    def save(self):
        atomic_write_json(self.path, self.state)

    def _close(self, key, bar_ms, price, reason, events):
        pos = self.positions.pop(key)
        fee = pos['quantity']*price*FEE
        if pos.get('entry_fee_deferred'):
            self.state['cash'] -= pos['entry_fee']
            self.state['fees'] += pos['entry_fee']
        self.state['cash'] += pos['quantity']*price-fee
        self.state['fees'] += fee
        record = dict(pos, exit_bar_open_ms=bar_ms, exit_price=price, exit_reason=reason,
            exit_fee=fee, net_pnl=pos['quantity']*(price-pos['entry_price'])-pos['entry_fee']-fee)
        self.state['recent_trades'].append(record)
        self.state['recent_trades'] = self.state['recent_trades'][-200:]
        self.state['total_exits'] += 1
        events.append(dict(record, action='exit'))
        if reason.startswith('STOP') or reason in ('POLICY_FLOOR_LIMIT', 'POLICY_TP_LIMIT'):
            self.state.setdefault('slot_locks', []).append(bar_ms+cfg.BAR_MS)
        # Open exits release capacity before this bar's entries; later intrabar
        # exits are processed after admission and cannot free an earlier slot.
        if reason.startswith('STOP'):
            self.state['blocked_until'][pos['symbol']] = bar_ms+cfg.BAR_MS

    def advance_bar(self, bar_ms, bars, candidates=(), *, entry_ready=True):
        """Replay one completed bar exactly once; all feature inputs are past-only."""
        last = self.state['last_processed_bar_open_ms']
        if last is not None and bar_ms <= last:
            return []
        if last is not None and bar_ms != last+cfg.BAR_MS:
            raise RuntimeError('dual model bar gap requires bounded catch-up; no silent skipped exits')
        original = copy.deepcopy(self.state)
        events = []
        try:
            self.state['slot_locks'] = [due for due in self.state.get('slot_locks', ()) if due > bar_ms]
            for key, pos in list(self.positions.items()):
                bar = bars.get(pos['symbol'])
                if bar is None:
                    raise RuntimeError('missing held-symbol bar; model exits require catch-up')
                pos['mark_price'] = bar.open
                result = open_exit(pos, bar_ms, bar.open)
                if result:
                    self._close(key, bar_ms, result[1], result[0], events)
            equity = self.state['cash'] + sum(p['quantity']*p['mark_price'] for p in self.positions.values())
            if any(p['strategy_leg'] == 'LEGACY' for p in self.positions.values()):
                entry_ready = False
            if not math.isfinite(equity) or equity <= 0:
                entry_ready = False
            for candidate in candidates if entry_ready else ():
                if len(self.positions)+len(self.state['slot_locks']) >= MAX_LEGS:
                    break
                symbol, leg = candidate['symbol'], candidate['strategy_leg']
                bar, limit = bars.get(symbol), float(candidate['limit_price'])
                if (bar is None or not bar.low <= limit <= bar.high
                        or self.state['blocked_until'].get(symbol, 0) > bar_ms):
                    continue
                weight = entry_weight(self.positions.values(), symbol=symbol, leg=leg, bar_ms=bar_ms)
                if not weight:
                    continue
                request = equity*weight
                gross = sum(p['quantity']*p['mark_price'] for p in self.positions.values())
                if request > self.gross_cap*equity-gross+1e-10:
                    continue
                self.state['total_entries'] += 1
                key = f'{self.state["session_id"]}:{symbol}:{bar_ms}:{leg}'
                quantity, fee = request/limit, request*FEE
                pos = dict(candidate, position_id=key, entry_bar_open_ms=bar_ms,
                    entry_price=limit, quantity=quantity, entry_fee=fee, request_weight=weight,
                    sizing_equity=equity, mark_price=limit, stop=limit*(1-STOP),
                    target=limit*(1+TP) if leg == 'NEW' else 0.,
                    floor=0., floor_active_from_ms=bar_ms+cfg.BAR_MS,
                    peak_high=limit, peak_close=limit,
                    exit_due_ms=bar_ms+(6 if leg == 'NEW' else 1)*cfg.BAR_MS)
                pos['exit_due_epoch'] = pos['exit_due_ms']/1000
                self.positions[key] = pos
                self.state['cash'] -= request+fee
                self.state['fees'] += fee
                events.append(dict(pos, action='entry'))
                if bar.low <= pos['stop']:
                    self._close(key, bar_ms, pos['stop'], 'STOP_ENTRY_BAR', events)
            for key, pos in list(self.positions.items()):
                bar = bars.get(pos['symbol'])
                if bar is None:
                    continue
                result = intrabar_exit(pos, bar_ms, bar.low, bar.high)
                if result:
                    self._close(key, bar_ms, result[1], result[0], events)
                    continue
                if pos['strategy_leg'] == 'LEGACY' and bar_ms+cfg.BAR_MS >= pos['exit_due_ms']:
                    self._close(key, bar_ms, bar.close, 'LEGACY_COMPLETED_CLOSE', events)
                    continue
                pos['mark_price'] = bar.close
                update_floor(pos, bar_ms, bar.high, bar.close)
            self.state['last_processed_bar_open_ms'] = int(bar_ms)
            self.state['revision'] += 1
            self.save()
            return events
        except BaseException:
            self.state = original
            raise

    def snapshot(self):
        value = sum(p['quantity']*p['mark_price'] for p in self.positions.values())
        principal = sum(p['quantity']*p['entry_price'] for p in self.positions.values())
        return dict(model=MODEL, session_id=self.state['session_id'], revision=self.state['revision'],
            positions=copy.deepcopy(self.positions), realized_balance=self.state['cash']+principal,
            equity=self.state['cash']+value, initial_equity=self.state['initial_equity'],
            total_entries=self.state['total_entries'], total_exits=self.state['total_exits'],
            last_processed_bar_open_ms=self.state['last_processed_bar_open_ms'],
            max_position_legs=MAX_LEGS, gross_cap=self.gross_cap)
