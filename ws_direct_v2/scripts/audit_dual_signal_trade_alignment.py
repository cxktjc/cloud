"""Read-only correlation of dual Signal model legs and exact Trade ledger legs."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path


def utc_ms(value):
    if value is None:
        return None
    return datetime.fromtimestamp(int(value) / 1000, timezone.utc).isoformat(timespec='seconds')


def load_state(path):
    payload = json.loads(Path(path).read_text(encoding='utf-8'))
    return payload.get('state', payload)


def leg_key(row, *, signal=False):
    bar = row.get('entry_bar_open_ms')
    if bar is None:
        bar = row.get('order_bar_open_ms')
    return row.get('symbol'), row.get('strategy_leg'), int(bar or 0)


def compact(row, *, signal=False):
    if signal:
        return dict(symbol=row.get('symbol'), leg=row.get('strategy_leg'),
                    entry_bar=utc_ms(row.get('entry_bar_open_ms')),
                    entry_price=row.get('entry_price'), quantity=row.get('quantity'),
                    exit_bar=utc_ms(row.get('exit_bar_open_ms')),
                    exit_price=row.get('exit_price'), exit_reason=row.get('exit_reason'),
                    net_pnl=row.get('net_pnl'), position_id=row.get('position_id'))
    return dict(symbol=row.get('symbol'), leg=row.get('strategy_leg'),
                entry_bar=utc_ms(row.get('entry_bar_open_ms') or row.get('order_bar_open_ms')),
                entry_price=row.get('entry_price'), quantity=row.get('quantity'),
                entry_cid=row.get('entry_client_order_id') or row.get('client_order_id'),
                entry_status=row.get('last_status'), entry_filled=row.get('accounted_entry_qty'),
                exit_reason=row.get('exit_reason'), close_cid=row.get('close_client_order_id'),
                close_status=row.get('close_status'))


def trade_entry_cids(trade, key):
    """Return exact entry CIDs recorded for a symbol/bar/leg outcome key."""
    symbol, leg, bar_ms = key
    plan_key = f'{symbol}:{bar_ms}:{leg}'
    outcome = (trade.get('dual_entry_outcomes') or {}).get(plan_key) or {}
    cid = outcome.get('cid')
    return {cid} if cid else set()


def outcome_key(plan_key):
    try:
        symbol, bar_ms, leg = plan_key.rsplit(':', 2)
        return symbol, leg, int(bar_ms)
    except (AttributeError, TypeError, ValueError):
        return None


def compare(signal, trade, symbols=None):
    symbols = {s.upper() for s in symbols} if symbols else None
    signal_positions = signal.get('positions') or {}
    signal_trades = signal.get('recent_trades') or []
    trade_positions = trade.get('owned_positions') or {}
    trade_orders = trade.get('tracked_orders') or {}
    trade_closes = trade.get('dual_close_history') or {}
    signal_open = {leg_key(row): row for row in signal_positions.values()
                   if not symbols or row.get('symbol', '').upper() in symbols}
    signal_closed = {}
    for row in signal_trades:
        if symbols and row.get('symbol', '').upper() not in symbols:
            continue
        signal_closed.setdefault(leg_key(row), []).append(row)
    trade_open = {leg_key(row): row for row in trade_positions.values()
                  if not symbols or row.get('symbol', '').upper() in symbols}
    trade_entry_outcomes = trade.get('dual_entry_outcomes') or {}
    outcome_keys = {key for raw in trade_entry_outcomes
                    if (key := outcome_key(raw)) is not None
                    and (not symbols or key[0].upper() in symbols)}

    print('SIGNAL_OPEN')
    for key, row in sorted(signal_open.items()):
        print(json.dumps(compact(row, signal=True), ensure_ascii=False))
    print('TRADE_OPEN')
    for key, row in sorted(trade_open.items()):
        print(json.dumps(compact(row), ensure_ascii=False))
    print('ALIGNMENT')
    all_keys = set(signal_open) | set(trade_open) | set(signal_closed) | outcome_keys
    for key in sorted(all_keys):
        srow, trow = signal_open.get(key), trade_open.get(key)
        if srow and trow:
            status = 'both_open'
        elif srow:
            status = 'signal_only_open'
        elif trow:
            status = 'trade_only_open'
        else:
            signal_closed_rows = signal_closed.get(key, ())
            trade_closed_rows = [row for row in trade_closes.values()
                if row.get('entry_client_order_id') in trade_entry_cids(trade, key)]
            outcome = trade_entry_outcomes.get(f'{key[0]}:{key[2]}:{key[1]}')
            if signal_closed_rows and trade_closed_rows:
                status = 'both_closed'
            elif signal_closed_rows and outcome:
                status = 'signal_closed_trade_no_position'
            elif signal_closed_rows:
                status = 'signal_closed_trade_unmatched'
            elif trade_closed_rows:
                status = 'trade_closed_signal_unmatched'
            else:
                status = 'trade_entry_record_only'
        entry_cids = trade_entry_cids(trade, key)
        related_closes = [row for row in trade_closes.values()
                          if row.get('entry_client_order_id') in entry_cids]
        outcome = trade_entry_outcomes.get(f'{key[0]}:{key[2]}:{key[1]}')
        print(json.dumps(dict(key=dict(symbol=key[0], leg=key[1], entry_bar=utc_ms(key[2])),
            status=status,
            signal_exit_history=[compact(row, signal=True) for row in signal_closed.get(key, ())],
            trade_position=compact(trow) if trow else None,
            trade_entry_outcome=outcome,
            trade_close_match=('exact_entry_cid' if related_closes else
                               'entry_cid_has_no_retained_close_record' if entry_cids else
                               'no_matching_entry_cid'),
            trade_exact_close_history=[{k: row.get(k) for k in (
                'client_order_id', 'entry_client_order_id', 'quantity', 'average_price',
                'reason', 'terminal_status', 'terminal_epoch')} for row in related_closes],
            trade_open_positions_for_symbol=[compact(row) for row in trade_open.values()
                if row.get('symbol') == key[0]],
            trade_order_records=[compact(row) for row in trade_orders.values()
                if leg_key(row) == key]), ensure_ascii=False, separators=(',', ':')))


def main():
    from v9711_live import config as cfg

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, default=cfg.STATE_DIR)
    parser.add_argument('--signal-book', type=Path)
    parser.add_argument('--symbols', nargs='*', help='Optional symbols, e.g. BRUSDT 龙虾USDT DOSUSDT')
    args = parser.parse_args()
    signal_path = args.signal_book or args.state_dir / cfg.SIGNAL_BOOK_FILENAME
    trade_path = args.state_dir / cfg.EXECUTION_LEDGER_FILE.name
    compare(load_state(signal_path), load_state(trade_path), args.symbols)


if __name__ == '__main__':
    main()
