"""Shared immutable send permission for synchronous and worker execution."""
from .. import config as cfg
from .submit_errors import EntrySendGateRejection
from .dual_book import MAX_PENDING_GROUPS, MAX_FOLLOW_ORDERS
from ..dual_model import MAX_LEGS


def check_dual_gate(gate, symbol, cid, bar_ms, *, now):
    if not gate.get('dual_contract'):
        return False
    row = gate.get('dual_entries', {}).get(cid)
    if row is None or not isinstance(bar_ms, int):
        raise EntrySendGateRejection('dual_entry_gate_changed')
    following = bool(row and row.get('signal_follow'))
    extra = bool(row.get('base_extra'))
    if extra:
        signal = gate.get('base_extra_signal') or {}
        if (following or row.get('strategy_leg') != 'BASE' or not gate.get('base_extra_ok')
                or cid not in gate.get('base_extra_keys', ())
                or len(gate.get('base_extra_keys', ())) > 2
                or not signal.get('ready') or signal.get('bar') != bar_ms
                or now > signal.get('expires', 0)):
            raise EntrySendGateRejection('base_extra_gate_changed')
    if (not following and row.get('symbol') == symbol and row.get('bar_ms') == bar_ms
            and now*1000 >= bar_ms+cfg.BAR_MS):
        raise EntrySendGateRejection('entry_bar_ended_at_send')
    active = (bar_ms+cfg.BAR_MS <= now*1000 < float(row.get('exit_due_epoch') or 0)*1000
              if following else bar_ms <= now*1000 < bar_ms+cfg.BAR_MS)
    if (not gate.get('ready')
            or row.get('symbol') != symbol or row.get('bar_ms') != bar_ms
            or cid not in gate.get('allowed', ())
            or not active
            or now > gate.get('expires', 0)
            or not extra and gate.get('reserved_legs', MAX_LEGS) >= MAX_LEGS
            or gate.get('pending_group_count', MAX_PENDING_GROUPS+1) > MAX_PENDING_GROUPS
            or gate.get('follow_order_count', MAX_FOLLOW_ORDERS+1) > MAX_FOLLOW_ORDERS
            or not (gate.get('base_extra_ok') if extra else gate.get('capacity_ok'))):
        raise EntrySendGateRejection('dual_entry_gate_changed')
    return following
