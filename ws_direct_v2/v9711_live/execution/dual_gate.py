"""Shared immutable send permission for synchronous and worker execution."""
from .. import config as cfg
from .submit_errors import EntrySendGateRejection


def check_dual_gate(gate, symbol, cid, bar_ms, *, now):
    if not gate.get('dual_contract'):
        return
    row = gate.get('dual_entries', {}).get(cid)
    if (not gate.get('ready') or row is None
            or row.get('symbol') != symbol or row.get('bar_ms') != bar_ms
            or cid not in gate.get('allowed', ())
            or not bar_ms <= now*1000 < bar_ms+cfg.BAR_MS
            or now > gate.get('expires', 0)
            or now > gate.get('account_deadline', 0)
            or gate.get('reserved_legs', 5) > 4
            or not gate.get('capacity_ok')):
        raise EntrySendGateRejection('dual_entry_gate_changed')
