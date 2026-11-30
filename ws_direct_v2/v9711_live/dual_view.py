"""Bounded per-leg signal/trade display, independent of execution ownership."""
from datetime import datetime, timezone
import time


class DualView:
    min_refresh_seconds = 3.

    def __init__(self, component):
        self.component = component
        self.last_render = float('-inf')

    def format(self, fields):
        stamp = datetime.fromtimestamp(fields.get('updated_at_epoch') or time.time(), timezone.utc).isoformat(timespec='seconds')
        positions, orders = fields.get('positions', {}), fields.get('open_orders', {})
        lines = [f'v9711 v2 DUAL {self.component}  {stamp}',
            f'状态={fields.get("readiness", "-")}  持仓腿={len(positions)}/4  '
            f'挂单={len(orders)}  持仓及挂单预留={fields.get("reserved_legs", len(positions))}/4  '
            f'已实现资金={fields.get("realized_balance", 0):.6f}  权益={fields.get("equity", 0):.6f}  入场敞口上限=1.6x']
        for row in list(positions.values())[:4]:
            lines.append(f'  {row["symbol"]} {row["strategy_leg"]}  qty={row["quantity"]:.8g} '
                f'入场={row["entry_price"]:.8g}  止损={row.get("stop", 0):.8g} '
                f'止盈={row.get("target", 0):.8g}  跟踪线={row.get("floor", 0):.8g} '
                f'平仓={row.get("close_status") or row.get("exit_reason") or "等待触发"}')
        for row in list(orders.values())[:4]:
            lines.append(f'  挂单 {row["symbol"]} {row["strategy_leg"]}  价格={row["limit_price"]:.8g} '
                f'状态={row.get("last_status", "-")}  CID={row["client_order_id"]}')
        signal = fields.get('signal_portfolio') or {}
        if signal:
            lines.append(f'信号模型：持仓腿={len(signal.get("positions", {}))}/4  权益={signal.get("equity", 0):.6f}')
        latency = fields.get('entry_latency') or {}
        if latency.get('samples'):
            lines.append(f'报价到发送 P95={latency.get("p95_ms", "-")}ms  最大={latency.get("max_ms", "-")}ms')
        if fields.get('warmup_error'):
            lines.append('warmup: '+str(fields['warmup_error']))
        if fields.get('external_flat_pending'):
            lines.append('外部平仓待核对: '+str(fields['external_flat_pending']))
        for row in (fields.get('ws_direct') or {}).get('recent_errors', ())[-6:]:
            lines.append(f'WS {row.get("source")} group={row.get("group")} '
                         f'次数={row.get("count")} {row.get("error")}')
        return '\n'.join(lines)

    def render(self, *, force=False, **fields):
        now = time.monotonic()
        if not force and now-self.last_render < self.min_refresh_seconds:
            return False
        self.last_render = now
        print(self.format(fields), flush=True)
        return True
