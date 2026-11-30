"""Read-only adapters for the original full terminal panels."""
from datetime import datetime, timezone
import math

from . import config as cfg
from .terminal_view import latest_completed_positions


def leg_label(row):
    return str(row.get('symbol') or '') + (f'[{row["strategy_leg"]}]' if row.get('strategy_leg') else '')


def model_trade_rows(rows):
    opened = {'STOP_GAP_OPEN', 'BASE_FAST_NEXT_OPEN', 'POLICY_FLOOR_GAP',
              'POLICY_TIME_NEXT_OPEN', 'POLICY_TP_GAP_OPEN', 'LEGACY_TIME'}
    return [dict(r, entry_available_ms=r['entry_bar_open_ms']+cfg.BAR_MS,
        exit_available_ms=r['exit_bar_open_ms']+(0 if r.get('exit_reason') in opened else cfg.BAR_MS),
        pnl=r['net_pnl']) for r in rows]


def nearest_lines(templates, prices, *, limit=3):
    ranked = []
    for row in templates:
        price = prices.get(row['symbol'])
        target = float(row['limit_price'])
        if price is None or not math.isfinite(price) or price <= 0 or target <= 0:
            continue
        gap = (price-target)/target
        ranked.append((abs(gap), row['symbol'], row['strategy_leg'], gap, price, target))
    ranked.sort()
    lines = [f'最近3候选（tick镜像仅供展示）: candidates={len(templates)} 有价={len(ranked)}']
    for _,symbol,leg,gap,price,target in ranked[:limit]:
        lines.append(f'  {symbol}[{leg}] 当前={price:.10g} 挂单={target:.10g} 距离={gap:+.4%}')
    if not ranked:
        lines.append('  等待有效本地报价；不影响原有信号/Trade准入判断')
    return '\n'.join(lines)


def signal_fields(payload, state, prices, *, price_sequence, previous_plans, totals):
    portfolio = dict(payload['portfolio'])
    initial = portfolio['initial_equity']
    realized = portfolio['realized_balance']-initial
    unrealized = portfolio['equity']-portfolio['realized_balance']
    positions = {leg_label(r):dict(r) for r in portfolio['positions'].values()}
    templates = payload['candidate_templates']
    plans = {r['plan_key'] for r in templates}
    changed = payload['bar_open_ms'] != totals.get('bar_ms')
    if changed:
        totals.update(bar_ms=payload['bar_open_ms'], place=0, cancel=0)
    placed, removed = len(plans-previous_plans), len(previous_plans-plans)
    totals['place'] += placed
    totals['cancel'] += removed
    totals['total_place'] = totals.get('total_place',0)+placed
    totals['total_cancel'] = totals.get('total_cancel',0)+removed
    if changed:
        totals['bars'] = totals.get('bars',0)+1
    recent = portfolio.get('recent_trades') or []
    all_entries = list(portfolio['positions'].values())+recent
    last = portfolio['last_processed_bar_open_ms']
    stats = dict(bar_open_ms=payload['bar_open_ms'], candidates=len(templates),
        near_place_candidates=0, place=totals['place'], keep=len(plans & previous_plans),
        cancel=totals['cancel'], touched_limit=0, stale_price_symbols=0,
        signal_entries=sum(r['entry_bar_open_ms']==last for r in all_entries),
        signal_exits=sum(r.get('exit_bar_open_ms')==last for r in recent))
    portfolio.update(positions=positions,start_bar_open_ms=state.get('dual_effective_bar_open_ms'),
        cumulative_pnl=realized,current_unrealized_pnl=unrealized,total_pnl=realized+unrealized,
        return_pct=100*(realized+unrealized)/initial if initial else 0,
        notional_per_order=portfolio['equity']*.5,pending_exit_price_symbols=[],stale_mark_symbols=[],
        ready=payload['signal_ready'])
    stamp = payload['bar_open_ms']
    return dict(dual_mode=True,clock_utc=datetime.fromtimestamp(payload['generated_at_epoch'],timezone.utc).isoformat(timespec='seconds'),
        status_line=payload['readiness_reason'],bar_open_ms=stamp,bar_available_ms=stamp+cfg.BAR_MS if stamp else 0,
        reference_bar_open_ms=stamp-cfg.BAR_MS if stamp else 0,reference_bar_available_ms=stamp,
        price_sequence=price_sequence,portfolio=portfolio,
        desired={leg_label(r):dict(r) for r in templates},bar_stats=stats,
        total_place=totals['total_place'],total_cancel=totals['total_cancel'],total_bars=totals.get('bars',0),
        total_price_updates=0,total_evaluations=0,recent_decisions=[],
        nearest_candidates_line=nearest_lines(templates,prices),last_completed_positions=latest_completed_positions(recent),
        price_reference=payload['price_reference'],dual_warmup=payload.get('dual_warmup'),
        warmup_error=payload.get('warmup_error'),warmup_file=payload['warmup_file'])
