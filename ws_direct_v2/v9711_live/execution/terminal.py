"""Trade-side terminal display: actual fills/PnL versus signal model.

Only changed content redraws the terminal. All values are computed by
``execution.stats`` from execution-owned state and signal-owned snapshots.
"""
from __future__ import annotations

import json
import logging
import math
import os
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Mapping

from .. import config as cfg
from .entry_diagnostics import LABELS, REASONS, unfilled_diagnosis
from .dual_diagnostics import pair_lines, rotation_lines, rotation_blocker_text, RISK_LABELS


def entry_error_line(row):
    category = LABELS.get(row.get('submit_error_category'), '异常来源未确定')
    reason = REASONS.get(row.get('submit_error_reason'))
    code = row.get('submit_error_code')
    return (f'{category}' + (f'（{reason}）' if reason else '')
            + (f' code={code}' if code is not None else '') + f'：{row["submit_error"]}')


ENTRY_END_REASONS = {'order_bar_expired': '入场bar结束', 'entry_gap_too_far': '距离超过撤单门槛',
                     'replaced_by_closer': '被更近候选替换', 'position_capacity_full': '持仓容量已满',
                     'position_capacity_full_cancel_all': '持仓容量已满', 'order_plan_changed': 'Signal计划变化',
                     'already_held': '同币已有持仓', 'pending_order_overflow': '普通挂单超额',
                     'position_count_sizing_changed': '持仓数变化，资金档位调整',
                     'position_cap_reached': '实际持仓或退出锁达到4仓限制',
                     'actual_gross_cap_reached': '实际持仓敞口已达到3倍权益',
                     'signal_follow_ended_or_due': 'Signal该腿已结束、到期或补挂名额超额',
                     'dual_signal_invalid': 'Signal文件无效或已过期',
                     'dual_signal_not_ready': 'Signal暂未就绪',
                     'dual_plan_withdrawn': 'Signal撤回或变更本bar该腿计划',
                     'signal_follow_due': '补挂到达该腿原定退出时间',
                     'signal_follow_target_ended': '有效Signal中已无该笔持仓目标',
                     'signal_follow_target_changed': 'Signal目标的身份、入场bar或限价变化',
                     'signal_follow_overflow': '独立补挂委托超过3张',
                     'signal_follow_ended': 'signal持仓结束'}


class MarketConsoleFilter(logging.Filter):
    """Collector chatter stays in trade.log; sticky errors live in the panel."""
    def filter(self, record):
        return not (record.name == 'v9711.ticker_ws' or record.name.startswith('v9711.ticker_ws.'))


def iso(ms: Any) -> str:
    value = 0.0
    try:
        value = float(ms)
    except (TypeError, ValueError):
        return '-'
    if not value:
        return '-'
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).isoformat(timespec='seconds')


def iso_ms(ms: Any) -> str:
    if not ms:
        return '未记录'
    return datetime.fromtimestamp(float(ms)/1000, tz=timezone.utc).isoformat(timespec='milliseconds')


def number(value, *, percent=False):
    try:
        value = float(value)
        if math.isfinite(value) and (percent or value > 0):
            return f'{value:+.4%}' if percent else f'{value:.10g}'
    except (TypeError, ValueError, OverflowError):
        pass
    return '未记录'


def market_load_lines(ws):
    """Show each source's rate and its sampling interval independently."""
    sources = ws.get('market_load_sources') or {}
    windows = [row.get('rate_window_seconds', 0.) for row in sources.values()
               if isinstance(row.get('rate_window_seconds'), (int, float))
               and row.get('rate_window_seconds', 0.) > 0]
    if windows:
        low, high = min(windows), max(windows)
        interval = f'最近{low:.1f}秒' if high-low < .2 else f'最近{low:.1f}至{high:.1f}秒'
    else:
        interval = '采样窗口未就绪'
    names = {'tick':'tick', 'depth5':'depth5', 'bookTicker':'bookTicker'}
    flows = []
    for source in ('tick', 'depth5', 'bookTicker'):
        row = sources.get(source)
        if row is None:
            continue
        flows.append(f'{names[source]} 进缓存={row.get("receive_per_second",0):.0f}/s '
            f'入队={row.get("enqueue_per_second",0):.0f}/s '
            f'评估={row.get("decide_per_second",0):.0f}/s '
            f'同价跳过={row.get("unchanged_per_second",0):.0f}/s '
            f'远价短路={row.get("screened_far_per_second",0):.0f}/s '
            f'源龄仅诊断>150ms={row.get("source_age_observed_per_second",0):.0f}/s')
    details = []
    for source, load in (ws.get('ws_load') or {}).items():
        if not load:
            continue
        stages = load['sample_ms']
        rates = load['frames_per_s']
        segments = ' '.join(f'{label}={stages[key]["p99"]:.2f}' if key in stages else f'{label}=-'
                            for key, label in [('T_E','T→E'), ('E_recv','E→收报'), ('recv_parse','收报→解析'),
                                               ('parse_enqueue','解析→入队'), ('enqueue_owner','入队→审核')])
        details.append(f'{source} 直连抽样P99(ms) {segments} 最忙组={max(rates.values(), default=0):g}帧/s '
                       f'已迁移={load["moves"]} 超时={load["timeouts"]} 迁移中={load["moving"] or "-"}')
        if load['slow_ms']:
            symbol, group, event, *times = load['slow_ms'][-1]
            details.append(f'  最近慢报 {symbol} 组={group} E={iso_ms(event)} '
                           f'上述五段及收报→审核(ms)={" / ".join("-" if v is None else str(v) for v in times)}')
    return [
        f'行情处理（{interval}）: '+'；'.join(flows),
        f'行情队列: 当前={ws.get("queue", 0)} 峰值={ws.get("queue_peak", 0)} '
        f'过载丢弃={ws.get("discarded_per_second", 0):.0f}/s '
        f'WS每连接接收缓冲上限={ws.get("ws_receive_max_queue", "-")}帧；价格时龄仅诊断，不作准入门槛。',
    ] + details

def entry_timing_lines(timing):
    timing = timing or {}
    cross_symbol = bool(timing.get('trigger_symbol') and timing['trigger_symbol'] != timing.get('symbol'))
    line = (f'      首次下单={iso_ms(timing.get("send_epoch_ms"))} '
            f'收到行情={iso_ms(timing.get("received_epoch_ms"))} '
            f'来源={timing.get("quote_source", "未记录")} '
            f'通道={timing.get("transport", "未记录")} '
            f'行情时间={iso_ms(timing.get("exchange_time_ms"))}')
    labels = (('queue_wait', '入队→出队'), ('dequeued_to_callbacks_done', '出队→回执处理完'),
              ('callbacks_done_to_signal_loaded', '回执→Signal刷新'),
              ('signal_loaded_to_decision', 'Signal刷新→准入判断'),
              ('decision_to_registered', '判断→登记'),
              ('registered_to_worker', '登记→线程'), ('worker_to_durable', '等待落盘'),
              ('durable_to_send', '落盘后→发送'), ('worker_to_send', '线程→发送'),
              ('send_to_response', '发送→回包'), ('response_to_owner', '回包→主线程确认'))
    delays = timing.get('latencies_ms') or {}
    if 'write_started_to_persisted' in delays:
        labels = (('queue_wait', '入队→出队'), ('dequeued_to_callbacks_done', '出队→回执处理完'),
                  ('callbacks_done_to_signal_loaded', '回执→Signal刷新'),
                  ('signal_loaded_to_decision', 'Signal刷新→准入判断'),
                  ('decision_to_registered', '判断→登记'),
                  ('registered_to_write_started', '登记→开始保存'), ('write_started_to_persisted', '保存'),
                  ('persisted_to_durable', '保存后→线程'), ('durable_to_send', '线程→发送'),
                  ('send_to_response', '发送→回包'), ('response_to_owner', '回包→主线程确认'))
        if 'journal_submitted_to_write_started' in delays:
            labels = (*labels[:2], ('registered_to_journal_submitted', '登记→提交保存'),
                      ('journal_submitted_to_write_started', '保存队列等待'), *labels[3:])
    details = ' '.join(f'{label}={delays[key]:.3f}ms' for key, label in labels if key in delays
                      and (key != 'worker_to_send' or 'durable_to_send' not in delays))
    if cross_symbol:
        line = line.replace('收到行情=', '本币报价接收=')
        details = details.replace('收行情→判断=', '本币报价→判断=')
    stages = (f'      该单登记={iso_ms(timing.get("registered_epoch_ms"))} '
              +(f'落盘完成={iso_ms(timing.get("persisted_epoch_ms") or timing["durable_epoch_ms"])} '
                if timing.get('persisted_epoch_ms') or timing.get('durable_epoch_ms') else '')
              +f'回包={iso_ms(timing.get("response_epoch_ms"))} '
              f'主线程确认={iso_ms(timing.get("owner_ack_epoch_ms"))}')
    extra = ' '.join(f'{label}={delays[key]:.3f}ms' for key, label in (
        ('queue_wait', '触发行情→出队'), ('dequeued_to_decision', '出队→选中'),
        ('opportunity_retained_wait', '机会检查后保留等待'),
        ('opportunity_attempt_to_send', '本次机会检查→发送'),
        ('trigger_to_send', '触发行情→发送'), ('quote_to_send', '依据报价→发送')) if key in delays)
    trigger = (f'触发={timing["trigger_symbol"]}/{timing.get("trigger_source")} '
               if timing.get('trigger_symbol') else '')
    if cross_symbol:
        extra = extra.replace('触发行情', '唤醒行情')
        trigger = f'评估唤醒={timing["trigger_symbol"]}/{timing.get("trigger_source")} '
    quote_lines = []
    if timing and ('order_limit_price' in timing or 'trigger_price' in timing):
        trigger_gap = number(timing.get('trigger_gap'), percent=True)
        quote_lines = [f'      报价与挂单: {trigger}触发价={number(timing.get("trigger_price"))} '
                       f'挂单价={number(timing.get("order_limit_price"))} 触发价差={trigger_gap} '
                       f'准入价={number(timing.get("admission_price"))} '
                       f'准入价差={number(timing.get("admission_gap"), percent=True)}']
        if cross_symbol:
            quote_lines = [f'      报价与挂单: 币对={timing.get("symbol")} '
                           f'本币准入价={number(timing.get("admission_price"))} '
                           f'挂单价={number(timing.get("order_limit_price"))} '
                           f'准入价差={number(timing.get("admission_gap"), percent=True)}',
                           f'      {trigger}唤醒价={number(timing.get("trigger_price"))} '
                           '（跨币仅唤醒评估，不参与本币比价）']
        if 'quote_age_at_wake' in delays:
            quote_lines.append(f'      本币报价在唤醒时已存在={delays["quote_age_at_wake"]:.3f}ms（报价年龄，非排队耗时）')
    # Exchange and host wall clocks may differ. Queue residence uses the
    # local monotonic trigger stamps, even when admission uses a later quote.
    for label, exchange, event_key, received in (
            ('触发事件', 'trigger_exchange_time_ms', 'trigger_event_time_ms', 'event_received_epoch_ms'),
            ('依据报价', 'exchange_time_ms', 'event_time_ms', 'received_epoch_ms')):
        sent, local = timing.get(exchange), timing.get(received)
        if isinstance(sent, (int, float)) and isinstance(local, (int, float)) and sent > 0 and local > 0:
            event = timing.get(event_key)
            if isinstance(event,(int,float)) and event > 0:
                quote_lines.append(f'      {label}: 交易所T={iso_ms(sent)} 事件E={iso_ms(event)} '
                    f'应用取报={iso_ms(local)} T→E={event-sent:+.3f}ms E→应用取报={local-event:+.3f}ms'
                    '（后段含链路、接收缓冲、调度及跨机时钟差）')
            else:
                quote_lines.append(f'      {label}: 交易所={iso_ms(sent)} 本机接收={iso_ms(local)} '
                    f'两端时钟差值={local-sent:+.3f}ms（历史缺E，不能单独归因网络）')
    for source, evidence in (timing.get('source_clocks_at_registration') or {}).items():
        age = evidence.get('last_message_age_ms')
        if age is not None:
            quote_lines.append(f'      登记时{source}: 最近收报距今={age:.3f}ms '
                f'收报时源龄={evidence.get("last_message_source_age_ms",0):.3f}ms '
                f'状态={evidence.get("reason")} 处理={evidence.get("last_message_outcome")}')
    if 'queue_wait' in delays:
        queue_label = '接收→首次机会检查' if timing.get('opportunity_first_owner_epoch_ms') else '触发事件接收→出队'
        quote_lines.append(f'      本机{queue_label}={delays["queue_wait"]:.3f}ms '
                           '（单调时钟，不含交易所传输）')
    save_parts = ' '.join(f'{label}={delays[key]:.3f}ms' for key, label in (
        ('journal_prepare', '准备'), ('journal_write', '写入'),
        ('journal_sync', '同步'), ('journal_receipt', '回执')) if key in delays)
    checks = {'touch_preserved': '本bar真实触价已记录，按原限价发单；未用旧报价覆盖当前价',
              'vacancy_preserved': '普通补空位沿用首次准入和原限价，来源有效，不因反弹拦截',
              'vacancy_source_unavailable': '普通补空位来源失效，暂不发送',
              'near_skipped': '准入距离≤1.5%，免二次行情检查',
              'follow_skipped': '补挂单沿用原规则',
              'paired_leg_passed': '同组另一腿通过，双腿共用准入',
              'far_passed': '距离换单/远价单二次行情检查通过',
              'far_rejected': '距离换单/远价单二次行情检查拒绝'}
    check = timing.get('entry_send_check')
    check_lines = [f'      发送检查: {checks.get(check, check)}'] if check else []
    if burst := timing.get('rapid_drop'):
        quote_lines.append(f'      急跌准入 延迟={burst["delay_ms"]:.2f}ms 同币均值={burst["average_ms"]:.2f}ms '
                           f'跌幅={burst["drop"]:.4%} 聚合成交={burst["prints"]} 连续主动卖={burst["consecutive_sells"]} '
                           f'主动卖量/总量={burst["sell_qty"]:g}/{burst["total_qty"]:g}')
    if timing.get('first_range_ms'):
        kind = {'ordinary':'普通','rapid':'急跌'}.get(timing.get('first_range_kind'), '换单')
        scope = '本bar' if timing.get('first_range_exchange_ms') and kind == '普通' else '本轮'
        quote_lines.append(f'      {scope}首次进入{kind}范围={iso_ms(timing["first_range_ms"])} '
                           f'{timing.get("first_range_source")}={timing.get("first_range_price")} '
                           f'登记前保留最低价={timing.get("range_low")} '
                           f'首次拦截={timing.get("first_range_block") or "未记录"}')
        if timing.get('first_range_exchange_ms'):
            quote_lines.append(f'      入围行情 T={iso_ms(timing["first_range_exchange_ms"])} '
                               f'E={iso_ms(timing.get("first_range_event_ms"))} '
                               f'入围后首次本币审核={iso_ms(timing.get("first_review_ms"))}')
            if timing.get('previous_range_price'):
                quote_lines.append(f'      同源上一有效价={number(timing["previous_range_price"])} '
                                   f'T={iso_ms(timing.get("previous_range_exchange_ms"))} '
                                   f'E={iso_ms(timing.get("previous_range_event_ms"))} '
                                   f'接收={iso_ms(timing.get("previous_range_ms"))} '
                                   f'变动={number(timing.get("range_jump"), percent=True)}')
    created = timing.get('exchange_created_ms')
    updated = timing.get('exchange_new_update_ms')
    if created or updated:
        quote_lines.append(f'      交易所订单创建={iso_ms(created)} 首次NEW更新={iso_ms(updated)}')
    minima = [*timing.get('prior_minima', ()), *timing.get('execution_minima', ())]
    for phase, label in (('sample', '登记前留样'), ('before', '登记至发送'),
                         ('wire', '发送至回包'), ('after', '回包至终态')):
        lows = []
        for r in minima:
            if r['phase'] != phase:
                continue
            stamp = r.get('exchange_ms')
            line = (f'{r["source"]}{"成交" if r["source"] == "tick" else "卖一"}={r["price"]} '
                    f'T={iso_ms(stamp)} E={iso_ms(r.get("event_ms"))} 接收={iso_ms(r["received_ms"])}')
            if stamp and (created or updated):
                line += f' T距{"创建" if created else "NEW更新"}={stamp-(created or updated):+d}ms'
            lows.append(line)
        if lows:
            quote_lines.append(f'      {label}最低价（本机收报） ' + ' '.join(lows))
    if check_lines and check != 'follow_skipped' and timing.get('entry_check_signal_limit'):
        check_lines[0] += (f'；检查基准=信号限价 {number(timing["entry_check_signal_limit"])}'
                           f'，首次准入距信号价={number(timing.get("entry_recheck_gap"), percent=True)}')
    if check_lines and timing.get('entry_recheck_tolerance'):
        check_lines[0] += (f'；复核原门槛={number(timing.get("entry_recheck_original_ceiling"), percent=True)}'
                           f'，容差=+{number(timing["entry_recheck_tolerance"], percent=True)}')
    prepare = ' '.join(f'{label}={delays[key]:.3f}ms' for key, label in (
        ('durable_to_socket', '续发→socket协程'), ('socket_wait', 'socket等待/连接'),
        ('send_guard', '发送检查'), ('sign_encode', '签名编码'), ('encoded_to_send', '编码后→发送')) if key in delays)
    return [line]+([stages] if timing else [])+([f'      分段耗时: {details}'] if details else [])+(
        [f'      保存细分: {save_parts}'] if save_parts else [])+(
        [f'      发送准备细分: {prepare}'] if prepare else [])+quote_lines+check_lines+(
        [f'      入场链路: {trigger}{extra}'] if extra else [])


def compact_positions(rows: Any, limit: int) -> str:
    if isinstance(rows, Mapping):
        source: Any = rows.values()
    elif isinstance(rows, list):
        source = rows
    else:
        source = ()
    parts = []
    for row in source:
        if not isinstance(row, Mapping):
            continue
        symbol = str(row.get('symbol') or '').upper()
        qty = row.get('quantity')
        mark = row.get('mark_price')
        pnl = row.get('unrealized_pnl')
        label = '[补挂]' if row.get('signal_follow') else ''
        if row.get('strategy_leg'):
            label += f'[{row["strategy_leg"]}]'
        if 'client_order_id' in row:
            sent = row.get('entry_send_quote') or {}
            stage = '发送' if sent else '登记'
            if (sent or row).get('entry_quote_policy') in {'admission_frozen', 'tiered_admission', 'vacancy_admission_frozen'}:
                stage = '准入'
            qualified = (sent or row).get('entry_qualified_by', 'unknown')
            label += f'[{stage}满足={qualified}]'
        parts.append(f'{symbol}{label} qty={qty} mark={mark} pnl={pnl}')
        if len(parts) >= limit:
            break
    if not parts:
        return '(空)'
    return ', '.join(parts)


class TradeTerminalView:
    def __init__(self, *, min_refresh_seconds: float = cfg.TradeViewConfig().min_refresh_seconds,
                 heartbeat_seconds: float = 60.0, max_rows: int = 12):
        self.min_refresh_seconds = float(min_refresh_seconds)
        self.heartbeat_seconds = float(heartbeat_seconds)
        self.max_rows = int(max_rows)
        self.last_key = ''
        self.last_render = float('-inf')

    def _key(self, fields: Mapping[str, Any]) -> str:
        stable = {key: value for key, value in fields.items()
                  if key not in {'clock_utc', 'updated_at_epoch', 'stream_health'}}
        health = fields.get('stream_health') or {}
        stable['stream_health'] = {key: health.get(key) for key in ('fresh', 'reason')}
        return json.dumps(stable, ensure_ascii=False, sort_keys=True, default=str)

    def render(self, *, now: float | None = None, force: bool = False,
               **fields: Any) -> bool:
        now = time.monotonic() if now is None else float(now)
        if not force and now - self.last_render < self.min_refresh_seconds:
            return False
        key = self._key(fields)
        if not (force or key != self.last_key):
            return False
        self.last_key, self.last_render = key, now
        try:
            os.system('cls' if os.name == 'nt' else 'clear')
            sys.stdout.reconfigure(encoding='utf-8')
        except (AttributeError, OSError, ValueError):
            pass
        print(self._format(fields), flush=True)
        return True

    def _format(self, f: Mapping[str, Any]) -> str:
        actual = f['comparison']['actual']
        signal = f['comparison']['signal']
        diff = f['comparison']['difference']
        capacity = f['comparison']['capacity']
        parts = diff['difference_part_pnl']
        gap = diff['signal_minus_trade']
        mode = 'live' if f.get('enabled') and not f.get('dry_run') else 'dry_run'
        dual = f.get('dual_mode', False)
        lines = [
            '=' * 116,
            f'v9711 WS-DIRECT v2 TRADE  {f["clock_utc"]}  mode={mode}  authority=execution',
            f'signal_session={f.get("signal_session_id") or "-"}  '
            f'signal_revision={f.get("signal_revision") if f.get("signal_revision") is not None else "-"}  '
            f'trade_cap={capacity.get("actual_position_cap", cfg.SLOTS)}  pending_order_cap={capacity.get("max_pending_orders", cfg.MAX_PENDING_ORDERS)}',
            '-' * 116,
            ('当前trade持仓（含手动导入的signal账本仓位）: '
             if f.get('manual_signal_sync') else '当前实际持仓（只含精确归属成交）: ')
            + compact_positions(f['comparison']['positions']['actual'], self.max_rows),
            f'trade实际累计收益(已实现): {actual["realized_pnl"]:+.6f}  '
            f'trade当前收益(浮盈): {actual["unrealized_pnl"]:+.6f}  '
            f'trade总收益: {actual["total_pnl"]:+.6f} ({actual["return_pct"]:+.4f}%)',
            f'signal模型累计收益(已实现): {signal["realized_pnl"]:+.6f}  '
            f'signal当前收益(浮盈): {signal["unrealized_pnl"]:+.6f}  '
            f'signal总收益: {signal["total_pnl"]:+.6f} ({signal["return_pct"]:+.4f}%)',
            f'差异 signal-trade: 已实现={gap["realized_pnl"]:+.6f}  '
            f'浮动={gap["unrealized_pnl"]:+.6f}  总计={gap["total_pnl"]:+.6f} '
            f'({gap["return_pct"]:+.4f}%)',
            f'区别部分收益: signal-only浮动={parts["signal_only_unrealized_pnl"]:+.6f}  '
            f'trade-only浮动={parts["trade_only_unrealized_pnl"]:+.6f}  '
            f'匹配仓浮动差={parts["matched_unrealized_difference_signal_minus_trade"]:+.6f}',
            (f'4普通仓+2额外BASE/8笔普通挂单/3笔补挂/普通{f.get("gross_cap", 3):g}x限制: signal目标={capacity["signal_target_count"]} '
             f'trade持仓腿={capacity["actual_position_count"]}/{f.get("max_position_legs", 4)} '
             f'普通挂单={capacity.get("pending_group_count", 0)}/8 '
             f'（物理{capacity.get("physical_pending_group_count", capacity.get("pending_group_count", 0))}组，'
             f'换单待撤{capacity.get("rotation_retiring_group_count", 0)}组，'
             f'委托{capacity.get("pending_order_leg_count", 0)}张，待撤{capacity.get("pending_cancel_leg_count", 0)}张） '
             f'补挂单={capacity.get("signal_follow_order_count", 0)}/3 '
             f'（含待撤{capacity.get("signal_follow_cancel_order_count", 0)}张） '
             f'持仓及退出锁={f.get("reserved_legs", 0)}/{f.get("max_position_legs", 4)} '
             f'实际持仓敞口={f.get("gross_exposure", f.get("gross_reserved", 0)):.6f} 候选={capacity["signal_desired_count"]} '
             f'有价={capacity["priced_desired_count"]} 近阈值={capacity["near_place_count"]}' if dual else
             f'8有效挂单/3仓限制: signal目标={capacity["signal_target_count"]} '
            f'trade持仓={capacity["actual_position_count"]} '
            f'普通挂单={capacity["pending_order_count"]} '
            f'待撤普通={capacity.get("cancel_pending_order_count", 0)} '
            f'补挂单={capacity.get("signal_follow_order_count", 0)}/{cfg.SIGNAL_FOLLOW_MAX_PENDING_ORDERS} '
            f'signal应挂单={capacity["signal_desired_count"]} '
            f'有价可评估={capacity["priced_desired_count"]} '
            f'近阈值={capacity["near_place_count"]}'),
            ('双挂规则: 同币同bar NEW+BASE算1笔普通挂单，BASE单挂算1笔；换单旧组独立待撤，新组直接batch；其他待撤保留名额；成交后逐腿计仓。'
             '补挂独立3笔不占普通8笔，沿用Signal原入场限价，挂出后固定数量；未成交挂单不计敞口，部分成交只计已成量。' if dual else
             f'补挂规则: signal原入场限价，挂出后固定数量，不随仓数变化撤改；最多额外{cfg.SIGNAL_FOLLOW_MAX_PENDING_ORDERS}单；'
            f'trade持仓≥{cfg.SIGNAL_FOLLOW_POSITION_STOP}时撤补挂单；普通挂单数不含补挂单。'),
            (f'持仓缺口: 未实际持有signal目标腿={capacity["signal_targets_not_held"]} '
             '（按币、NEW/BASE、入场bar匹配；不将同币另一腿视为匹配）' if dual else
             f'容量排除/缺口: 超出3仓目标={capacity["signal_targets_over_position_cap"]} '
            f'未实际持有signal目标={capacity["signal_targets_not_held"]} '
            f'应挂单超8={capacity["signal_desired_over_pending_cap"]} '
            f'有价候选超8={capacity["priced_desired_over_pending_cap"]} '
            f'近阈值超8={capacity["near_place_over_pending_cap"]} '
            f'rotation_defer={capacity["rotation_defer_count"]}'),
            f'容量排除浮动收益估计: {parts["capacity_excluded_unrealized_pnl"]:+.6f} '
            f'({parts["capacity_excluded_return_pct"]:+.4f}%)  '
            '说明：这是signal-only当前目标按同价估算，不是已实现收益。',
            '-' * 116,
            '持仓浮盈差异（含双方持有；signal-trade，正=signal领先）:',
        ]
        rows = f['comparison']['positions']['largest_difference'][:self.max_rows]
        if not rows:
            lines.append('  （暂无差异）')
        for row in rows:
            kind = {'matched': '双方持有', 'signal_only': '仅signal持有', 'trade_only': '仅trade持有'}.get(row['kind'], row['kind'])
            lines.append(
                f'  {row["symbol"]}'+(f'[{row["strategy_leg"]}]' if row.get('strategy_leg') else '')+f' [{kind}] signal_pnl={row["signal_unrealized_pnl"]:+.6f} '
                f'trade_pnl={row["trade_unrealized_pnl"]:+.6f} '
                f'diff={row["difference_signal_minus_trade"]:+.6f}')
        lines.extend([
            '-' * 116,
            '当前挂单: ' + compact_positions(f.get('open_orders', {}), self.max_rows),
            'signal-only目标（按名义金额最大）: '
            + compact_positions(f['comparison']['positions']['signal_only_top'], self.max_rows),
            f'stream={f.get("stream_health", {}).get("fresh", False)}  '
            f'last_event_seq={f.get("stream_health", {}).get("last_event_seq", "-")}  '
            f'feedback_updated={f.get("updated_at_epoch")}',
            ('trade收益=手动导入的一次性账本基准+后续trade独立收益；导入仓位不代表实际入场成交。'
             if f.get('manual_signal_sync') else
             'trade收益仅来自精确归属订单成交/平仓和当前实际持仓；差异按同价对比signal模型，不是交易所账户总收益。'),
            '=' * 116,
        ])
        forced_count = len(f.get('forced_close_history') or {})
        if dual and f.get('dual_pair_diagnostics'):
            index = next(i for i,line in enumerate(lines) if line.startswith('当前挂单:'))+1
            lines[index:index] = pair_lines(f['dual_pair_diagnostics'])
        if dual and f.get('dual_rotation'):
            index = next(i for i,line in enumerate(lines) if line.startswith('当前挂单:'))+1
            lines[index:index] = rotation_lines(f['dual_rotation'])
        manual_count = len(f.get('manual_close_history') or {})
        cleanup_count = len(f.get('forced_close_cleanup') or {})
        if forced_count or manual_count or cleanup_count:
            lines.insert(-1, f'Closed audit: forced={forced_count} manual/external={manual_count} '
                         +(f'old exact-order records(manual)={cleanup_count} ' if dual else
                           f'old exact-order cleanup pending={cleanup_count} ')+
                         '(audit retained; not an open position)')
        diagnostics = f.get('entry_diagnostics') or {}
        ws = diagnostics.get('ws_direct') or {}
        if ws:
            lines.insert(-1, f'Internal WS: healthy={ws.get("healthy")} queue={ws.get("queue")} '
                         f'prices={ws.get("fresh_symbols", 0)}/{ws.get("subscribed", 0)} decided={ws.get("decided")} stale={ws.get("rejected_backlog")} '
                         f'overflow={ws.get("overflow")} p95_us={ws.get("receive_to_decision_us_p95")} '
                         '(decision/dispatch, not exchange ACK; mirror runs after decision) '
                         f'build={(ws.get("runtime") or {}).get("build", "-")}')
            lines.insert(-1, f'报价缓存: tick有价={ws.get("fresh_symbols", 0)} '
                         f'bid0有价={ws.get("bid0_symbols", 0)} 任一路有价={ws.get("entry_symbols", 0)}；'
                         '合法报价不因时龄拒绝；估值仍用tick。')
            lines[-1:-1] = market_load_lines(ws)
            if dual and ws.get('dual_opportunity_bars'):
                ordered = sorted(ws['dual_opportunity_bars'].items())[-2:]
                for index, (bar_ms, row) in enumerate(ordered):
                    blocked = ','.join(f'{key}={value}' for key, value in sorted(row.get('blocked', {}).items())) or '无'
                    label = '候选bar阶段' if index == len(ordered)-1 else '上一bar候选阶段'
                    lines.insert(-1, f'{label}: {iso_ms(int(bar_ms))} owner事件={row.get("owner_events", 0)} '
                                 f'登记腿={row.get("registered", 0)} 拦截={blocked}')
            work = ws.get('owner_work') or {}
            latency = ws.get('entry_latency') or {}
            trigger_latency = latency.get('trigger') or {}
            if trigger_latency.get('samples'):
                lines.insert(-1, f'本机评估唤醒→发送(ms，含跨币唤醒): P50={trigger_latency.get("p50_ms")} '
                             f'P95={trigger_latency.get("p95_ms")} P99={trigger_latency.get("p99_ms")} '
                             f'最大={trigger_latency.get("max_ms")} ≤10ms={trigger_latency.get("within_10ms")}/{trigger_latency.get("samples")}')
            if latency.get('samples'):
                lines.insert(-1, f'本机依据报价→发送(ms，最近最多512次登记): P50={latency.get("p50_ms")} '
                             f'P95={latency.get("p95_ms")} P99={latency.get("p99_ms")} '
                             f'最大={latency.get("max_ms")} ≤10ms={latency.get("within_10ms")}/{latency.get("samples")}')
                service = latency.get('opportunity_service') or {}
                if service.get('samples'):
                    lines.insert(-1, '机会保留路径本次检查→发送(ms，不替代原报价总耗时): '
                        f'P50={service.get("p50_ms")} P95={service.get("p95_ms")} '
                        f'P99={service.get("p99_ms")} 最大={service.get("max_ms")}')
                for label, stats in (('报价', latency), ('唤醒', trigger_latency)):
                    worst = stats.get('max_order') or {}
                    if not worst or stats['max_ms'] < 100:
                        continue
                    details = worst.get('latencies_ms') or {}
                    segments = ' '.join(f'{name}={details[key]:.3f}ms' for key, name in (
                        ('quote_to_decision', '报价→判断'), ('quote_age_at_wake', '唤醒时报价已存在'),
                        ('queue_wait', '排队'), ('trigger_to_send', '唤醒→发送'),
                        ('opportunity_retained_wait', '检查后保留等待'),
                        ('opportunity_attempt_to_send', '本次机会检查→发送'),
                        ('decision_to_send', '判断→发送')) if key in details)
                    kind = '补挂' if worst.get('signal_follow') else '普通'
                    wake = (f' 唤醒源={worst["trigger_symbol"]}/{worst.get("trigger_source") or "?"}'
                            if worst.get('trigger_symbol') else ' 无行情唤醒记录')
                    lines.insert(-1, f'  {label}最慢单: {worst["symbol"]} {kind} {worst["client_order_id"]} '
                                 f'发送={iso_ms(worst.get("send_epoch_ms"))}{wake} {segments}')
                stages = latency.get('stages') or {}
                if stages:
                    edges = (
                        ('queue_wait', '排队'), ('dequeued_to_decision', '选单'),
                        ('decision_to_registered', '登记快照'), ('registered_to_worker', 'worker调度'),
                        ('worker_to_durable', '等待落盘'), ('durable_to_send', '落盘后发送'))
                    if (stages.get('write_started_to_persisted') or {}).get('samples'):
                        edges = (('queue_wait', '排队'), ('dequeued_to_decision', '选单'),
                                 ('decision_to_registered', '登记快照'),
                                 ('registered_to_persisted', '保存等待'),
                                 ('persisted_to_durable', '保存后调度'), ('durable_to_send', '发送准备'))
                    parts = [f'{label}={(stages.get(key) or {}).get("p95_ms")}' for key, label in edges]
                    lines.insert(-1, '已发送订单分段P95(ms): '+ ' '.join(parts)+'；各段分位数不可相加')
                    if (stages.get('persisted_to_durable') or {}).get('samples'):
                        lines.insert(-1, '落盘等待细分P95(ms): 登记→保存回执就绪='
                                     f'{stages["registered_to_persisted"].get("p95_ms")} '
                                     f'回执就绪→worker续发={stages["persisted_to_durable"].get("p95_ms")}')
                    if (stages.get('journal_submitted_to_write_started') or {}).get('samples'):
                        lines.insert(-1, '保存细分P95(ms): 登记→提交保存='
                                     f'{(stages.get("registered_to_journal_submitted") or {}).get("p95_ms")} '
                                     f'保存队列等待={stages["journal_submitted_to_write_started"].get("p95_ms")} '
                                     f'开始保存→回执={(stages.get("write_started_to_persisted") or {}).get("p95_ms")}')
                    elif (stages.get('write_started_to_persisted') or {}).get('samples'):
                        lines.insert(-1, '保存细分P95(ms): 登记→开始保存='
                                     f'{(stages.get("registered_to_write_started") or {}).get("p95_ms")} '
                                     f'开始保存→回执={stages["write_started_to_persisted"].get("p95_ms")}')
                    if (stages.get('journal_sync') or {}).get('samples'):
                        pieces = [f'{label}={(stages.get(key) or {}).get("p95_ms")}' for key, label in (
                            ('journal_prepare', '准备'), ('journal_write', '写入'),
                            ('journal_sync', '同步'), ('journal_receipt', '回执'))]
                        lines.insert(-1, '日志保存分段P95(ms): '+' '.join(pieces)+'；各段分位数不可相加')
                    if (stages.get('socket_wait') or {}).get('samples'):
                        pieces = [f'{label}={(stages.get(key) or {}).get("p95_ms")}' for key, label in (
                            ('durable_to_socket', '续发→socket协程'), ('socket_wait', 'socket等待/连接'),
                            ('send_guard', '发送检查'), ('sign_encode', '签名编码'), ('encoded_to_send', '编码后→发送'))]
                        lines.insert(-1, '发送准备分段P95(ms): '+' '.join(pieces)+'；各段分位数不可相加')
            activity = ws.get('request_activity') or {}
            windows = activity.get('windows') or {}
            if windows:
                parts = [f'{label}='+ '/'.join(str(windows.get(w, {}).get(key, 0)) for w in ('1', '10', '60'))
                         for key, label in (('entry', '入场'), ('close', '平仓'), ('cancel', '撤单'), ('query', '查询'))]
                ten, minute = windows.get('10', {}), windows.get('60', {})
                lines.insert(-1, '交易请求尝试（最近1/10/60秒，非成交数）: '+' '.join(parts)+
                             f' 在途={activity.get("inflight", 0)} 峰值在途={activity.get("peak_inflight", 0)}')
                lines.insert(-1, f'交易/接收诊断: 10秒请求失败={ten.get("failed", 0)} 批次成员拒绝={ten.get("member_rejected", 0)} '
                             f'本地未发拒绝={ten.get("local_rejected", 0)} '
                             f'限频回包={ten.get("rate_limited", 0)} 错误={ten.get("errors", {})} '
                             f'60秒请求峰值={minute.get("peak_requests_per_second", 0)}/s '
                             f'接收循环延迟最大={minute.get("loop_lag_max_ms", 0)}ms '
                             f'请求最多币对={minute.get("top_symbols", {})} '
                             f'累计socket故障={ws.get("socket_failures", {})}')
                bars = activity.get('bars_3m') or {}
                if bars:
                    peaks = bars.get('peaks', {})
                    def bar_time(row):
                        return iso_ms(row['utc_start']*1000)[:16].replace('T', ' ')
                    def bar_line(row):
                        return (f"{bar_time(row)} 入场发单={row.get('entry_wire_sends', 0)} "
                                f"报价→发送>20/>25ms={row.get('entry_quote_to_send_over_20ms', 0)}/{row.get('entry_quote_to_send_over_25ms', 0)} "
                                f"最大={row.get('entry_quote_to_send_max_ms', 0)}ms 币对={row.get('entry_quote_to_send_max_symbol', '-')} ")
                    lines.insert(-1, '3m bar（仅实际入场发单；不含撤单/行情排队）: 当前 '+bar_line(bars['current']))
                    lines.insert(-1, '  上一根 '+bar_line(bars['previous']))
                    slowest = peaks.get('entry_quote_to_send_max_ms', {})
                    if slowest.get('entry_quote_to_send_max_ms', 0) > 0 and slowest['utc_start'] not in (
                            bars['current']['utc_start'], bars['previous']['utc_start']):
                        lines.insert(-1, '  最近60根报价→发单最慢bar '+bar_line(slowest))
            if work:
                quote, maintenance = work.get('quote') or {}, work.get('maintenance') or {}
                lines.insert(-1, f'处理耗时P95/最大(ms): 行情={quote.get("p95_ms", 0):.3f}/{quote.get("max_ms", 0):.3f} '
                             f'维护={maintenance.get("p95_ms", 0):.3f}/{maintenance.get("max_ms", 0):.3f} '
                             f'未变买一={ws.get("unchanged_per_second", 0):.0f}/s '
                             f'队列等待>预算样本={ws.get("expired_per_second", 0):.0f}/s')
                slow = (work.get('recent_slow') or [])[-1:]
                for item in slow:
                    lines.insert(-1, f'最近慢处理: {iso_ms(item.get("epoch", 0)*1000)} '
                                 f'{item.get("kind")} {item.get("elapsed_ms")}ms '
                                 f'主要阶段={item.get("stage")} {item.get("stage_ms")}ms')
            writer = ws.get('feedback_writer') or {}
            durability = ws.get('durability_writer') or {}
            if durability.get('enabled'):
                storage = ('双槽单次同步='+str((durability.get('file_write_ms') or {}).get('state', 0))+'ms '
                           if durability.get('persistent_slots') else
                           f'intents/state={(durability.get("file_write_ms") or {}).get("intents", 0):.3f}/'
                           f'{(durability.get("file_write_ms") or {}).get("state", 0):.3f}ms ')
                if durability.get('incremental_journal'):
                    storage = (f'增量日志={durability.get("record_bytes", 0)}B '
                               f'同步={durability.get("sync_method", "fsync")} '
                               f'准备/写入/同步={durability.get("prepare_ms", 0):.3f}/'
                               f'{durability.get("write_ms", 0):.3f}/{durability.get("sync_ms", 0):.3f}ms '
                               f'序号={durability.get("commit_sequence", 0)} '
                               f'检查点={durability.get("checkpoint_sequence", 0)} '
                               f'检查点错误={durability.get("checkpoint_error") or "无"} ')
                lines.insert(-1, f'订单账本后台写盘: 写入中={int(durability.get("writing", False))} '
                             f'待写={durability.get("pending", 0)} 合并={durability.get("coalesced", 0)} '
                             f'最近={durability.get("last_write_ms", 0):.3f}ms '
                             f'快照排队={durability.get("queue_wait_ms", 0):.3f}ms '
                             +storage+
                             f'失败={durability.get("failures", 0)} 错误={durability.get("error") or "无"}；落盘成功后才发单')
            if writer.get('enabled'):
                lines.insert(-1, f'反馈写盘: 后台待写={writer.get("pending", 0)} '
                             f'最近写盘={writer.get("last_write_ms", 0):.3f}ms '
                             f'失败={writer.get("failures", 0)} 当前错误={writer.get("error") or "无"}')
            depth_transport = 'TCP' if ws.get('depth_source') == 'depth5_relay' else 'WS'
            lines.insert(-1, f'depth {depth_transport}: endpoint={ws.get("depth_endpoint", "-")} proxy={ws.get("proxy", "-")}')
            if ws.get('depth_source') == 'depth5_relay':
                relay = ws.get('depth_relay', {})
                lines.insert(-1, f'depth5转发: 监听={int(bool(relay.get("listening")))} '
                    f'分片={relay.get("active_shards", [])} '
                    f'接收线程={relay.get("receiver_thread", "-")} '
                    f'累计收报/完成评估={relay.get("book_received", 0)}/{relay.get("book_decided", 0)} '
                    f'最近有效接收距今={relay.get("last_accepted_age_ms", "-")}ms '
                    f'迟到帧={relay.get("stale_received", 0)}（已缓存并参与比价）')
                lines.insert(-1,
                    f'源龄诊断参考={relay.get("max_age_ms", "-")}ms（不拦截有价报价） '
                    f'转发P99={relay.get("forward_ms_p99", "-")}ms '
                    f'转发接收循环延迟最大={relay.get("receiver_loop_lag_max_ms", "-")}ms '
                    f'接收处理P99={relay.get("receiver_processing_us_p99", "-")}us '
                    f'跨机时钟={"有负延迟样本，需核对时钟" if relay.get("forward_clock_warning") else "未见负延迟样本"}')
            if ws.get('bookTicker') is not None:
                book = ws['bookTicker']
                lines.insert(-1, f'本机bookTicker独立订阅: 累计收报/完成评估={book.get("received", 0)}/{book.get("decided", 0)} '
                    f'有效币对={book.get("fresh_symbols", 0)} endpoint={book.get("endpoint", "-")}；'
                    '盘口取有效来源中较新报价，relay断线不禁用本路或tick。')
            for source in ('tick', 'depth', 'bookTicker'):
                for group, error in list((ws.get(source+'_errors') or {}).items())[:3]:
                    label = 'relay' if source == 'depth' and ws.get('depth_relay') is not None else source
                    lines.insert(-1, f'  {label} group={group} error={error}')
            recent = ws.get('recent_errors') or []
            if recent:
                block = ['WS 最近报错（UTC，恢复后连续正常 10 分钟隐藏；相同错误合并计数）:']
                if ws.get('depth_relay') is not None:
                    block.append('  按来源独立记录：relay为转发TCP；其故障不代表bookTicker/aggTrade断线。')
                for row in recent[:5]:
                    status = '已恢复' if row.get('recovered') else '未恢复'
                    block.append(f'  {iso(row["last_epoch"]*1000)} {row["source"]} group={row["group"]} '
                                 f'次数={row["count"]} [{status}] {row["error"]}')
                    before = row.get('activity_before_failure')
                    if before is not None:
                        block.append(f'    断线前10秒: 入场={before.get("entry", 0)} 平仓={before.get("close", 0)} '
                                     f'撤单={before.get("cancel", 0)} 查询={before.get("query", 0)} '
                                     f'请求失败={before.get("failed", 0)} 限频={before.get("rate_limited", 0)} '
                                     f'接收循环延迟最大={before.get("loop_lag_max_ms", 0)}ms '
                                     f'在途={before.get("inflight", 0)} 行情积压={before.get("queue", 0)}')
                block.append(f'完整日志: {cfg.TRADE_LOG_FILE}')
                block.append('-' * 116)
                lines[4:4] = block
        for symbol, quote in list(diagnostics.get('entry_quotes', {}).items())[:3]:
            def shown(key):
                value = quote.get(key+'_gap')
                return f'{value*100:.4f}%' if value is not None else '无效'
            lines.insert(-1, f'  {symbol} tick距离={shown("tick")} bid0距离={shown("bid0")} '
                         f'判断来源={quote.get("source") or "无"}')
        sync = f.get('manual_signal_sync') or {}
        if sync:
            lines.insert(-1, '账本模式: 手动同步一次后trade独立维护；'
                         f'signal导入版本={sync.get("signal_revision", "-")} '
                         f'导入仓位={sync.get("imported_position_count", 0)}；不自动重新同步')
        if diagnostics:
            for pending in f.get('pending_fill_evidence') or []:
                if pending.get('reason'):
                    lines.insert(-1, '\u5e73\u4ed3\u6210\u4ea4\u6570\u91cf\u5f02\u5e38\u5f85\u6838\u5bf9\uff1b\u4fdd\u7559\u59d4\u6258\u8eab\u4efd\uff0c\u6682\u505c\u65b0\u5165\u573a\u3002')
                    continue
                lines.insert(-1, f'成交均价待核对: {pending["symbol"]}[{pending["strategy_leg"]}] '
                    f'{pending["phase"]} CID={pending["client_order_id"]} '
                    f'已报告成交量={pending["quantity"]} 状态={pending["status"]}；'
                    '保留原订单身份，暂停新入场，继续精确成交核对及已有持仓退出。')
            lines.insert(-1, 'Entry plan: status={desired_status} signal_ready={signal_ready} '
                         'plan_ready={plan_ready} published={published} executable={priced_executable}'
                         .format(**dict(diagnostics, published=diagnostics.get('template_total', diagnostics['published']))))
            lines.insert(-1, '  blockers=' + ','.join(diagnostics.get('blockers') or ['none'])
                         + ' selected=' + ','.join(diagnostics.get('selected_to_place') or ['none']))
            filtered = diagnostics.get('filtered') or {}
            quiet_reasons = {'quote_waiting_first_tick', 'quote_waiting_reconnect_tick',
                             'quote_stream_not_ready', 'quote_unavailable_both_sources',
                             'missing_or_stale_price_or_invalid_limit'}
            waiting = sum(reason in {'quote_waiting_first_tick', 'quote_waiting_reconnect_tick'}
                          for reason in filtered.values())
            unavailable = sum(reason == 'quote_unavailable_both_sources' for reason in filtered.values())
            if waiting or unavailable:
                lines.insert(-1, f'  quotes: waiting first/reconnect tick={waiting} no usable price={unavailable}')
            actionable = [(symbol, reason) for symbol, reason in filtered.items()
                          if reason not in quiet_reasons]
            for symbol, reason in actionable[:3]:
                lines.insert(-1, f'  entry skipped {symbol}: {reason}')
        rejections = sorted((f.get('entry_rejections') or {}).values(),
                            key=lambda row: row.get('rejected_at_epoch', 0), reverse=True)
        if f.get('session_entry_stats') is None:
            for row in rejections[:3]:
                lines.insert(-1, f'  ENTRY REJECTED {row.get("symbol")}: {row.get("error")}')
        session = f.get('session_entry_stats')
        if session is not None:
            block = [
                '-' * 116,
                '本次启动漏开统计（重启清零；时间UTC）:',
                f'  启动={iso(session["started_at_epoch"] * 1000)}  '
                f'Signal模型开仓={session.get("signal_model_entries", session["signal_entries"])}  '
                f'Trade实际成交={session["trade_filled_entries"]}  '
                f'目标未见Trade成交={session.get("signal_targets_without_trade_fill", session["unfilled_entries"])}',
                f'  未成交分项: signal仍持仓={session["active_unfilled_entries"]}  '
                f'signal已结束/撤回={session["ended_unfilled_entries"]}',
            ]
            errors = session.get('recent_entry_errors') or []
            if errors:
                block.append('  最近入场异常（本次启动，NEW/BASE独立记录）:' if dual else
                             '  最近入场异常（本次启动，普通单和补挂单）:')
                for error in errors[:self.max_rows]:
                    kind = error.get('strategy_leg') or ('补挂' if error.get('signal_follow') else '普通')
                    status = error.get('current_status') or '待确认'
                    block.append(f'    {iso_ms(error["submit_error_epoch_ms"])} {error["symbol"]}[{kind}] '
                                 f'{entry_error_line(error)}；当前状态={status} 单号={error["client_order_id"]}')
            rows = session['recent_unfilled_entries'][:self.max_rows]
            if rows:
                block.append(f'  未成交明细（最近{len(rows)}笔；按入场确认时间倒序）:')
                for row in rows:
                    state = 'signal仍持仓' if row['signal_active'] else 'signal已结束/撤回'
                    block.append(f'    {row["symbol"]}'+(f'[{row["strategy_leg"]}]' if row.get('strategy_leg') else '')+f' 入场bar={iso(row["entry_bar_open_ms"])} '
                                 f'确认={iso(row["entry_available_ms"])} [{state}]')
                    if (dual and row['signal_active'] and row.get('exit_due_ms')
                            and float(f.get('updated_at_epoch') or 0)*1000 >= row['exit_due_ms']):
                        block.append(f'      已到原策略退出期限={iso(row["exit_due_ms"])}；'
                                     'Signal模型仍列持仓不代表可继续挂单，不补挂已过期的腿。')
                    attempts = row.get('order_attempts') or {}
                    trace = attempts.get('range_evidence')
                    if trace:
                        block.append(f'      普通单首次入围={iso_ms(trace["first_range_ms"])} '
                                     f'{trace["first_range_source"]}={trace["first_range_price"]} '
                                     f'T={iso_ms(trace["first_range_exchange_ms"])} '
                                     f'上次同源价={number(trace.get("previous_range_price"))} '
                                     f'变动={number(trace.get("range_jump"), percent=True)} '
                                     f'入围后首次本币审核={iso_ms(trace.get("first_review_ms"))} '
                                     f'首次拦截={trace.get("first_range_block") or "未记录"}')
                    latest = attempts.get('latest') or {}
                    cause = row.get('unfilled_reason') or unfilled_diagnosis(attempts)
                    block.append(f'      未成交归因：{LABELS.get(cause, LABELS["no_evidence"])}')
                    skip = attempts.get('last_skip')
                    if skip:
                        reason = (RISK_LABELS.get(skip.partition(':')[2],skip)
                                  if skip.startswith('dual_reservation_unavailable:') else REASONS.get(skip,skip))
                        label = ('其他登记前检查记录（该笔已有发单，以委托终态为准）'
                                 if attempts.get('sent') else '最近一次登记前拦截')
                        block.append(f'      {label}：{reason}')
                    detail = attempts.get('last_skip_detail')
                    if detail and detail.get('stage') == 'admission':
                        block.append(f'      该原因首次准入检查={iso_ms(detail["checked_at_epoch"]*1000)} '
                                     f'tick={detail.get("tick")} bid0={detail.get("bid0")} '
                                     f'选用报价={detail.get("selected")} '
                                     f'普通组={detail["pending_groups"]}/{detail["pending_group_cap"]} '
                                     f'补挂={detail["follow_orders"]}/{detail["follow_order_cap"]}')
                        if detail.get('admission_anchor_gap') is not None:
                            block.append(f'        普通首次距离: {detail["admission_anchor_leg"]}锚点='
                                         f'{detail["admission_anchor_limit"]:.10g} '
                                         f'价差={detail["admission_anchor_gap"]:+.4%} '
                                         f'上限={detail["ordinary_gap_ceiling"]:+.4%} '
                                         f'距离条件={"通过" if detail["ordinary_distance_passed"] else "未通过"}'
                                         '（仍需名额、换单及风控检查）')
                        rotation = detail.get('rotation') or {}
                        if rotation:
                            block.append(f'        距离判断={rotation.get("reason")} '
                                         f'新组距离={rotation.get("challenger_gap")} '
                                         f'改善门槛={rotation.get("minimum_improvement")}')
                            blocked = rotation_blocker_text(rotation)
                            if blocked:
                                block.append('        不参与换单的旧组: '+blocked)
                    if detail and detail.get('stage') != 'admission':
                        block.append(f'      该原因首次拦截快照={iso_ms(detail["checked_at_epoch"]*1000)} '
                                     f'{"持仓及退出锁" if "position_legs" in detail else "历史合并槽位"}={detail["reserved_slots"]}/{detail["slot_cap"]} '
                                     f'普通挂单={detail.get("pending_groups", "历史未记录")}/{detail.get("pending_group_cap", 8)} '
                                     f'委托张数={detail.get("pending_order_legs", "历史未记录")} '
                                     f'补挂单={detail.get("follow_orders", "历史未记录")}/{detail.get("follow_order_cap", 3)} '
                                     f'权益={detail["equity"]}U '
                                     f'{"实际持仓敞口" if detail.get("gross_exposure_basis") == "filled_positions_only" else "历史占用敞口"}={detail["gross_reserved"]}U '
                                     f'敞口上限={detail["gross_cap"]}U 可用={detail["available_gross"]}U '
                                     f'{"本单若成交新增敞口" if detail.get("gross_exposure_basis") == "filled_positions_only" else "历史本次需预留"}={detail["requested_gross"] if detail["requested_gross"] is not None else ("数量准备未通过" if detail["quantity_preparation_attempted"] else "未进行数量准备")}')
                        if detail.get('requested_notional') is not None:
                            block.append(f'        计划金额={detail["requested_notional"]}U '
                                         f'准备数量={detail["prepared_quantity"]} 准备价格={detail["prepared_price"]}')
                        for occupied in detail['occupied_legs']:
                            state = ('部分成交且保留挂单' if occupied['pending'] and occupied['position'] else
                                     '挂单/待撤' if occupied['pending'] else '持仓')
                            if occupied.get('signal_follow') and occupied['pending']:
                                state = '补挂'+state
                            block.append(f'        占用: {occupied["symbol"]}[{occupied["strategy_leg"]}] '
                                         f'{state} 入场bar={iso(occupied["entry_bar_open_ms"])} '
                                         f'数量={occupied["quantity"]} CID={occupied["client_order_id"]}')
                            if occupied['pending'] and 'entry_ack_observed' in occupied:
                                block.append(f'          接单确认={occupied["entry_ack_observed"]} '
                                             f'未知结果={occupied["fate_unknown"]} '
                                             f'换单待撤={occupied["rotation_retiring"]} '
                                             f'撤单请求={occupied["cancel_requested"]} '
                                             f'状态={occupied.get("last_status")} '
                                             f'撤单原因={occupied.get("cancel_reason")}')
                        if detail.get('slot_locks'):
                            block.append('        退出槽位锁: '+str(detail['slot_locks']))
                        if detail.get('reopen_until_epoch') or detail.get('entry_block_until_epoch'):
                            block.append(f'        重新开仓冷却至={iso_ms((detail.get("reopen_until_epoch") or 0)*1000)} '
                                         f'同bar退出锁至={iso_ms((detail.get("entry_block_until_epoch") or 0)*1000)}')
                        if detail.get('check_detail',{}).get('detail'):
                            block.append('        数量准备失败: '+str(detail['check_detail']['detail']))
                    if 'ordinary' in attempts:
                        stages = ((row.get('strategy_leg', '双腿')+'档普通单', 'ordinary'),
                                  (row.get('strategy_leg', '双腿')+'档补挂单', 'follow')) if dual else (('普通单', 'ordinary'), ('补挂单', 'follow'))
                        for kind, stage in stages:
                            group = attempts.get(stage) or {}
                            if not group.get('registered'):
                                block.append(f'      {kind}：未见匹配的登记记录')
                                continue
                            sent = group.get('first_send_ms')
                            reason = group.get('latest_end_reason')
                            qty = group.get('latest_executed_qty')
                            block.append(f'      {kind}：登记={group["registered"]} 实际发送={group["sent"]} '
                                         f'首次登记={iso_ms(group.get("first_registration_ms"))} '
                                         f'首次发送={iso_ms(sent) if sent is not None else "无"} '
                                         f'最近状态={group.get("latest_status") or "待确认"} '
                                         f'单号={group.get("latest_id")}'
                                         + (f' 成交量={qty}' if qty is not None else '')
                                         + (f' 撤销/终结原因={ENTRY_END_REASONS.get(reason, reason)}' if reason else ''))
                            error = group.get('last_error')
                            history = group.get('recent_attempts') or []
                            if len(history) > 1:
                                block.append('        逐次委托（最近6次；撤单请求/终态确认均为本机时间）：')
                                for attempt in history:
                                    why = attempt.get('cancel_reason') or ''
                                    override = attempt.get('cancel_override_reason') or ''
                                    block.append(f'          {attempt["client_order_id"]} '
                                        f'发送={iso_ms(attempt.get("send_epoch_ms"))} '
                                        f'撤单请求={iso_ms(attempt.get("cancel_requested_epoch_ms"))} '
                                        f'撤单发送={iso_ms(attempt.get("cancel_send_epoch_ms"))} '
                                        f'终态确认={iso_ms(attempt.get("terminal_epoch_ms"))} '
                                        f'状态={attempt.get("status") or "待确认"} '
                                        f'限价={attempt.get("order_limit_price")} '
                                        f'原因={ENTRY_END_REASONS.get(why,why) or "无"}'
                                        + (f' 立即撤单原因={ENTRY_END_REASONS.get(override,override)}'
                                           if override and override != why else ''))
                            if error:
                                block.append(f'        最近异常={iso_ms(error.get("submit_error_epoch_ms"))} '
                                             f'{entry_error_line(error)} 单号={error["client_order_id"]}')
                    else:
                        error = attempts.get('last_error') or (latest if latest.get('submit_error') else None)
                        if error:
                            kind = '补挂' if error.get('signal_follow') else '普通单'
                            block.append(f'      最近提交异常（{kind}）：{entry_error_line(error)}')
                    timing = row.get('first_order_timing')
                    if timing:
                        kind = timing.get('strategy_leg') or ('补挂单' if timing.get('signal_follow') else '普通单')
                        block.append(f'      下单耗时对应：{kind} {timing.get("client_order_id") or ""}')
                        block.extend(entry_timing_lines(timing))
                    else:
                        block.append('      该笔signal尚无匹配的下单时间记录；不使用其他入场bar的记录代填。')
                    if latest:
                        reason = latest.get('cancel_reason') or latest.get('retired_reason') or ''
                        block.append(f'      委托跟踪：已登记={attempts.get("registered", 0)} 实际发送={attempts.get("sent", 0)} '
                                     f'最近状态={latest.get("status") or "待确认"} '
                                     f'累计成交量={latest.get("executed_qty", "未确认")} '
                                     f'撤销/终结原因={ENTRY_END_REASONS.get(reason, reason) or "尚未记录"}')
                    current = row.get('same_symbol_trade')
                    if current:
                        reason = ('入场bar不同' if current.get('mismatch_reason') == 'different_entry_bar'
                                  else '入场身份未匹配')
                        block.append(f'      同币trade已有持仓：入场bar={iso(current.get("entry_bar_open_ms"))} '
                                     f'成交={iso_ms(current.get("entry_fill_time_ms"))}；{reason}，不计入该笔signal成交。')
                        if current.get('first_order_timing'):
                            block.append('      同币trade这笔持仓的下单记录（另笔入场）:')
                            block.extend(entry_timing_lines(current['first_order_timing']))
            else:
                block.append('  未成交明细: （暂无）')
            block.append('  口径: 只计启动后完成3m确认的signal入场；部分成交算已开仓；'
                         '延迟成交回报会修正未成交数，实际平仓不会重新算漏开。')
            lines[-1:-1] = block
        for symbol, row in list((f.get('open_orders') or {}).items())[:self.max_rows]:
            # Dual orders retain their registration-time request in notional;
            # the legacy sizing adapter uses sizing_raw_notional instead.
            raw_notional = row.get('sizing_raw_notional')
            if raw_notional is None and dual:
                raw_notional = row.get('notional')
            if (row.get('sizing_weight') is not None
                    and raw_notional is not None
                    and abs(Decimal(str(row.get('submitted_notional', 0)))
                            - Decimal(str(raw_notional))) > Decimal('0.5')):
                lines.insert(-1, f'  {symbol} 挂单资金档={row["sizing_weight"]:.0%} '
                             f'理论={raw_notional:.6f}U '
                             f'实际委托={row.get("submitted_notional", 0):.6f}U')
        rotation = f.get('pending_rotation') or {}
        if rotation:
            lines.insert(-1, f'换单保留名额: 撤{rotation.get("victim")} → {rotation.get("challenger")} '
                         f'原挂单数={rotation.get("original_order_count")} '
                         f'旧/新价差={number(rotation.get("victim_gap"), percent=True)}/'
                         f'{number(rotation.get("challenger_gap"), percent=True)} '
                         f'改善要求={number(rotation.get("minimum_improvement"), percent=True)} '
                         f'相近订单放宽={rotation.get("similar_order_rule", False)} '
                         f'旧单终态确认={rotation.get("victim_terminal", False)}；确认前不另占空位。')
        io = f.get('network_io') or {}
        if io.get('enabled'):
            lines.insert(-1, f'网络I/O: 后台运行={io.get("running", 0)} '
                         f'排队={io.get("queued", 0)} 待主循环确认={io.get("completed", 0)} '
                         '（信号轮询不等待网络响应）')
            warmup = io.get('transport_warmup') or {}
            if warmup:
                lines.insert(-1, f'交易连接启动预热: 就绪={warmup.get("ready", 0)} '
                             f'进行中={warmup.get("pending", 0)} 失败={warmup.get("failed", 0)}')
        pacing = io.get('entry_cancel_pacing') or {}
        if dual and f.get('base_extra'):
            extra = f['base_extra']
            lines.insert(-1, f'额外BASE普通通道：额度={extra["used"]}/{extra["cap"]} '
                         f'持仓={extra["positions"]} 挂单/待撤/未知={extra["pending"]} '
                         f'Signal有效持仓={extra["signal_positions"]}/4 开放={extra["signal_ready"]}；'
                         '按原第2腿金额，不等Signal成交，不带NEW；额外敞口豁免普通3倍检查。'
                         f' 普通敞口={extra["ordinary_exposure"]:.6f}U 实际总敞口={extra["total_exposure"]:.6f}U')
        if dual:
            lines.insert(-1, '入场撤单：当前dual按精确CID异步发送；接单确认后最短保留15s，'
                         '普通/补挂撤单按绝对相对价差近→远，前笔返回后间隔1.5s；'
                         f'执行中={", ".join(pacing.get("active", ())) or "(空)"} '
                         f'排队={len(pacing.get("queued") or [])}；'
                         '普通单3m到期同币最多10张合批、跨币连续串行，不等1.5s；'
                         'Signal腿到期及风控/平仓撤单立即优先。')
        elif pacing:
            active = ', '.join(pacing.get('active', ())) or '(空)'
            queued = pacing.get('queued') or []
            lines.insert(-1, f'入场撤单队列: 执行中={active} 等待={len(queued)}；'
                         f'按绝对相对价差近→远，前笔返回后间隔{pacing["interval_seconds"]:g}s；'
                         '不阻塞下单/信号/平仓，平仓撤单不排此队列。')
            if queued:
                parts = []
                for row in queued[:self.max_rows]:
                    distance = row['distance_pct']
                    label = f'{row["symbol"]} 距离=' + (f'{distance:.4f}%' if distance is not None else '未知')
                    if wait := row.get('min_age_wait_seconds'):
                        label += f'（挂单未满15s，还需{wait:.1f}s）'
                    parts.append(label)
                lines.insert(-1, '  待撤顺序: ' + ' → '.join(parts))
        closes = f.get('close_orders') or {}
        if any(row.get('integrity_pending') for row in closes.values()):
            lines.insert(-1, '\u5e73\u4ed3\u6210\u4ea4\u6570\u91cf\u5f02\u5e38\u5f85\u6838\u5bf9\uff1b\u4fdd\u7559\u539f\u4ed3\u4f4d\u4e0eCID\uff0c\u7981\u6b62\u81ea\u52a8\u91cd\u53d1\u3002')
        if closes:
            lines.insert(-1, '在途平多（NEW/BASE独立平仓；确认成交前仍占持仓槽位）:' if dual else
                         '在途平多（不占8个入场挂单名额；确认成交前仍计持仓）:')
            for symbol, row in list(closes.items())[:self.max_rows]:
                deadline = iso(float(row.get('deadline_epoch') or 0) * 1000)
                lines.insert(-1, f'  {symbol} {row.get("phase")} status={row.get("status")} '
                             f'剩余={row.get("remaining_owned_qty")} 到期UTC={deadline} '
                             f'撤单确认中={row.get("cancel_requested", False)}')
        if dual:
            lines.insert(-1, f'状态={f.get("readiness")} 入场基准={f.get("price_reference")} '
                         f'NEW止盈4%/跟踪6%/最多6根；BASE下一根退出；25%硬止损')
            lines.insert(-1, f'warmup={f.get("warmup_file", "-")} '
                         f'诊断={f.get("warmup_error") or "正常"}')
            if f.get('external_flat_pending'):
                lines.insert(-1, '外部平仓待核对: '+str(f['external_flat_pending']))
            records = [(symbol,row) for symbol,row in (f.get('forced_close_cleanup') or {}).items()]
            records += [(row['symbol'],row) for row in (f.get('retired_manual_records') or {}).values()]
            if records:
                lines.insert(-1, '旧平仓记录（仅供人工处理；不自动查询/撤单，不拦截新策略）:')
                for symbol,row in records[:self.max_rows]:
                    lines.insert(-1, f'  {symbol} CID={row.get("client_order_id")} orderId={row.get("order_id") or "未知"}')
        return '\n'.join(lines)
