"""Read-only explanations of each 2.5%/3% leg, outside WS dispatch."""
from collections import Counter
import math

from .. import config as cfg
from ..dual_model import OFFSETS, GROSS_CAP


RISK_LABELS = {
    'base_extra_credits_full':'额外BASE两腿额度已被挂单、待撤、未知或持仓占用',
    'base_extra_signal_full_or_unavailable':'Signal已满仓或未就绪，不开放额外BASE',
    'base_extra_base_only':'额外额度仅支持当bar普通BASE，不能用于NEW或补挂',
    'position_slots_full':'4个持仓名额已被实际持仓或退出锁占满',
    'pending_groups_full':'8笔挂单名额已满（同币同bar NEW+BASE算1笔；换单待撤不占，其他待撤仍占用）',
    'rotation_slot_reserved':'换单名额已保留给更近候选，等待报价、账户或发送条件复核',
    'follow_orders_full':'独立3笔补挂单名额已满（不占普通挂单名额）',
    'external_flat_unconfirmed':'当前外部平仓证据待核对', 'reopen_cooldown':'当前重新开仓冷却中',
    'four_slots_reserved':'4槽已被持仓、挂单或退出锁占满', 'same_bar_exit_lock':'同bar退出后禁止重开',
    'same_symbol_exiting':'同币正在退出', 'legacy_exposure':'旧策略实际持仓尚未结束',
    'leg_or_position_weight_blocked':'同币跨bar、重复腿或资金档位不允许',
    'same_symbol_two_legs':'同币已有两条腿',
    'cross_bar_same_symbol':'同币已有其他入场bar的腿，禁止跨bar补挂',
    'same_leg_already_occupied':'同币同bar该腿已经占用',
    'position_weight_zero':'当前持仓组合没有可用资金档位',
    'equity_invalid':'权益无效', 'precision_or_minimum':'精度或最低下单要求不通过',
    'gross_cap_1p6':'完整下单量（含最低金额补量）超过1.6x敞口',
    'gross_cap_exceeded':f'完整下单量（含最低金额补量）超过{GROSS_CAP:g}x敞口',
    'filled_plus_entry_gross_cap':f'实际持仓加本单成交后超过{GROSS_CAP:g}x敞口（不含其他挂单）',
}


def signal_reason(code, feature, leg):
    if code == 'qv_above_threshold':
        return f'QV20={feature["qv20"]:.10g} > {leg}阈值={feature["thresholds"][leg]:.10g}'
    if code == 'dvol_above_cap':
        return f'dvol20={feature["dvol20"]:.4%} > 1.5%'
    return {'qv_nonpositive':'QV20非正数', 'reference_unavailable':'入场基准价缺失',
            'warmup_unavailable':'当月warmup不可用',
            'completed_features_unavailable':'已完成K线特征未就绪'}.get(code,code)


def pair_diagnostics(trade, payload, status, *, now, prices, limit=8):
    features = payload.get('entry_eligibility') or {}
    groups = {}
    for row in payload.get('candidate_templates') or []:
        groups.setdefault(row['symbol'],{})[row['strategy_leg']] = row
    owned = list(trade.tracked.values())+list(trade.positions.values())
    priority = {r['symbol'] for r in owned}
    symbols = set(features)|set(groups)|priority
    def rank(symbol):
        legs = groups.get(symbol,{})
        anchor = legs.get('NEW') or legs.get('BASE')
        price = prices.get(symbol)
        distance = abs(price/anchor['limit_price']-1) if anchor and price else math.inf
        return (symbol not in priority, distance, symbol)
    summary = Counter(code for f in features.values() for reasons in f.get('blocked',{}).values()
                      for code in reasons)
    rows = []
    ordinary_count = len(trade.dual_book.pending_groups())
    valuation_missing = any(r['symbol'] not in prices for r in trade.positions.values())
    for symbol in sorted(symbols,key=rank)[:limit]:
        feature, legs = features.get(symbol,{}), groups.get(symbol,{})
        remembered = getattr(trade,'_dual_touch_events',{}).get(symbol)
        quote = trade.market.admission_quote(symbol,event=remembered)
        price = quote.get('selected')
        anchor = legs.get('NEW') or legs.get('BASE')
        ordinary_gap = trade._dual_first_admission_gap(legs, ordinary_count) if anchor else cfg.DUAL_NEW_PLACE_GAP
        output = dict(symbol=symbol, qv20=feature.get('qv20'), legs={})
        if quote.get('selected') is None:
            output['quote_ages'] = trade.market.quote_diagnostics(symbol)
        for leg in ('NEW','BASE'):
            plan = legs.get(leg)
            if leg == 'BASE' and plan:
                extra = trade._base_extra_plans(legs,now)
                if extra:
                    plan = anchor = extra['BASE']
                    ordinary_gap = trade._dual_first_admission_gap(extra,ordinary_count)
            current = next((r for r in trade.tracked.values()
                            if r['symbol']==symbol and r['strategy_leg']==leg),None)
            position = next((r for r in trade.positions.values()
                            if r['symbol']==symbol and r['strategy_leg']==leg),None)
            reference = feature.get('reference_price')
            target = (current or plan or {}).get('limit_price')
            if target is None and reference:
                target = reference*(1-OFFSETS[leg])
            blocked = feature.get('blocked',{}).get(leg,[])
            if current:
                kind = '已补挂单（独立3张名额，不占普通8笔）' if current.get('signal_follow') else '已挂单（普通）'
                if current.get('base_extra'):
                    kind = '额外BASE普通挂单（独立2腿额度，豁免普通3倍敞口）'
                if current.get('rotation_retiring'):
                    kind = '换单旧组（独立待撤，不占普通8组）'
                reason = kind+('，等待撤单确认' if current.get('cancel_requested') else '')
                wait = float(current.get('cancel_not_before_epoch') or 0)-now
                if current.get('cancel_requested') and wait > 0:
                    reason = kind+f'，未满15秒最短保留，{wait:.1f}秒后可撤'
                if current.get('fate_unknown'):
                    reason = (kind+'，' if current.get('rotation_retiring') else '')+'委托结果未知，按原CID核对中'
            elif position:
                reason = '已持有该腿'+('（额外BASE）' if position.get('base_extra') else '')
            elif status == 'signal_reader_stale':
                reason = 'Signal读取线程暂时滞后：暂停新单；原有效期内保留已有委托'
            elif status == 'signal_source_changing':
                reason = 'Signal文件正在原子更新：暂停新单；原有效期内保留已有委托'
            elif status != 'valid' or not payload.get('signal_ready'):
                reason = 'Signal未就绪：'+str(payload.get('readiness_reason') or status)
            elif blocked:
                reason = '；'.join(signal_reason(c,feature,leg) for c in blocked)
            elif plan is None:
                reason = 'Signal未提供此腿及过滤明细，原因待确认'
            elif not plan['order_bar_open_ms'] <= now*1000 < plan['order_bar_open_ms']+cfg.BAR_MS:
                reason = '入场bar已过期或尚未开始'
            elif price is None:
                reason = 'tick/bid0均无有效准入报价：'+str(quote.get('missing_reason') or 'unknown')
            elif anchor and (price/anchor['limit_price']-1) > ordinary_gap+1e-12:
                reason = f'{anchor["strategy_leg"]}锚点距离={price/anchor["limit_price"]-1:+.4%} > 普通首次{ordinary_gap:.2%}'
                if ordinary_count >= 4 and price/anchor['limit_price']-1 <= cfg.CANCEL_GAP+1e-12:
                    reason += '；仅在相对换单条件通过时可替换，见换组比较'
            else:
                past = trade.ledger.state.get('dual_entry_outcomes',{}).get(plan['plan_key'])
                if past and (not past.get('retry') or now < past.get('retry_after',0)):
                    reason = f'本bar该腿已处理 status={past.get("status")}；'+str(past.get('error') or '不重复发单')
                elif not trade._new_entry_risk_ready():
                    reason = '精确订单已有成交量，成交均价待核实，暂停新入场'
                elif not trade._precision_ready:
                    reason = '交易精度尚未就绪'
                elif valuation_missing:
                    reason = '当前已占用腿缺少有效估值报价'
                else:
                    check = trade.dual_book.check_entry(plan,prices=dict(prices,**{symbol:price}),
                                                       prepare=trade.client.prepare_limit)
                    if check['ok']:
                        reason = ('本bar触价记录已保留，按原限价等待发送条件；不等待下一条行情'
                                  if quote.get('touch_evidence') else
                                  '当前检查通过，等待WS调度；发送前再次复核')
                    else:
                        reason = RISK_LABELS.get(check['reason'],check['reason'])
                        if check.get('detail'):
                            reason += '：'+check['detail']
                        if 'requested' in check:
                            reason += f'（需{check["requested"]:.6f}U / 可用{check["available"]:.6f}U）'
            output['legs'][leg] = dict(limit_price=target,reason=reason)
        rows.append(output)
    return dict(rows=rows,total_symbols=len(symbols),blocked_counts=dict(summary),
                global_reason='' if status=='valid' and payload.get('signal_ready') else
                    str(payload.get('readiness_reason') or status))


def quote_age_lines(rows):
    """Keep last receipt, time already spent, and current authority distinct."""
    names = dict(tick='成交tick', relay='depth5转发', bookTicker='bookTicker')
    reasons = dict(no_quote='未收到', disconnected='连接已断', generation_revoked='旧连接',
        no_live_quote='尚无有效缓存', invalid_book='无效盘口', available='有效报价',
        unavailable='不可用')
    outcomes = dict(source_age_observed='源龄偏大，报价仍已缓存', future_timestamp='未来时间不合格',
        late_touch='保留本bar触价', duplicate_or_old_update='重复或旧更新ID',
        exchange_time_regressed='交易所时间倒序', source_time_rejected='源时间不合格', invalid_book='无效盘口')
    available = [names.get(source, source) for source, ages in rows.items()
                 if ages.get('reason') == 'available']
    usable = [(ages['effective_age_ms'], source, ages) for source, ages in rows.items()
              if ages.get('effective_age_ms') is not None]
    if available:
        status = '可用来源 '+ '、'.join(available)
    else:
        status = '当前三路均不可用' if len(rows) == 3 else '当前无可用报价'
    if usable:
        age, source, ages = min(usable, key=lambda item: item[0])
        status += (f'；最新缓存 {names.get(source,source)} {age:.1f}ms'
                   f'（{reasons.get(ages.get("reason"),ages.get("reason"))}，时龄仅诊断）')
    lines = ['    入场报价：'+status]
    receipt, delays, rejected = [], [], []
    for source, ages in rows.items():
        name = names.get(source, source)
        received = ages.get('last_message_age_ms')
        if received is None:
            receipt.append(name+' 未收到')
            continue
        receipt.append(f'{name} {received:.1f}ms')
        delay = ages.get('last_message_source_age_ms')
        if delay is not None:
            delays.append(f'{name} {delay:.1f}ms')
        outcome = ages.get('last_message_outcome')
        if outcome and outcome != 'cache_updated':
            rejected.append(name+' '+outcomes.get(outcome,outcome))
    lines.append('    距上次收报：'+'｜'.join(receipt))
    if delays:
        lines.append('    上次到达时已晚：'+'｜'.join(delays))
    if rejected:
        lines.append('    最近收报处理：'+'；'.join(rejected))
    relay = rows.get('relay') or {}
    # Normal one-digit forwarding times do not need another line per symbol.
    # Keep the split when a late message actually needs attribution.
    if (relay.get('sender_to_receiver_ms') is not None
            and relay.get('last_message_source_age_ms',0) > relay.get('diagnostic_reference_ms',150)):
        lines.append(f'    转发迟到分段：交易所→行情机={relay["exchange_to_sender_ms"]:.1f}ms '
            f'行情机排队={relay["sender_queue_ms"]:.1f}ms 发送→交易机={relay["sender_to_receiver_ms"]:.1f}ms'
            '（含跨机时钟差）')
    return lines


def pair_lines(data):
    lines = ['双挂单逐腿判断（优先展示当前挂单/持仓，再按报价距离；不是成交承诺）:']
    if data.get('global_reason'):
        lines.append('  全局入场暂停：'+data['global_reason'])
    counts = data.get('blocked_counts') or {}
    if counts:
        labels = dict(qv_above_threshold='QV超阈值',qv_nonpositive='QV非正',
                      dvol_above_cap='波动超限',reference_unavailable='基准价缺失',
                      warmup_unavailable='warmup缺失',completed_features_unavailable='特征未就绪')
        lines.append('  全池过滤（腿数；多原因可重复计数）: '+
                     ' '.join(f'{labels.get(k,k)}={v}' for k,v in sorted(counts.items())))
    for row in data.get('rows',[]):
        lines.append('  '+row['symbol'])
        if row.get('quote_ages'):
            lines.extend(quote_age_lines(row['quote_ages']))
        for leg,offset in (('NEW',2.5),('BASE',3)):
            item = row['legs'][leg]
            price = item['limit_price']
            lines.append(f'    {leg} 偏移{offset:g}% 限价='+(f'{price:.10g}' if price else '不可用')+
                         '：'+item['reason'])
    if not data.get('rows'):
        lines.append('  暂无逐币明细，等待Signal特征发布')
    if data.get('total_symbols',0)>len(data.get('rows',[])):
        lines.append(f'  本屏{len(data["rows"])} / 全池{data["total_symbols"]}币对')
    return lines


def rotation_blocker_text(data):
    """Render the bounded decision-time snapshot, never rescan live orders."""
    labels = dict(cancel_pending='已待撤', outcome_unknown='结果未知', ack_pending='未确认接单',
                  quote_unavailable='无可用报价', owned_or_plan_not_retained='已成交/锁定或计划不再保留')
    blocked = data.get('blocked_groups') or {}
    return '，'.join(f'{symbol}:{labels.get(reason, reason)}'
                    for symbol, reason in list(blocked.items())[:8])


def rotation_lines(data):
    if not data:
        return []
    minimum_groups = int(data.get('minimum_groups') or 4)
    retiring_limit = int(data.get('max_retiring_groups') or 8)
    lines = [f'普通挂单距离换组: 至少{minimum_groups}组才比较；NEW/配对组按{cfg.DUAL_NEW_PLACE_GAP:.2%}、BASE_ONLY按{cfg.DUAL_BASE_FILL_PLACE_GAP:.2%}补空位，'
             '达到门槛后少于5组改善≥0.30个百分点，5组起≥0.22个百分点，'
             f'5组起且距离相近时≥0.20个百分点；普通换组上限2.1%，急跌准入及换组上限{cfg.DUAL_RAPID_GAP:.2%}。'
             f'换组新组直接batch，旧组单独待撤，不等上一轮撤单确认；最多{retiring_limit}组待撤，满额才暂停新增换组。']
    backlog = int(data.get('rotation_backlog_groups') or 0)
    if backlog:
        state = '待撤已满，暂停新增换组' if backlog >= retiring_limit else '未达上限，允许继续比较换组'
        lines.append(f'  换单积压保护: 旧组待撤{backlog}/{retiring_limit}组，{state}；普通空位仍按首次准入新增。')
    pending = data.get('pending')
    if pending:
        lines.append(f'  换组进行中: {pending["victim"]} → {pending["challenger"]} '
            f'发起时原组距离={pending["victim_gap"]:+.4%} 新组距离={pending["challenger_gap"]:+.4%} '
            f'所需改善={pending["minimum_improvement"]:.4%} '
            f'旧组全部零成交终态={pending["victim_terminal"]}；遵守15秒保留及逐张撤单1.5秒间隔。')
    last = data.get('last') or {}
    labels = dict(incumbent_quote_unavailable='旧组缺有效报价，暂不能比较',
        no_rotatable_incumbent='没有可安全替换的旧组（仅排除各自受阻组）',
        rotation_slot_unavailable='换单恢复后仍无普通名额，禁止超额登记',
        above_admission_range='报价不在当前普通空位或相对换单准入范围',
        insufficient_improvement='距离改善未达换组门槛',await_exact_group_terminal='等待旧组全部精确终态',
        challenger_rebounded='新候选反弹，当前距离不再满足原换组门槛',
        challenger_not_executable='新候选数量、仓位或风控检查未通过',
        victim_filled='旧组成交，取消换组预留',challenger_plan_changed='新候选计划已变化',
        signal_unavailable='Signal不可用',order_bar_expired='原入场bar到期',
        reserved='换组预留已登记',replacement_registered='新组已登记发送',
        retiring_backlog='换单待撤组数达到上限，暂停新增换组',
        below_minimum_groups='普通组数未到换组门槛，只按首次准入补空位')
    if last:
        line = f'  最近比较: {last.get("victim", "-")} → {last.get("challenger", "-")}：'+labels.get(last['reason'],last['reason'])
        for key,label in (('victim_gap','旧组'),('challenger_gap','新组'),('minimum_improvement','所需改善')):
            if key in last:
                line += f' {label}={last[key]:+.4%}'
        if last.get('blocking_reason'):
            line += '：'+RISK_LABELS.get(last['blocking_reason'],last['blocking_reason'])
        lines.append(line)
        blocked = rotation_blocker_text(last)
        if blocked:
            lines.append('    本次不参与换单的旧组: '+blocked+'；原CID及名额仍保留。')
    return lines
