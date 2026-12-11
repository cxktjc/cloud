"""Attribute missed entries from exact evidence without changing execution decisions."""
from ..exchange.binance_futures_trade_ws import APIError
from .submit_errors import (ConfirmedSubmitRejection, EntryQuoteUnavailable, EntrySendGateRejection,
                            ExchangeSubmitRejected, ExchangeSubmitResponseError,
                            _exception_chain, entry_permission_rejection_reason)


def submission_diagnostic(exc, *, rejected, disabled=False):
    error = ' '.join(str(exc).split())[:300] or type(exc).__name__
    reply = next((err for err in _exception_chain(exc)
                  if isinstance(err, (APIError, ExchangeSubmitRejected, ExchangeSubmitResponseError))), None)
    code = getattr(reply, 'code', None)
    detail = {'submit_error': error}
    if isinstance(code, int) and not isinstance(code, bool):
        detail['submit_error_code'] = code
    elif isinstance(code, str) and len(code) <= 12 and code.lstrip('-').isdigit():
        detail['submit_error_code'] = code
    permission = entry_permission_rejection_reason(exc) if rejected else None
    if rejected and (reply is not None or permission):
        category = 'exchange_rejected'
        if permission:
            detail['submit_error_reason'] = permission
    elif reply is None and (disabled or (rejected and isinstance(exc, ConfirmedSubmitRejection))
                             or error in ('trade broker rate limit cooldown; no request sent',
                                          'trade WS reconnect cooldown; no request sent')):
        category = 'local_not_sent'
        if isinstance(exc, EntryQuoteUnavailable):
            detail['submit_error_reason'] = 'account_gate' if exc.retry_gate == 'account' else 'quote_gate'
        elif isinstance(exc, EntrySendGateRejection):
            detail['submit_error_reason'] = exc.reason
    else:
        category = 'result_unknown' if not rejected else 'rejected_source_unknown'
    return dict(detail, submit_error_category=category)


LABELS = {
    'exchange_rejected': '交易所拒单',
    'local_not_sent': '本地拦截（未发单）',
    'result_unknown': '提交结果待核对',
    'rejected_source_unknown': '已确认拒绝，来源未确定',
    'resting_unfilled': '交易所已接单，尚未成交',
    'ended_unfilled': '交易所已接单，终结时未成交',
    'awaiting_result': '已发送，等待确认',
    'awaiting_send': '已登记，未见发送记录',
    'no_evidence': '未见匹配委托，原因未记录',
    'confirmed_absent': '原委托结果不明，后续查询确认不存在（不等同于未发送）',
}
REASONS = {
    'entry_broker_rate_limit_cooldown': '本地发单冷却，尚未发送；到期后重新检查',
    'entry_broker_reconnect_cooldown': '本地重连冷却，尚未发送；到期后重新检查',
    'entry_io_queue_full': '本地下单I/O队列暂满，尚未发送；稍后重新检查',
    'tradfi_agreement_required': '账户未签署 TradFi 合约协议',
    'symbol_reduce_only': '币对触发仓位风控，当前方向只允许减仓',
    'quote_gate': '发单前报价未通过检查',
    'account_gate': '历史记录：账户流新鲜度门控（现已移除）',
    'entry_worker_closed': '发单线程已关闭',
    'entry_signal_not_ready': '发单前 Signal 未就绪',
    'entry_bar_ended_at_send': '轮到发送时普通入场 bar 已结束',
    'entry_bar_not_started': '轮到发送时普通入场 bar 尚未开始',
    'entry_plan_bar_changed': '发送时 Signal 计划与委托的 bar 不一致',
    'entry_plan_stale_at_send': '发送时 Signal 计划或发送许可已过期',
    'entry_position_cap_at_send': '发送时持仓容量已满',
    'entry_cancel_pending_at_send': '发送前已安排撤销该委托',
    'entry_sizing_changed_at_send': '发送前资金档位已变化',
    'entry_forced_close_at_send': '该币对正在强制平仓处理',
    'entry_follow_not_allowed_at_send': '发送时该委托没有有效的补挂许可',
    'entry_id_not_allowed': '该委托已不在当前发送许可中',
    'signal_follow_agreement_rejected_for_position': '本笔补挂已被交易所拒绝：账户未签署 TradFi 合约协议',
    'signal_follow_symbol_reduce_only': '本笔补挂已被交易所拒绝：币对触发仓位风控，当前方向只允许减仓',
    'signal_follow_position_cap': '实际持仓已达补挂上限',
    'signal_follow_order_cap': '补挂名额已满',
    'signal_follow_capacity_full': '补挂容量已满',
    'signal_follow_symbol_already_held': 'Trade 已持有同一币对',
    'signal_follow_retry_wait': '补挂等待重试',
    'signal_follow_no_valid_quote': '补挂没有可用报价',
    'position_or_pending_capacity_full': '持仓或普通挂单名额已满',
    'account_not_ready_before_registration': '历史记录：账户流新鲜度门控（现已移除）',
    'entry_fill_price_pending_before_registration': '已有成交均价待核实，暂停新增风险',
    'dual_metadata_not_ready': '交易精度或币对元数据未就绪，尚未登记',
    'dual_other_bar_follow_active': '同币另一个入场bar仍有补挂目标，当前bar不重复开仓',
    'dual_no_admission_quote': 'tick/bid0没有有效准入报价，尚未登记',
    'dual_position_valuation_unavailable': '已有持仓缺有效估值，暂停新开仓',
    'dual_admission_distance_rejected': '本次报价未通过首次准入或相对换单条件，尚未登记',
    'entry_bar_expired_before_admission': 'entry bar expired before admission',
    'order_bar_expired_before_submit': '入场 bar 已过期',
    'admission_quote_expired': '历史记录：报价时龄拦截（已移除）',
    'quote_unavailable_both_sources': 'tick/bid0均无有效价格或连接已失效',
    'admission_quote_not_qualified': '入场报价未达到价差门槛',
    'post_close_reopen_cooldown': '平仓后冷却中',
    'exact_client_identity_already_used_or_plan_rejected': '委托身份已使用或该计划此前被拒绝',
    'dual_reservation_unavailable': '双腿名额、资金或当前持仓条件不满足，尚未登记',
    'dual_quantity_or_precision_changed': '发送前实际数量或价格精度已变化',
    'dual_entry_gate_changed': '发送前双腿计划、账户或预留许可已变化',
    'confirmed_absent_before_retry': '重复查询并复核账户流后确认原委托不存在，允许重试',
}


def unfilled_diagnosis(attempts):
    latest, skip = attempts.get('latest') or {}, attempts.get('last_skip')
    status = latest.get('status')
    if status == 'CONFIRMED_ABSENT':
        return 'confirmed_absent'
    error_category = latest.get('submit_error_category')
    if status == 'REJECTED':
        return 'exchange_rejected'
    if status == 'UNKNOWN':
        return error_category or 'result_unknown'
    if status == 'SUBMIT_REJECTED':
        return error_category or 'rejected_source_unknown'
    if latest.get('order_id') and status in {'CANCELED', 'CANCELLED', 'EXPIRED', 'EXPIRED_IN_MATCH'}:
        return 'ended_unfilled'
    if latest.get('order_id') and status == 'NEW':
        return 'resting_unfilled'
    if latest.get('send_epoch_ms') is not None:
        return 'awaiting_result'
    if latest:
        return 'awaiting_send'
    if skip:
        return 'local_not_sent'
    return 'no_evidence'
