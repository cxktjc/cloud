"""Per-plan LIMIT batch adapter, using trade1026's underlying REST primitive.

Only 2..5 actual sendable entries use batchOrders. One sendable member uses the
ordinary single-order adapter. Each result/error is attributed to its own CID;
transport uncertainty never triggers a blind whole-batch or single retry.
"""
from __future__ import annotations

import os
import logging
import time
from decimal import Decimal
from typing import Any, Mapping

from .submit_errors import ConfirmedSubmitRejection, EntryQuoteUnavailable, EntrySendGateRejection, require_submit_ack
from .signal_follow import follow_send_allowed
from .dual_gate import check_dual_gate

LOG = logging.getLogger('v9711_live_trade.entry_quotes')


class BatchEntryMixin:
    def _check_dual_prepared(self, symbol, cid, prepared):
        gate = self.network_io._entry_gate if self.network_io is not None else getattr(self, 'entry_gate', {})
        if not gate.get('dual_contract'):
            return
        row = gate.get('dual_entries', {}).get(cid) or {}
        if (row.get('symbol') != symbol
                or Decimal(str(prepared['qty'])) != Decimal(str(row.get('qty')))
                or Decimal(str(prepared['price'])) != Decimal(str(row.get('price')))):
            raise EntrySendGateRejection('dual_quantity_or_precision_changed')

    def _check_entry_market(self, symbol):
        # Account readiness is independent of v2's distance-tiered WS recheck.
        account = getattr(self, 'entry_account_guard', None)
        if callable(account):
            if not account():
                raise EntryQuoteUnavailable('account stream unavailable before send', retry_gate='account')
            return
        market = getattr(self, 'market_guard', None)
        if callable(market) and not market(symbol):
            raise EntryQuoteUnavailable('internal WS quotes unavailable before send')

    def _checked_entry_quote(self, symbol, cid, limit):
        capture = getattr(self, 'entry_quote_snapshot', None)
        if callable(capture):
            detail = capture(symbol, cid, limit)
            if detail['entry_qualified_by'] == 'none':
                def gap(key):
                    value = detail.get(key)
                    return f'{value:+.4%}' if value is not None else 'unavailable'
                raise EntryQuoteUnavailable('neither tick nor bid0 qualifies before send '
                    f'(tick={gap("entry_tick_gap")}, bid0={gap("entry_depth_gap")}, '
                    f'ceiling={gap("entry_gap_ceiling")})',
                                            quote_watermarks=detail.get('entry_recheck_watermarks'))
            return detail
        guard = getattr(self, 'entry_quote_guard', None)
        if callable(guard) and not guard(symbol, cid, limit):
            raise EntryQuoteUnavailable('neither tick nor bid0 qualifies before send')
        return {}

    @staticmethod
    def _log_entry_quote(symbol, cid, detail):
        if detail:
            stage = 'admission retained' if detail.get('entry_quote_policy') == 'admission_frozen' else 'pre-send'
            LOG.info('entry %s symbol=%s id=%s 满足=%s tick=%s depth_bid0=%s '
                     'tick_gap=%s depth_gap=%s gap_ceiling=%s', stage, symbol, cid,
                     detail['entry_qualified_by'], detail['entry_tick'], detail['entry_bid0'],
                     detail['entry_tick_gap'], detail['entry_depth_gap'], detail['entry_gap_ceiling'])

    def _post_batch_orders(self, orders: list[dict[str, Any]]) -> Any:
        # Runtime-only import of the existing reusable primitive, NOT either
        # live launcher. Its function supports LIMIT, GTC and explicit prices.
        from ..exchange.binance_futures_trade_ws import rest_place_order_batch
        key, secret = os.environ.get('BINANCE_API_KEY', ''), os.environ.get('BINANCE_API_SECRET', '')
        if not key or not secret:
            raise ConfirmedSubmitRejection('batch credentials unavailable; request never sent')
        return rest_place_order_batch(key, secret, orders, recv_window=5000, request_timeout=5)

    def _entry_send_check(self, row: Mapping[str, Any], *, check_quotes: bool = True) -> dict:
        symbol, cid = str(row['symbol']).upper(), str(row['client_order_id'])
        bar = int(row['order_bar_open_ms'])
        self._check_entry_market(symbol)
        if self.network_io is not None:
            following = self.network_io.check_entry(symbol, cid, bar)
        else:
            gate = getattr(self, 'entry_gate', {})
            following = check_dual_gate(gate, symbol, cid, bar, now=time.time())
            if not gate.get('dual_contract'):
                following = follow_send_allowed(gate, symbol, cid, bar, now=time.time())
        detail = self._checked_entry_quote(symbol, cid, float(row['limit_price'])) if check_quotes else {}
        from .. import config as cfg
        if not following and not bar <= time.time() * 1000 < bar + cfg.BAR_MS:
            raise ConfirmedSubmitRejection('entry order bar expired/not active before batch send')
        if time.monotonic() < self._broker_rate_limit_until_mono:
            raise ConnectionError('trade broker rate limit cooldown; no batch request sent')
        return detail

    def place_dual_limit_pair(self, requests: list[dict[str, Any]]) -> dict[str, tuple[Any, BaseException | None]]:
        """Two independently owned NEW/BASE entries for one symbol and bar.

        Batch submission is not atomic execution. Each exact CID retains its
        own ACK/error/unknown fate; a failed member never retries the pair.
        """
        if (len(requests) != 2 or {r.get('strategy_leg') for r in requests} != {'NEW', 'BASE'}
                or len({str(r['symbol']).upper() for r in requests}) != 1
                or len({int(r['order_bar_open_ms']) for r in requests}) != 1):
            raise ConfirmedSubmitRejection('dual pair requires one NEW and BASE for the same symbol/bar')
        fields = ('symbol', 'client_order_id', 'limit_price', 'notional', 'order_bar_open_ms')
        return self.place_limit_batch([{key: row[key] for key in fields} for row in requests],
                                     _dual_pair=True)

    def place_limit_batch(self, requests: list[dict[str, Any]], *, _dual_pair: bool = False) -> dict[str, tuple[Any, BaseException | None]]:
        if not 1 <= len(requests) <= 5:
            raise ValueError('One batch accepts 1..5 entries')
        ids = [str(r['client_order_id']) for r in requests]
        symbols = {str(r['symbol']).upper() for r in requests}
        pair = (_dual_pair and len(requests) == 2 and len(symbols) == 1
                and len({int(r['order_bar_open_ms']) for r in requests}) == 1)
        if len(set(ids)) != len(ids) or len(symbols) != len(requests) and not pair:
            raise ConfirmedSubmitRejection('duplicate batch identity/symbol; request never sent')
        outcome = {}
        sendable = []
        timings = getattr(self, 'entry_timings', None)
        for row in requests:
            cid = str(row['client_order_id'])
            if timings is not None:
                timings.mark(cid, 'worker')
            try:
                self._entry_send_check(row, check_quotes=False)
                prepared = self.prepare_limit(str(row['symbol']), float(row['limit_price']), float(row['notional']))
                if not prepared['ok']:
                    raise ConfirmedSubmitRejection(str(prepared['reason']))
                self._check_dual_prepared(str(row['symbol']).upper(), cid, prepared)
                # Metadata/preparation is local, but may have taken time.
                self._entry_send_check(row, check_quotes=False)
                wire = dict(symbol=str(row['symbol']).upper(),side='BUY',type='LIMIT',
                    timeInForce='GTC',positionSide='LONG',price=str(prepared['price']),
                    quantity=str(prepared['qty']),newClientOrderId=cid)
                sendable.append((row,wire))
            except Exception as exc:
                outcome[cid] = (None,exc)
        # Refilter immediately before sending; canceled/expired members do not
        # poison the valid subset, and a remaining singleton is NOT a batch.
        current=[]
        quotes={}
        for row,wire in sendable:
            try:
                quotes[str(row['client_order_id'])] = self._entry_send_check(row)
                current.append((row,wire))
            except Exception as exc:
                outcome[str(row['client_order_id'])]=(None,exc)
        if not current:
            return outcome
        if len(current)==1:
            row,wire=current[0]
            cid=str(row['client_order_id'])
            try:
                value=self.place_limit_for_bar(**row)
                outcome[cid]=(value,None)
            except Exception as exc:
                outcome[cid]=(None,exc)
            return outcome
        if self.dry_run or not self.enabled:
            replies=[dict(_simulated=True,symbol=w['symbol'],clientOrderId=w['newClientOrderId'],
                orderId='simbatch-'+w['newClientOrderId'],status='NEW',executedQty='0',avgPrice='0',
                price=w['price'],origQty=w['quantity']) for _,w in current]
        else:
            activity = getattr(self, 'request_activity', None)
            attempt = activity.begin('entry', transport='REST_BATCH', members=len(current),
                                     symbols=[wire['symbol'] for _, wire in current]) if activity else None
            failure = None
            try:
                if timings is not None:
                    for row, wire in current:
                        timings.mark(wire['newClientOrderId'], 'send', transport='REST_BATCH')
                replies=self._post_batch_orders([w for _,w in current])
                if timings is not None:
                    for row, wire in current:
                        timings.mark(wire['newClientOrderId'], 'response')
            except Exception as exc:
                failure = exc
                self._record_rate_limit(exc)
                for row,wire in current:
                    outcome[str(row['client_order_id'])]=(None,exc)
                return outcome
            finally:
                if activity:
                    activity.finish(attempt, error=failure)
        for i,(row,wire) in enumerate(current):
            cid=wire['newClientOrderId']
            self._log_entry_quote(wire['symbol'], cid, quotes[cid])
            try:
                if not isinstance(replies,list):
                    raise RuntimeError('batch response is not a list; exact fate unknown')
                matched=[r for r in replies if isinstance(r,Mapping)
                    and str(r.get('clientOrderId') or r.get('origClientOrderId') or '')==cid]
                if len(matched)>1:
                    raise RuntimeError('duplicate batch response identity; exact fate unknown')
                if matched:
                    result=matched[0]
                elif len(replies)==len(current) and isinstance(replies[i],Mapping) and not (
                        replies[i].get('orderId') or replies[i].get('clientOrderId') or replies[i].get('origClientOrderId')):
                    # Binance returns per-request errors in request order.
                    result=replies[i]
                else:
                    raise RuntimeError('batch member identity/result missing; exact fate unknown')
                self._record_rate_limit(result)
                activity = getattr(self, 'request_activity', None)
                if activity and isinstance(result, Mapping) and int(result.get('code', 0) or 0) < 0:
                    activity.member_reject(result['code'])
                result=require_submit_ack(result,symbol=wire['symbol'],client_order_id=cid)
                if quotes[cid]:
                    result=dict(result, _entry_send_quote=quotes[cid])
                outcome[cid]=(result,None)
            except Exception as exc:
                outcome[cid]=(None,exc)
        return outcome
