"""Per-plan LIMIT batch adapter, using trade1026's underlying REST primitive.

Legacy batches use the single-order adapter for one sendable member. A dual
NEW/BASE pair shares admission and sends two members or neither. Each result/error is attributed to its own CID;
transport uncertainty never triggers a blind whole-batch or single retry.
"""
from __future__ import annotations

import os
import logging
import time
from decimal import Decimal
from typing import Any, Mapping

from .submit_errors import (ConfirmedSubmitRejection, EntryQuoteUnavailable, EntrySendGateRejection,
                            EntrySendDeferred, require_submit_ack)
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
        signal = getattr(self, 'entry_signal_guard', None)
        if callable(signal) and not signal():
            raise EntrySendGateRejection('entry_signal_not_ready', 'signal reader publication is stale')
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
        dual_contract = bool(getattr(self.network_io, '_entry_gate', getattr(self, 'entry_gate', {})).get('dual_contract'))
        if not following and not bar <= time.time() * 1000 < bar + cfg.BAR_MS:
            if dual_contract:
                raise EntrySendGateRejection('entry_bar_ended_at_send')
            raise ConfirmedSubmitRejection("entry order bar expired/not active before batch send")
        if time.monotonic() < self._broker_rate_limit_until_mono:
            raise EntrySendDeferred('entry_broker_rate_limit_cooldown',
                                    retry_at_mono=self._broker_rate_limit_until_mono)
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
        if pair and len(sendable) != 2:
            # Never send only the prepared half of an initial NEW/BASE pair.
            failure = next(error for _,error in outcome.values())
            for cid in ids:
                outcome.setdefault(cid,(None,failure))
            return outcome
        # Refilter immediately before sending. Legacy batches retain a valid
        # subset; dual pairs share quote admission and never become singletons.
        current=[]
        quotes={}
        quote_failures={}
        for row,wire in sendable:
            try:
                quotes[str(row['client_order_id'])] = self._entry_send_check(row)
                current.append((row,wire))
            except Exception as exc:
                outcome[str(row['client_order_id'])]=(None,exc)
                quote_failures[str(row['client_order_id'])]=exc
        if pair and quote_failures:
            if current and all(isinstance(exc,EntryQuoteUnavailable) and exc.retry_gate == 'quote'
                               for exc in quote_failures.values()):
                # A successful sibling's same-symbol quote qualifies the
                # whole pair. Preserve each leg's own price and gap evidence.
                source_cid = str(current[0][0]['client_order_id'])
                shared = quotes[source_cid]
                gate = self.network_io._entry_gate if self.network_io is not None else getattr(self,'entry_gate',{})
                from .entry_quotes import qualify_quote
                for row,wire in sendable:
                    cid = str(row['client_order_id'])
                    if cid not in quote_failures:
                        continue
                    detail = qualify_quote(dict(tick=shared.get('entry_tick'),bid0=shared.get('entry_bid0'),
                        source=shared.get('entry_quote_source')),float(row['limit_price']),
                        gate.get('entry_gap_limits',{}).get(cid,shared.get('entry_gap_ceiling')))
                    detail.update(entry_qualified_by='paired_leg',entry_quote_policy='paired_admission',
                                  entry_send_check='paired_leg_passed',entry_pair_source_cid=source_cid,
                                  entry_check_signal_limit=float(row['limit_price']))
                    quotes[cid] = detail
                    if timings is not None:
                        timings.quote_check(cid,detail)
                    outcome.pop(cid,None)
                current = list(sendable)
            else:
                failure = next(iter(quote_failures.values()))
                # Keep each failed leg's own quote and distance envelope.
                # The pair still sends neither when both fail, but copying
                # NEW's exception onto BASE would falsely report NEW's 1.85%
                # threshold/gaps as BASE's independently checked evidence.
                return {cid:outcome.get(cid,(None,failure)) for cid in ids}
        if not current:
            return outcome
        # This records quote preflight, not an exchange ACK.
        for row, _ in current:
            cid = str(row['client_order_id'])
            self._log_entry_quote(str(row['symbol']).upper(), cid, quotes[cid])
        if pair:
            # Logging can yield or block. Do not let it carry an otherwise
            # eligible pair across the ordinary bar's actual send deadline.
            try:
                for row,wire in current:
                    self._entry_send_check(row,check_quotes=False)
            except Exception as exc:
                return {cid:(None,exc) for cid in ids}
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
