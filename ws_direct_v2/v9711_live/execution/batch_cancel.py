"""Exact-CID, same-symbol USD-M cancellation; never cancel-all or infer absence."""
import math
import os
import time

from .order_identity import matches_order_identity
from .submit_errors import ConfirmedSubmitRejection


class BatchCancelMixin:
    def _delete_batch_orders(self, symbol, client_ids):
        from ..exchange.binance_futures_trade_ws import rest_cancel_order_batch
        key, secret = os.environ.get('BINANCE_API_KEY', ''), os.environ.get('BINANCE_API_SECRET', '')
        if not key or not secret:
            raise ConfirmedSubmitRejection('batch cancel credentials unavailable; request never sent')
        return rest_cancel_order_batch(key, secret, symbol, client_ids,
                                       recv_window=5000, request_timeout=5)

    def cancel_batch(self, requests):
        """Return each exact member independently; malformed replies retain ownership."""
        if not 1 <= len(requests) <= 10:
            raise ValueError('batch cancel accepts 1..10 exact orders')
        symbols = {str(r.get('symbol') or '').upper() for r in requests}
        ids = [str(r.get('client_order_id') or '') for r in requests]
        if len(symbols) != 1 or '' in symbols or not all(ids) or len(set(ids)) != len(ids):
            raise ValueError('batch cancel requires one symbol and unique nonempty CIDs')
        symbol = next(iter(symbols))
        if self.dry_run or not self.enabled:
            replies = [dict(_simulated=True, symbol=symbol, clientOrderId=r['client_order_id'],
                            orderId=r.get('order_id'), status='CANCELED', executedQty='0', avgPrice='0')
                       for r in requests]
        else:
            if self.network_io is not None and not self.network_io.in_worker():
                raise ConfirmedSubmitRejection('batch cancel requires background worker; request never sent')
            if time.monotonic() < self._broker_rate_limit_until_mono:
                raise ConfirmedSubmitRejection('batch cancel rate limit cooldown; request never sent')
            activity = getattr(self, 'request_activity', None)
            attempt = activity.begin('cancel', symbol, members=len(ids), transport='REST_CANCEL_BATCH') if activity else None
            failure = None
            try:
                replies = self._delete_batch_orders(symbol, ids)
            except Exception as exc:
                failure = exc
                self._record_rate_limit(exc)
                raise
            finally:
                if activity:
                    activity.finish(attempt, error=failure)
        if not isinstance(replies, list):
            raise RuntimeError('batch cancel response is not a list; exact outcomes retained')
        errors = []
        for value in replies:
            if isinstance(value, dict) and value.get('code') is not None:
                self._record_rate_limit(value)
                errors.append(str(value.get('code'))+':'+str(value.get('msg') or ''))
        results = {}
        for request in requests:
            cid = str(request['client_order_id'])
            matches = [r for r in replies if isinstance(r, dict)
                       and str(r.get('clientOrderId') or r.get('origClientOrderId') or '') == cid]
            if (len(matches) == 1 and matches_order_identity(matches[0], symbol=symbol,
                    client_order_id=cid, order_id=request.get('order_id'))
                    and self._valid_cancel_quantity(matches[0], request)
                    and matches[0].get('status') in {'NEW', 'PARTIALLY_FILLED', 'FILLED',
                        'CANCELED', 'CANCELLED', 'EXPIRED', 'EXPIRED_IN_MATCH'}):
                value = dict(matches[0], _source='REST_CANCEL_BATCH')
                if float(value['executedQty']) == 0:
                    value['avgPrice'] = '0'  # No fill cost exists for a zero-fill reply.
                results[cid] = (value, None)
            else:
                results[cid] = (None, RuntimeError('batch cancel member missing/conflicting/error; '
                    'retain exact CID '+cid+(' responses='+','.join(errors) if errors else '')))
        return results

    @staticmethod
    def _valid_cancel_quantity(reply, request):
        # Never free an order as zero-filled when cumulative fill is absent or
        # malformed. A per-member API error wins even over a status field.
        try:
            qty = float(reply['executedQty'])
            code = float(reply.get('code') or 0)
            requested = float(request.get('qty', float('inf')))
            return (math.isfinite(code) and code >= 0 and math.isfinite(qty) and qty >= 0
                    and qty <= requested+1e-8
                    and (reply.get('status') != 'FILLED' or qty > 0))
        except (KeyError, TypeError, ValueError, OverflowError):
            return False
