"""Incomplete execution receipts retain ownership until exact pricing arrives."""
import logging
import math
import time

LOG = logging.getLogger('v9711.dual.trade')
TERMINAL = {'FILLED','CANCELED','CANCELLED','EXPIRED','EXPIRED_IN_MATCH','REJECTED'}


def positive(value):
    try:
        value = float(value)
        return value if math.isfinite(value) and value > 0 else 0.
    except (ValueError,TypeError,OverflowError):
        return 0.


class DualFillEvidenceMixin:
    def _pending_fill_prices(self):
        pending = []
        for phase, rows in (('entry', self.tracked), ('close', self.positions)):
            for row in rows.values():
                evidence = row.get(phase+'_fill_pending')
                if evidence is None and phase == 'close':
                    evidence = row.get('close_integrity_pending')
                if evidence:
                    pending.append(dict(phase=phase, symbol=row['symbol'],
                        strategy_leg=row['strategy_leg'],
                        client_order_id=row['client_order_id'] if phase == 'entry'
                            else row['close_client_order_id'], **evidence))
        return pending


    def _new_entry_risk_ready(self):
        # A confirmed quantity without a verified price cannot be valued safely.
        # This exact-fill quarantine is independent of account stream freshness.
        return not self._dual_active or self._dual_fill_price_ready

    def _priced_fill_result(self, row, result, *, phase):
        """Caller validates exact identity and quantity bounds before this step."""
        qty = float(result.get('executedQty') or 0.)
        pending_key = phase+'_fill_pending'
        pending = row.get(pending_key)
        if pending and qty < pending['quantity']-max(1e-10,pending['quantity']*1e-9):
            return None  # A delayed NEW/partial row cannot erase a newer positive fill.
        result = dict(result)
        if qty > 0 and not positive(result.get('avgPrice')):
            quote = positive(result.get('cumQuote'))
            qty_key = 'accounted_entry_qty' if phase=='entry' else 'close_accounted_qty'
            cost_key = 'accounted_entry_notional' if phase=='entry' else 'close_accounted_notional'
            if quote:
                result['avgPrice'] = quote/qty
            elif (positive(row.get(cost_key)) and
                    math.isclose(qty,float(row.get(qty_key) or 0.),rel_tol=1e-9,abs_tol=1e-10)):
                result.update(avgPrice=row[cost_key]/qty,_reuse_accounted_cost=True)
                fills = result.get('_user_fills') or []
                result['_reuse_accounted_fee'] = not (fills and
                    math.isclose(sum(positive(fill.get('qty')) for fill in fills),qty,rel_tol=1e-9,abs_tol=1e-12)
                    and all(str(fill.get('commissionAsset') or fill.get('commission_asset') or '')=='USDT'
                            and fill.get('commission') is not None for fill in fills))
            else:
                status = str(result.get('status') or '').upper()
                if (pending and pending['status'] in TERMINAL and status not in TERMINAL
                        and math.isclose(qty,pending['quantity'],rel_tol=1e-9,abs_tol=1e-10)):
                    status = pending['status']
                changed = not pending or (pending['quantity'],pending['status']) != (qty,status)
                if changed:
                    self._dual_fill_price_ready = False  # Atomic worker guard; workers never inspect ledgers.
                    row[pending_key] = dict(quantity=qty,status=status,
                        first_seen_epoch=pending['first_seen_epoch'] if pending else time.time())
                    cid = row['client_order_id'] if phase=='entry' else row['close_client_order_id']
                    oid_field = 'order_id' if phase=='entry' else 'close_order_id'
                    if result.get('orderId'):
                        row[oid_field] = str(result['orderId'])
                        self._remember_oid(row['symbol'],cid,row[oid_field])
                    if phase=='entry':
                        row.update(fate_unknown=True,last_status='FILL_PRICE_PENDING',
                                   confirmed_filled_qty=max(qty,float(row.get('confirmed_filled_qty') or 0.)))
                        self.session_entries.observe_fill(row['symbol'],row,quantity=qty)
                    else:
                        row['close_status'] = 'FILL_PRICE_PENDING'
                    self.session_entries.timings.outcome(cid,status='FILL_PRICE_PENDING',executed_qty=qty)
                    self.ledger.save()
                    LOG.warning('dual fill price pending symbol=%s leg=%s cid=%s phase=%s status=%s '
                                'executed_qty=%s avgPrice=%r cumQuote=%r; exact identity retained, new entries paused',
                                row['symbol'],row['strategy_leg'],cid,phase,status,qty,
                                result.get('avgPrice'),result.get('cumQuote'))
                self._publish_entry_gate()
                return None
        if pending:
            # A valid earlier fill can price a same-quantity, already confirmed
            # cancellation without waiting for its account-stream terminal row.
            if (pending['status'] in TERMINAL and result.get('status') not in TERMINAL
                    and math.isclose(qty,pending['quantity'],rel_tol=1e-9,abs_tol=1e-10)):
                result['status'] = pending['status']
            row.pop(pending_key,None)
        return result
