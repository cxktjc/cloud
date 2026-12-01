"""Read exact entry terminal evidence from the local account SQLite; no exchange calls."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sqlite3


def epoch_ms(value):
    stamp = datetime.fromisoformat(value.replace('Z','+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('timestamps require an explicit timezone, for example Z')
    return int(stamp.timestamp()*1000)


def utc_ms(stamp):
    return datetime.fromtimestamp(stamp/1000,timezone.utc).isoformat(timespec='milliseconds')


def event_history(db, orders, prefix, max_rows):
    """Bound the raw-event scan; recover fields omitted by normalized orders."""
    wanted = {(r['symbol'],str(r['order_id']),r['client_order_id']):r for r in orders}
    latest = int(db.execute('SELECT COALESCE(MAX(seq),0) FROM events').fetchone()[0])
    lower = max(0,latest-max_rows)
    events, fills, scanned = [], [], 0
    # Strip only the documented entry suffix, never infer all account orders
    # from an unrelated user's prefix. Context is evidence, not owned inventory.
    owner_prefix = prefix[:-6] if prefix.endswith('entry_') else prefix
    for seq,received,stamp,raw in db.execute(
            'SELECT seq,received_ms,transaction_ms,payload FROM events WHERE seq>? AND seq<=? '
            'AND event_type=? ORDER BY seq',(lower,latest,'ORDER_TRADE_UPDATE')):
        scanned += 1
        data = json.loads(raw)
        row = data.get('o') or {}
        symbol,cid,oid = row.get('s'),str(row.get('c') or ''),str(row.get('i') or '')
        key = symbol,oid,cid
        stamp = int(data.get('T') or stamp or data.get('E') or 0)
        summary = dict(symbol=symbol,client_order_id=cid,order_id=oid,status=row.get('X'),
            execution_type=row.get('x'),side=row.get('S'),position_side=row.get('ps'),
            price=row.get('p'),quantity=row.get('q'),executed_quantity=row.get('z'),
            average_price=row.get('ap'),exchange_utc=utc_ms(stamp),exchange_ms=stamp,
            received_utc=utc_ms(int(received)),seq=seq)
        if key in wanted:
            events.append(summary)
            order = wanted[key]
            try:
                price = float(row.get('p') or 0)
            except (TypeError,ValueError,OverflowError):
                price = 0
            if order.get('price') is None and math.isfinite(price) and price > 0:
                order.update(price=price,price_source='raw_ORDER_TRADE_UPDATE')
            if row.get('x') == 'NEW' and row.get('X') == 'NEW':
                previous = order.get('first_new_ms')
                order['first_new_ms'] = min(previous,stamp) if previous is not None else stamp
                order['first_new_utc'] = utc_ms(order['first_new_ms'])
        if cid.startswith(owner_prefix) and row.get('x') == 'TRADE' and float(row.get('l') or 0)>0:
            fills.append(summary)
    cancelled = [e['exchange_ms'] for e in events if e['status'] in ('CANCELED','EXPIRED','EXPIRED_IN_MATCH')]
    context = [row for row in fills if any(abs(row['exchange_ms']-stamp)<=2000 for stamp in cancelled)]
    return dict(seq_after_exclusive=lower,seq_through_inclusive=latest,
        order_events_scanned=scanned,bounded_scan=True,events=events,
        nearby_prefix_fills=context[:50],nearby_prefix_fills_truncated=len(context)>50,
        note='Nearby fills are within 2s of a selected cancellation; they do not prove the position-cap reason. '
             'A bounded/retained event history may lack the original NEW event.')


def inspect_orders(database, symbols, start_ms, end_ms, *, prefix, limit=100,
                   client_ids=None, with_events=False, max_event_rows=100000):
    path = Path(database).resolve(strict=True)
    if not start_ms < end_ms or limit < 1 or max_event_rows < 1:
        raise ValueError('invalid exclusive time window or output limit')
    db = sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
    result, history = [], None
    client_ids = frozenset(client_ids or ())
    try:
        db.execute('BEGIN')  # One consistent local read snapshot.
        for symbol in sorted(set(symbols)):
            for version, raw in db.execute('SELECT version_ms,payload FROM orders WHERE key>=? AND key<?',
                                          (symbol+':',symbol+';')):
                row = json.loads(raw)
                updated = int(row.get('updated_at_ms') or version)
                if (row.get('symbol') != symbol or not str(row.get('client_order_id') or '').startswith(prefix)
                        or client_ids and row.get('client_order_id') not in client_ids
                        or not start_ms <= updated < end_ms):
                    continue
                item = {key:row.get(key) for key in ('symbol','client_order_id','order_id','status',
                    'order_side','position_side','price','original_quantity','executed_quantity','average_price',
                    'execution_type','source')}
                if item['price'] is None:
                    item['price']=row.get('limit_price')
                item.update(updated_at_ms=updated,updated_at_utc=utc_ms(updated))
                result.append(item)
        result.sort(key=lambda row:(row['updated_at_ms'],row['symbol'],row['client_order_id']))
        if with_events and result:
            history=event_history(db,result[:limit],prefix,max_event_rows)
    finally:
        db.close()
    return dict(order_count=len(result),truncated=len(result)>limit,orders=result[:limit],raw_history=history,
                note='Latest cumulative local order records only; missing rows do not prove no submission. '
                     'updateTime is exchange order-update time, not first acceptance time.')


def main():
    from v9711_live import config as cfg
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database',type=Path,default=cfg.ACCOUNT_STREAM_DIR/'events.sqlite3')
    parser.add_argument('--symbols',nargs='+',required=True)
    parser.add_argument('--start',required=True)
    parser.add_argument('--end',required=True)
    parser.add_argument('--prefix',default=cfg.ORDER_CLIENT_PREFIX+'_entry_')
    parser.add_argument('--limit',type=int,default=100)
    parser.add_argument('--client-ids',nargs='+',help='Exact CID filter; no symbol-only fill attribution.')
    parser.add_argument('--with-events',action='store_true',help='Read retained raw order events and nearby prefix fills.')
    parser.add_argument('--max-event-rows',type=int,default=100000,help='Maximum trailing sequence range to inspect.')
    args = parser.parse_args()
    output=inspect_orders(args.database,[s.upper() for s in args.symbols],epoch_ms(args.start),
                          epoch_ms(args.end),prefix=args.prefix,limit=args.limit,client_ids=args.client_ids,
                          with_events=args.with_events,max_event_rows=args.max_event_rows)
    print(json.dumps(output,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
