"""Read exact entry terminal evidence from the local account SQLite; no exchange calls."""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3


def epoch_ms(value):
    stamp = datetime.fromisoformat(value.replace('Z','+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('timestamps require an explicit timezone, for example Z')
    return int(stamp.timestamp()*1000)


def inspect_orders(database, symbols, start_ms, end_ms, *, prefix, limit=100):
    path = Path(database).resolve(strict=True)
    if not start_ms < end_ms or limit < 1:
        raise ValueError('invalid exclusive time window or output limit')
    db = sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
    result = []
    try:
        db.execute('BEGIN')  # One consistent local read snapshot.
        for symbol in sorted(set(symbols)):
            for version, raw in db.execute('SELECT version_ms,payload FROM orders WHERE key>=? AND key<?',
                                          (symbol+':',symbol+';')):
                row = json.loads(raw)
                updated = int(row.get('updated_at_ms') or version)
                if (row.get('symbol') != symbol or not str(row.get('client_order_id') or '').startswith(prefix)
                        or not start_ms <= updated < end_ms):
                    continue
                item = {key:row.get(key) for key in ('symbol','client_order_id','order_id','status',
                    'order_side','position_side','price','original_quantity','executed_quantity','average_price',
                    'execution_type','source')}
                item.update(updated_at_ms=updated,updated_at_utc=datetime.fromtimestamp(
                    updated/1000,timezone.utc).isoformat(timespec='milliseconds'))
                result.append(item)
    finally:
        db.close()
    result.sort(key=lambda row:(row['updated_at_ms'],row['symbol'],row['client_order_id']))
    return dict(order_count=len(result),truncated=len(result)>limit,orders=result[:limit],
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
    args = parser.parse_args()
    output=inspect_orders(args.database,[s.upper() for s in args.symbols],epoch_ms(args.start),
                          epoch_ms(args.end),prefix=args.prefix,limit=args.limit)
    print(json.dumps(output,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
