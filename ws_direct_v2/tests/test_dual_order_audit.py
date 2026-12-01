"""Read real collector SQLite, retain CID identity and recover raw price/NEW evidence."""
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from scripts.audit_dual_entry_orders import inspect_orders


class DualOrderAuditTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path=Path(self.temp.name)/'events.sqlite3'
        self.db=sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript('CREATE TABLE orders(key TEXT PRIMARY KEY,version_ms INTEGER,payload TEXT);'
            'CREATE TABLE events(seq INTEGER PRIMARY KEY,received_ms INTEGER,transaction_ms INTEGER,event_type TEXT,payload TEXT);')
        self.cid='v9712l_entry_exact'
        order=dict(symbol='HUSDT',client_order_id=self.cid,order_id=12,status='CANCELED',
                   updated_at_ms=5000,executed_quantity=0)
        self.db.execute('INSERT INTO orders VALUES (?,?,?)',('HUSDT:12',5000,json.dumps(order)))
        self.event(1,1000,self.cid,12,'NEW')
        self.event(2,5000,self.cid,12,'CANCELED')
        self.event(3,5000,'v9712l_entry_other',13,'TRADE',symbol='OTHERUSDT')
        self.event(4,5000,self.cid,99,'NEW')  # Same CID, wrong exchange order: never mix.
        self.db.commit()

    def event(self,seq,stamp,cid,oid,status,*,symbol='HUSDT'):
        event=dict(e='ORDER_TRADE_UPDATE',T=stamp,o=dict(s=symbol,c=cid,i=oid,x=status,X=status,
                   p='0.00656',q='1153',z='0',ap='0',l='1' if status=='TRADE' else '0',S='BUY',ps='LONG'))
        self.db.execute('INSERT INTO events VALUES (?,?,?,?,?)',(seq,stamp+3,stamp,'ORDER_TRADE_UPDATE',json.dumps(event)))

    def inspect(self,**kw):
        return inspect_orders(self.path,['HUSDT'],0,6000,prefix='v9712l_entry_',with_events=True,**kw)

    def test_raw_price_and_first_new_recovered_without_database_changes(self):
        before=hashlib.sha256(self.path.read_bytes()).hexdigest()
        out=self.inspect(client_ids=[self.cid])
        self.assertEqual(out['orders'][0]['price'],.00656)
        self.assertEqual(out['orders'][0]['first_new_ms'],1000)
        self.assertEqual(len(out['raw_history']['events']),2)
        self.assertEqual(out['raw_history']['nearby_prefix_fills'][0]['symbol'],'OTHERUSDT')
        self.assertEqual(hashlib.sha256(self.path.read_bytes()).hexdigest(),before)

    def test_bounded_history_does_not_invent_missing_first_new(self):
        out=self.inspect(max_event_rows=3)
        self.assertEqual(out['orders'][0]['price'],.00656)
        self.assertNotIn('first_new_ms',out['orders'][0])
        self.assertEqual(out['raw_history']['seq_after_exclusive'],1)

    def test_exact_cid_filter_and_exclusive_time_bound(self):
        out=self.inspect(client_ids=['missing'])
        self.assertEqual(out['order_count'],0)
        out=inspect_orders(self.path,['HUSDT'],0,5000,prefix='v9712l_entry_')
        self.assertEqual(out['order_count'],0)

    def test_missing_database_is_not_created(self):
        missing=self.path.parent/'missing.sqlite3'
        with self.assertRaises(FileNotFoundError):
            inspect_orders(missing,[],0,1,prefix='v9712l_entry_')
        self.assertFalse(missing.exists())


if __name__=='__main__':unittest.main()
