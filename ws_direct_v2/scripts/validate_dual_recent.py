"""Read-only recent-market audit of dual signal code against the frozen source.

Writes isolated audit artifacts only. Never starts a collector/executor, reads
production ledgers, or submits orders. SQL ranges are explicit and exclusive.
"""
from __future__ import annotations

import argparse
from collections import deque
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd

from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.dual_features import DualWarmup, completed_features
from v9711_live.dual_model import DualModel, GROSS_CAP
from v9711_live.dual_signal import DualSignal, build_dual_candidates
from v9711_live.market_data import Bar, BarStore, KlineStatus


def utc(ms):
    return datetime.fromtimestamp(ms/1000, timezone.utc).isoformat()


def module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def reference_threshold_check(reference, thresholds):
    path = reference/'results_engine_compare/thresholds_used.csv'
    rows = pd.read_csv(path,dtype={'month':str})
    row = rows.set_index('month').loc[thresholds.month]
    if not (np.isclose(thresholds.base,float(row['thr_base']),rtol=1e-12,atol=0)
            and np.isclose(thresholds.new,float(row['thr_new']),rtol=1e-12,atol=0)):
        raise RuntimeError('live warmup differs from reference registered thresholds')
    return dict(month=thresholds.month,base=thresholds.base,new=thresholds.new,
                training_months=thresholds.train_months,reference_csv_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                matches_reference_registration=True)


def load_snapshot(out, hours):
    conn = BarStore().connect()
    try:
        with conn.cursor() as cur:
            cur.execute('SELECT DISTINCT symbol FROM klines_3m')
            symbols = sorted(str(r[0]).upper() for r in cur.fetchall())
            cur.execute('SELECT open_time_ms FROM klines_3m WHERE symbol=%s AND is_closed=1 '
                        'ORDER BY open_time_ms DESC LIMIT 1', ('BTCUSDT',))
            last = int(cur.fetchone()[0])
        end = last+cfg.BAR_MS
        evaluation_end = end-8*cfg.BAR_MS  # Enough real tail for source engine horizon guards.
        start = evaluation_end-int(hours*3600000)
        first = start-96*cfg.BAR_MS
        store = BarStore()
        store.connect = lambda: conn
        # read_window closes its connection; no further queries follow it.
        rows = store.read_window(symbols, first, end-1)
        count = (end-first)//cfg.BAR_MS
        grid = np.full((count, len(symbols), 5), np.nan)
        row_count = 0
        for j, symbol in enumerate(symbols):
            for b in rows.get(symbol, ()):
                i = (b.open_time_ms-first)//cfg.BAR_MS
                if (b.open_time_ms-first) % cfg.BAR_MS or not 0 <= i < count:
                    raise RuntimeError('off-grid database row')
                if np.isfinite(grid[i,j,3]):
                    raise RuntimeError('duplicate database row')
                grid[i,j] = b.open, b.high, b.low, b.close, b.quote_volume
                row_count += 1
        np.savez_compressed(out/'snapshot.npz', grid=grid, symbols=np.asarray(symbols),
                            first=first, start=start, evaluation_end=evaluation_end, end=end)
        atomic_write_json(out/'query.json', dict(read_only=True, first_utc=utc(first),
            end_exclusive_utc=utc(end), evaluation_start_utc=utc(start),
            evaluation_end_exclusive_utc=utc(evaluation_end), source_rows=row_count,
            universe=len(symbols), sql='BarStore.read_window: symbol IN batches, open_time_ms >= first '
                'AND open_time_ms <= end-1 AND is_closed=1; no unbounded market-row query'))
    finally:
        if conn.open:
            conn.close()


def audit(reference, out):
    sys.path.insert(0, str(reference/'lib'))
    try:
        fr = module(reference/'lib/config_c_maxret.py', 'recent_reference_features')
        stop = module(reference/'lib/config_c_hard_stop_v11.py', 'recent_reference_prepare')
        engine = module(reference/'lib/config_c_exit_dual_final.py', 'recent_reference_engine')
        ranker = module(reference/'lib/config_c_random_retained_v4.py', 'recent_reference_ranker')
    finally:
        sys.path.pop(0)
    data = np.load(out/'snapshot.npz', allow_pickle=False)
    grid, symbols = data['grid'], data['symbols'].tolist()
    first, start, end, evaluation_end = (int(data[k]) for k in ('first','start','end','evaluation_end'))
    nw, cut = (start-first)//cfg.BAR_MS, (evaluation_end-first)//cfg.BAR_MS
    O,H,L,C,Q = [grid[...,i] for i in range(5)]
    qv = fr.qv20_feature(Q)
    dv = pd.DataFrame(np.nan_to_num((O-L)/np.maximum(O,1e-12), nan=0.)) \
        .rolling(20,min_periods=10).mean().shift(1).to_numpy()
    configured = sorted({s.strip().upper() for s in cfg.SYMBOLS_FILE.read_text(encoding='utf-8-sig').splitlines()
                         if s.strip() and not s.lstrip().startswith('#')})
    columns = {s:j for j,s in enumerate(symbols)}
    missing_configured = sorted(set(configured)-set(symbols))
    if missing_configured:
        raise RuntimeError('configured symbols absent from database universe: '+str(missing_configured))
    indices = [columns[s] for s in configured]
    cache = {s: deque(maxlen=96) for s in configured}
    warmup = DualWarmup(cfg.DUAL_WARMUP_FILE)
    thresholds = warmup.for_bar(start)
    if thresholds is None or datetime.fromtimestamp((evaluation_end-1)/1000, timezone.utc).strftime('%Y%m') != thresholds.month:
        raise RuntimeError('this audit requires one month with a valid local warmup manifest: '+warmup.error)
    threshold_check = reference_threshold_check(reference,thresholds)
    bg, _ = stop.prepare(O,H,L,C,qv,nw,.03,thresholds.base)
    ng, _ = stop.prepare(O,H,L,C,qv,nw,.025,thresholds.new)
    base = [[j for j in g if np.isfinite(dv[b,j]) and dv[b,j] <= .015] if b < cut else [] for b,g in enumerate(bg)]
    new = [[j for j in g if np.isfinite(dv[b,j]) and dv[b,j] <= .015] if b < cut else [] for b,g in enumerate(ng)]
    feature_bad = candidate_bad = touched_bad = default_bad = changed_price = common_price = 0
    max_qv = max_dv = max_price_bps = 0.
    oracle_count = open_count = default_count = 0
    default_touch = reference_touch = default_touch_bad = 0
    missing_target_cells = 0
    absent_symbols = sorted(set(symbols)-set(configured))
    absent_touch = []
    differences = []
    model_events = []
    model_error = None
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        root = Path(tmp)
        # Source parity retains the reference's original 1.6x. The live cap
        # was separately raised to 3x by the user on 2026-11-30.
        model = DualModel(root/'model.json', initial_equity=100.,gross_cap=1.6)
        for b in range(len(grid)):
            stamp = first+b*cfg.BAR_MS
            actual = {s: Bar(stamp,*map(float,grid[b,j])) for s,j in columns.items() if np.isfinite(C[b,j])}
            if b >= nw:
                opens = {s: float(O[b,columns[s]]) for s in configured if np.isfinite(O[b,columns[s]])}
                open_rows, status = build_dual_candidates(cache, configured, stamp, thresholds,
                    price_reference='bar_open', opens=opens)
                previous_rows, _ = build_dual_candidates(cache, configured, stamp, thresholds,
                    price_reference='previous_close')
                if b < cut:
                    f = completed_features(cache, configured, stamp)
                    if f is None or status != 'ready':
                        raise RuntimeError('whole-market feature gap at '+utc(stamp))
                    for s in configured:
                        j = columns[s]
                        a, z = f[s]['qv20'], f[s]['dvol20']
                        max_qv, max_dv = max(max_qv,abs(a-qv[b,j])), max(max_dv,abs(z-dv[b,j]))
                        feature_bad += int(not np.isclose(a,qv[b,j],rtol=1e-12,atol=1e-9)
                                           or not np.isclose(z,dv[b,j],rtol=1e-12,atol=1e-12))
                    oracle = {(symbols[j],leg) for j in indices for leg,thr in (('NEW',thresholds.new),('BASE',thresholds.base))
                        if np.isfinite(O[b,j]) and O[b,j] > 0 and np.isfinite(qv[b,j]) and 0 < qv[b,j] <= thr
                        and np.isfinite(dv[b,j]) and dv[b,j] <= .015}
                    live = {(r['symbol'],r['strategy_leg']):r for r in open_rows}
                    previous = {(r['symbol'],r['strategy_leg']):r for r in previous_rows}
                    delta = oracle ^ set(live)
                    candidate_bad += len(delta)
                    default_bad += len(oracle ^ set(previous))
                    oracle_count += len(oracle); open_count += len(live); default_count += len(previous)
                    expected_touches = {(symbols[j],leg) for leg,groups in (('NEW',new),('BASE',base))
                                        for j in groups[b] if symbols[j] in cache}
                    touched = {key for key,r in live.items()
                               if L[b,columns[key[0]]] <= r['limit_price'] <= H[b,columns[key[0]]]}
                    previous_touched = {key for key,r in previous.items()
                               if L[b,columns[key[0]]] <= r['limit_price'] <= H[b,columns[key[0]]]}
                    touched_bad += len(touched ^ expected_touches)
                    default_touch_bad += len(previous_touched ^ expected_touches)
                    reference_touch += len(expected_touches); default_touch += len(previous_touched)
                    for key in set(live) & set(previous):
                        common_price += 1
                        a,z = live[key]['limit_price'], previous[key]['limit_price']
                        bps = abs(a-z)/a*10000
                        max_price_bps = max(max_price_bps,bps)
                        changed_price += int(not np.isclose(a,z,rtol=1e-12,atol=0))
                    for kind,delta_set in (('open_candidate',delta),('previous_close_touch',previous_touched ^ expected_touches)):
                        for symbol,leg in sorted(delta_set):
                            if len(differences) < 100:
                                differences.append(dict(bar_open_utc=utc(stamp),symbol=symbol,leg=leg,kind=kind,
                                    reference_touch=(symbol,leg) in expected_touches,
                                    previous_close_touch=(symbol,leg) in previous_touched))
                    for leg,groups in (('NEW',new),('BASE',base)):
                        absent_touch.extend(dict(bar_open_utc=utc(stamp),symbol=symbols[j],leg=leg)
                                            for j in groups[b] if symbols[j] not in cache)
                    missing_target_cells += int((~np.isfinite(C[b,indices])).sum())
                if model_error is None:
                    try:
                        events = model.advance_bar(stamp, {s:actual[s] for s in configured if s in actual},
                                                   open_rows if b < cut else [], entry_ready=b < cut)
                        model_events.extend(events)
                    except RuntimeError as exc:
                        model_error = dict(bar_open_utc=utc(stamp),error=str(exc))
                if (b-nw) % 120 == 0:
                    print('replay',utc(stamp),'candidate_mismatches',candidate_bad,'touch_mismatches',touched_bad,flush=True)
                if b == cut-1:
                    last_cache = {s:list(rows) for s,rows in cache.items()}
                    last_open_rows = open_rows
            for s in configured:
                if s in actual:
                    cache[s].append(actual[s])
        fb = [[j for j in g if symbols[j] in cache] for g in base]
        fn = [[j for j in g if symbols[j] in cache] for g in new]
        union = engine.union_groups(fb,fn)
        ranked = stop.canonical_groups(union,symbols)
        _, trace = engine.simulate(O,H,L,C,ranked,fb,fn,nw,[.5,.3,.2],.25,
            variant='dual_empty',trace=True,
            policy=dict(type='trail',scope='all',trail=.06,use_high=True,start_age=1,keep_tp=True))
        _, seed_trace = engine.simulate(O,H,L,C,ranker.ranks_for_seed(union,symbols,100),fb,fn,nw,
            [.5,.3,.2],.25,variant='dual_empty',trace=True,
            policy=dict(type='trail',scope='all',trail=.06,use_high=True,start_age=1,keep_tp=True))
        canonical_ids,seed_ids = ({(p['entry_bar'],symbols[p['j']],p['entry_mode']) for p in tr['entries']}
                                  for tr in (trace,seed_trace))
        rank_check = dict(reference_seed=100,canonical_entries=len(canonical_ids),seed100_entries=len(seed_ids),
            common_entry_identities=len(canonical_ids & seed_ids),entry_identity_symmetric_difference=len(canonical_ids ^ seed_ids))
        parity = {}
        for action, source in (('entry',trace['entries']),('exit',trace['trades'])):
            ours = [r for r in model_events if r['action']==action]
            bad = []
            for i,(a,z) in enumerate(zip(ours,source)):
                same = (a['symbol']==symbols[z['j']] and a['strategy_leg']==z['entry_mode']
                    and a['entry_bar_open_ms']==first+z['entry_bar']*cfg.BAR_MS
                    and np.isclose(a['entry_price'],z['entry_price'],rtol=1e-12,atol=0)
                    and np.isclose(a['quantity'],z['qty'],rtol=1e-10,atol=1e-10))
                if action=='exit':
                    same = same and (a['exit_bar_open_ms']==first+z['exit_bar']*cfg.BAR_MS
                        and a['exit_reason']==z['exit_reason']
                        and np.isclose(a['exit_price'],z['exit_price'],rtol=1e-12,atol=0))
                if not same:
                    bad.append(dict(index=i,symbol=a['symbol'],reference_symbol=symbols[z['j']],
                                    reason=a.get('exit_reason'),reference_reason=z.get('exit_reason')))
            parity[action] = dict(model=len(ours),reference=len(source),
                                  mismatches=len(bad)+abs(len(ours)-len(source)),examples=bad[:10])
        # Exercise the actual publisher using the same bounded cache and only
        # the target's OPEN mirror. All state/outputs stay under this temp dir.
        target = first+(cut-1)*cfg.BAR_MS
        paths = dict(STATE_DIR=root/'publisher',DESIRED_FILE=root/'publisher/desired.json',SHARED_VAR_DIR=root)
        with patch.multiple(cfg,**paths), patch('time.time',return_value=target/1000+1):
            signal = DualSignal(price_reference='bar_open')
            signal.book.state['dual_effective_bar_open_ms']=0
            signal.store.bars=last_cache
            signal.store.update=Mock(return_value=0)
            signal.view=Mock()
            status=KlineStatus(target-cfg.BAR_MS,len(configured),len(configured),tuple(configured),
                              utc(target),'recent-audit')
            signal.status_reader.read=Mock(return_value=status)
            atomic_write_json(root/'klines_3m_open.json',dict(bar_open_ms=target,
                              opens={s:float(O[cut-1,columns[s]]) for s in configured if np.isfinite(O[cut-1,columns[s]])}))
            published=signal.step()
            publisher_match=published['signal_ready'] and published['candidate_templates']==last_open_rows
    report = dict(schema_version=1,created_utc=datetime.now(timezone.utc).isoformat(),
        snapshot_sha256=hashlib.sha256((out/'snapshot.npz').read_bytes()).hexdigest(),
        reference_source_sha256=hashlib.sha256((reference/'lib/config_c_exit_dual_final.py').read_bytes()).hexdigest(),
        evaluation_start_utc=utc(start),evaluation_end_exclusive_utc=utc(evaluation_end),
        data_end_exclusive_utc=utc(end),bars=cut-nw,universe_db=len(symbols),universe_configured=len(configured),
        excluded_symbols=absent_symbols,excluded_touch_events=absent_touch,
        excluded_symbol_recent_rows={s:int(np.isfinite(C[nw:cut,columns[s]]).sum()) for s in absent_symbols},
        missing_configured_target_cells=missing_target_cells,
        thresholds=threshold_check,
        reference_random_order_comparison=rank_check,
        features=dict(cells=(cut-nw)*len(configured),mismatches=feature_bad,max_abs_qv20_error=max_qv,max_abs_dvol20_error=max_dv),
        bar_open=dict(reference_candidates=oracle_count,live_candidates=open_count,candidate_mismatches=candidate_bad,
                      reference_touch_events=reference_touch,touch_mismatches=touched_bad,publisher_exact_match=publisher_match),
        previous_close=dict(candidates=default_count,candidate_membership_mismatches=default_bad,
                            common_prices=common_price,changed_prices=changed_price,max_abs_price_difference_bps=max_price_bps,
                            touched_events=default_touch,touch_mismatches=default_touch_bad,touch_difference_examples=differences),
        retained_model=dict(gross_cap=1.6,live_gross_cap=GROSS_CAP,
                            ordering='same canonical symbol order for both engines; excludes real WS arrival/random ordering',
                            error=model_error,**parity),
        limits=['Historical replay of live signal code, not recorded server output or real exchange fills.',
                'Current-bar high/low used only after the fact to compare touches; live templates use only past bars and target OPEN.',
                'Evaluation excludes final 8 bars; those actual bars drain exits and avoid reference future-horizon guards.'])
    atomic_write_json(out/'report.json',report)
    print(json.dumps({k:v for k,v in report.items() if k not in ('previous_close','excluded_touch_events','limits')},ensure_ascii=False,indent=2),flush=True)
    print('previous_close',json.dumps({k:v for k,v in report['previous_close'].items() if k!='touch_difference_examples'}),flush=True)
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reference',type=Path,required=True)
    parser.add_argument('--out',type=Path,default=Path('var/validation_v2/recent_dual'))
    parser.add_argument('--hours',type=int,default=48)
    parser.add_argument('--mysql-password',default=None)
    parser.add_argument('--reuse-snapshot',action='store_true')
    args=parser.parse_args()
    if not 1 <= args.hours <= 168:
        parser.error('hours must be 1..168')
    if args.mysql_password is not None:
        cfg.MYSQL_PASSWORD=args.mysql_password
    args.out.mkdir(parents=True,exist_ok=True)
    if not args.reuse_snapshot:
        load_snapshot(args.out,args.hours)
    report=audit(args.reference,args.out)
    return int(report['features']['mismatches'] or report['bar_open']['candidate_mismatches']
        or report['bar_open']['touch_mismatches'] or not report['bar_open']['publisher_exact_match']
        or report['retained_model']['error'] is not None
        or any(report['retained_model'][action]['mismatches'] for action in ('entry','exit')))


if __name__=='__main__':
    raise SystemExit(main())
