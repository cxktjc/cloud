"""Read only: separate feedback-file age from the ingress snapshot's own clocks."""
import argparse
import json
from pathlib import Path
import time

from v9711_live import config as cfg


def inspect(feedback, now, *, summary=False):
    ws=feedback.get('ws_direct') or (feedback.get('entry_diagnostics') or {}).get('ws_direct') or {}
    relay=ws.get('depth_relay') or {}
    updated=feedback.get('updated_at_epoch')
    result = dict(clock=feedback.get('clock_utc'),read_only=True,
        runtime=ws.get('runtime'),
        feedback_age_ms=round((now-updated)*1000,3) if isinstance(updated,(int,float)) else None,
        age_basis='quote/frame ages are frozen at the metrics snapshot; not time since this file was read',
        relay_active=relay.get('active_shards'),relay_frame_age_ms=relay.get('last_frame_age_ms'),
        relay_receiver_thread=relay.get('receiver_thread'),
        ingress_stalls=ws.get('ingress_stalls', []),
        relay_loop_lag_max_ms=relay.get('receiver_loop_lag_max_ms'),
        relay_freshness={k:relay.get(k) for k in ('quotes','accepted','stale_received','stale_rejected',
            'last_accepted_age_ms','last_stale_quote','event_to_receiver_ms_p50',
            'event_to_receiver_ms_p99','forward_ms_p50','forward_ms_p99')},
        relay_channels=relay.get('channels'),receiver_stack=relay.get('receiver_stack'),
        ws_connections=[dict(stream=c.get('stream'),group=c.get('group'),phase=c.get('connection_phase'),
            sampled_at_epoch=c.get('sampled_at_epoch'),last_wire_age_ms=c.get('last_wire_age_ms'),
            pending_frames=c.get('pending_ws_frames'),reading_paused=c.get('ws_reading_paused'),
            ingress_clocks_enabled=c.get('ingress_clocks_enabled')) for c in ws.get('connections',[])])
    if summary:
        for field in ('relay_channels', 'receiver_stack', 'ws_connections'):
            result.pop(field, None)
        result['ingress_stalls'] = sorted(result['ingress_stalls'],
            key=lambda row:row.get('received_epoch_ms',0))[-6:]
        result['queue_pressure'] = {k:ws.get(k) for k in (
            'queue','queue_peak','overflow','overload_discarded','discarded_per_second')}
        result['owner_work'] = ws.get('owner_work')
        latency = ws.get('entry_latency') or feedback.get('entry_latency') or {}
        result['quote_to_send'] = {k:latency.get(k) for k in ('samples','p50_ms','p95_ms','p99_ms','max_ms')}
        entries = feedback.get('session_entry_stats') or {}
        result['entries'] = {k:entries.get(k) for k in (
            'signal_entries','trade_filled_entries','unfilled_entries')}
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--feedback',type=Path,default=cfg.EXECUTION_FEEDBACK_FILE)
    parser.add_argument('--samples',type=int,default=2)
    parser.add_argument('--interval',type=float,default=3.)
    parser.add_argument('--summary',action='store_true',help='show freshness/owner/queue/send counters without per-socket detail')
    args=parser.parse_args()
    if args.samples<1 or not 0<args.interval<=60:
        parser.error('positive samples and 0 < interval <= 60 required')
    for i in range(args.samples):
        feedback=json.loads(args.feedback.read_text(encoding='utf-8-sig'))
        print(json.dumps(inspect(feedback,time.time(),summary=args.summary),ensure_ascii=False),flush=True)
        if i+1<args.samples:
            time.sleep(args.interval)


if __name__=='__main__':
    main()
