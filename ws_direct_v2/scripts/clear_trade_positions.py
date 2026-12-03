"""Forget ALL local Trade position records once; never close exchange positions.

Default is read-only preview. Stop Trade before --apply; Signal may keep running.
Balances, orders, locks, history and Signal files are preserved. Existing orders
and normal trading may create new position records after Trade starts again.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import uuid

from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json, utc_now_iso
from v9711_live.execution.durable_writer import embedded_intents, resolve_store, store_paths
from v9711_live.execution.journal_store import artifacts, sync_directory
from v9711_live.storage import SingleWriter


def _inside(state_dir, path):
    if not path.resolve().is_relative_to(state_dir):
        raise ValueError(f'path escapes Trade state directory: {path}')
    return path


def _backup_file(path, raw):
    with path.open('xb') as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())


def _clear(state_dir, *, apply):
    for name in ('.manual_signal_sync_pending.json', '.migration_in_progress', '.v2_initializing.json'):
        if (state_dir/name).exists():
            raise RuntimeError(f'finish the interrupted operation before clearing positions: {name}')
    path = _inside(state_dir, state_dir/'execution_ledger.json')
    raw = path.read_bytes()
    marker = json.loads(raw.decode('utf-8-sig'))
    if not isinstance(marker, dict):
        raise ValueError('execution ledger must be a JSON object; no change')
    payload = resolve_store(marker, path)
    embedded_intents(payload)  # Reject unsupported/corrupt bundles, never fall back to stale intents.
    state = payload.get('state')
    if not isinstance(state, dict) or not isinstance(state.get('owned_positions', {}), dict):
        raise ValueError('invalid execution state/owned_positions; no change')
    positions = state.get('owned_positions', {})
    result = dict(applied=False, action='clear_local_owned_positions_only',
        ledger=str(path), position_count=len(positions), positions_before=positions,
        positions_after={}, backup=None,
        unchanged=['exchange positions (no exchange I/O)', 'realized balance and PnL history',
                   'tracked orders and exact intents', 'slot locks and cooldowns',
                   'Signal and feedback files'],
        note='Existing orders and normal trading can create new local positions after restart.')
    if not apply or not positions:
        return dict(result, already_empty=not positions)

    # Write ONE canonical complete ledger, never the journal/slot seed marker.
    # Preserve every other logical state field and canonical embedded intent.
    target = dict(payload, state=dict(state, owned_positions={}))
    json.dumps(target, allow_nan=False)  # Validate before creating any backup or replacing state.
    sources = [path, state_dir/'execution_intents.json', *store_paths(path), *artifacts(path)]
    sources = list(dict.fromkeys(_inside(state_dir, item) for item in sources if item.exists()))
    parent = _inside(state_dir, state_dir/'execution_backups')
    backup = parent/f'clear_trade_positions_{uuid.uuid4().hex}'
    backup.mkdir(parents=True)
    hashes = {}
    for source in sources:
        content = source.read_bytes()
        _backup_file(backup/source.name, content)
        hashes[source.name] = hashlib.sha256(content).hexdigest()
    manifest = dict(action=result['action'], created_at_utc=utc_now_iso(), ledger=str(path),
        original_sha256=hashlib.sha256(raw).hexdigest(), backup_sha256=hashes,
        removed_positions=positions, only_changed_state_field='owned_positions')
    atomic_write_json(backup/'manifest.json', manifest)
    sync_directory(backup)
    sync_directory(parent)
    sync_directory(state_dir)
    if path.read_bytes() != raw:
        raise RuntimeError('execution ledger changed during backup; no positions cleared')
    atomic_write_json(path, target)
    sync_directory(state_dir)
    # Old dispatch/journal files remain intact, but the new standalone snapshot
    # no longer points to them. A restart cannot resurrect their old positions.
    return dict(result, applied=True, backup=str(backup), already_empty=False)


def clear_positions(state_dir, *, apply=False):
    state_dir = Path(state_dir).resolve()
    if not state_dir.is_dir():
        raise ValueError(f'Trade state directory does not exist: {state_dir}')
    if not apply:
        return _clear(state_dir, apply=False)
    with SingleWriter(_inside(state_dir, state_dir/'trade.lock')):
        return _clear(state_dir, apply=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true', help='Back up and clear local records; Trade must be stopped.')
    parser.add_argument('--paper', action='store_true', help='Use isolated paper_state rather than live state.')
    args = parser.parse_args()
    try:
        result = clear_positions(cfg.STATE_DIR, apply=args.apply)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
