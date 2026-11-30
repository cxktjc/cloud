"""Dual signal publisher using a small local-warmup manifest and rolling bars."""
from __future__ import annotations

from dataclasses import asdict
import logging
from pathlib import Path
import time

from . import config as cfg
from .contracts import atomic_write_json
from .dual_features import DualWarmup, completed_features, DVOL_CAP
from .dual_model import DualModel, OFFSETS, MODEL, GROSS_CAP
from .local_poll import CachedJsonFile, LocalChangePoller, probe_sleep
from .market_data import BarStore, StatusReader, PriceReader
from .terminal_view import TerminalView
from .dual_presentation import signal_fields, model_trade_rows
from .dual_signal_logic import fresh_prices, select_dual_orders, update_intent_counts

LOG = logging.getLogger('v9711.dual.signal')
EXECUTION_MODE = 'ws_direct_dual_final_v1'


def build_dual_candidates(bars, symbols, bar_ms, thresholds, *, price_reference, opens=None, diagnostics=None):
    features = completed_features(bars, symbols, bar_ms)
    if features is None or thresholds is None:
        if diagnostics is not None:
            reason = 'completed_features_unavailable' if features is None else 'warmup_unavailable'
            diagnostics.update({s:dict(blocked={'NEW':[reason],'BASE':[reason]}) for s in symbols})
        return [], 'warmup_or_completed_features_unavailable'
    rows = []
    for symbol in sorted(symbols):
        f = features[symbol]
        previous = next((b for b in reversed(bars.get(symbol, ()))
                         if b.open_time_ms == bar_ms-cfg.BAR_MS), None)
        if price_reference == 'previous_close':
            reference = previous.close if previous else None
        elif price_reference == 'bar_open':
            reference = (opens or {}).get(symbol)
        else:
            raise ValueError('entry reference must be previous_close or bar_open')
        blocked = {}
        for leg, threshold in (('NEW', thresholds.new), ('BASE', thresholds.base)):
            reasons = []
            if not 0 < f['qv20']:
                reasons.append('qv_nonpositive')
            if f['qv20'] > threshold:
                reasons.append('qv_above_threshold')
            if f['dvol20'] > DVOL_CAP:
                reasons.append('dvol_above_cap')
            if reference is None or not reference > 0:
                reasons.append('reference_unavailable')
            blocked[leg] = reasons
            if reasons:
                continue
            due_ms = bar_ms+(6 if leg == 'NEW' else 1)*cfg.BAR_MS
            rows.append(dict(symbol=symbol, strategy_leg=leg,
                plan_key=f'{symbol}:{bar_ms}:{leg}', order_bar_open_ms=bar_ms,
                entry_bar_open_ms=bar_ms, reference_price=reference,
                price_reference=price_reference, limit_price=reference*(1-OFFSETS[leg]),
                qv20=f['qv20'], qv_threshold=threshold, dvol20=f['dvol20'],
                exit_due_ms=due_ms, exit_due_epoch=due_ms/1000))
        if diagnostics is not None:
            diagnostics[symbol] = dict(**f,reference_price=reference,blocked=blocked,
                thresholds={'NEW':thresholds.new,'BASE':thresholds.base})
    return rows, 'ready'


class DualSignal:
    def __init__(self, *, once=False, warmup_file=None, price_reference='previous_close'):
        cfg.STATE_DIR.mkdir(parents=True, exist_ok=True)
        self.once, self.price_reference = once, price_reference
        self.symbols = tuple(sorted({s.strip().upper() for s in cfg.SYMBOLS_FILE.read_text(encoding='utf-8-sig').splitlines()
            if s.strip() and not s.lstrip().startswith('#')}))
        self.status_reader = StatusReader(cfg.STATUS_FILE)
        self.store = BarStore()  # Existing 96 bars; remote MySQL retention remains unchanged.
        self.book = DualModel(cfg.STATE_DIR/cfg.SIGNAL_BOOK_FILENAME)
        self.warmup = DualWarmup(warmup_file or cfg.DUAL_WARMUP_FILE)
        self.opens = CachedJsonFile(cfg.SHARED_VAR_DIR/'klines_3m_open.json')
        self.effective_bar = (int(time.time()*1000)//cfg.BAR_MS+1)*cfg.BAR_MS
        self.book.state.setdefault('dual_effective_bar_open_ms', self.effective_bar)
        self.last_status = None
        self._repair_needed = False
        self._next_repair = 0.
        self.error = ''
        self._last_risk_bar = None
        self.view = TerminalView()
        self._display_prices = PriceReader(cfg.PRICE_FILE)
        self._next_display = 0.
        self._intent_plans = set()
        self._intent_totals = {}

    def _open_prices(self, bar_ms):
        data = self.opens.read()
        if not isinstance(data, dict) or data.get('bar_open_ms') != bar_ms:
            return {}
        return {s: float(p) for s, p in data.get('opens', {}).items()}

    def _publish_risk_bars(self, through_ms):
        if through_ms == self._last_risk_bar:
            return
        rows = {s: [asdict(b) for b in series if b.open_time_ms >= through_ms-7*cfg.BAR_MS]
                for s, series in self.store.bars.items()}
        atomic_write_json(cfg.STATE_DIR/'dual_risk_bars.json',
            dict(schema_version=1, through_ms=through_ms, bars=rows))
        self._last_risk_bar = through_ms

    def step(self):
        now, templates, reason = time.time(), [], 'completed_status_unavailable'
        eligibility = {}
        status = self.status_reader.read()
        bar_ms = 0
        ready = False
        threshold = None
        if (status is not None and status.open_time_ms+cfg.BAR_MS <= (now+5)*1000
                and (now*1000-status.open_time_ms) <= 2*cfg.BAR_MS+cfg.STATUS_GRACE_SECONDS*1000):
            bar_ms = status.open_time_ms+cfg.BAR_MS
            if status.signature != self.last_status:
                self.store.update(status, symbols=self.symbols, now_epoch=now)
                self.last_status = status.signature
            elif self._repair_needed and now >= self._next_repair:
                recovered = self.store.read_window(self.symbols,
                    status.open_time_ms-(self.store.history_bars-1)*cfg.BAR_MS,
                    status.open_time_ms)
                self.store.merge_window(recovered, through_ms=status.open_time_ms)
                self._last_risk_bar = None
                self._next_repair = now+5.
            last = self.book.state['last_processed_bar_open_ms']
            start = status.open_time_ms if last is None else last+cfg.BAR_MS
            reason = 'ready'
            self._repair_needed = False
            try:
                if start < status.open_time_ms-40*cfg.BAR_MS:
                    raise RuntimeError('model catch-up exceeds bounded window; retained book requires recovery')
                for target in range(start, status.open_time_ms+cfg.BAR_MS, cfg.BAR_MS):
                    rows = {s: next((b for b in reversed(series) if b.open_time_ms == target), None)
                            for s, series in self.store.bars.items()}
                    rows = {s: b for s, b in rows.items() if b is not None}
                    opens = {s: b.open for s, b in rows.items()}
                    candidates, _ = build_dual_candidates(self.store.bars, self.symbols, target,
                        self.warmup.for_bar(target), price_reference=self.price_reference, opens=opens)
                    self.book.advance_bar(target, rows, candidates,
                        entry_ready=target >= self.book.state['dual_effective_bar_open_ms'])
                threshold = self.warmup.for_bar(bar_ms)
                templates, reason = build_dual_candidates(self.store.bars, self.symbols, bar_ms,
                    threshold, price_reference=self.price_reference,
                    opens=self._open_prices(bar_ms),diagnostics=eligibility)
                self._repair_needed = completed_features(self.store.bars, self.symbols, bar_ms) is None
                if self.price_reference == 'bar_open' and not self._open_prices(bar_ms):
                    reason = 'waiting_current_3m_open_snapshot'
                self._publish_risk_bars(status.open_time_ms)
                ready = reason == 'ready' and bar_ms >= self.book.state['dual_effective_bar_open_ms']
            except (ValueError, RuntimeError) as exc:
                reason = str(exc)
                self._repair_needed = 'missing held-symbol bar' in reason
                LOG.warning('dual signal suspended new entries: %s', reason)
        self.error = reason if not ready else ''
        portfolio = dict(self.book.snapshot(), recent_trades=model_trade_rows(self.book.state['recent_trades']))
        payload = dict(schema_version=1, contract_version=3, execution_mode=EXECUTION_MODE,
            strategy_version=cfg.DUAL_VERSION, state_authority='signal',
            signal_ready=ready, readiness_reason=reason,
            warmup_error=self.warmup.error, warmup_file=str(self.warmup.path),
            dual_warmup=asdict(threshold) if threshold is not None else None,
            price_reference=self.price_reference, generated_at_epoch=now,
            expires_at_epoch=now+cfg.DESIRED_TTL_SECONDS, bar_open_ms=bar_ms,
            signal_session_id=portfolio['session_id'], signal_revision=portfolio['revision'],
            candidate_templates=templates if ready else [], desired=[],
            entry_eligibility=eligibility,
            target_positions=list(portfolio['positions'].values()), portfolio=portfolio,
            actual_position_cap=4, gross_cap=GROSS_CAP,
            parameters=dict(d_new=.025, d_base=.03, qv_new=.08, qv_base=.20,
                dvol20_cap=.015, stop_loss=.25, new_tp=.04, new_trail=.06,
                new_max_bars=6, base_exit_bars=1))
        snapshot = self._display_prices.read()
        quotes = fresh_prices(snapshot if self._display_prices.last_read_healthy else None, now=now)
        payload['desired'], payload['intent_stats'] = select_dual_orders(
            payload['candidate_templates'], quotes, now=now, incumbents=self._intent_plans,
            held_positions=payload['target_positions'])
        plans = {r['plan_key'] for r in payload['desired']}
        payload['intent_counts'] = update_intent_counts(self._intent_totals,
            bar_ms=bar_ms, plans=plans, previous=self._intent_plans)
        self._intent_plans = plans
        atomic_write_json(cfg.DESIRED_FILE, payload)
        if self.once or now >= self._next_display:
            prices = {s:r.price for s,r in quotes.items()}
            fields = signal_fields(payload,self.book.state,prices,
                price_sequence=snapshot.sequence if snapshot is not None else -1)
            self.view.render(force=self.once,**fields)
            self._next_display = now+cfg.SignalViewConfig().min_refresh_seconds
        return payload

    def run(self):
        poller = LocalChangePoller((cfg.STATUS_FILE, self.warmup.path,
            cfg.SHARED_VAR_DIR/'klines_3m_open.json'), maintenance_seconds=.5)
        LOG.info('dual signal warmup=%s entry_reference=%s history_bars=%s',
                 self.warmup.path, self.price_reference, self.store.history_bars)
        while True:
            started = time.monotonic()
            try:
                if self.once or poller.due(now=started):
                    self.step()
                if self.once:
                    return 0
                time.sleep(probe_sleep(.02, started))
            except KeyboardInterrupt:
                return 0
            except Exception:
                LOG.exception('dual signal step failed; signal book retained')
                if self.once:
                    return 1
                time.sleep(.5)
