"""Offline price-event audit. Run with python -m tests.benchmark_admission_v53."""
import gc
import json
import logging
from tests.benchmark_dual_hotpath import dual_trade, ws_market, owner_case


def audit(rate, frames, shock_symbols=0, *, rapid=False):
    gc.collect()
    reviewed = set()
    dequeued = set()
    shocks = set()
    detected = set()

    class Trade(dual_trade.DualTrade):
        def _admit_symbol(self, symbol, tick, now, **kw):
            if tick is not None:
                key = tick.source, tick.receive_seq
                reviewed.add(key)
                if (rapid and tick.rapid) or (not rapid and shock_symbols and tick.price_value == 1.011
                                              and int(symbol[1:-4]) >= 8):
                    shocks.add(key)
            return super()._admit_symbol(symbol, tick, now, **kw)

    class Market(ws_market.DualMarket):
        frames_seen = 0
        def _capture_entry_opportunity(self, tick, previous=None):
            if tick.rapid:
                detected.add((tick.source, tick.receive_seq))
            return super()._capture_entry_opportunity(tick, previous)

        def decide(self, event, callback):
            if event is not None:
                self.frames_seen += 1
                if self.frames_seen % 32 == 0:
                    callback.__self__._service_entry_opportunities(limit=8, budget_seconds=.001)
                dequeued.add((event.source, event.receive_seq))
            return super().decide(event, callback)

    result = owner_case(Trade, Market, frames, 'broad_near', rate=rate, shock_symbols=shock_symbols,
                        rapid=rapid, socket_load=rapid)
    if rapid:
        # First low after the fixture seed only drops 1.03 -> 1.026, with
        # no earlier high tick. Distinguish nominal events from actual flags.
        result.update(detected_rapid=len(detected), flagged_without_review=len(detected-shocks))
        result['nominal_rapid_ticks'] = sum(i % 3 == 0 and 8 <= i % 700 < 8+shock_symbols
                                            and (i//700)%2 == 1 for i in range(2100,frames))
    result.update(shock_symbols=shock_symbols, reviewed_shocks=len(shocks),
                  dequeued_without_review=len(dequeued-reviewed))
    return result


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    for rate in (5000, 8000, 12000, 22235):
        print(json.dumps(audit(rate, 15000)), flush=True)
    for count in (70, 280, 692):
        print(json.dumps(audit(22235, 42000, count)), flush=True)
