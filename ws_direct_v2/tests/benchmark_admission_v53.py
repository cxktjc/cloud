"""Offline price-event audit. Run with python -m tests.benchmark_admission_v53."""
import gc
import json
import logging
from tests.benchmark_dual_hotpath import dual_trade, ws_market, owner_case


def audit(rate, frames, shock_symbols=0):
    gc.collect()
    reviewed = set()
    dequeued = set()
    shocks = set()

    class Trade(dual_trade.DualTrade):
        def _admit_symbol(self, symbol, tick, now, **kw):
            if tick is not None:
                key = tick.source, tick.receive_seq
                reviewed.add(key)
                if shock_symbols and tick.price_value == 1.011 and int(symbol[1:-4]) >= 8:
                    shocks.add(key)
            return super()._admit_symbol(symbol, tick, now, **kw)

    class Market(ws_market.DualMarket):
        frames_seen = 0
        def decide(self, event, callback):
            if event is not None:
                self.frames_seen += 1
                if self.frames_seen % 32 == 0:
                    callback.__self__._service_entry_opportunities(limit=8, budget_seconds=.001)
                dequeued.add((event.source, event.receive_seq))
            return super().decide(event, callback)

    result = owner_case(Trade, Market, frames, 'broad_near', rate=rate, shock_symbols=shock_symbols)
    result.update(shock_symbols=shock_symbols, reviewed_shocks=len(shocks),
                  dequeued_without_review=len(dequeued-reviewed))
    return result


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    for rate in (5000, 8000, 12000, 22235):
        print(json.dumps(audit(rate, 15000)), flush=True)
    for count in (70, 280, 692):
        print(json.dumps(audit(22235, 42000, count)), flush=True)
