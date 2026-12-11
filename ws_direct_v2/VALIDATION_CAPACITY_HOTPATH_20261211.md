# Capacity hot-path CPU reduction (dual v49)

Build: `20261211-dual-capacity-hotpath-v49`.
Compared with pushed production baseline `c4d22e5` (v48).

## Reproduced work, not an inferred live root cause

Recent extra-BASE capacity changes make filled ordinary/extra-capacity states
important. The current owner still rebuilt a full entry gate on every owner quote
even with **no pending entry identity**. When all ordinary/extra credits were
occupied, unrelated candidates still read admission/position quotes, compared
rotation candidates and attempted reservations that could not create a slot.
An extra-only mailbox also kept retrying with no physical room or ordinary vacancy.

Profiling reproduced these paths with the real owner and temporary exact ledger.
This does not prove these are the only causes of the user's live slowdown. No new
live timing dump or production machine profile was available in this task.

## Changes / safety boundaries

1. No tracked entry means no queued/running/unknown entry can require cap-driven
   cancellation. Skip that gate rebuild only; exact fills, closes, new dispatch
   barriers and maintenance still publish gates. Live position exits remain active.
2. Check an exact cached BASE identity before scanning extra credits. A NEW may
   also return early only when no eligible BASE route exists. Replaced template
   maps, rows and changed plan keys do not reuse the former cached identity.
3. If ordinary filled slots are full and the independent BASE route is unavailable,
   keep current-bar waiters and first per-leg capacity evidence, but do not read
   admission quotes, rank rotation victims or prepare quantities. Snapshot marks
   are read lazily only when first evidence is actually created. Do not fabricate
   a quote/distance check at this early capacity stage. Completed/nonretryable or
   expired plans are not turned into new capacity waiters.
4. With full ordinary slots, pause the mailbox if extra credits/physical-six limits
   or the absence of an ordinary vacancy prevent all extra sends. Keep the proofs;
   exact owner/slot/credit/publication changes clear the pause. No 250ms repeated
   candidate admissions are needed while the account cannot admit anything.

No quote ingress/discard, feed freshness, source fencing or ordinary rotation
rules were changed. No thread, counter in the production receive loop or
unbounded cache was added. Partial/unknown exact ownership, original deadlines,
durability, send-time guards, BASE funding and NEW absence exits remain in force.

## Offline CPU comparison

`tests/benchmark_dual_capacity_hotpath.py`: 776 candidate symbols, three feed
updates, 6,000 received frames per scenario, real temporary ledger, mocked exchange.
The baseline modules are extracted into a temporary package before fixture import;
baseline and current are run in separate processes. No live sockets are started.
Profiler runs are separate from the following unprofiled final measurements.

| Scenario | CPU before / after (ms) | Reduction | Local serial-turn P99 before / after (ms) |
| --- | ---: | ---: | ---: |
| 4 ordinary filled legs, no pending entry | 250.000 / 171.875 | 31.3% | 0.1615 / 0.1061 |
| 4 ordinary legs, 2 extra BASE resting | 281.250 / 281.250 | 0% | 0.1668 / 0.1404 |
| 4 ordinary + 2 extra filled, no pending entry | 296.875 / 203.125 | 31.6% | 0.1537 / 0.0867 |
| All credits filled, broad-pool near quotes | 1296.875 / 781.250 | 39.8% | 0.4636 / 0.4138 |

Both versions received all 6,000 frames in each scenario; owner decision counts
were identical (2032 / 2064 / 2064 / 5960), with unchanged existing equal-price
coalescing, zero overflow and queue peaks 1/2/2/2. In the broad-pool case, full gate
publications fell **5960 -> 0**, rotation comparisons **5960 -> 0**, and extra-plan
checks **17880 -> 5960**. This is less work per same input, not fewer consumed quotes.

Other unchanged eight-group scenarios were checked with `benchmark_dual_hotpath`.
Owned-hot and two-held-hot final CPU were equal at reported clock resolution;
broad-near CPU was 1.0000s vs 1.0156s (wall 1.0075s vs 1.0355s). Do not claim a
global speedup or improvement for every scenario. Two effective extra orders
still require normal safety revaluation and therefore show essentially flat CPU.

Raw ignored reports:
- `var/validation_v2/capacity_hotpath_v49_before_final.json`
- `var/validation_v2/capacity_hotpath_v49_after_final.json`
- `var/validation_v2/capacity_hotpath_v49_ordinary_final.json`
- Earlier order-reversed repeats: `capacity_hotpath_v49_{before,after}_{2,3}.json`.

These P99 values are **serial local receive/update/owner turns**, not measured
live queue residence, exchange send latency or ACK times. Synthetic serial input
does not validate sustained 28–30 Mb/s network ingress, memory plateau or eliminate
all hundreds-of-ms stalls. No production maximum-delay guarantee is made.

## Regression

- New `tests/test_capacity_hotpath.py`: **19 passed in 1.55s**. Covers lazy evidence,
  exact-cache invalidation, eligible BASE with owned NEW, pending/unknown credit
  retention, actual exit/credit wakeup, normal pair recovery, original deadlines,
  no-entry risk exits and non-spinning mailbox with retained proofs.
- Final expanded **38-file** set: **701 passed, 10 failed in 35.62s**.
  All ten failed nodes reproduce at the original `c4d22e5` production modules;
  verifier returns `all_failures_reproduced=true`. No newly failing case in this set.
- Reports: `capacity_hotpath_v49_targeted.xml`, `capacity_hotpath_v49_regression.xml`,
  `capacity_hotpath_v49_baseline.json/.xml` in `var/validation_v2/`.
- The ten existing failures (quote-age/queue expectations, panel suppression and
  idle cancel-worker notification) were not deleted or reported as passed.

Reproduce from `ws_direct_v2`:

```powershell
& 'D:\program\python.exe' -B -m pytest -q -p no:cacheprovider tests/test_capacity_hotpath.py
& 'D:\program\python.exe' -B tests/benchmark_dual_capacity_hotpath.py `
  --revision c4d22e5 --frames 6000 --output var/validation_v2/capacity_hotpath_v49_before_final.json
& 'D:\program\python.exe' -B tests/benchmark_dual_capacity_hotpath.py `
  --frames 6000 --output var/validation_v2/capacity_hotpath_v49_after_final.json
```

## Delivery

Local change only; no push, deployment, restart or live order was performed.
Only Trade needs restart after a separately authorized update; Signal/relays do
not change. The next live audit needs a slow order's actual queue, decision,
durability, worker/send segments and owner-stage timings to determine which
remaining stage causes the observed live delay.
