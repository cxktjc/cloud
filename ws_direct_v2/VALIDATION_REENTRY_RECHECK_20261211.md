# Reentry evidence, final recheck tolerance and bounded feedback work (v50)

Build: `20261211-dual-reentry-recheck-feedback-v50`.
Baseline: local `cc5e733` (v49); pushed main was `c4d22e5` (v48).
Only local, offline, temporary-ledger/mock-broker validation. No live orders or
deployment. KITE's pre-start 56-second metric is deliberately unchanged.

## Defects and changes

1. Reproduced a TRUTH-like zero-fill rotation reentry: event quote 1.018,
   post-cancel current quote 1.01. Rotation approved with the current quote,
   but the wider old event was frozen under its narrower ceiling. Both new
   CIDs were registered with qualification `none`, rejected before transport
   (`exact entry admission missing before send`), then marked non-retryable.
   Reentry now freezes the same live view used for comparison and risk pricing.
   This is a deterministic code-path reproduction, not proof of the exact
   unrecorded live interleaving in TRUTH.
2. Missing/unqualified pre-transport admission evidence now has the specific
   recoverable known-unsent reason `entry_admission_evidence_unavailable`.
   Existing bounded 250ms deadline tickets rebuild a fresh admission; the
   original bar/session, ownership, source and risk gates remain. A later
   confirmed, unexpired NEW follow is not permanently disabled by that error.
   Wrong-symbol evidence stays a hard identity error. UNKNOWN/accepted/partial
   orders remain owned and never earn a blind resend. Old completed errors
   are not automatically replayed.
3. Final **dual distance-rotation** rechecks allow original ceiling + **0.001**
   (absolute gap, 0.1 percentage point). For example 2.10% -> 2.20%; TWST's
   +2.1055% and ZCSH's +1.4654% versus +1.4565% are inside this allowance
   if all other gates pass. Initial admission, fixed limit/quantity,
   vacancy/follow/legacy behavior, deadlines and all account/identity guards
   are unchanged. Each check starts from the original ceiling, never a prior
   recheck result. Original ceiling and tolerance are available in timing/panel
   evidence without any new per-market-frame logging.
4. Before expensive incumbent eligibility checks, use current prices to test
   a necessary improvement bound. If even the greatest available incumbent
   gap cannot beat the smallest applicable policy margin, skip its repeated
   plan/position/lock scans. Includes unsafe groups in the upper bound, so this
   can only miss an optimization, not remove a qualifying victim. No cached
   stale decisions; exact eligibility still runs for competitive quotes.
5. Full display price calculation yields every32 symbols; connection summaries
   yield every8 connections. Callbacks run outside receiver locks, using frozen
   diagnostic references/cutoffs, before coherent order/position capture.
   Reuse per-feed snapshot health instead of scanning again. Split timing into
   `feedback_prices`, `feedback_market_metrics`, `feedback_activity_timing`.
   The old 60.44ms aggregate stage was not proof of one uninterrupted function.
   No production thread, frame-discard rule or durability shortcut was added.

## Functional validation

44 selected files: **776 passed, 10 failed**, 38.14s. All ten failures reproduced
with pre-change `cc5e733` production overlays (including ws_direct, entry_quotes
and entry_timing); no new failed nodes. These ten are not called passing:
stale-age/source-age assertions, one old diagnostic string assertion, one
pre-existing quiet-cancel worker-wake assertion. Full node list/hashes:
`var/validation_v2/recheck_v50_final_baseline.json`.

Focused new/touched display/feedback/recheck checks: **36 passed**. They cover
the exact post-cancel quote mismatch; tolerance inclusivity and non-compounding;
bid-only shared paired acceptance; rejection beyond allowance; failed source
and wrong identity; recovery from missing and `none` frozen evidence without a
new frame; confirmed NEW follow after the ordinary unsent rejection; no duplicate
full-pool health scan; snapshot consistency while owner work runs inside it;
and actual paired sends before a full display scan has finished. Existing
partial/UNKNOWN/expiry/session/durability/risk tests remain in the broad run.

## Offline performance, not a network/long-run guarantee

Same synthetic three-feed JSON through actual queue/owner with mocked account,
700 symbols, eight paired groups. Alternating before/after serial runs,6000
frames, two repeats:

| Scenario | Mean CPU before | Mean CPU after | Reduction |
|---|---:|---:|---:|
| Broad near-price quotes | 1.0234s | 0.8282s | 19.1% |
| Seven groups, rejected challenger | 0.9688s | 0.8125s | 16.1% |

Every run received/decided6000; overflow/backlog rejection0; queue peak3.
Baseline comparison also binds the original rotation mixin, avoiding a
baseline accidentally inheriting today's optimization.

Final open-loop5000 frames/s,12000 total, three feeds, fixed32-frame producer
bursts: both versions consumed all12000, overflow/backlog rejection0. Local
receive-to-owner-finished P99 **13.580 -> 10.723ms**, maximum
**18.084 -> 13.126ms**. This does not include exchange/link/ACK latency or claim
all real-world dispatches below10ms or sustained28.6Mb/s certification.

Mature diagnostic I/O,3000 frames/s for10 seconds per version: final queue0;
maintenance maximum18.140 ->17.505ms, P95 11.220 ->11.507ms. The empty-traffic
four-run full-feedback median was8.37–8.40ms before,8.56–8.62ms after: cooperative
checks have a small fixed cost, not a proven total-feedback CPU improvement.
The benefit is bounded interruption points and less repeated admission work;
no claim that a short test proves seven-hour memory stability.

## Reproduction

From `cloud/ws_direct_v2` (locally the corresponding project folder), use module
execution so project imports resolve; direct `python tests/script.py` omits the
project root from sys.path on this Windows interpreter.

```powershell
& 'D:\program\python.exe' -B -m pytest -q -p no:cacheprovider tests/test_reentry_recheck_v50.py tests/test_display_work.py tests/test_feedback_phase_priority.py
& 'D:\program\python.exe' -B -m tests.benchmark_dual_hotpath --baseline cc5e733 --frames 6000 --repeats 2 --cases broad_near vacancy_rejected --output var/validation_v2/recheck_v50_hotpath.json
& 'D:\program\python.exe' -B -m tests.benchmark_dual_hotpath --baseline cc5e733 --frames 12000 --repeats 1 --rate 5000 --cases broad_near --output var/validation_v2/recheck_v50_openloop_final.json
& 'D:\program\python.exe' -B -m tests.benchmark_display_work --baseline cc5e733 --seconds 10 --rate 3000 --output var/validation_v2/recheck_v50_sustained.json
& 'D:\program\python.exe' -B -m tests.verify_rotation_baseline --current var/validation_v2/recheck_v50_final.xml --revision cc5e733 --output var/validation_v2/recheck_v50_final_baseline.json
```

Preserve unrelated benchmark/ingress/opportunity tests and untracked Windows
notes; none are part of this change. Signal and relay subscription/strategy
rules do not change; only Trade code changes. No automatic deployment/restart.
