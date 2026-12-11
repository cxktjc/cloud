# NEW completed-Signal absence exit (dual v48)

Build: `20261211-dual-new-signal-absence-exit-v48`.
Pre-change production baseline: `be0c5e3` (v47).

## User-authorized rule and evidence

Trade may fill a NEW that Signal never selected or no longer holds. On a later
bar, exit that actual NEW if a fresh, ready, internally consistent Signal has
finished the preceding bar and does not hold **symbol + NEW + original entry bar**.
Another BASE, symbol or entry bar is not a match. Model quantity is not used as
the actual close quantity. This also applies to existing owned NEWs on restart
once a genuinely completed authoritative Signal is available.

Evidence requires contract-valid input, an explicit `target_positions` list,
`portfolio.positions`, agreeing normalized identities, matching Signal/portfolio
session and revision, and `last_processed_bar_open_ms == bar_open_ms - BAR_MS`.
The snapshot must be within its current bar and original generation TTL/expiry.
A Signal restart alone does not cause an exit; a new, fully completed, consistent
authoritative book can establish absence regardless of the entry's old session.
Missing/invalid/unready/stale-reader/source-changing data cannot establish absence.
The entry bar is never closed merely because its not-yet-confirmed model is empty.

## Exact execution and capacity

- Use the original durable exact-CID MARKET close path and real owned quantity.
- Persist `exit_reason=new_signal_absent` and `new_signal_exit_evidence` once,
  retaining the Signal session, revision, current/processed bar and actual identity.
  Evidence is retained in exact close history after the position is removed.
- A partial entry must first obtain exact terminal remainder evidence; racing
  fills are accounted before deciding the final close quantity. A synchronous
  confirmed cancellation can continue this new exit immediately. Existing
  non-absence exits retain their prior synchronous scheduling behavior.
- Unknown cancellation/close, missing fill cost or partial close retains exact
  ownership and capacity. A close request alone never frees a position slot.
  Existing unknown queries and confirmed-rejection retry backoff are reused.
- Once the actual position is fully closed on exact evidence, do not add the
  ordinary stop/TP slot lock for this absence reason. Other risk locks are unchanged.
- BASE, extra BASE credits, LEGACY and Signal model rules are unchanged.
- Normalize only changed immutable Signal publications. Membership tests reuse
  the existing bounded owned-position exit loop. No all-symbol per-tick scan,
  new thread, timer polling pool or dependence on receiving a new price is added.

## Offline validation

Interpreter: `D:\program\python.exe`; serial pytest, `-B -p no:cacheprovider`.
All exchange calls in these tests are local mocks; no production account access.

- New `tests/test_new_signal_exit.py`: **27 cases**, all pass in the core and
  expanded runs. Covers exact identity/size, current-bar protection, completed
  progress, malformed/contradictory/future/expired/stale input, same-symbol BASE
  isolation, publication/restart behavior, actual fees/PnL, partial entry with
  racing fills, failed cancellation, unknown close, partial/unpriced close,
  exact close identity, durable restart, no-quote maintenance and async ownership.
- Core 9-file regression: **180 passed in 12.27s**.
  `var/validation_v2/new_signal_exit_v48_core.xml`
- Expanded 37-file regression: **682 passed, 10 failed in 42.25s**.
  `var/validation_v2/new_signal_exit_v48_regression.xml`
- All ten failures were reproduced using the original production modules at
  `be0c5e3` and the same test files. Baseline verifier returned
  `all_failures_reproduced=true`. No newly failing case in this expanded set.
  `var/validation_v2/new_signal_exit_v48_baseline.json` / `.xml`

The ten pre-existing failures concern historical quote-age/queue expectations,
a panel suppression expectation, and idle cancel-worker notification. They are
not marked passed or deleted by this change. This is not a claim that every
repository test passes or that all earlier runtime latency issues are fixed.

Reproduce core tests from `ws_direct_v2`:

```powershell
& 'D:\program\python.exe' -B -m pytest -q -p no:cacheprovider `
  tests/test_new_signal_exit.py tests/test_dual_trade.py tests/test_base_extra.py `
  tests/test_expiry_batch_cancel.py tests/test_dual_fill_evidence.py `
  tests/test_dual_capacity_follow.py tests/test_dual_reader_retention.py `
  tests/test_dual_cancel_pacing.py tests/test_dual_min_rest.py
```

Baseline reproduction:

```powershell
& 'D:\program\python.exe' -B tests/verify_rotation_baseline.py `
  --current var/validation_v2/new_signal_exit_v48_regression.xml `
  --revision be0c5e3 --output var/validation_v2/new_signal_exit_v48_baseline.json
```

## Deployment boundary

Local engineering change only; no push, deployment, process restart or live
close was performed. After an explicitly requested deployment, only Trade needs
restart; current Signal already publishes the required completion metadata.
On the next valid completed publication, existing owned unmatched NEWs can exit.
Look for `dual NEW Signal absence exit` in Trade logs and `new_signal_absent` in
the durable close history. No claim is made about live network/ACK latency,
profit improvement, high-throughput acceptance or recovery of historical misses.
