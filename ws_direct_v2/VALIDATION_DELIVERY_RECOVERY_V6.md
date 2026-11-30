# Delivery recovery and feedback pacing, 2026-11-30

Current build: `20261130-cleanup-query-lifecycle-v7`. Code changes are local; no live
deployment or database purge was performed by this task.

## Follow-up: full owner-loop recovery and ranked candidates

The v6 async cleanup test did not run the owner's query-pruning step. Adding
that step reproduced an actual failure: orphan close queries were removed
because the externally flattened position was intentionally absent from both
positions and tracked orders. The owner now retains exact CID/OID and per-symbol
open-order queries while the cleanup identity exists. It prunes them once the
cleanup retires, and still prunes unrelated queries. The integration regression
fails before this fix and passes after it.

Already-ranked, unowned candidates were also excluded from the existing
distinct-event batch. Their fresh ingress could be admitted in the first plan
while its timing was attributed to another symbol's wake. They now keep their
own queued crossing and trigger timing in the batch. Owned/target updates,
repeated symbols, far predecessors and completion wakes retain their ordinary
queue boundaries. The regression verifies three exact sends, own-symbol trigger
evidence and the existing real journal-before-send/restart checks.

The full suite now passes **716 tests in 39.943 seconds**. Log:
`var/validation_v2/20261130_query_batch_full_tests.log`.

Another offline pressure run used the same configuration as the v6 run below.
All 48 scheduled targets and 35 background orders sent, with zero duplicate IDs,
missing targets, overflow, discarded or backlog-expired events. All 426371 queued
quotes were decided. Comparing the two runs is observational; one run per version
does not isolate scheduler/disk noise or establish a repeatable speedup.

|Metric|v6 run|Follow-up run|
|---|---:|---:|
|All sends, worst of scheduled/trigger/quote clocks, P95 ms|48.487|41.648|
|All sends, same clocks, maximum ms|67.846|57.662|
|All sends over 20 ms|44|38|
|Target-only maximum ms|26.069|23.657|
|All sends / scheduled targets|83 / 48|83 / 48|

**The 20 ms requirement remains unmet.** The follow-up's slowest send had
38.602 ms queue wait and 16.204 ms journal sync, with 1.234 ms between
registration and write start. Recent maintenance max was 30.264 ms. No durability,
entry-gap, quantity, ownership or follow-order rules were relaxed. The result
does not measure a real Binance connection or Linux server scheduling.

Result: `var/validation_v2/20261130_query_batch_after.json`.

MySQL also has a dedicated read-only inventory and an optional 00:10 UTC daily
rotation/purge timer, independent of the trade service. See
`deploy/mysql/README.md` for authentication, installation, verification and the
one-day retention precondition. These units and SQL have not run on production.

## Evidence and fixes

- XPIN's externally closed position has a retained, unacknowledged old CLOSE
  identity. The cleanup map blocks new entries while exact queries repeatedly
  return -2013. The new path requires two spaced negatives, a successful complete
  exchange open-order list excluding that identity, and a healthy exact local
  account read after that response. Pending/failed reads, malformed lists,
  conflicting identities, actual live orders and active positions retain the
  block. A live orphan is still canceled by exact identity. Inactivity is archived
  in `forced_close_cleanup_history`; it is never fabricated as a fill or PnL.
  Owner network work remains asynchronous; in-flight entry/close sends prevent
  absence recovery. The existing external-close cooldown still applies.
- Read-only feedback previously ran much more often than the three-second
  display interval. Feedback now follows that interval (one second minimum for
  explicit faster display settings). Reconciliation, signal publication, close
  timers and WS entry admission continue independently. Quoted opportunities
  receive owner turns between market, timing and request diagnostics. Stage
  timings identify those parts separately. JSON encoding still runs on the owner;
  the change does not claim to eliminate all long owner pauses.
- Feedback health now reports encoding time, current payload byte count and
  cumulative successfully written payload bytes. The latter is I/O volume,
  not the size of a continuously growing file.
- CFG's initial local cancellation was followed by another registration about
  0.35 seconds later and a successful send. ROBO likewise subsequently sent.
  Admission/recheck ceilings, paced cancellation and exact ownership are retained.
- LAB's reported 592.115 ms includes 576.680 ms of quote age at a cross-symbol
  wake; wake-to-send is 15.435 ms. Both clocks remain included in performance
  reporting. Supplemental orders retain their existing rule; they were not
  disabled or restricted to improve the reported latency.
- The submitted tail does not cover the older US/ESP/JCT signal-entry windows.
  Other-bar JCT orders are not substituted as evidence for those missing entries.

## Database log retention

The user identified the 13 GB as MySQL binary logs. No application log reset is
included. The earlier query measured approximately 273 MB signal.log, 77 MB
trade.log and 63 MB system journal; it did not identify a 13 GB text log.

`deploy/mysql/binlog_retention_1day.sql` configures MySQL 8.x to retain one day,
enables auto-purge when that switch exists, rotates the current binary log and
purges expired files through MySQL's index-aware API. Expiration is checked on
startup/rotation; it is not a promise to run precisely at UTC midnight. One day's
write volume may itself be large. Replicas/CDC/backup consumers must not require
logs older than this retention window. No `rm`, truncation of binary logs,
`RESET MASTER` or changes to fsync/durability settings are used.

Official references:
- https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html
- https://dev.mysql.com/doc/refman/8.0/en/purge-binary-logs.html
- https://dev.mysql.com/doc/refman/8.0/en/set-variable.html

If the previously suggested `v9711-v2-clear-logs.timer` was installed on the
server, disable it: it targets text logs and does not manage MySQL binary logs.

## Validation

The full unittest suite passes (714 tests after removing the superseded text-log
retention test). Coverage includes real temporary account SQLite, synchronous
and asynchronous retired-close queries, delayed exact evidence, failed fresh
account barriers, live/malformed open-order replies and preservation of booked
PnL and ownership. Three obsolete tests also fail at unchanged HEAD 5789881;
their expectations were updated to the already-shipped event-only ordinary
admission and unchanged-quote retry-wake behavior. Evidence is in the local
validation log `20261130_baseline_obsolete_tests.log`.

Paired offline Windows pressure runs: two logical CPUs, 36k raw frames/sec,
changing background prices, 800 templates, 130 near symbols, 1000 old intents,
5000 timing-history registrations, six 15-second rounds of eight target entries.
Real temporary journal syncs and signing/encoding feed a fake socket; no exchange
connection, real order or live TLS/ACK delay is measured.

|Metric|Before|After|
|---|---:|---:|
|Targets sent/scheduled|48/48|48/48|
|All sends, including background|83|83|
|Target P95 ms|26.925|25.392|
|Target maximum ms|45.257|26.069|
|All sends P95, worst of both clocks ms|46.303|48.487|
|All sends maximum, worst of both clocks ms|64.310|67.846|
|All sends over 20 ms|46|44|
|Raw frames/sec|35996.5|35998.0|
|Overflow / discarded / backlog expired|0 / 0 / 0|0 / 0 / 0|
|Recent maintenance P95 ms|15.982|12.709|

Integrity passes in both runs; the 20 ms latency requirement fails in both.
Do not infer a global latency improvement from the target-only maximum. In the
after run the slowest background order had quote age at wake 22.266 ms, queue
wait 28.239 ms and registration-to-persisted 15.915 ms (including 10.588 ms before
write start and 5.196 ms journal sync). One before-run sync alone took 23.946 ms.
These measured tails remain; Linux server validation is still required.

Results: `var/validation_v2/20261130_delivery_before.json` and
`20261130_delivery_after.json` (local ignored artifacts).

Reproduce from ws_direct_v2, using the project's Python interpreter:

```text
python -B -m tests.benchmark_entry_latency_v7 --samples 8 --rounds 6 --round-seconds 15 --history 1000 --timing-history 5000 --pressure-rate 36000 --cpus 2 --near-symbols 130 --burst --signed-socket --changing --require-ms 20 --output var/validation_v2/delivery_v6_linux.json
```
