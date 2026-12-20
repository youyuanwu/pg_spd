# Where PostgreSQL waits for IPC replies

**Question.** Is the [roughly 21 us of host wait per scan read](ipc-reference.md)
mostly storage work, notification, or delay after notification?

**Decision.** Do not raise the polling limit for all readers. A 22 us
limit improved one-client scans by 24% but cut four-client scans by 27%.
Offer [solo-poll](../service/ipc.md#experimental-polling-for-an-uncontended-reader)
as a separate experiment. It raised one-client scans by 26% in two
comparisons while four-client medians were 0.7-1.5% lower. Keep the
current default and the existing `adaptive-poll` limit.

## Match each wait to its reply

A private build recorded Linux `CLOCK_MONOTONIC` timestamps in bounded
process-local buffers, flushed at exit. Join timed PostgreSQL backends
to their service by fixture, backend PID, request ID and page count. Check
unique matches, timestamp ordering, successful returns, profile counts
and one pre-send token and server-ID check per read. Do not pair by
completion order or subtract independently collected percentiles.

For each `WaitEventSetWait` interval, intersect it with the server timeline:

1. Before reply preparation, including request delivery and reactor work.
2. Response framing, loan, page copy and send through `send()` return.
3. Target lookup and notification through the end of the server notify path.
4. After that path until PostgreSQL returns from the wait.

These are disjoint portions **of the wait**, not total service costs.
The last interval includes rescheduling and wait-return work. The event
can wake PostgreSQL before the notifier returns; this is not a kernel
trace of when a backend first became runnable. Rechecking the queue,
validating the response and scattering pages happen outside the wait.

Mean us per routed read including zeros for reads that never waited:

| Clients | Work | Reads | Entered wait | Before reply | Reply / send | Notify path | After notify | Total wait |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 18,330 | 4.2% | 0.31 | 0.08 | 0.27 | 1.01 | 1.66 |
| 1 | Scan | 22,536 | 87.9% | 8.08 | 3.38 | 4.43 | 5.58 | 21.46 |
| 1 | Update reads | 2,261 | 31.2% | 41.67 | 0.60 | 1.97 | 2.72 | 46.96 |
| 4 | Point | 17,824 | 6.9% | 0.66 | 0.12 | 0.35 | 8.46 | 9.59 |
| 4 | Scan | 7,142 | 86.4% | 7.88 | 3.29 | 3.01 | 59.55 | 73.72 |
| 4 | Update reads | 2,227 | 50.2% | 230.47 | 0.94 | 2.44 | 35.38 | 269.23 |

All 70,320 reads matched. All 29,794 waits returned descriptor readiness.
Only 344 of 19,804 one-client scan waits started after response send
returned. A final queue recheck alone would miss most of the opportunity.
The enclosing `host_wait` timer includes other adapter work: 21.87 us
for one-client scans versus 22.15 in the standard profile control, and
74.02 versus 72.64 at four clients.

A second diagnostic bracketed waits with thread `getrusage` and CPU
clocks. It matched 70,238 reads and 28,799 waits. A voluntary context
switch occurred in 19,212 of 19,397 one-client scan waits and 6,064 of
6,126 four-client waits. CPU intervals averaged 3.66 and 3.92 us **per
wait**, including measurement overhead. This is consistent with scheduling
delay when four backends share one CPU, not a 60 us notifier. The extra
syscalls perturb timing; use the first pass for wall-time attribution.

## Testing a longer spin

In the wall trace, 13,997 of 22,536 one-client scan reads were five
pages. From client submission return to service send return their p50
was 18.14 us and p95 21.76 us. One-page scan reads had a 9.24 us p50.
These endpoints approximate availability; the spin begins after the
initial empty poll. Test a 22 us ceiling, **not** a guaranteed delay.

First change only the existing adaptive budget from 10 to 22 us.
Four balanced pairs at each client count:

| Clients | Scans/s | Scan p99 ms | PG CPU s | Routed reads | Pages |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 89.02 / 110.14 | 18.69 / 15.27 | 0.935 / 1.020 | 22,459 / 22,474.5 | 86,605 / 86,605 |
| 4 | 142.51 / 104.10 | 42.04 / 54.77 | 0.740 / 1.030 | 7,064 / 19,922.5 | 26,267 / 72,095 |

At four clients PostgreSQL fetched many more pages for the same 128
scans. In the separate profile, mean exchange time **fell** from 88.00
to 59.76 us. Faster individual transfers did not compensate for reduced
buffer sharing. This is why the SQL result, not the IPC timer, decides.

## Contention hint and SQL outcome

In the original trace, all 22,536 single-client scan reads came from
one backend. At four clients only 0.3% of scan reads followed 16 or more
consecutive reads from the same backend. Use the existing PostgreSQL
shared synchronous read counter as a low-cost hint. No extra shared
writes, client enumeration or workload labels. A run of adjacent counts
is not proof of exclusive access. Concurrent readers can start at any
time, and some reads never reach the spin decision.

The private prototype gained 24.0% on one-client scans and lost 0.26%
at four. The final opt-in build versus the original `7add986` client
gained 26.0% (87.85 to 110.69/s) and lost 1.54% (145.43 to 143.19/s).
In its separate profile one-client mean scan exchange fell from 34.51
to 22.35 us, `host_wait` from 20.71 to 0.40 us, while `response_poll`
rose from 7.81 to 16.99 us. At four clients mean exchange was 87.60
versus 87.42 us. These profiles are not throughput runs.

**Same-source repeat**, `retained-token,adaptive-poll` / `retained-token,solo-poll`,
identical service. Medians of four unprofiled pairs at each client count.
TPS and p99 exclude checkpoints. Sampled CPU seconds include checkpoints
and can miss short-lived sessions.

| Clients | Work | Transactions/s | Change | p99 ms | PG CPU s | Service CPU s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 14,555 / 14,523 | -0.22% | 0.1155 / 0.1100 | 1.510 / 1.515 | 2.275 / 2.275 |
| 1 | Scan | 87.49 / 110.27 | +26.04% | 18.55 / 13.81 | 0.925 / 1.020 | 1.480 / 1.170 |
| 1 | Insert | 655 / 659 | +0.52% | 8.88 / 8.78 | 0.305 / 0.275 | 4.305 / 4.285 |
| 1 | Update | 518 / 530 | +2.40% | 8.98 / 8.73 | 1.100 / 1.080 | 6.050 / 5.915 |
| 4 | Point | 12,229 / 12,238 | +0.08% | 0.632 / 0.6285 | 2.570 / 2.570 | 2.710 / 2.705 |
| 4 | Scan | 142.88 / 141.93 | -0.66% | 42.51 / 42.87 | 0.745 / 0.745 | 0.915 / 0.920 |
| 4 | Insert | 1,472 / 1,439 | -2.25% | 13.42 / 14.93 | 0.275 / 0.300 | 1.975 / 2.010 |
| 4 | Update | 1,184 / 1,187 | +0.25% | 12.02 / 11.80 | 1.120 / 1.110 | 2.835 / 2.840 |

One-client scans improved in all eight final-build pairs across the two
controls. Both same-source arms had median 22,459 reads and 86,605 pages.
Four-client scans lost in seven of the eight pairs, including a 12.3%
loss in one repeat. Same-source medians were 7,043 / 7,280 reads and
26,347.5 / 26,949 pages. No Linux backing reads were recorded during
points or scans. Inserts had zero routed reads, so their variation cannot
be attributed directly to read spinning. Do not infer a general write gain.

| Clients | Work | Checkpoint ms | Elapsed including checkpoint s |
| ---: | --- | ---: | ---: |
| 1 | Insert | 54 / 53 | 4.756 / 4.733 |
| 1 | Update | 322 / 334 | 6.287 / 6.137 |
| 4 | Insert | 55 / 54 | 2.163 / 2.211 |
| 4 | Update | 365 / 362 | 2.975 / 2.982 |

## Reproduction and limits

Use the [paired IPC setup](ipc-loans.md#reproduce-a-paired-ipc-comparison)
with two stopped copies of patched PG19 `aea9f0b`, assertions enabled.
Build the same OCF-capable release service for both arms. All service
threads run on CPU 0, PG on CPU 2 and pgbench on its SMT sibling CPU 3.
Use 8 MiB shared buffers, synchronous reads, queued checkpoint writes,
continuous polling and the default 64 MiB OCF write-through cache.

```sh
cargo pgrx install --release -p pg_spd --features retained-token,adaptive-poll \
  --pg-config "$PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG" --cargo=--locked
cargo pgrx install --release -p pg_spd --features retained-token,solo-poll \
  --pg-config "$PG_SPD_BENCH_TEST_PG_CONFIG" --cargo=--locked
export PG_SPD_BENCH_TEST_CONTROL_SERVICE="$PG_SPD_BENCH_TEST_SERVICE"
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::ipc_pair -- --exact --ignored --nocapture
```

For standard profiling use `spdk_comparison::ipc_pair_profile` with a new
output directory. Across four throughput comparisons, three separate
standard profiles and the two matched-trace comparisons: 3,279,360
successful SQL transactions and 84 clean restart reconciliations. The
local `ipc-wakeups-26.09` archive includes the private instrumentation,
binary timestamps, raw results, build hashes and analysis scripts. The
trace is not part of the extension. The result does not establish benefit
on uncached storage, different CPU budgets, mixed concurrency or NVMe.
