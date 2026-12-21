# PostgreSQL polling under mixed workloads

**Question.** Does the [solo polling gain](ipc-wakeups.md) survive
concurrent point reads, scans, updates and inserts? Where do readers wait?

**Decision.** Keep `solo-poll` opt-in. With one client it gained 24% on
scans and 20% on points interleaved with scans. With 2-8 clients it
did not materially improve either read workload. The larger problem is
**point latency during writes**. At four clients in the OLTP mix, point
p99 was 0.37 ms upstream, 6.30 ms adaptive and 6.42 ms solo. Trace reads
queued behind writes before changing the spin budget again.

## Fixed work

Compare unmodified buffered PG19 `453e5b3` with patched PG19 `aea9f0b`
using release extensions built from `9c91a87` with `retained-token` and
either `adaptive-poll` or `solo-poll`. The two extensions used identical
PostgreSQL executables and the same SPDK service. PostgreSQL assertions
and checksums were on. One CPU for PostgreSQL (2), a separate polling
service CPU (0), pgbench on CPU 3 (an SMT sibling of 2). File-backed SPDK
AIO, 64 MiB OCF write-through, queued checkpoint writes, depth four,
16 service slots. No service backing reads during any measured window.
This is a warm comparison, not a device benchmark or equal total CPU cost.

Each arm got a fresh scale-1 fixture at each client count in each of
three rotations. Serial scans, 1,640 heap pages, 8 MiB shared buffers,
16-page combine limit, `io_method=sync`, one pgbench thread, prepared
statements, seed 42. Rotate the three builds so each runs in every
position. Run these windows in order in each fixture:

| Window | Points | Scans | Updates | Inserts |
| --- | ---: | ---: | ---: | ---: |
| Scan only | 0 | 128 | 0 | 0 |
| Point + scan | 16,256 | 128 | 0 | 0 |
| Point + update | 15,360 | 0 | 1,024 | 0 |
| OLTP | 6,144 | 0 | 1,024 | 1,024 |

Warm up the first two windows with 2 and 128 transactions per client,
respectively. No write warmup. OLTP inherits the preceding updates. It
is a custom mix, not pgbench's default multi-table transaction. Points
look up one account; updates change one account, select its balance and
append history atomically; inserts append a 192-byte payload to a separate
table. The mix follows a fixed cycle per client, staggered by client ID.
This preserves each client's transaction sequence across builds without
depending on which connection finishes first. One client interleaves
transactions but cannot overlap them.

Check every client's one-based transaction ordinals against the schedule.
Reconstruct intervals from pgbench log completion times and latencies.
Require overlapping transactions from distinct clients and, except for
scan-only, different classes in every multi-client window. These are
client-side intervals, not proof of simultaneous storage operations.
Overlap varies even with identical scripts. For example, at eight clients
30-92% of adaptive point + scan starts overlapped another class.

## SQL throughput

Transactions/s, medians of three unprofiled windows. Compare builds
**within** a row. A scan and a point each count as one transaction.
The last column compares the two service medians, not paired percentages.

| Window | Clients | Upstream | Adaptive | Solo | Solo vs adaptive |
| --- | ---: | ---: | ---: | ---: | ---: |
| Scan only | 1 | 195.80 | 87.78 | 108.64 | +23.8% |
| | 2 | 190.44 | 130.43 | 129.05 | -1.1% |
| | 4 | 188.04 | 146.11 | 142.76 | -2.3% |
| | 8 | 182.32 | 144.02 | 142.87 | -0.8% |
| Point + scan | 1 | 9,026 | 4,900 | 5,858 | +19.5% |
| | 2 | 10,638 | 7,092 | 7,083 | -0.1% |
| | 4 | 9,747 | 6,662 | 6,615 | -0.7% |
| | 8 | 8,055 | 6,148 | 6,152 | +0.1% |
| Point + update | 1 | 5,627 | 4,529 | 4,630 | +2.2% |
| | 2 | 10,316 | 7,590 | 7,739 | +2.0% |
| | 4 | 9,502 | 7,378 | 7,428 | +0.7% |
| | 8 | 8,520 | 6,849 | 6,810 | -0.6% |
| OLTP | 1 | 2,168 | 1,799 | 1,831 | +1.8% |
| | 2 | 2,757 | 2,454 | 2,469 | +0.6% |
| | 4 | 5,210 | 3,908 | 3,958 | +1.3% |
| | 8 | 6,087 | 4,590 | 4,731 | +3.1% |

Solo won all three single-client pairs for both read workloads. In
scan-only, sampled PG CPU rose from 0.87 to 1.00 s; service CPU fell from
1.47 to 1.19 s. Scan p99 **rose** from 18.99 to 21.30 ms. For point +
scan, PG CPU was 2.45 / 2.39 s and service CPU 3.35 / 2.80 s. Both routed
120,640 pages in 59,851 calls by median. At eight clients the two services
read only 34,688 / 32,330 heap blocks versus 124,195 upstream. Concurrent
scan sharing changes the work; more clients do not make a transfer faster.
The highest sampled pgbench utilization was under 16% of a logical CPU.

## Tails and checkpoints

Four clients, **upstream / adaptive / solo**, median transaction p99 ms
by class. Do not combine classes into one latency distribution.

| Window | Point | Scan | Update | Insert |
| --- | --- | --- | --- | --- |
| Scan only | - | 33.20 / 40.50 / 40.31 | - | - |
| Point + scan | 3.00 / 0.65 / 0.65 | 27.48 / 54.80 / 53.84 | - | - |
| Point + update | 0.51 / 1.18 / 1.13 | - | 7.51 / 13.25 / 16.30 | - |
| OLTP | 0.37 / 6.30 / 6.42 | - | 6.61 / 12.02 / 11.58 | 6.16 / 15.16 / 17.67 |

OLTP point p50 was just 0.130 / 0.189 / 0.186 ms at four clients.
At eight clients point p99 was 1.14 / 7.96 / 7.82 ms, and insert p99
7.18 / 27.87 / 27.26 ms. Three rotations are not enough to infer a
stable write improvement from the small TPS differences.

Four-client write windows, same order. TPS and p99 above exclude final
checkpoints. CPU seconds below include them; sampled process ticks can
miss the end of short-lived sessions.

| Window | Checkpoint ms | Elapsed including checkpoint s | PG CPU s | Extra service CPU s |
| --- | --- | --- | --- | --- |
| Point + update | 120 / 164 / 170 | 1.856 / 2.412 / 2.394 | 1.26 / 1.67 / 1.68 | - / 2.29 / 2.28 |
| OLTP | 136 / 235 / 209 | 1.711 / 2.355 / 2.286 | 0.80 / 1.01 / 0.99 | - / 2.13 / 2.10 |

## Scheduling versus write interference

In the unprofiled four-client OLTP runs, consider a write transaction
long if its final duration exceeded 4.096 ms, a client histogram boundary.
Count points that **started while** such an insert or update was already
in progress on another client. Pool the three runs per build:

| Build | All points | Points starting during a long write | Points over 4.096 ms | Of those, starting during a long write |
| --- | ---: | ---: | ---: | ---: |
| Upstream | 18,432 | 978 | 0 | 0 |
| Adaptive | 18,432 | 3,016 | 288 | 276 |
| Solo | 18,432 | 2,661 | 238 | 226 |

In two separate profiled passes, 155 of 8,676 adaptive OLTP read exchanges
at four clients exceeded 4.096 ms; 154 host waits crossed that threshold.
For solo the counts were 114 of 8,666 and 114. Neither ownership probing
nor response polling crossed it. For point + scan there were only two
such exchanges across both builds. These are histogram **counts**, not
a join from SQL transactions to individual reads. The profiles include
reads made by updates too.

The scheduling pass sampled tagged pgbench backends via Linux `schedstat`
about every 100 ms. Sum deltas between the first and last observations
of each PID. The ratio below is runnable delay divided by runtime, not
the fraction of time blocked. IPC wait is mean us per routed read in
the same pass. The intervals overlap and must not be added.

| OLTP clients | Runnable / running, upstream / adaptive / solo | Host wait us, adaptive / solo |
| ---: | --- | --- |
| 1 | 0.04 / 0.06 / 0.07 | 39 / 34 |
| 2 | 0.24 / 0.25 / 0.29 | 118 / 110 |
| 4 | 1.25 / 1.42 / 1.36 | 214 / 176 |
| 8 | 4.39 / 4.50 / 4.48 | 323 / 312 |

At four clients the adaptive point + scan ratio was **higher** (2.32)
than OLTP, but multi-millisecond IPC waits were rare. CPU sharing alone
does not explain the difference. The timing is consistent with read
delays during writes, not proof of which lock, queue or durability
barrier caused them. The [follow-up trace](reactor-blocking.md) correlates
actual service admission, outstanding write ranges, growth and sync
operations with individual delayed read replies.

## Reproduce

Use [paired polling builds](ipc-wakeups.md#reproduction-and-limits) and
set `PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG` to the matching unmodified
PG19 installation. The selector uses `PG_SPD_BENCH_TEST_SERVICE` for
both routed builds. Supply a disk-backed `PG_SPD_BENCH_WORK` and a new
absolute `PG_SPD_BENCH_OUTPUT`.

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::workload_mix -- --exact --ignored --nocapture
PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::workload_mix_profile -- --exact --ignored --nocapture
```

The [runner](../../crates/bench/src/spdk_comparison/mixed.rs) checks CPU
placement, build hashes, descriptor modes, event capacity, scan geometry
and restart state. Each fixture must retain 1,024 insert rows, 2,048
history rows and 100,000 accounts with balances matching history and
the same balance digest across arms. The local `mixed-polling-26.09`
archive includes raw logs, scripts, hashes and independent validation.
The three rotations completed 1,479,168 transactions. A pilot profile
without scheduler sampling and the final scheduler profile added 493,056
each. All 60 fixtures reconciled after clean restart.
