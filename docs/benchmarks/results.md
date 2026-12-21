# PostgreSQL and SPDK performance

## End-to-end PostgreSQL path

The [six-path SQL comparison](../investigations/backend-path.md) separates
the fork, extension preload, routed md adapter and external services. With
one client the adapter retained 99% of upstream point and scan throughput.
Cached SPDK retained 83% and 45% respectively. At four clients it reached
81% of points, 76% of scans, 90% of inserts and 89% of updates; the update
window including checkpoint took 20% longer. All PostgreSQL instances had
the same CPU allocation; services had an additional dedicated CPU.

For one-client scans PostgreSQL measured 0.69 ms in bulk reads on upstream
versus 6.71 ms with SPDK. For inserts the slowest transactions repeatedly
coincided with relation growth on **both** services. These are separate
optimization targets. The earlier five-way comparison below also includes
direct I/O controls, which the backend attribution run omitted.

In a separate [paired extension comparison](../investigations/ipc-wakeups.md),
opt-in `solo-poll` raised cached SPDK scans from 87.49 to 110.27/s with
one client, using more PostgreSQL CPU. Four-client scans went from 142.88
to 141.93/s. This changes neither the defaults nor the upstream comparison.

In a [private read-only comparison](../investigations/read-ceiling.md),
one-client scans reached 85.38/s with warm OCF, 121.06/s with the same
IPC serving immutable memory, 168.18/s with direct checked shared-memory
reads and 194.69/s upstream. At four clients Direct improved point,
scan and mixed throughput over OCF by 10%, 10% and 22%, but mixed point
p99 rose from 0.65 to 3.16 ms (upstream 3.01 ms). Concurrent scans also
changed shared-buffer reuse. This is a ceiling experiment, not a coherent
cache implementation or a result for writes.

In a [paired scheduling test](../investigations/read-smt.md) with pgbench
moved off the PostgreSQL core, giving PostgreSQL both SMT siblings raised
four-client Direct mixed throughput from 9,485 to 12,963 TPS and cut
point p99 from 3.04 to 1.23 ms. OCF reached 9,387 TPS and 0.37 ms on
the same two threads. Backend CPU queueing dominated 146 of the 163
slowest Direct points in a separate diagnostic. These are two hardware
threads on one physical core, not two independent cores.

With [staggered transaction mixes](../investigations/mixed-polling.md),
solo polling improved single-client point + scan throughput by 19.5% over
adaptive polling, but by less than 1% in either direction at 2-8 clients.
At four clients in the custom OLTP mix, upstream / adaptive / solo reached
5,210 / 3,908 / 3,958 TPS. Point p99 was 0.37 / 6.30 / 6.42 ms; most
multi-millisecond service-path points started during a long write.
The [matched reactor trace](../investigations/reactor-blocking.md) found
another backend's relation growth occupied more than half the exchange
for 649 of 696 routed reads over 4.096 ms in the two write mixes. The
file-backed SPDK reactor also stopped polling during image `fsync`.
In a [private four-way experiment](../investigations/async-growth.md),
allowing unrelated reads during growth lowered four-client OLTP point
p99 from 6.30 to 2.11 ms but raised insert p99 from 12.84 to 18.07 ms.
Making the flush asynchronous also kept the reactor polling, but did
not improve that tradeoff. Neither change is a runtime option.
In a [separate PostgreSQL trace](../investigations/insert-locks.md),
16 of the 44 slowest inserts waited for the table extension lock in the
control, versus 40 with read overlap. The mean wait across those 44
inserts rose from 3.71 to 13.30 ms.

## Dedicated storage CPU on PG19

With **the same PostgreSQL CPU allocation** in every arm, queued SPDK with
OCF write-through reached **81% of buffered vanilla point throughput, 76%
of scans, 87% of inserts and 94% of updates** at four clients. Updates
including the final checkpoint took 14% longer. Each service used a
separate CPU that vanilla did not have. This measures SQL performance at
fixed PostgreSQL capacity, not equal total CPU cost.

Four clients, medians of five rotations. The [dedicated comparison](../investigations/dedicated-five-way.md)
also reports one-client results, transaction p99 and separate CPU costs.

| Measure | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| --- | ---: | ---: | ---: | ---: | ---: |
| Point reads/s | 15,149 | 11,000 | 12,027 | 10,503 | 12,211 |
| Whole-heap scans/s | 185.55 | 67.73 | 131.54 | 52.86 | 141.22 |
| Inserts/s | 1,647 | 1,574 | 1,483 | 1,418 | 1,434 |
| Updates/s | 1,261 | 772 | 1,137 | 1,080 | 1,181 |
| Final update checkpoint (ms) | 165 | 1,071 | 190 | 351 | 367 |
| Updates including checkpoint (s) | 2.621 | 5.071 | 2.896 | 3.230 | 2.997 |

The comparison includes the [single-ID event service](../investigations/event-drain.md)
and continuous polling. Do not interpret the smaller relative read gap
as a speedup over the older run below: vanilla previously had two logical
CPUs, not one. Both comparisons used warm, file-backed storage, not NVMe.

Cache behavior changes with the working set. In a separate
[single-client scale-2 scan](../investigations/large-scans.md) with a
16 MiB PostgreSQL pool, the 64 MiB OCF device passed through over 96% of
read requests. At an eight-page combine limit with workers it delivered
19.06 scans/s versus buffered upstream's 86.08. A private 80 MiB OCF
device served all timed reads from cache and reached 65.78 scans/s.
This was a capacity diagnostic, not a new default.
The [follow-up sizing comparison](../investigations/ocf-capacity.md)
kept the PG pool at 8 MiB across three heap sizes. Increasing the OCF
device from 64 to 72 MiB made the 25.62 MiB heap scan 5.34x faster,
but scans of the 51.23 MiB heap still bypassed the cache at 80 MiB.

## Earlier five-way comparison with a shared CPU budget

In the [five-way run](../investigations/five-way.md), queued SPDK with OCF
write-through reached **36% of buffered PostgreSQL's point throughput, 44% of
scans, 90% of inserts and 83% of updates**. Updates including the final
checkpoint took 28% longer and used 4.7 times as much sampled CPU.

Medians of five rotations, four clients, equal server CPU budgets. The two
PG columns use unmodified `453e5b3`. All services use `aea9f0b`, the same
release extension and checkpoint writes. Both SPDK modes queue writes.

| Measure | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| --- | ---: | ---: | ---: | ---: | ---: |
| Point reads/s | 52,363 | 15,772 | 19,966 | 10,404 | 18,929 |
| Whole-heap scans/s | 348.57 | 65.39 | 126.23 | 50.00 | 153.70 |
| Inserts/s | 1,563 | 1,533 | 1,364 | 1,419 | 1,401 |
| Updates/s | 1,343 | 937 | 1,153 | 1,032 | 1,110 |
| Final update checkpoint (ms) | 159 | 1,054 | 208 | 359 | 363 |
| Updates including checkpoint (s) | 2.469 | 4.371 | 2.908 | 3.369 | 3.171 |

The file service and OCF both avoided storage reads during the timed read
windows, yet both trailed buffered PG. A [follow-up scheduling experiment](../investigations/reactor-placement.md)
found that reserving one of the two server CPUs for the reactor shortened
reply waits but cut point throughput by 35%. A private idle-backoff trial
saved CPU but regressed single-client reads and uncached writes. Neither
change is part of the table above. This was file-backed storage, not native NVMe.

A separate [owner-check comparison](../investigations/owner-checks.md) kept
PostgreSQL on the same CPU in both arms and SPDK polling on another. Retaining
token descriptors improved point and scan throughput by 9-15% over the default
monitor. The five-way service builds already used this option.

With the same isolated CPU placement, [adaptive response polling](../investigations/response-polling.md)
improved one-client point throughput by 13.5% over a no-spin control, but
not four-client point throughput. Copying an 8 KiB point reply took about
1.2 us; most of the measured polling time was spinning and draining events.

The [single-ID event service](../investigations/event-drain.md) reduced
mean point-read drain time from 3.27 to 1.56 us with one client and from
3.61 to 1.98 us with four. Median point throughput rose about 2% at both
client counts. This later change is not included in the five-way table.

## Historical comparison on PG19 `5fb0166`

On this four-client VM workload, queued SPDK with OCF write-through reached
about **96% of buffered PostgreSQL's insert and update throughput**, but
only **35% of its point reads and 42% of its scans**. It also used more CPU.

**These are matched configurations from two separate runs**, not a single
four-way experiment. The PostgreSQL columns come from the
[native direct-I/O comparison](../investigations/spdk-direct-io.md);
the SPDK columns come from the [queued-write comparison](../investigations/spdk-queued-writes.md).
Use the within-run controls in those reports to assess an individual change.

### Fixed work with an equal CPU budget

Four clients, scale 1, 8 MiB shared buffers, ext4, PostgreSQL and the active
service sharing CPUs `0,2`, pgbench on CPU `3`. Each cell is a median of
four rotations. The read windows ran 32,768 point reads and 128 whole-heap
scans. Each write window ran 3,072 transactions. Throughput excludes the
final checkpoint; elapsed time includes it.

| Measure | PG buffered | PG direct | SPDK AIO queued | SPDK OCF WT queued |
| --- | ---: | ---: | ---: | ---: |
| Point reads/s | 50,402 | 5,557 | 5,519 | 17,749 |
| Whole-heap scans/s | 346.78 | 15.31 | 15.13 | 145.70 |
| Inserts/s | 1,425 | 1,423 | 1,348 | 1,363 |
| Updates/s | 1,089 | 794 | 866 | 1,050 |
| Final update checkpoint (ms) | 426 | 1,091 | 397 | 413 |
| Updates including checkpoint (s) | 3.260 | 4.989 | 3.978 | 3.362 |

The queued OCF update run finished close to buffered PostgreSQL in elapsed
time, but used **4.34 vs 0.92 CPU-seconds** for the same work. This is the
median of each run's sampled PostgreSQL plus service CPU, including the
polling reactor and final checkpoint, excluding pgbench.

Within the SPDK run, queueing cut median final update checkpoint time from
1.183 to 0.397 s on AIO and from 1.179 to 0.413 s on OCF. Read throughput
changed by less than 2%. The queue overlaps writes; it is not a read cache.

The later [adaptive IPC comparison](../investigations/ipc-round-trip.md#complete-change-vs-main)
compares two SPDK builds, not PostgreSQL. Its opt-in client improved point
throughput in all three pairs, but scan throughput varied and insert p99
rose. The tables here do not include that feature.

The [worker-read experiment](../investigations/pg-worker-reads.md) measured
SPDK with adaptive polling in both arms. Workers handled most scan requests
but no point reads. OCF scan throughput rose 2.3%, uncached scans fell 2.2%,
and neither comparison included a new vanilla run.

### Updates during checkpoints

This separate, unpinned workload used 4 MiB shared buffers, four clients,
3,072 seeded `pgbench -N` updates and three explicit checkpoints during
each run. Values are medians of three rotations. The p99 column summarizes
per-run transaction percentiles, not pooled transactions.

| Configuration | Updates/s | p99 (ms) | Elapsed including final checkpoint (s) |
| --- | ---: | ---: | ---: |
| PG buffered | 891 | 44.50 | 3.791 |
| PG direct | 596 | 15.49 | 5.510 |
| SPDK AIO queued | 647 | 20.32 | 4.908 |
| SPDK OCF WT queued | 842 | 21.56 | 3.850 |

The queue did not improve every latency measure. In the
[within-run OCF comparison](../investigations/spdk-queued-writes.md#updates-across-checkpoints),
transaction p99 rose from 20.15 to 21.56 ms. The
[native direct runs](../investigations/spdk-direct-io.md#updates-across-checkpoints)
also showed substantial run-to-run variation. Do not compare absolute
throughput across the two workloads.

### Configuration and limits

- **PG** is unmodified PG19 `5fb0166`, not the patched runner's `md` mode.
  Direct sets `debug_io_direct='data'` for native data files, including
  catalogs. Both modes keep WAL buffered.
- **SPDK** uses patched PG19 `4542357`, the [retained-token client](../service/ipc.md#client-owner-checks),
  [checkpoint writes](../service/README.md#checkpoint-writes) and
  [`--queue-writes --poll-ipc-yield`](../service/spdk.md#io-depth-and-queued-writes).
  Only the selected tablespace uses the direct AIO image. OCF WT adds
  `--ocf-wt`, a fresh 64 MiB write-through RAM cache. These are opt-in settings.
- All arms kept synchronous commit, checksums, fsync, full-page writes,
  local WAL and `io_method=sync`. Both comparisons checked account balances
  after restart. Warm, file-backed measurements do not establish cold-cache
  performance, native NVMe speed or power-loss safety.

For reproduction, use the [equal-CPU setup](methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
and the test selectors in the two source reports. See the
[investigation index](README.md#investigations) for earlier comparisons.
