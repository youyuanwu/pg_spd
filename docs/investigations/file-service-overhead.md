# File-service dispatch and reply overhead

**Question.** Would dedicated threads improve on Tokio for warm file reads?

**Decision.** Keep Tokio dispatch. Faster handoff did not produce a repeatable SQL speedup.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Where the file service spends reply time

With the [direct-scatter extension](scan-batching.md#direct-scatter-comparison)
held fixed, run three scan triplets on the
same scale-2 fixture: previous service (profiling off), instrumented service
(off), and instrumented service (sample every 64). Rotate which arm goes first.
All nine runs used the same PostgreSQL, runner and release extension; only the
service binary (`4084d8f971` vs `bfcede8074`) and sampling setting varied.
All read 9.876-9.877 MiB/scan and averaged 14.55-14.60 pages per adapter call.
In each profiled run the service wire counts matched the adapter counts and
peak outstanding depth was one.

Pooled mean wall times, in microseconds per **successful read reply**:

| Service stage | All sizes (2,014) | Exactly 128 KiB (1,779) |
| --- | ---: | ---: |
| Worker finish to coordinator | 11.57 | 11.25 |
| Acquire and initialize response loan | 3.79 | 4.00 |
| Copy payload into loan | 3.57 | 3.94 |
| Send response | 0.37 | 0.35 |
| Notify client | 5.69 | 5.77 |
| Other completion work (remainder) | 1.38 | 1.40 |
| **Enclosing completion and reply** | **26.37** | **26.70** |

Worker handoff was the largest single reply stage. Even removing the whole
128 KiB payload copy would target only 3.94 us of a 113.71 us adapter chunk
on this fixture; the 5.77 us notification measures the sender, not how long
PostgreSQL took to resume. Across all sampled reads, submission to worker
start took another 10.86 us, versus 16.96 us executing the file job.
Test the cost of the two worker handoffs before changing buffer ownership.
These are warm-file measurements, not an argument for running blocking file
I/O on the coordinator.

Median scan throughput (previous off / instrumented off / instrumented on)
was 1,263 / 1,287 / 1,251 logical MiB/s. Paired off-vs-previous changes ranged
from -2.7% to +3.7%; on-vs-off changes ranged from -2.8% to +2.6%. Three
alternating point-read pairs with profiling off gave 7,633 vs 7,557 reads/s
and the same median p95 (201 us). The runs do not establish a speedup or a
consistent profiling penalty.

## Dedicated file workers versus Tokio dispatch

The comparison changed only the service's file-job dispatch: the candidate
used two long-lived threads, one bounded input channel per worker and a
bounded completion channel back to the coordinator. As before, only prepared
jobs and owned buffers crossed threads. Same-fork ordering, lifecycle barriers,
housekeeping, and ownership of IPC loans did not change.

Both services ran the [fixed-work read diagnostic](scan-batching.md#overlap-at-fixed-batch-size).
Per arm and cell: three
runs of 16,384 verified 128 KiB reads, with 768 timed reads in total. Values
below are **Tokio / dedicated**; throughput is the median, handoff times are
pooled means.

| Clients and ranges | Payload MiB/s | Submit to worker (us) | Worker to coordinator (us) | Peak outstanding / submitted (both) |
| --- | ---: | ---: | ---: | ---: |
| 1, same fork | 1,407 / 1,372 | 8.51 / 9.16 | 9.34 / 9.84 | 1 / 1 |
| 1, different forks | 1,413 / 1,406 | 8.57 / 8.99 | 9.36 / 9.28 | 1 / 1 |
| 2, same fork | 1,801 / 1,757 | 17.88 / 14.72 | 8.98 / 9.53 | 2 / 1 |
| 2, different forks | 1,876 / 1,814 | 16.32 / 13.21 | 11.82 / 11.37 | 2 / 2 |

With two independent clients, dedicated workers reduced submission latency by
about 3 us, but did not increase median verified throughput. With one client
neither handoff improved consistently. These are warm-file wall times, not
isolated kernel scheduling costs or device timings.

For the SQL check, three paired release runs used identical PostgreSQL,
direct-scatter extension and runner binaries; only the service changed
(`7498535d15` Tokio, `d18198cbcc` dedicated). Profiling was off. The order
reversed in pair two. Scans used the restarted scale-2, 16 MiB buffer fixture
with a 16-page limit, 20 s warmup and 10 s measurement. Point reads used the
default scale-1 fixture, 2 s warmup and 10 s measurement.

| Median | Tokio | Dedicated |
| --- | ---: | ---: |
| 1-client scan, logical MiB/s | 1,320 | 1,323 |
| 2-client scan, logical MiB/s | 1,704 | 1,593 |
| Point reads/s | 7,790 | 7,724 |
| Point-read p95 (us) | 198 | 196 |

At one client, the arms both read 9.876 MiB/scan and averaged 14.57 pages
per callback (medians). Paired throughput changes were -0.1%, +5.5%, and
-1.7%: no repeatable gain. The two-client candidate was slower in every pair,
but also read more (5.303 vs 5.139 MiB/scan) in smaller batches (8.42 vs
9.75 pages/call). That is an end-to-end observation, **not** a fixed-I/O
dispatch penalty. Keep Tokio dispatch: lower sampled submission latency alone
did not justify a second worker implementation. The local run retained its
fixed-work rows, SQL manifests and prototype patch under
`.pgrx/bench-results/worker-dispatch/`; the dedicated pool is not in the service.
