# Do direct reads still delay points with more PostgreSQL CPU time?

**Yes, but less.** With four clients running the same point + scan mix,
allowing PostgreSQL to use both hardware threads on its physical core
cut Direct point p99 from 3.039 to 1.228 ms and raised throughput from
9,485 to 12,963 TPS. The point tail improved in every rotation. At the
larger CPU budget, Direct still had 3.3 times the point p99 of warm OCF
despite delivering 38% more mixed transactions per second.

The [read-only experiment](read-ceiling.md) suggested CPU contention.
This follow-up measured it per transaction: in a separate four-client
diagnostic, **146 of the 163 slowest Direct points** on two hardware
threads spent more than half their latency runnable but waiting for a
PostgreSQL CPU. Faster access to cached pages does not solve that wait.

## CPU placement

This machine has **two physical cores**, each with two simultaneous
multithreading (SMT) siblings. It cannot supply a second physical
PostgreSQL core while keeping storage on a separate core.

| Process | One PG thread | Two PG threads |
| --- | --- | --- |
| Polling SPDK reactor | CPU 0 | CPU 0 |
| Single pgbench thread | CPU 1 | CPU 1 |
| PostgreSQL processes | CPU 2 | CPUs 2 and 3 |

Only the PostgreSQL affinity mask changes within a pair. "Two threads"
means two eligible logical CPUs, not two backends or a parallel query.
The PostgreSQL core never shares with the service. The driver now runs
on the reactor's SMT sibling, not on CPU 3 as in the previous study.
Use **this study's one-thread control** for the comparison. Upstream has
no storage service on CPU 0, so its driver does not face that competition.
This is not a measurement of scaling across physical cores.

## Uninstrumented SQL

Medians of four rotations. Each mixed window contains 16,256 points
and 128 scans. Use separate nearest-rank p99s by class; the combined
p99 would largely hide scans. Each pair is **one / two PG threads**.

| Clients | Path | Mixed TPS | Point p99 ms | Scan p99 ms |
| ---: | --- | ---: | ---: | ---: |
| 2 | Upstream | 12,397 / 13,177 | 0.142 / 0.093 | 15.20 / 12.26 |
| 2 | OCF | 7,746 / 6,913 | 0.231 / 0.189 | 30.00 / 29.13 |
| 2 | Memory IPC | 7,564 / 8,921 | 1.514 / 0.155 | 24.77 / 20.17 |
| 2 | Direct | 10,301 / 10,867 | 0.208 / 0.129 | 19.45 / 16.33 |
| 4 | Upstream | 11,627 / 15,646 | 2.969 / 0.452 | 26.99 / 22.99 |
| 4 | OCF | 7,288 / 9,387 | 0.597 / 0.373 | 50.47 / 43.34 |
| 4 | Memory IPC | 7,090 / 11,045 | 3.044 / 0.874 | 48.97 / 31.80 |
| 4 | Direct | 9,485 / 12,963 | 3.039 / 1.228 | 35.71 / 27.54 |
| 8 | Upstream | 9,199 / 14,320 | 4.417 / 3.133 | 62.06 / 44.02 |
| 8 | OCF | 6,556 / 10,192 | 1.525 / 0.841 | 105.96 / 72.64 |
| 8 | Memory IPC | 6,880 / 10,995 | 3.939 / 1.432 | 90.62 / 66.80 |
| 8 | Direct | 7,719 / 11,954 | 5.605 / 3.150 | 72.45 / 56.26 |

At two clients, Direct beat OCF on both throughput and point p99 with
two PG threads. Extra hardware threads were not uniformly beneficial:
OCF mixed throughput fell 11% there. At eight clients Direct point p99
was close to upstream, but still nearly four times OCF's. At four
clients Direct's paired throughput gains were 35-38% and its point p99
reductions were 57-61%. The number of Direct points over 2 ms fell
from 2,362 to 404 out of 65,024; 2,250 and 359 respectively began
during another client's scan.

**Four-client controls without mixing**, one / two PG threads:

| Path | Points/s | Point p99 ms | Scans/s | Scan p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Upstream | 20,158 / 33,855 | 0.348 / 0.175 | 184.33 / 226.51 | 34.08 / 25.50 |
| OCF | 14,979 / 24,274 | 0.516 / 0.328 | 142.26 / 154.57 | 41.31 / 38.62 |
| Memory IPC | 15,308 / 25,083 | 0.512 / 0.292 | 123.35 / 176.10 | 46.74 / 39.66 |
| Direct | 17,349 / 28,909 | 0.415 / 0.219 | 155.29 / 201.63 | 40.37 / 34.93 |

With two PG threads Direct beat OCF on both isolated workloads, including
point p99. The point regression appeared **when scans competed with
points**, not on isolated lookups. The SQL work was fixed but buffer
reuse was not: four-client Direct scans read 89,760 / 74,337 account
blocks versus OCF's 26,222 / 26,588 for 209,920 logical heap accesses.
In the mixed windows sampled Direct PostgreSQL CPU rose from 87% to
159% of one logical CPU. The polling reactor still used about one CPU.

## Matching run-queue delay to slow points

In a diagnostic pass only, a private single-threaded pgbench recorded
Linux `schedstat` deltas for its own PID and the connection's backend
PID around each transaction. Match by client, ordinal, latency and
independently sampled backend PID. Split the classes by the same
[staggered schedule](mixed-polling.md#fixed-work). Exclude comparisons
where the two sampling offsets together exceed 50 us. The probes add
work; do not substitute these results for the uninstrumented p99s.

For each 16,256-point window, take the 163 slowest observations,
including the p99 rank. Count a delay as dominant if its delta exceeds
half the transaction's elapsed time. The median wait is **backend
run-queue delay**, not time asleep waiting for a service response.

| Clients | Path | PG threads | Usable tails | Backend dominant | Driver dominant | Median wait / elapsed ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 4 | Upstream | 1 | 163 | 162 | 0 | 3.09 / 3.20 |
| 4 | Upstream | 2 | 163 | 159 | 0 | 1.74 / 1.86 |
| 4 | OCF | 1 | 163 | 122 | 31 | 0.73 / 0.95 |
| 4 | OCF | 2 | 162 | 62 | 81 | 0.16 / 0.94 |
| 4 | Memory IPC | 1 | 163 | 155 | 2 | 3.38 / 3.61 |
| 4 | Memory IPC | 2 | 163 | 81 | 79 | 0.78 / 1.02 |
| 4 | Direct | 1 | 163 | 159 | 3 | 3.22 / 3.37 |
| 4 | Direct | 2 | 163 | 146 | 13 | 1.78 / 2.08 |
| 8 | Direct | 1 | 163 | 144 | 0 | 7.83 / 9.11 |
| 8 | Direct | 2 | 163 | 147 | 6 | 3.80 / 4.15 |

The four-client Direct ratio of aggregate backend runnable delay to
runtime fell from 2.80 to 0.86. Driver scheduling mattered for the IPC
controls, especially on two PG threads. The counters identify which
process was queued, not which competing process held the CPU or why
the scheduler selected it.

## Decision and reproduction

Keep Direct private. Test on separate physical PostgreSQL cores with
the load generator off the storage core before drawing a production
latency conclusion. Preserve mixed point p99 as an acceptance criterion
alongside throughput. This test did not implement cache coherency or
exercise writes.

Use the [same sealed snapshot, builds and SQL](read-ceiling.md#reproduction-and-checks)
on `8be5c4f`. Rotate the four paths, use one frozen fixture per path
per rotation, reverse client order after two rotations and alternate
which CPU mask goes first. Restart PostgreSQL and check affinity and
account digest for each case. Run points, scans, then the mix; the
separate diagnostic runs only the mix. Recheck snapshot bytes against
storage and restart without the mapping before final reconciliation.

The private `read-smt-26.09` archive contains the complete diagnostic
patch, separate pgbench patch, scripts, binary hashes and raw results.
Apply `prototype.patch` to a **fresh disposable** parent copy, not on
top of the earlier patch. After installing unmodified upstream PG19,
apply `driver.patch` in its disposable build tree and rebuild only
pgbench as `sched-pgbench`, without installing it. Adapt the scratch
prefix and use `run.sh balanced` and `run.sh profile _profile`. After
extracting `results.tar.zst`, run `python3 analyze.py balanced profile`,
`python3 mixed_tail.py` and `python3 tails.py`.

All 96 uninstrumented cases (4,730,880 transactions) and 24 diagnostic
cases (393,216 transactions) completed. All 20 fixtures reconciled.
No timed service backing reads; all observed OCF scan reads were hits.
All 749,096 profiled routed chunks matched fresh owner and server-ID
checks. Direct admitted no page RPCs. Replaying the compressed archive
reproduced the analysis byte for byte.
