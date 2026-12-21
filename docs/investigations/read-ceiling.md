# How much does a warm read cost PostgreSQL?

**Result.** Avoiding the page round trip nearly doubled single-client
scan throughput (85.38 to 168.18/s). Keeping IPC but serving the same
pages from memory reached 121.06/s. Both the service's page path and the
cost of sending a request for a cache hit matter. Neither number is a
prediction for a mutable cache.

**Decision.** Keep the experiment private. Direct reads beat warm OCF
on throughput in all 48 paired windows, but made concurrent point
latency worse when mixed with scans. Test that tradeoff with more
PostgreSQL CPU capacity before designing a production cache. No change
to the runtime, PostgreSQL fork or SDK.

## What the four paths measure

| Path | On a PostgreSQL shared-buffer miss |
| --- | --- |
| Upstream | Unmodified PG19, buffered md, warm Linux page cache |
| OCF | Adaptive typed IPC to the polling SPDK service, Blobstore and OCF write-through |
| Memory IPC | Same IPC, queue, owned response vector and reply path; copy from a sealed mapping instead of reading through the page store |
| Direct | PostgreSQL backend checks the owner and copies from that kind of mapping straight into the supplied buffers; no page RPC |

The three routed cases used **one** extension and service build. The
service remained mounted and busy polling even for Direct. All three
used the same control operations, including `Hello` and `Nblocks`.
Memory IPC is a control for the cost of the current request/response
path, not a bare transport benchmark. Direct still copies the bytes;
it is neither zero-copy nor asynchronous.

After provisioning and checkpoint, read each fixture's own account
heap and primary key (1,640 and 276 pages) and branch heap and primary
key (1 and 2 pages) through the actual service. The built-in pgbench
point script counts branches at startup. An initial two-relation pilot
failed closed there rather than falling back to storage. Include all
four main forks in every routed fixture, even OCF. Seal a Linux `memfd`
against writing, shrinking, growing and seal changes. Map read-only,
validate cluster, page size, tablespace, database, filenumber, fork and
block bounds. Compare every byte against independent service reads in
13-page chunks before and after the experiment (16-page snapshot build).
Reject mutations while active and reject any page RPC in Direct.

Restart PostgreSQL before measurement. Use the existing scoped copy and
PostgreSQL page validation. Direct checks interrupts, deadline, the
retained owner token and exact live server ID on each chunk. It does
**not** establish that a live service is still healthy after an internal
storage failure. The immutable fixture has no concurrent publication,
eviction, misses, queued overwrites, truncation or relation reuse. A
real cache would need fencing and invalidation for all of those cases.

## SQL throughput

Medians of four uninstrumented rotations. Each path occupied each run
position once per client count. Points are 32,768 prepared `-S`
transactions, scans are 128 serial full-heap aggregates, and the
[staggered mix](mixed-polling.md#fixed-work) has 16,256 points and
128 scans. Warm up with 128, 2 and 128 transactions per client,
respectively. Last column compares Direct with OCF, not with upstream.

| Clients | Work | Upstream/s | OCF/s | Memory IPC/s | Direct/s | Direct vs OCF |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 17,626 | 14,412 | 15,031 | 16,368 | +13.6% |
| 1 | Scan | 194.69 | 85.38 | 121.06 | 168.18 | +97.0% |
| 1 | Mix | 9,513 | 4,884 | 6,420 | 8,270 | +69.3% |
| 2 | Point | 22,169 | 16,704 | 17,683 | 19,921 | +19.3% |
| 2 | Scan | 189.64 | 127.71 | 118.77 | 161.09 | +26.1% |
| 2 | Mix | 10,635 | 7,051 | 6,971 | 8,926 | +26.6% |
| 4 | Point | 15,195 | 12,370 | 12,828 | 13,630 | +10.2% |
| 4 | Scan | 189.18 | 142.56 | 121.96 | 156.21 | +9.6% |
| 4 | Mix | 9,668 | 6,660 | 6,494 | 8,094 | +21.5% |
| 8 | Point | 12,674 | 10,748 | 11,003 | 11,768 | +9.5% |
| 8 | Scan | 182.79 | 141.07 | 153.63 | 151.62 | +7.5% |
| 8 | Mix | 7,907 | 6,130 | 6,137 | 6,919 | +12.9% |

For one client the scan medians imply 5.14, 11.71, 8.26 and 5.95 ms
per transaction, respectively. Direct recovered **88% of the elapsed
time gap** from OCF to upstream. The paired scan gain ranged from 89%
to 139%; OCF varied from 72.37 to 89.10/s. With four clients Direct
reached 83% of upstream scans and 90% of upstream points. Do not
extrapolate the single-client speedup to concurrent SQL.

## Why faster reads can hurt point latency

Median of each window's nearest-rank **p99 in ms**. For the mix,
separate the two transaction classes rather than using the combined
percentile: scans are fewer than 1% of transactions.

| Clients | Work | Upstream | OCF | Memory IPC | Direct |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Point only | 0.083 | 0.119 | 0.105 | 0.091 |
| 1 | Scan only | 6.54 | 19.13 | 14.87 | 7.82 |
| 1 | Mixed point | 0.088 | 0.144 | 0.123 | 0.101 |
| 1 | Mixed scan | 6.85 | 23.80 | 14.02 | 10.51 |
| 4 | Point only | 0.454 | 0.623 | 0.594 | 0.520 |
| 4 | Scan only | 30.59 | 41.74 | 46.83 | 41.01 |
| 4 | Mixed point | 3.007 | 0.650 | 3.021 | 3.162 |
| 4 | Mixed scan | 28.88 | 55.06 | 50.12 | 34.70 |
| 8 | Mixed point | 4.874 | 1.721 | 4.209 | 5.627 |
| 8 | Mixed scan | 61.24 | 103.45 | 94.83 | 72.59 |

At four clients, 2,364 of 65,024 mixed Direct points took over 2 ms;
2,243 began during another client's scan. OCF had just 32 such slow
points, 5 starting during a scan. Upstream had 2,007, including 1,901
during scans. The difference persisted in every rotation. This is a
read-only effect, distinct from [growth stalls](reactor-blocking.md).

In a separate four-client mixed profile, aggregate backend runnable
time divided by CPU runtime was 2.86 / 2.23 / 2.76 / 2.87 in table
order. Direct and upstream kept more work runnable on one PostgreSQL
CPU; OCF often slept waiting for replies. The timing is consistent with
competition for CPU but does not prove the cause of individual tails.
The [paired SMT follow-up](read-smt.md) measures runnable delay for
individual points with one and two PostgreSQL hardware threads.

### Same SQL does not mean the same number of page reads

Median account heap plus index blocks read over 128 scans:

| Clients | Upstream | OCF | Memory IPC | Direct |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 86,569 | 86,599 | 86,599 | 86,599 |
| 2 | 90,989 | 46,330 | 85,933 | 88,344 |
| 4 | 89,422 | 26,186 | 79,969 | 90,305 |
| 8 | 88,717 | 15,898 | 34,724 | 89,468 |

At four clients OCF needed only 7,042 routed calls versus 22,393 for
Memory IPC and 25,264 for Direct. Concurrent scans can reuse each
other's buffers; changing timing changes how often that happens. This
helps explain how Memory IPC can serve individual reads faster yet
lose SQL throughput. Every scan window still accounted for 209,920
logical heap page accesses. The one-client scan is the cleanest
comparison of the three routed paths.

Sampled PostgreSQL CPU ms per scan at one client were 3.95 / 7.15 /
7.70 / 3.95; at four clients, 3.75 / 5.86 / 7.77 / 5.78. The polling
reactor used a median 99.94% of its separate CPU across routed windows.
CPU samples can miss final ticks. Direct did not remove the service CPU.

## Separate diagnostic pass

Mean wall microseconds per routed read chunk, including unslept reads.
Direct measures the local checked lookup and scatter copy in place of
the exchange. Owner is the initial token plus exact server-ID check;
host wait includes any rescheduling. These are nested intervals, not
additive CPU costs.

| Clients | Work | Path | Chunks | Total | Owner | Host wait |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 1 | Point | OCF | 18,208 | 18.52 | 3.99 | 1.41 |
| 1 | Point | Memory IPC | 18,204 | 13.66 | 3.90 | 0.18 |
| 1 | Point | Direct | 18,207 | 5.10 | 3.82 | 0 |
| 1 | Scan | OCF | 22,591 | 36.07 | 3.44 | 22.27 |
| 1 | Scan | Memory IPC | 22,566 | 16.95 | 3.17 | 0.35 |
| 1 | Scan | Direct | 22,571 | 5.03 | 3.16 | 0 |
| 4 | Scan | OCF | 7,183 | 92.10 | 3.57 | 77.17 |
| 4 | Scan | Memory IPC | 19,959 | 50.50 | 5.92 | 22.52 |
| 4 | Scan | Direct | 25,126 | 11.74 | 7.95 | 0 |

Across the one-client service profile (including warmups), mean reactor
time fell from 7.11 to 1.47 us with Memory IPC. This also changed how
often replies arrived within the adaptive polling budget. The SQL
difference is not a measurement of Blobstore cost alone. In Direct the
remaining owner checks are significant; omitting them would measure a
different contract.

## Reproduction and checks

Private diagnostic on `8be5c4f`, upstream `453e5b3`, patched `aea9f0b`,
SDK `84ee76b`. Matching assertion-enabled PG19 builds, scale 1,
8 MiB shared buffers, 16-page combine limit, synchronous reads, seed
42, checksums, fsync, full-page writes and synchronous commit enabled.
Service on CPU 0, PG on CPU 2 and pgbench on CPU 3 (PG's SMT sibling).
OCF 64 MiB, queued writes at depth four, `--poll-ipc`, extension
`retained-token,adaptive-poll`. No real NVMe device or writes under test.

The ignored local `read-ceiling-26.09` archive contains the private
patch, build and launch scripts, raw logs, hashes and analysis. Apply
`prototype.patch` **only in a disposable source copy**. Adapt the
scratch prefix in the scripts, prepare matching PG installations and
run the private `workload_mix` and `workload_mix_profile` selectors
with separate new output directories. The normal selectors still run
the original mixed workloads. After extracting `results.tar.zst`, run
`python3 analyze.py balanced profile pilot2` and `python3 mixed_tail.py`.

The 64 unprofiled fixtures completed 3,153,920 transactions, the eight
diagnostic fixtures 394,240 and the successful pilot four more fixtures
with 197,120. All 76 reconciled after restart against the same ordered
account digest. No timed service backing reads; scan OCF reads were
all hits in OCF and absent from both mapping paths. All 551,077 timed
routed chunks in the main profile matched fresh token and server-ID
checks, with zero service read admissions for Direct. The failed
incomplete-snapshot pilot is excluded.
