# End-to-end PostgreSQL backend costs

**Question.** How much SQL performance do we lose to the PostgreSQL patch,
extension preload and md adapter before crossing into a storage service?

**Decision.** Target the synchronous read round trip and foreground relation
growth, not generic hook dispatch. The md adapter was within 1% of upstream
on one-client points and scans. With cached SPDK, PostgreSQL spent about
6 ms more per scan in bulk reads. On both services, 182 of the 186
slowest single-client inserts across six runs fell at the row positions
that needed relation growth. These are measurements, not a runtime speedup.

## SQL throughput and latency

Cells are **transactions/s / transaction p99 ms**, separate medians of six
unprofiled rotations. Each path occupied each execution position once per
client count. `md` is patched PG without preload. `md-preload` loads the
extension without routing. `md-adapter` routes through its callbacks back
to md, with `pg_spd.sync_reads=off`. Only the last two paths use IPC.

| Clients | Path | Point | Scan | Insert | Update |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Upstream | 17,508.47 / 0.085 | 196.33 / 6.301 | 774.51 / 2.782 | 575.61 / 4.196 |
| 1 | md | 17,432.35 / 0.086 | 196.04 / 6.569 | 765.01 / 2.920 | 573.71 / 4.127 |
| 1 | md-preload | 17,489.21 / 0.085 | 196.58 / 6.523 | 773.07 / 3.005 | 574.77 / 4.385 |
| 1 | md-adapter | 17,349.68 / 0.085 | 194.38 / 6.617 | 765.91 / 3.053 | 567.93 / 4.567 |
| 1 | File | 11,571.80 / 0.155 | 69.88 / 25.209 | 645.50 / 9.117 | 506.10 / 9.933 |
| 1 | SPDK OCF WT | 14,470.02 / 0.116 | 87.46 / 18.916 | 646.18 / 8.938 | 517.55 / 9.011 |
| 4 | Upstream | 15,153.29 / 0.455 | 187.66 / 31.850 | 1,614.81 / 5.006 | 1,308.55 / 7.425 |
| 4 | md | 15,184.84 / 0.454 | 187.03 / 31.671 | 1,631.35 / 4.876 | 1,278.90 / 7.078 |
| 4 | md-preload | 15,081.97 / 0.458 | 188.54 / 31.433 | 1,621.29 / 4.940 | 1,244.11 / 7.799 |
| 4 | md-adapter | 14,948.22 / 0.461 | 183.13 / 33.022 | 1,588.83 / 5.454 | 1,273.86 / 7.657 |
| 4 | File | 11,963.70 / 0.626 | 130.30 / 44.659 | 1,436.55 / 11.663 | 1,108.97 / 19.879 |
| 4 | SPDK OCF WT | 12,266.80 / 0.633 | 143.28 / 41.677 | 1,445.91 / 10.882 | 1,159.69 / 12.866 |

The four-client scan ratios include different degrees of shared-buffer
reuse. Median accounts heap blocks read for 128 scans were about 89,819
upstream versus 26,295 on SPDK. With one client these were 86,579 and
86,604. Both services recorded zero Linux storage read bytes in the timed
point and scan windows. The gap here is not explained by cold device reads.

The SQL table excludes final checkpoints. For 3,072 four-client updates,
median checkpoint ms / elapsed seconds including checkpoint were
**165 / 2.542** upstream, **183 / 2.980** file and **365 / 3.042** SPDK.
Sampled CPU seconds per window, **PostgreSQL / additional service**:

| Clients | Path | Point | Scan | Insert | Update |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Upstream | 1.260 | 0.510 | 0.255 | 0.915 |
| 1 | File | 1.675 / 0.465 | 1.085 / 0.635 | 0.285 / 0.030 | 1.085 / 0.165 |
| 1 | SPDK OCF WT | 1.510 / 2.290 | 0.925 / 1.470 | 0.290 / 4.370 | 1.085 / 6.050 |
| 4 | Upstream | 2.040 | 0.470 | 0.260 | 0.975 |
| 4 | File | 2.560 / 0.405 | 0.735 / 0.200 | 0.280 / 0.010 | 1.150 / 0.140 |
| 4 | SPDK OCF WT | 2.555 / 2.685 | 0.745 / 0.910 | 0.280 / 2.010 | 1.170 / 2.885 |

These `/proc` samples include final checkpoints and can miss the last
ticks of exiting processes. Continuous polling on the storage CPU is
intentional. Do not treat these as exact per-backend CPU times.

## Where the read gap appears

One separate `backend_path_profile` pass, **per SQL transaction**, not per
storage request. Use before/after `pg_stat_io` deltas for client backends,
normal relation reads for points and bulk reads for scans. For synchronous
reads [PostgreSQL times the storage call](../../postgres/src/backend/storage/buffer/bufmgr.c),
not just device execution. The client IPC total includes validation and
copying. It overlaps PostgreSQL read time, and host wait is inside IPC.

| One client | Point read us | Point IPC us | Scan bulk read ms | Scan IPC ms | Scan IPC host wait ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Upstream | 1.82 | - | 0.694 | - | - |
| md-adapter | 2.01 | - | 0.712 | - | - |
| File | 29.01 | 27.07 | 9.392 | 8.765 | 6.113 |
| SPDK OCF WT | 12.11 | 10.41 | 6.709 | 6.121 | 3.692 |

SPDK had 22,463 routed reads over 128 scans, about 175 exchanges per
scan. Response polling took 1.367 ms/scan and pre-send owner checks
0.549 ms/scan. Host wait includes service and scheduling time, not pure
IPC overhead. The [standalone replay](scan-replay.md) does not show how
many future ranges PostgreSQL can actually issue. Test improvements with
unchanged SQL, checksums, request sizes and CPU placement.

### Independent session diagnostic

Hardware counters were unavailable on this host. A second profile pass
used a private Linux PG19 session module, not installed by this project.
For the tagged timed sessions it captured `getrusage` at startup and
before shared-memory exit, measured elapsed time around `ExecutorRun`,
and differenced `pgBufferUsage` there. The totals below exclude pgbench's
setup connections, identified by executor counts. CPU includes the rest
of the backend session, not just the executor. All times here are means
per transaction, **microseconds for points and milliseconds for scans**.

| One client | Workload | Executor | Shared read | Executor excluding read | Backend CPU | Voluntary switches |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Upstream | Point | 5.803 | 1.783 | 4.020 | 39.035 | 1.00 |
| md-adapter | Point | 6.045 | 2.009 | 4.036 | 40.230 | 1.00 |
| File | Point | 33.765 | 29.267 | 4.498 | 52.843 | 1.56 |
| SPDK OCF WT | Point | 15.737 | 11.630 | 4.107 | 50.627 | 1.02 |
| Upstream | Scan | 4.965 | 0.700 | 4.265 | 5.051 | 1.02 |
| md-adapter | Scan | 5.052 | 0.721 | 4.331 | 5.139 | 1.02 |
| File | Scan | 14.100 | 9.411 | 4.689 | 8.670 | 177.53 |
| SPDK OCF WT | Scan | 11.382 | 6.706 | 4.676 | 8.330 | 150.99 |

Shared read time accounted for 94% of the one-client SPDK **executor**
gap on scans and 99% on points, not those percentages of all SQL time.
The point control also spent substantial CPU outside executor execution.
With a 1 ms `ITIMER_PROF` interval, `AllocSetCheck` accounted for 440 of
1,241 upstream and 449 of 1,628 SPDK point samples. Both servers were
assertion builds. For scans the AVX2 checksum function had 31 of 644
upstream and 37 of 1,051 SPDK samples. These are sampled instruction
locations, not stacks, cycle counts or a reason to skip validation.

## Insert tails follow relation growth

In the standard profile, one-client inserts had 89 foreground normal
relation extensions and zero ordinary foreground relation writes per
fixture. Extension time totaled 1.599 ms upstream, 684.023 ms file and
672.633 ms SPDK. WAL fsync still cost about 1.22-1.25 ms per transaction
in all three. `pg_stat_io` reports client backends, not checkpointer
writes. At four clients, updates also paid more for reads (176 us/tx
on SPDK versus 6 upstream) and extension (93 versus below 1).

In the session diagnostic, 88 of 3,072 single-client inserts had nonzero
shared write time inside `ExecutorRun`. [That timer includes extension](../../postgres/src/backend/utils/activity/pgstat_io.c).
Median time on those inserts was **19 us upstream, 7.27 ms file and
6.99 ms SPDK**. The 88 statements are not an operation count. The
positions were 1, 36, 71, ... in all six paths. Matching by pgbench
client and transaction ordinal:

| Path | Slowest 31 with executor growth time, 1 client | Same, 4 clients | Slowest 31 per run at those positions, 6 unprofiled one-client runs |
| --- | ---: | ---: | ---: |
| Upstream | 1/31 | 0/31 | 10/186 |
| md-adapter | 0/31 | 1/31 | 6/186 |
| File | 29/31 | 29/31 | 182/186 |
| SPDK OCF WT | 30/31 | 29/31 | 182/186 |

The last column is a positional cross-check, not direct timing of growth
in uninstrumented runs. Do not generalize the 35-row spacing to other
schemas or concurrent inserts. The [buffer manager](../../postgres/src/backend/storage/buffer/bufmgr.c)
holds the extension lock across `smgrzeroextend`. The [shared store](../../crates/storage/src/store.rs)
orders zeroing and a data barrier before the length record and its own
barrier. Next measure these phases separately, including lock contention,
before attempting to reduce foreground work. A faster reply must not
publish an unsafe logical EOF. Compare insert p99, update elapsed time
including checkpoint, read regressions and restart recovery.

## Reproduction

Use the [dedicated setup](dedicated-five-way.md#reproduction) with runtime
`9c058ee`, upstream PG19 `453e5b3`, patched `aea9f0b`, matched compiler
flags, release `retained-token,adaptive-poll` extension and both release
services. PostgreSQL used CPU 2, pgbench CPU 3 (its SMT sibling), and
each active service CPU 0 on the other physical core. Both services
used checkpoint writes. SPDK used `--queue-writes --poll-ipc --ocf-wt`
with the default 64 MiB device. Keep the four binary paths, disk work
root and new output paths from that setup.

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::backend_path -- --exact --ignored --nocapture
PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::backend_path_profile -- --exact --ignored --nocapture
```

The second command enables PG I/O and WAL timing, profiles every service
page exchange, and tags timed connections `spd-timed-<workload>`. It waits
for those sessions to finish publishing statistics before the final
snapshot. An initial diagnostic with delayed session teardown mixed
counters across windows and was discarded. The commands do not install
or require the private CPU probe. For the positional check sort each
one-client insert transaction log by latency (column 3) descending; count
the first 31 rows with `(column 2 - 1) % 35 == 0`.

Every fixture used synchronous reads, checksums, fsync, full-page writes,
synchronous commit and local WAL. The scale-1 heap exceeded the 8 MiB pool.
Each fixture ran 32,768 prepared points, 128 serial scans, 3,072 inserts
and 3,072 simple updates. The main run had 2,810,880 transactions in 288
windows. The standard and session diagnostics each added 468,480 in 48
windows. All 96 fixtures passed post-restart reconciliation. These warm
VM measurements do not establish native NVMe performance or crash safety.
