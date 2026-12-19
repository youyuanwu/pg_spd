# Write durability and checkpoints

**Question.** What does the checkpointer submit, and what changes if overwrites become durable at the checkpoint?

**Decision.** Keep durable writes as the default. Buffered overwrites require a real checkpoint barrier and restart verification.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Durable overwrites at fixed byte count

On Linux, choose a **disk-backed** temporary directory; `/tmp` can be tmpfs.
The diagnostic checks the actual store filesystem with GNU `stat` and refuses
tmpfs/ramfs. For example, on a disk-backed checkout:

```sh
TMPDIR="$PWD/.pgrx" cargo test --release --locked -p pg_spd_service_file --test service \
    durable_write::fixed_work_overwrites -- --exact --ignored --nocapture
```

Each cell fills and syncs a fresh 16 MiB relation before timing. One persistent
typed client then overwrites all 2,048 pages sequentially, with one request
outstanding, using identical block-specific bytes. The only change in work is
the number of adjacent pages per request. Each OK still follows the file sync
for its entire request. No growth, retry or final barrier is part of the timed
phase. After clean shutdown the service reopens the store, checks EOF and
compares every byte before reporting a `durable_write` row. This checks reopen,
not power-loss recovery. It is not a PostgreSQL update or WAL benchmark.

Two series of three paired repetitions on ext4, with size and profiling
order reversed in the middle repetition of each series:

| Metric | 8 KiB request | 128 KiB request |
| --- | ---: | ---: |
| Acknowledgements per 16 MiB overwrite | 2,048 | 128 |
| Payload MiB/s (profiling off, median) | 2.56 | 34.59 |
| Per-request acknowledgement p95 (ms, median of runs, off) | 3.815 | 4.287 |
| Successful file-job `sync_all` calls/MiB (observed, profiling every write) | 128 | 8 |
| Mean `write_all_at` per request (us, profiled) | 15.8 | 30.1 |
| Mean `sync_all` per request (ms, profiled) | 2.93 | 3.40 |

The profiled runs timed 12,288 small and 768 large writes. With no overlap,
`sync_all` occupied about **95% of the measured client wall time** in both
arms. Batching delivered **13.2-14.1x** as many bytes per second across the
unprofiled pairs, not lower acknowledgement latency. It amortized the sync
and IPC round trip over 16 pages already available to the caller. This is not
group commit across independent requests, nor evidence that PostgreSQL has
16 adjacent dirty pages ready at once. Check actual PostgreSQL write sizes and
concurrency before designing a shared flush; never acknowledge a mutation
before its durability barrier completes.

## What a PostgreSQL checkpoint actually sends

The fixed-work checkpoint diagnostic uses a fresh file-service cluster per
repetition, not pgbench. Select a disk-backed `PGRX_HOME` and release
binaries for the patched PostgreSQL, extension, and service:

```sh
PG_SPD_BENCH_TEST_PG_CONFIG="$PGRX_HOME/pg19/bin/pg_config" \
PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_service_file" \
    cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::fixed_dirty_heap -- --exact --ignored --nocapture
```

In the routed tablespace the diagnostic creates an unindexed permanent heap
with room for in-page updates (`fillfactor=40`), inserts 1,536 rows, freezes
it, and checkpoints setup. It changes every row without growing the occupied
block range and verifies no routed writes occurred during that update. Only
then does it open the service window, time one explicit `CHECKPOINT`, and
close the window. It requires exactly one requested, completed checkpoint
and no timed checkpoint in that interval. Routed write callbacks must all
belong to the checkpointer; their block total must match the service's size
histogram, and each request must have a successful sync and reply. After
restarting PostgreSQL it verifies the updated rows and heap geometry.
Each case saves `settings.json`, `service-profile.json` and `checkpoint.json`.
In profiled cases the probe also compares actual wire `Sync` requests with
completed checkpoint-hook barriers. Advisory writeback callbacks must add none.

All three release runs on ext4 had **86 occupied heap pages** and the same
checkpoint shape: **88 routed write callbacks, 88 blocks, 88 one-page requests
(704 KiB), and 88 successful file-job syncs**. Peak admitted and submitted
write depth were both **one**. The checkpoints took 276-286 ms (median 282 ms).
With no file jobs overlapping, the 264 timed `sync_all` calls averaged 2.87 ms
and occupied 89.9% of checkpoint wall time. These are profiled measurements
of a small, explicit checkpoint on an otherwise idle assertion-enabled PG19.

This matches PostgreSQL's [buffer checkpoint loop](../../postgres/src/backend/storage/buffer/bufmgr.c),
which flushes one buffer at a time, and the adapter waits for its durable
reply. The service never had a second write from this checkpoint to share a
flush with. Waiting longer at the service cannot make that requester submit
its next page. Measure contiguous same-fork runs before considering a
PostgreSQL-side vectored checkpoint write. Concurrent foreground writers or
a buffer-pressure workload could present different opportunities; this probe
does not justify acknowledging writes before sync.

## Comparing the intermediary under checkpoint durability

The opt-in prototype changes the service write policy, **not** PostgreSQL's
buffer-writing loop. Build the matching fork and extension (`just init`,
`just install-release`, `just bench-release-build`). Use the same environment
and command as the fixed dirty heap probe, replacing the test selector with
`checkpoint_writes::compare_sync_policies`. It rotates three policies across
three repetitions. All use identical permanent heap contents, sizes, WAL and
fsync settings and verify the updated rows after a PostgreSQL restart.
`md` is native, without extension preload. Its counters come from checkpointer
relation I/O in `pg_stat_io`, not from a service RPC. Both service policies run
once with profiling off (primary timing) and once with every write sampled.
The probe rejects a comparison that flushes different numbers of buffers.

| Policy | Median explicit checkpoint, profiling off | Sampled service writes | Per-write fsyncs | Successful checkpoint-hook barriers |
| --- | ---: | ---: | ---: | ---: |
| Native md | 23.55 ms | n/a | n/a | n/a |
| Default durable service | 304.40 ms | 88 | 88 | 0 |
| Buffered service | 37.16 ms | 88 | 0 | 1 |

All 15 runs flushed **88 buffers**. Both service policies still sent 88
one-page requests, peak depth one. On this ext4 fixture changing the sync
policy made the service checkpoint **8.2x faster**, removing about 95% of the
previous excess wall time versus native. The buffered service still took
1.58x native time. That residual includes IPC, worker handoffs, copies,
different physical file/barrier implementations, and host variability; it is
not a measurement of IPC alone. One successful store-wide barrier does **not**
mean one filesystem sync: it syncs all dirty objects. This benchmark does not
measure transaction TPS, sustained writes, device power loss, or SPDK.

### SPDK AIO checkpoint writes

Use the same fixed dirty heap and a release SPDK service on a disk-backed
work root. This selector alternates durable and buffered overwrites without
file-worker profiling or OCF. It verifies the checkpoint-hook count and
rechecks the heap after PostgreSQL restart.

```sh
PG_SPD_BENCH_TEST_PG_CONFIG="$PGRX_HOME/pg19/bin/pg_config" \
PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_service_spdk" \
    cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::compare_spdk_sync_policies -- --exact --ignored --nocapture
```

On ext4 with SPDK 26.09, the same patched PG19 and 4 MiB shared buffers,
every measured checkpoint wrote 88 pages in 88 callbacks. The old serial
driver flushed even `BufferedWrite` before replying. The new one waits for
the overwrite but leaves durability to the barrier. Medians of three
untraced runs per case, with successful `store.aio` fsyncs counted in three
separate traced checkpoints per case:

| Policy | Checkpoint before / after | Image fsyncs before / after |
| --- | ---: | ---: |
| Durable (default) | 358 / 360 ms | 88 / 88 |
| `pg_spd.checkpoint_writes=on` | 354 / 130 ms | 89 / 1 |

The one remaining buffered flush was the checkpoint hook. This measures
explicit checkpoint latency, not transaction throughput or native NVMe.

The separate `ipc_wait::buffered_checkpoint_recovery_on_either_side_of_barrier`
ignored smgr test stops the service after the updated page is visible but
before the checkpoint barrier. It requires checkpoint failure and an unchanged
on-disk checkpoint LSN. With PostgreSQL stopped, it restores the old page
image to model losing a buffered overwrite, then verifies committed contents
through WAL recovery and a subsequent checkpoint. A second case crashes
PostgreSQL after `Sync` returns but before checkpoint publication, verifies
the updated page on service reopen, and recovers from the old checkpoint.
With the matching
`PG_SPD_TEST_PG_CONFIG`, run:

```sh
cargo test --locked -p pg_spd_e2e --test smgr \
    ipc_wait::buffered_checkpoint_recovery_on_either_side_of_barrier -- --exact --ignored
```

## Transaction updates across checkpoints

The fixed-work update diagnostic runs `pgbench -N`: every transaction updates
one account by a seeded delta, reads it back and inserts a history row. It
compares native `md`, durable service, and buffered service, each on a fresh
permanent scale-1 dataset with 4 MiB shared buffers, synchronous commit,
checksums, fsync, and ordinary local WAL. Run it with the same release
binaries/environment as `compare_sync_policies`, selecting
`checkpoint_writes::updates::compare_update_policies`. It runs cases
sequentially, at 1 and 4 clients, with three rotated repetitions per policy.

Each case has **3,072 transactions total**, one pgbench worker, prepared
queries, seed 42, no warmup and no service profiling. As the raw transaction
log passes 20%, 40% and 60% of the fixed work, a separate connection requests
`CHECKPOINT` while clients keep running. Log buffering and polling make these
thresholds approximate; timing uses actual request-to-return intervals, not
the thresholds. Each interval must finish inside the measured workload, flush
pages and have exactly one successful callback barrier in buffered mode, none
in durable mode. Extra or missing completed checkpoints invalidate the case.
This tests explicit checkpoints, not the pacing of automatic checkpoints.

`updates.json` reports overall pgbench TPS, separate final-checkpoint time,
and completion counts, TPS and p95/p99 latency for transactions **finishing**
during versus between the three windows. Phase TPS divides completions by
wall time in that phase, not by the sum of overlapping client latencies.
`any_overlap` also counts transactions spanning a boundary, so a stall that
ends just after `CHECKPOINT` returns is not lost. Phase samples differ in size;
use the counts when interpreting tails. Raw pgbench logs, checkpoint windows,
resolved settings, binary hashes and SQL counter snapshots are retained.
After a PostgreSQL restart the probe reconciles history against individual
account balances, checks row counts, and requires identical balance digests
across policies and repetitions at each client count.

On the local ext4, assertion-enabled PG19 fixture, all 18 cases completed:
55,296 transactions, 54 measured checkpoints, no transaction failures, and
matching balances after restart. Each cell below is the median of three
per-case measurements (latency in milliseconds), not pooled percentiles.

| Clients | Policy | Overall TPS | During: TPS | During: p95 / p99 | Between: TPS | Between: p95 / p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Native md | 561 | 200 | 19.9 / 39.1 | 594 | 2.2 / 5.5 |
| 1 | Durable service | 254 | 223 | 11.3 / 19.3 | 274 | 9.2 / 15.8 |
| 1 | Buffered service | 451 | 228 | 3.8 / 94.1 | 471 | 2.6 / 9.1 |
| 4 | Native md | 1,212 | 381 | 39.1 / 58.1 | 1,466 | 3.3 / 7.7 |
| 4 | Durable service | 336 | 307 | 30.4 / 42.0 | 376 | 27.6 / 39.8 |
| 4 | Buffered service | 973 | 598 | 19.9 / 96.2 | 1,068 | 7.3 / 32.8 |

Buffering raised overall update throughput **1.77x** at one client and
**2.90x** at four, to about **80% of native TPS** in both cases. Including
the final checkpoint did not change the ranking: median elapsed seconds at
four clients were 2.74 native, 10.03 durable, and 3.36 buffered. Checkpoint
windows are shorter with buffering and sample different numbers of completed
transactions; the higher during-window TPS is not evidence that the buffered
service has lower tail latency than md. Its four-client p99 was worse both
during and between checkpoints. Profile foreground relation reads/writes,
WAL flush waits and stalls at the service barrier separately before attributing
the remaining gap to IPC or changing the checkpoint write loop.

### SPDK updates across checkpoints

Use the same update workload and checkpoint schedule with a single release
SPDK service built with the `ocf` feature. Set `PGRX_HOME` to a short,
disk-backed work path and `PG_SPD_BENCH_TEST_PG_CONFIG` to the matching
checkpoint-enabled PG19 `pg_config`. With the [SDK environment](../service/spdk.md#file-backed-blobstore-probe)
configured, run:

```sh
cargo build --release --locked -p pg_spd_service_spdk --features ocf
export PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_service_spdk"
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::compare_spdk_update_policies -- --exact --ignored --nocapture
```

The four policies use plain file-backed AIO or `serve --ocf-wt` (fresh
64 MiB write-through cache), with `pg_spd.checkpoint_writes` off or on.
Neither the image nor the cache is shared across cases. All use the same
1 GiB SPDK reservation, 4 MiB PostgreSQL pool and ordinary local WAL.
Unlike the equal-CPU comparison, this diagnostic does not pin PostgreSQL
or pgbench. SQL work is fixed; the resulting I/O sequence can differ.

On ext4 with SPDK 26.09 and assertion-enabled PG19, all 24 timing cases
passed: 73,728 transactions, 72 in-workload checkpoints and matching
balances after restart. Medians of three rotated runs per cell. TPS and
p99 exclude the final checkpoint; elapsed time includes it.

| Clients | Device | Overwrites | TPS | p99 ms | Final checkpoint s | Elapsed s |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 1 | AIO | Durable | 190 | 24.1 | 1.04 | 17.16 |
| 1 | AIO | Buffered | 328 | 12.0 | 0.37 | 9.78 |
| 1 | OCF | Durable | 206 | 22.9 | 0.93 | 15.97 |
| 1 | OCF | Buffered | 374 | 10.9 | 0.35 | 8.61 |
| 4 | AIO | Durable | 202 | 140.1 | 0.89 | 16.14 |
| 4 | AIO | Buffered | 455 | 58.1 | 0.36 | 7.14 |
| 4 | OCF | Durable | 224 | 93.9 | 0.85 | 14.63 |
| 4 | OCF | Buffered | 538 | 37.3 | 0.36 | 6.11 |

Buffering improved four-client update throughput by 2.25x on AIO and 2.41x
through OCF. OCF improved the buffered workload by another 18%; this
workload includes reads, so that is not a write-only cache result. The
ranking holds after paying for the final checkpoint.

Replace the selector with `checkpoint_writes::updates::profile_spdk_foreground_waits`
for six separate four-client buffered runs (18,432 transactions, 18 measured
checkpoints). `foreground.json` includes `polls_by_ipc_waiters`, a histogram
of the number of tagged backends simultaneously reporting `Extension:PgSpdIpc`
per eligible poll, including zero. Medians of the three per-run values:

| Four clients, buffered | AIO | OCF |
| --- | ---: | ---: |
| Polls with at least two IPC waiters, between / during checkpoints | 43.6% / 90.2% | 39.1% / 76.4% |
| Foreground relation read ms/transaction | 2.56 | 1.79 |
| Foreground relation write ms/transaction | 1.51 | 1.47 |
| Foreground WAL fsync ms/transaction | 1.43 | 1.21 |

These are overlapping backend waits, **not** device queue depth. The
[IPC loop](../../crates/service-file/src/reactor.rs) ran at depth one, waiting for each
reply before receiving the next request. The [Blobstore binding](../../rust-spdk-io/spdk-io/src/blob.rs)
used for these measurements also permitted only one pending operation per
mount. The [SPDK service](../service/spdk.md#spdk-file-backed-service) now
supports opt-in concurrent page I/O; these results do not measure that mode.
