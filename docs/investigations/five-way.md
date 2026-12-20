# Five-way PostgreSQL 19 storage comparison

**Question.** With the same SQL, CPU budget and PG19 base, how do the file
service and queued SPDK compare with buffered and direct upstream PostgreSQL?

**Decision.** Investigate reply wakeups and reactor CPU before adding more
read concurrency. OCF beat direct PostgreSQL on all four throughput measures
but reached only 36% of buffered point reads and 44% of scans. Even the
buffered file service reached only 38% and 36%. The services recorded zero
storage read bytes for both the file and OCF read windows. A faster device
alone is unlikely to close this warm-read gap.

## SQL results

Five rotations, 100 timed windows, 976,000 successful transactions and 25
post-restart reconciliations. Each configuration occupied each position
once. Cells are **throughput per second / transaction p99 in ms**, medians
of five runs, not pooled percentiles. Throughput excludes the final checkpoint.

| Workload | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| --- | ---: | ---: | ---: | ---: | ---: |
| Point | 52,363 / 0.146 | 15,772 / 0.587 | 19,966 / 0.506 | 10,404 / 0.940 | 18,929 / 0.548 |
| Scan | 348.57 / 16.230 | 65.39 / 93.571 | 126.23 / 49.913 | 50.00 / 128.553 | 153.70 / 41.938 |
| Insert | 1,563 / 4.857 | 1,533 / 5.454 | 1,364 / 14.929 | 1,419 / 11.778 | 1,401 / 12.150 |
| Update | 1,343 / 7.044 | 937 / 9.562 | 1,153 / 19.801 | 1,032 / 14.525 | 1,110 / 13.772 |

**Write costs.** Median final checkpoint in ms / wall time in seconds for
pgbench plus that checkpoint. Both SPDK modes finished updates faster than
direct PG despite higher transaction p99. Buffered PG was fastest overall.

| Workload | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| --- | ---: | ---: | ---: | ---: | ---: |
| Insert | 31 / 2.008 | 127 / 2.142 | 39 / 2.314 | 59 / 2.237 | 58 / 2.272 |
| Update | 159 / 2.469 | 1,054 / 4.371 | 208 / 2.908 | 359 / 3.369 | 363 / 3.171 |

**CPU seconds for fixed work.** Sum PostgreSQL and service CPU per run
before taking the median. Includes final checkpoints, excludes pgbench.
Sampling `/proc` every 250 ms can miss CPU at process exit, particularly
in the short buffered scan windows.

| Workload | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| --- | ---: | ---: | ---: | ---: | ---: |
| Point | 0.96 | 1.68 | 2.55 | 5.61 | 3.22 |
| Scan | 0.48 | 0.85 | 1.13 | 3.44 | 1.55 |
| Insert | 0.29 | 0.29 | 0.32 | 2.33 | 2.36 |
| Update | 0.88 | 1.07 | 1.38 | 4.40 | 4.11 |

The OCF reactor alone used 2.06 CPU-seconds for inserts and 2.93 for
updates, about 91% of one logical CPU in both cases. Yielding while idle
does not guarantee low CPU consumption. For OCF point reads the reactor
spent a median 1.27 s executing and 0.48 s runnable but not executing
according to Linux `schedstat`. These are thread times, not request delays.

All service point reads requested one page per `startreadv`. Median blocks
per scan request were 3.67 file, 3.76 AIO and 3.74 OCF. All were synchronous.
Uncached AIO recorded 146-147 MB of service storage reads per point window
and 206-208 MB per scan window (`/proc/PID/io`), unlike file and OCF.

## IPC diagnostic

One **separate** pass with identical service binaries and every page exchange
profiled completed 117,120 transactions and three restart checks. Do not mix
its throughput with the uninstrumented rotations. Means below are microseconds
per PostgreSQL read exchange, not per SQL transaction. A shared-buffer hit
does not send a request. The last column is a histogram upper bound.

| Service / workload | Exchanges | Total | Pre-send owner token | Response poll | Host wait | p99 <= |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| File point | 17,858 | 159.37 | 14.16 | 8.80 | 124.10 | 512 |
| AIO point | 17,874 | 455.45 | 10.06 | 11.30 | 429.21 | 1,024 |
| OCF point | 17,865 | 77.35 | 10.76 | 11.53 | 50.62 | 512 |
| File scan | 6,791 | 101.79 | 7.94 | 9.22 | 75.75 | 512 |
| AIO scan | 6,706 | 341.66 | 3.79 | 11.24 | 322.61 | 1,024 |
| OCF scan | 8,020 | 81.81 | 4.10 | 10.64 | 64.09 | 512 |

Host wait includes time waiting for the service and rescheduling the backend;
it is not pure IPC overhead. Response polling includes adaptive spinning
when eligible, validation and copy-out. The service profile spans all four
workloads including warmups and checkpoints, unlike the per-window client
profiles. Across 29,607 OCF reads, mean service time from admission through
reply notification was 44.12 us, including 15.60 us in notification, 9.51 us
in the reactor stage and 0.32 us in payload copy. These stages can overlap
client activity. Do not subtract them from the point-only client mean.

The next experiment should separate reply notification and scheduling delay
from storage time, measuring CPU and tails alongside throughput. Keep fresh
owner checks and test all four workloads, not just cached point reads.

## Reproduction

Use the [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with all four binary paths set. Use a new output directory for each command.
The profile selector needs the patched installation and both services only.

```sh
cargo pgrx install --release --package pg_spd --features retained-token,adaptive-poll \
  --pg-config "$PG_SPD_BENCH_TEST_PG_CONFIG" --cargo=--locked
cargo build --release --locked -p pg_spd_service_file -p pg_spd_service_spdk \
  --features pg_spd_service_spdk/ocf

PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::service_profile \
  -- --exact --ignored --nocapture

taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::five_way \
  -- --exact --ignored --nocapture
```

- Runtime code `9e6e8b9`, SPDK 26.09, Rust 1.100.1. Unmodified PG19
  `453e5b3` and its patched child `aea9f0b` used GCC 15.2, `-O2`, assertions,
  debug and injection points. Only the latter enabled `--enable-pg-spd`.
  Install into a private test prefix, not a live PostgreSQL installation.
- Four-vCPU Linux VM, ext4, IPC in `/dev/shm`. PostgreSQL and all active
  service threads shared CPUs `0,2`; single-threaded pgbench used CPU `3`,
  an SMT sibling of CPU `2`. One configuration ran at a time.
- Fresh scale-1 fixture, 1,640 heap pages of 8 KiB, 8 MiB shared buffers,
  four clients, prepared statements, seed 42. Per fixture: 32,768 points
  and 128 serial aggregate scans after 128 and two warmups per client,
  then 3,072 inserts and 3,072 `-N` updates without write warmup. Each
  window starts after a checkpoint. Each write window ends with one.
- All configurations kept synchronous I/O, checksums, fsync, synchronous
  commit, full-page writes and local buffered WAL. Only native direct used
  `debug_io_direct=data`, including catalogs. The services handled just the
  selected tablespace with `pg_spd.checkpoint_writes=on`. Both SPDK modes
  used `--queue-writes --poll-ipc-yield`; only OCF added `--ocf-wt`
  (64 MiB volatile write-through cache). These are not default settings.
- The probe checks affinity, live descriptor flags, routing and scan plans,
  then reconciles inserts, history and account balances after restarting
  PostgreSQL and compares balance digests across configurations. See
  `builds.json`, `rows.json`, `data-io.json`, per-window snapshots and
  [profile definitions](../benchmarks/profiling.md). This is a warm,
  file-backed VM comparison, not native NVMe or power-loss testing.
  Different revisions and storage timings preclude attributing changes
  from the [historical results](../benchmarks/results.md) to one optimization.
