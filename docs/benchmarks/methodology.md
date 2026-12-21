# Benchmark methodology

Use the [benchmark guide](README.md) for runnable commands and the
[runner limits](runner.md#runner-limits-and-outputs) to distinguish supported
CLI options from the target workload and measurement protocol.

## Comparison modes

Run one mode at a time on the same host and storage placement:

| Mode | PostgreSQL and routing | Purpose |
| --- | --- | --- |
| `md` | Patched PostgreSQL, no extension preload, normal md tablespace | Primary baseline |
| `md-preload` | Same binary, extension preloaded, routing disabled | Preload/hook overhead |
| `md-adapter` | Same binary, selected tablespace routed through the md wrapper; `pg_spd.sync_reads=off` | Adapter/counter overhead |
| `file-service` | Same binary, selected tablespace served by `pg_spd_service_file` | Complete current implementation |
| `spdk-service` | [Opt-in SPDK service](../service/spdk.md#spdk-file-backed-service) | File-backed AIO only; use the equal-budget comparison for upstream and reactor CPU |

The primary `md` baseline isolates the storage changes but is not an unpatched
upstream build. A separate optional upstream baseline must use the recorded
PostgreSQL base revision, matching configure/compiler options and settings
except for the fork-only `--enable-pg-spd` switch.
Label it explicitly; do not call the patched baseline an upstream measurement.

Keep the SQL, dataset seed, client count, connection protocol, storage device,
filesystem/mount options, WAL placement, and cache preparation identical.
Record all intentional differences. Use `io_method=sync` in the primary
comparison to match the default service path. Compare [worker AIO](../investigations/pg-worker-reads.md)
separately, not as a replacement baseline.

### Durability is part of the result

All modes keep checksums, `fsync=on`, `full_page_writes=on`,
`synchronous_commit=on`, `wal_level=replica`, and `max_wal_senders=0`.
WAL remains on ordinary local storage.

Matching these settings does not make the page-write policies equivalent.
By default the file service synchronizes mutations before acknowledging them, including
prepared existing-page writes; md normally defers relation-file durability to
checkpoint processing. This is stronger page-write behavior, not stronger SQL
commit semantics than PostgreSQL's WAL-based guarantees. Do not disable service
barriers to make a chart look comparable. Label experiments using
[buffered checkpoint writes](../investigations/checkpoint-writes.md#comparing-the-intermediary-under-checkpoint-durability)
separately from the default policy.

Report transaction-phase performance and the time/bytes needed for a final
`CHECKPOINT` separately. Also report elapsed transaction-plus-final-checkpoint
time for write runs. Neither short transactions nor a high TPS number prove
that substantial service page writes occurred. The [matched replay](../investigations/transport-replay.md)
compares transports under the same write policy without changing production semantics.

## Dataset and workloads

Use the selected build's `pgbench`, with fixed seeds, client count, worker count,
and query protocol. Start with one pgbench worker thread for the small client
matrix; record it and check load-generator CPU before increasing it.
Initialize permanent tables using both `--tablespace` and `--index-tablespace`
pointing to the owned target. Do not use unlogged tables.

Run explicit `VACUUM (ANALYZE)` after loading, outside timing, then use
`pgbench -n` to avoid implicit preparation between cases. The initial controlled
profile disables autovacuum equally in all modes and bounds test length and
growth; it is not a production steady-state configuration. Add a separately
labeled autovacuum-enabled soak profile later. Never disable checkpoints to
hide writes.

| Workload | Driver | What it measures |
| --- | --- | --- |
| Point reads | pgbench select-only (`-S`) | Indexed lookup and transaction overhead |
| Read scan | Serial aggregate over the full accounts heap (scale 1 or 2) | Sequential page reads and batching |
| Updates | pgbench simple-update (`-N`) | Existing-row updates, WAL, and checkpoint interaction |
| Mixed | pgbench built-in default workload | Multi-table updates, insert growth, and lock contention |
| Fixed transaction mixes | [Staggered pgbench scripts](../investigations/mixed-polling.md) | Per-class latency under overlapping point, scan, update and insert transactions |
| Bulk load | Timed initialization/COPY as its own case | Extension, allocation, and lifecycle cost |
| Checkpoint | Explicit checkpoint after a recorded write phase | Remaining persistence cost |

Record query scripts and hashes, schema/index definitions, row counts, seed,
and query plans. Restore the same logical starting dataset by fresh load for
every repetition; never time provisioning as part of transaction throughput.
For writes, record both the starting state and the changes made by warmup.
Reject unexpected sequential/index-plan differences or report them as a
separate experiment rather than attributing them solely to storage.

### Cache profiles

- **Shared-buffer-resident:** warm the target working set and verify hits with
  buffer statistics. A 32 MiB `shared_buffers` setting is a small initial
  candidate, not evidence that the chosen workload fits.
- **Shared-buffer misses, OS cache uncontrolled:** use a working set larger than
  `shared_buffers` (initial candidate 4 MiB), or restart PostgreSQL. Verify real
  read activity. The file backend can still hit the kernel page cache.
- **Device-read experiment:** optional on a dedicated host with an explicitly
  controlled cache procedure or safely budgeted larger dataset. Not part of
  shared-machine defaults.

A restart clears PostgreSQL buffers, not the OS/device caches. Never label it
device-cold. A repeated scan of a tiny dataset is not a storage benchmark.
For a one-pass first-read experiment, skip warmup deliberately and report that
protocol separately from steady-state read runs.

## Execution protocol

The smallest smoke profile uses one client, brief warmup, and a 10-second
measurement; it checks runner behavior only and makes no performance claim.
The normal profile starts with 30 seconds warmup, 60 seconds measurement, and
at least three independent repetitions per mode/case. Keep durations configurable
within approved resource budgets; insufficient runs remain exploratory.

For each repetition:

1. Capture environment/build manifests, validate budgets, and create the fixture.
2. Load, vacuum/analyze, and checkpoint the identical starting dataset.
3. Verify tablespace placement, expected row contents, and routing.
4. Apply the declared cache preparation, then run untimed warmup when applicable.
5. Capture starting counters, launch bounded monitors, and run timed pgbench.
6. Capture ending counters and transaction logs before an explicitly timed final
   checkpoint; capture another snapshot afterward.
7. Verify row/accounting invariants, stop the fixture, and finalize results.

Use an explicit checkpoint policy, initially `checkpoint_timeout=30s` and
`max_wal_size=256MB`, identically in all modes and included in disk preflight.
These are starting values, not a hard WAL-space cap. Sustained-write reports
require observed checkpoint/page-write activity during measurement; extend
measurement within budget or mark the run too short. Report any checkpoint
already in progress when the final checkpoint begins.

For read runs, hold warmup and measurement data selection constant. For write
runs, keep warmup identical and record post-warmup counts. Alternate or seed-
randomize mode order across repetitions to reduce thermal/cache order bias.
Record actual order and host load; never run variants concurrently.

Service routing evidence includes selected relation/index tablespace OIDs,
positive relevant `pg_spd_smgr_stats()` deltas, and absence of md data files for
the selected service relations. Counters report attempts/requested blocks,
not proof that every operation succeeded. They are cumulative across processes
and reset on restart: take snapshots rather than assuming a reset function.
Warm-buffer read runs may legitimately show no read callback delta; verify
external data through an untimed buffer-miss probe before cache preparation.

Do not call filesystem-based SQL size functions in service mode; they are
explicitly rejected. Use analyzed catalog estimates, store-aware logical sizes
when available, and separately labeled physical allocation from owned paths.
Do not present allocated bytes as logical EOF or count unrelated files as data.

## Upstream with a dedicated storage CPU (Linux)

Use `spdk_comparison::dedicated_five_way` to keep **PostgreSQL's CPU
allocation fixed** across buffered and direct upstream, the file service,
SPDK AIO and SPDK OCF write-through. Unlike the [equal-budget comparison](#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux),
this gives each storage service an additional logical CPU. Report its CPU
use separately. It does not measure efficiency at equal total CPU cost.

Set the binary paths, work root and a fresh output directory as below.
`PG_SPD_BENCH_SERVER_CPUS` must contain CPU `0` for the active service and
one other CPU for PostgreSQL. Choose CPUs on different physical cores.
The runner checks the postmaster, a connected backend, each service thread
and the executing pgbench process. The SPDK reactor polls continuously.
The test runs one and four clients in five rotations per client count.
See the [dedicated comparison](../investigations/dedicated-five-way.md)
for the command, settings and measurements.

## SPDK AIO vs upstream with an equal CPU budget (Linux)

For other equal-CPU investigations, reuse the environment below with a new
output directory and substitute the report's test selector and binaries.
See the [original baseline and cache experiments](../investigations/spdk-page-cache.md)
for results from this selector.

The ignored `spdk_comparison::equal_cpu_budget` probe compares vanilla md,
the default durable file service, and file-backed SPDK AIO. The two services
use the same patched PostgreSQL install and extension. Start it with `taskset`:
**PostgreSQL and every thread of the active service share the server CPU budget**. The polling reactor does
not get an extra core. The harness verifies postmaster and backend affinity,
checks every service thread's allowed set, and checks the executing pgbench
process's affinity. The service currently uses CPU 0 for its reactor, so
include it in the server set. Choose CPU IDs for the actual host topology.

```sh
export PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG=/path/to/upstream/bin/pg_config
export PG_SPD_BENCH_TEST_PG_CONFIG=/path/to/patched/bin/pg_config
export PG_SPD_BENCH_TEST_FILE_SERVICE=/path/to/release/pg_spd_service_file
export PG_SPD_BENCH_TEST_SERVICE=/path/to/release/pg_spd_service_spdk
export PG_SPD_BENCH_WORK=/path/to/short/disk-backed/parent
export PG_SPD_BENCH_OUTPUT=/path/to/new/result-directory
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::equal_cpu_budget \
  -- --exact --ignored --nocapture
```

Each of three repetitions runs one- and four-client cases. The three arms
rotate so each runs first, second and last once per client count; the order
is reversed for four clients. Each arm gets a fresh
scale-1 fixture with 8 MiB shared buffers, synchronous I/O, no parallel query
or autovacuum, and normal WAL/fsync/full-page writes. Per arm: 32,768 random
point reads, 128 full heap scans, 3,072 single-row inserts into an unindexed
table, and 3,072 `pgbench -N` updates. Reads have an untimed warmup; each write
phase starts and ends with an explicit checkpoint. The probe checks the log
count and zero failures, reconciles history and balances after restart, and
compares the account digest across all three arms. Both services use their
default durable writes; native md can defer data flushes until checkpoint.

`rows.json` contains TPS, per-run latency percentiles, final checkpoint and
end-to-end times, sampled PostgreSQL and service CPU, and separate polling
reactor CPU (SPDK only). CPU percentages use one logical CPU as 100% and include the
final checkpoint for writes. Per-case directories include affinity, scan
plans, raw pgbench logs, and before/after statistics. This measures the whole
current serial AIO service path, **not direct NVMe or isolated device speed**.
