# Benchmark runner

See [Running benchmarks](README.md) for commands. The first section describes
the current CLI. The remaining sections describe the design and acceptance
criteria; not every option or measurement is available in the CLI.

## Runner limits and outputs

Current bounds are 1-4 clients, 1-60 measured seconds, 0-30 warmup seconds,
1-5 repetitions, a permanent scale-1 dataset (or scale 2 for scans only), and 64 MiB of output per
case. Disk preflight reserves space for the fixture and bounded case logs.
PostgreSQL defaults to 4 MiB shared buffers and uses one pgbench worker, prepared queries,
no parallel query or autovacuum, and the
[comparison durability settings](methodology.md#durability-is-part-of-the-result).
Mode order reverses on alternate repetitions. All modes use fresh data.
Failed fixtures are stopped and retained; successful fixtures are removed.
The suite stops at its first unsuccessful case instead of accumulating failed
datasets across repetitions. Unstarted cases are not CSV rows.

The initial runner records binary hashes/revisions, host information, resolved
PostgreSQL settings, routing/content checks, raw transaction latencies and
percentiles, SQL statistics snapshots, and final-checkpoint timing.
TPS is pgbench's value excluding initial connection time; transaction wall time
also includes child startup/exit detection. Checkpoint timing excludes opening
the control connection, and transaction-plus-checkpoint time sums those two
phases without statistics-collection time.
Case directories use `<mode>/select-only-<clients>-<repetition>/` or
`<mode>/seq-scan-<clients>-<repetition>/`.
CSV has one row per attempted case; `result.json` includes failure reasons and
retained fixture paths. A suite manifest starts as incomplete, and failures
produce a nonzero exit. SIGINT/SIGTERM requests owned cleanup.

Outside the separate fixed-work update diagnostic, the CLI workloads remain
read-only. Not implemented yet: a general sustained-write runner, cache-profile
selection, point-read query-plan capture, general SQL counter
deltas, and detailed lifecycle-barrier timing.
Missing resource/timing instrumentation is explicitly marked in the manifest.
SQL statistics are asynchronous snapshots, not exact per-request measurements.
Do not use the initial runner to claim sustained-write or device-cold performance.

`just bench-test` runs the small unit tests. `just bench-lifecycle-test` is an
opt-in real-fixture test covering successful md/service runs, service setup
failure, and interruption during measurement. It imposes no TPS threshold.

## Runner and ownership

The Rust workspace binary, `pg_spd_bench`, drives the installed
PostgreSQL tools, `pgbench`, and service as child processes. Reuse the existing
`postgres`, `tempfile`, and error-handling conventions. Extract only genuinely
shared cluster-ownership helpers from the lifecycle harness when needed;
do not invoke the correctness test suite as a timed benchmark.

The runner accepts explicit PostgreSQL/service binary paths, mode, workload,
seed, clients, cache profile, durations, repetitions, work/result roots, and
resource budgets. It resolves binaries once, records their versions and build
identities, and never builds, downloads dependencies, or installs software
inside a measured run. The initial subset of options and Justfile recipes is
described above; the full option/measurement set remains a later milestone.

Each repetition owns a fresh cluster, database, dedicated tablespace, store,
private IPC namespace, and short private Unix-socket directory. Use no TCP
listener. Create the database and tablespace before enabling service admission
restrictions, then bind the store to the actual cluster system identifier.
Route both heap tables and indexes; TOAST follows its table. Never switch an
existing populated tablespace between md and service modes.

Use the [documented service startup sequence](../service/README.md#restricted-postgresql-storage-mode).
Check PostgreSQL readiness and an actual service exchange before loading data.
On restart, start/reopen the service before PostgreSQL can recover external
relations. Never replace a live service transparently or retry uncertain SQL
mutations. Ordinary pgbench connections persist for the run; connection-per-
transaction mode is a separately labeled experiment.

On completion or interruption, stop the owned load generator and monitors,
stop PostgreSQL, then drain/stop the service. Target recorded child processes
only. Verify exit before deleting only the exact owned temporary paths. If
shutdown fails, retain the fixture and report its path. Keep diagnostic logs
and an incomplete result record even when setup fails.

## Resource and capacity preflight

Run sequentially by default. Never evict another project's cache, change global
kernel settings, rebind devices, or stop unrelated processes. Require explicit
operator authorization for any future dedicated-device hardware experiment.
Use bounded build concurrency outside measurement and bound monitor/log output.

The service defaults are unchanged:

| Limit | Current value |
| --- | --- |
| Aggregate object capacity | 64 MiB, including metadata and retained objects; `--store-mib` accepts 1-512 |
| Allocation unit | 32 KiB |
| Physical objects | 256, including metadata object zero |
| Relation-fork identities | 128, including tombstones |
| Journal records | 4,096, without compaction; scales at 64 per configured MiB |
| Service clients | 8 total, including background/recovery clients |
| File page workers | 2, plus one housekeeping slot |
| Payload per request | 256 KiB |

Limits come from the [service defaults](../../crates/service-file/src/lib.rs) and
[transport contract](../service/README.md). Drop/truncate does not reclaim the
physical allocation or journal budget. Repeatedly initializing pgbench tables
in the same store is not a valid reset strategy.

Before each case, budget the dataset, indexes, TOAST, allocation rounding,
journal, write growth, WAL, logs, temporary files, and free-disk reserve.
Account for peak memory across PostgreSQL, the service, pgbench, monitors, and
the OS cache; `work_mem` can be used multiple times per query/backend.
Start SQL runs with 1, 2, and 4 clients, reserving service slots for background
activity. Eight pgbench clients are not automatically a supported configuration.
Disable parallel query in the initial comparison to avoid hidden client demand.

The read-only runner supports scale 1 and a fresh scale-2 scan fixture under
these unchanged limits. Provisioning and content/placement checks must succeed
before timing. Neither size guarantees that a sustained write run fits.
The file-service fixed-work update probe passes `--store-mib 448` on init and reopen:
28,672 journal records, without preallocating 448 MiB of data. Before timing
it checks actual setup object lengths and a conservative journal-record bound
from routed lifecycle counters against the original 64 MiB / 4,096-record
setup allowance. It budgets eight further pages and length records per
transaction for heap, index, history and auxiliary growth. This allowance is
for this fixed dataset and transaction count, not a guarantee for other
schemas or an unbounded duration. Disk preflight also reserves space for the
cluster/WAL and bounded logs. A setup or projection that does not fit blocks
timing; the service enforces actual capacity throughout the run. Neither path
silently enlarges limits, shrinks work or reports partial success.

The SPDK update probe instead checks its fixed 256 MiB image and reserves
half of the 4,096-record journal for updates. It rejects setup above 2,048
estimated records before timing and rejects growth above 2,048 records
afterwards. These routed lifecycle bounds were 2,016 and 48-52 respectively
in the [SPDK update runs](../investigations/checkpoint-writes.md#spdk-updates-across-checkpoints).
This is a workload-specific limit, not the file service's
eight-record-per-transaction allowance or a measurement of free blob clusters.

Use the debug/assertion-enabled development PostgreSQL build only for smoke
validation unless clearly labeled. Publish performance results from a separately
prepared optimized PostgreSQL build with recorded configure options and Rust
release binaries. All comparison modes must use matching build profiles.
Do not overwrite another project's installation to prepare those binaries.

## Measurements and result format

Persist raw stdout/stderr and source samples before deriving summaries.
Use monotonic timing for phases and timestamps for correlating logs.

| Area | Required measurements |
| --- | --- |
| Transactions | Successful transactions, elapsed time, TPS, errors/retries, latency p50/p95/p99 |
| PostgreSQL | Settings, database/buffer/I/O statistics, WAL bytes, checkpoint count/time, smgr snapshots where available |
| Resources | PostgreSQL process-group CPU/RSS, service CPU/RSS, pgbench CPU/RSS, host memory pressure/load |
| Storage | Owned allocated bytes, filesystem free space, device I/O/latency when accessible; note unrelated device traffic |
| Completion | Final checkpoint duration, total transaction-plus-checkpoint time, post-run correctness checks |

The PostgreSQL process accounting includes backends and background processes,
not just the postmaster. Report service CPU separately and combined with
PostgreSQL, with the CPU-percentage convention stated. Report pgbench/monitor
cost separately. Summed process RSS double-counts shared mappings; label it,
and prefer proportional/cgroup accounting when already available without
changing host policy. Do not claim device I/O from shared-buffer misses alone.

Use unaggregated pgbench transaction logs for latency percentiles in the
initial small runs; record logging configuration identically in every mode.
Bound disk usage before starting and place result logs away from tested storage
when available. Sampling must be explicit, preserve the sampling rate, and
mark percentiles as estimates. Do not average per-worker or per-run percentiles.
Report each repetition and median/range of run-level metrics; preserve raw logs
for any pooled calculation. Failed/omitted latency samples must not disappear
from error counts.

Start with existing SQL counters, pgbench logs, and low-frequency Linux process
sampling. Optional `pidstat`, `iostat`, tracing, or privileged tools must be
detected explicitly, not installed or enabled automatically. Mark unavailable
optional metrics; fail when a required metric cannot be collected.

The standalone probes expose connection stages and aggregate round-trip timings.
Optional page profiling adds actual PostgreSQL wait and service worker stages.
Isolating adapter copying, syscalls/device execution, and lifecycle barriers
remains future instrumentation. Measure observer overhead and do not infer
component times by subtracting unrelated end-to-end percentile measurements.

Proposed output under a git-ignored run directory inside `.pgrx/`:

```text
bench-results/<run-id>/
  manifest.json
  results.csv
  <mode>/<workload>/<clients>/<repetition>/
    result.json
    postgres.log
    service.log
    pgbench.stdout
    pgbench.stderr
    transactions.*
    stats-before.json
    stats-after.json
    stats-after-checkpoint.json
    resources.csv
```

Keep live IPC/socket paths short and separate from nested result paths.
The default work root can also be inside `.pgrx/`, but accept separate explicit
roots to control placement. Never check generated datasets or results into git.

`manifest.json` has a schema version and records parent/submodule SHAs and dirty
state, binary identities/profiles, Rust/PostgreSQL/service versions, OS/kernel,
CPU/RAM, filesystem/device placement, resolved settings/limits, scripts/seeds,
phase durations, repetitions/order, cache policy, and collector availability.
Redact connection secrets; benchmarks need only private local credentials.

Each `result.json` includes its manifest/case identity, status
(`ok`, `failed`, `blocked`, or `incomplete`), phase timings, transaction
counts/latencies, counter deltas, final-checkpoint metrics, correctness outcome,
and explicit failure/missing-metric reasons. Unknown metrics are null with a
reason, never zero. `results.csv` contains one row per repetition, including
unsuccessful cases; publish comparisons only between matching successful cases.

## Failure handling and delivery gates

SQL errors, transport timeouts, service fencing/replacement, capacity exhaustion,
unexpected child exit, failed correctness checks, or missing required samples
make the case unsuccessful. Stop the measurement, preserve evidence, and return
nonzero for an unsuccessful requested suite. Never silently retry, fall back
to md, shorten the run, or report a partial run as successful. A failing
repetition remains visible even if a later explicitly requested rerun succeeds.

Deliver in stages:

1. **Runner smoke:** owned lifecycle, manifests, pgbench execution, raw logs,
   result/error records, and cleanup tests. Demonstrate setup failure and
   interrupted-run retention without orphan processes.
2. **File comparison:** capacity configuration/preflight, all current modes,
   cache profiles, 1/2/4-client matrix, write/checkpoint accounting, and
   correctness/routing checks. Publish reproducible commands and initial data,
   not a promised speedup.
3. **Attribution:** controlled direct-engine versus IPC microbenchmarks using
   identical request sizes and flush policies, plus optional timing counters.
4. **SPDK:** rerun the same applicable workloads and recovery gates, label
   file-backed bdev versus real hardware, and include reactor polling CPU.

CI should run only a small opt-in smoke case with bounded resources, no timing
thresholds, and no device privileges. Performance comparisons belong on a
recorded, sufficiently quiet host; regression thresholds require an established
variance baseline, not a single noisy CI run.
