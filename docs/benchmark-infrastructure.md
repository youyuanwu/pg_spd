# Benchmark infrastructure

## Status and objective

The first runner milestone is implemented in `crates/bench`. It performs bounded,
pgbench point-read and heap-scan comparisons with isolated PostgreSQL/service fixtures,
raw transaction logs, JSON/CSV results, and failure/interruption cleanup.
It is a smoke harness, not a published performance result. The remaining
sections describe the target infrastructure; limitations of the initial runner
are listed below. `--modes spdk-service --service /path/to/pg_spd_spdk_io` selects
the release file-backed SPDK service. Run it separately from `file-service`;
it does not implement file-worker profiling. In the normal CLI, `md` uses the
same PostgreSQL installation as the other selected modes, not a separate
unmodified upstream build.

Measure the cost of the PostgreSQL adapter, shared-memory service, and durability
policy separately before optimizing. Answer:

- How do transaction throughput and latency compare with PostgreSQL's md path?
- What changes when reads hit shared buffers versus requiring storage?
- How much CPU, memory, copying, queueing, and synchronization does the service
  add?
- How much write work remains after the timed transactions finish?

Benchmarks do not replace the recovery suite or prove power-loss durability.
See the [architecture](spdk-page-io-design.md),
[service restrictions](storage-service.md#restricted-postgresql-storage-mode),
and [physical storage contract](storage-backend.md).

## Run the initial smoke milestone

Use the repo-local patched PostgreSQL and installed extension:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
just install
just bench-smoke
```

`just bench-smoke` builds the debug runner/service before starting any fixture,
then sequentially exercises `md`, `md-preload`, `md-adapter`, and `file-service`.
Each uses one client, one second of warmup, and two seconds of measurement.
The runner itself never builds or installs software.

For an explicitly configured read-only run after `just bench-build`:

```sh
cargo run --package pg_spd_bench --locked -- \
    --pg-config "$PWD/.pgrx/pg19/bin/pg_config" \
    --modes md,file-service --clients 2 --warmup 2 --seconds 10 \
    --repetitions 3 --seed 42
```

Clap generates `--help`, `--version`, and argument validation/usage messages.
Use `--help` for all options. `--service` selects an explicit service executable;
otherwise it must be beside the runner. `--output` must name a new result
directory, and `--work-root` selects the parent of temporary fixtures. Defaults
are under `.pgrx/`; work paths must remain short for IPC and Unix sockets.
The output directory is printed even after suite failure.

`--ipc-root PATH` puts only the private IPC namespace under a separate parent.
The default keeps it inside the owned disk-backed fixture. On Linux, compare
with `--ipc-root /dev/shm`: iceoryx2 synchronizes its filesystem-backed control
metadata during node/port creation, and using disk for that transient metadata
can dominate short transactions. Each fixture creates its own mode-0700 child,
never changes the shared parent's permissions, and cleans it only after all
owned clients/processes have exited. Failed fixtures record and retain both
the data and IPC paths. The selected parent must have at least 16 MiB free;
there is no silent fallback to another path.

This does not put relation data or WAL in RAM, weaken page-store barriers, or
change the configured client bound or PostgreSQL client lifetime. Do not place the
persistent store under the IPC root or describe tmpfs IPC metadata as device I/O.

To separate development-build overhead from runtime design costs, explicitly
build/install optimized Rust components after stopping project clusters:

```sh
just install-release
just bench-release-build
cargo run --release --package pg_spd_bench --locked -- \
    --pg-config "$PWD/.pgrx/pg19/bin/pg_config" \
    --modes md,file-service --clients 1 --warmup 2 --seconds 10 \
    --repetitions 3 --attribution-samples 32 --ipc-root /dev/shm
```

`install-release` replaces the extension in the selected repo-local PostgreSQL
installation; do not run it against a live cluster. `just install` restores the
development build. The manifest fingerprints the actual installed extension
library as well as the service and runner, so a release runner cannot silently
stand in for an optimized PostgreSQL-side client. PostgreSQL itself still has
the configure options reported in the manifest, including assertions/debugging
in the default local installation. This is not a fully optimized upstream
PostgreSQL baseline.

Service-mode PostgreSQL clients now persist lazily until process exit, across
commit/abort/prepare. The fixture explicitly provisions eight service slots:
at most four pgbench clients plus control/background/diagnostic headroom.
An idle connected backend consumes a slot; the general service CLI supports
`--max-clients 1..128` for larger explicitly budgeted configurations. Manifests
record the PostgreSQL client lifetime and service capacity. Historical runs
without that lifetime field used transaction-scoped clients; retain their
binary hashes and labels when comparing results.

`just bench-attribution` runs three sequential 10-second md/file-service pairs
with two seconds of warmup, reversing mode order on the second repetition.
After the timed SQL, final checkpoint, and verification, the service cases also
record 32 samples per phase in `attribution.json`:

- Fresh client setup including `Hello`, and client teardown measured separately.
- Connection/Hello and teardown with only a bare local node reused. Node creation
  is outside these samples; ports, service registrations, and waits are not kept.
- `Ping` using one persistent client.
- Logical EOF lookup using that client.
- An 8 KiB read of the same page after an untimed read.

Select the sample count with `--attribution-samples 0..256` (default 0, disabled).
The probes have a 60-second overall budget and five-second exchange timeouts.
They run serially and never retry failed operations. Each phase preserves raw
samples as well as mean and percentile summaries. These are standalone
`EventWait` client round-trips, not measurements of PostgreSQL's `PgWait` or
server execution alone. Setup includes handshake work; persistent read timing
includes IPC, worker dispatch, copies, and content verification. Do not subtract
percentiles to manufacture a server/device timing breakdown.

Attribution schema 2 also records `connection_stages`, using a separate set of
instrumented reused-node connections. Stages cover namespace validation,
request-service open, owner binding/monitor open, client-port creation,
notification setup, admission-pressure cleanup, and Hello. Stage durations
accumulate across the existing admission retry; cleanup is zero when unused.
Each sample also records its total connection time. Ordinary clients and the
seven original probe phases do not enable these timers. Compare the instrumented
total with the uninstrumented reused-node phase to assess timing overhead.
These stages do not include node creation or teardown. Hello includes first-use
IPC connection work, the full round-trip/response validation, and standalone
`EventWait` preparation; it is not isolated service dispatch or PostgreSQL
wait-set allocation. These connection probes do not measure steady-state
PostgreSQL wait or server execution; use the optional page profiling below.

`connection_details` breaks notification setup into event-service open,
listener creation, and notifier creation. Hello details measure wait preparation,
encoding, owner checks, request loan/send, notification, response polling/decoding,
and waiting. Repeated checks/polls/waits accumulate within the same sample.
Details are nested within their parent stage, not additional costs to add to
the connection total. Client-port creation remains one upstream call; its internal
allocation/registration phases are not separately measured. Timers run only in
the separate instrumented probe, never during timed SQL.

### Optional steady-state profiling

After installing/building matching release binaries, add
`--profile-io-every 64` to the benchmark command. The range is 0-1,000,000;
0 (default) disables both page profiling and CPU/RSS collection. Sampling
selects read/write exchanges whose request ID is divisible by the interval.
No per-request logs are written and histogram memory is fixed.

```sh
target/release/pg_spd_bench --modes md,file-service --seconds 10 --warmup 2 \
    --repetitions 3 --profile-io-every 64 --ipc-root /dev/shm
```

The runner records:

- `client-profile.json`: PostgreSQL shared-counter deltas between the before/after
  measurement snapshots. Stages cover transport total, wait preparation, encoding,
  owner checks, request loan/send, notification, polling/decoding, and actual
  PostgreSQL host waiting (including its interrupt/descriptor checks).
  In schema 4, typed response validation and read copy-out take place inside
  `response_poll` and `exchange_total`. Connection creation and later PostgreSQL
  page validation/SQL work remain outside. Concurrent background
  page I/O is included. Attempted, returned, and failed counter deltas plus
  unreturned counts at both boundaries expose errors and unwinding/in-flight
  work. A completion-counter delta can include the full duration of an exchange
  started before the first snapshot, so returned samples can exceed attempts
  in that window. The underlying `pg_spd_io_profile()` counters are cumulative.
  Client profile schema 2 replaces `owner_check` with four disjoint stages:
  `pre_send_owner_token`, `pre_send_server_id`, `pending_owner_token` and
  `pending_server_id`. Each stage reports `check_calls` and `mean_per_call_us`
  (null for zero calls); `mean_us` and the histogram still describe **cumulative
  time per sampled exchange**, including exchanges with zero calls. A wait-loop
  check may repeat; an unsuccessful token check does not perform an ID lookup.
  Compare the sum of these four **totals** with the old aggregate, not their
  percentiles. Standalone Hello attribution retains its cumulative owner-check field.
  Schema 4 also reports three `read_128k_` stages, **only for successful adapter
  chunks of exactly 128 KiB** selected by the same request-ID rule. Smaller
  requests do not contribute zeros. On this 8 KiB PostgreSQL build that means
  16 pages per sample, not the average batch size:

  | Stage suffix | Timed work |
  | --- | --- |
  | `chunk` | From immediately before the typed read until it returns, before PG buffer completion. |
  | `typed_exchange` | Request/response round trip including PgWait, validation, scatter, loan release and transport observation. **Inside** `chunk`. |
  | `direct_scatter` | Copy the validated response loan into PG's possibly discontiguous pages. **Inside** `response_poll` and `typed_exchange`. |

  The chunk stages are published together after scatter. A snapshot can fall
  between transport completion and chunk publication, so their window counts
  need not line up exactly with transport counts. Do not add these nested
  stages. They do not measure service copies, later PostgreSQL checksum/page
  validation, or SQL time. The staged adapter (schema 3) instead reported
  separate staging allocation, reply-to-owned, owned-to-staging, and final
  scatter timings. Its `typed_exchange` excluded the last two copies. Compare
  whole chunks across schemas, not differently scoped individual stages.
- `service-profile.json` for `spdk-service` (`backend: "spdk"`, schema 2):
  the same SIGUSR1/SIGUSR2 admission window as the file service, but only
  **reads** are timed on the service. `reads.requests` and `reads.pages`
  cover all validated read admissions in the window. `sampled`, `failed`
  and `unfinished` account for selected requests, including those finishing
  after SIGUSR2. Only successful replies contribute to `reads.stages`.
  `total` runs from admission through client notification. It includes
  `admission_to_reactor` (including scheduler waits), `reactor`,
  `reactor_to_ipc`, `loan`, `payload_copy`, `send` and `notification`.
  Schema 1 also reported nested `blobstore` and `dma_copy` timings. These
  are no longer part of the storage API or JSON report. Use the optional
  [OpenTelemetry](storage-service.md#opentelemetry) `blobstore.read` and
  `dma.copy` spans for per-chunk wall times. `payload_copy` is the
  later copy into the IPC loan. No stage includes pre-admission transport
  queueing or the time until PostgreSQL actually resumes.
- `service-profile.json` for `file-service`: sampled page jobs admitted after validation in a
  one-shot profiling window. The runner sends SIGUSR1 to its own service after
  warmup and SIGUSR2 after measurement. Queue, preparation, blocking-worker queue,
  owned file-job execution, completion/reply attempt, and total are recorded.
  Already selected jobs are recorded even if they finish after SIGUSR2. Transport
  receive/validation and shared-memory queueing before admission are excluded.
  File jobs include synchronization for writes; this is not isolated device I/O.
  In schema 2, `reads` counts **all** validated read requests admitted during
  the window, not just timed samples. `requests_by_page_count` groups them
  by requested pages. `peak_outstanding` is the maximum queued plus submitted
  reads observed on read admission; `peak_submitted` is the maximum submitted
  but not yet reaped observed on read dispatch. Both include other live reads
  (including earlier admissions) at the observation point. Neither includes
  transport backlog, counts control operations, or measures device queue depth.
  Attempted/failed/unfinished counts and per-stage sample counts expose partial
  completions. The JSON is written only after quiescent service shutdown.
  Service schema 3 adds `successful_read_replies.all` and `.exact_128k`.
  The first includes all sampled reads that returned OK and for which both
  sending and notifying succeeded; the second contains only replies with
  exactly 131,072 payload bytes from that same set. A disconnected requester,
  failed read, write, or smaller reply never contributes a zero-duration
  observation to the exact-size histograms. `operations.read.stages` still
  describes completion **attempts**, not confirmed deliveries.

  | Successful read reply stage | Measured wall time |
  | --- | --- |
  | `worker_to_coordinator` | Worker finish timestamp to coordinator lookup of the completed job (includes scheduling and reaping). |
  | `loan` | Acquire an initialized iceoryx2 response slice; the pinned `loan_slice` also initializes the bytes. |
  | `payload_copy` | Copy just the owned file-job payload into the response slice, excluding header encoding. |
  | `send` | Submit the filled response through iceoryx2. |
  | `notification` | Address and notify the client's listener; does **not** time when PostgreSQL runs again. |
  | `completion_and_reply` | Enclosing interval for this same set of successful replies. |

  The first five stages are disjoint. Subtract their **totals** from the
  enclosing total to get the uninstrumented remainder (ticket completion,
  frame/header handling and other coordinator work). Do not add the enclosing
  stage to its parts or add service time to PostgreSQL host wait: they overlap.
  Service schema 4 adds `successful_write_jobs.write_all_at` and `.sync_all`.
  These disjoint wall times sit inside `operations.write.stages.file_job`.
  Only sampled existing-page writes whose file work, response send, and
  notification all succeeded contribute. Thus their counts are not counts of
  every attempted syscall or hardware flush, nor do they include growth,
  journal mutations, or explicit barriers.
  Service schema 5 adds `writes`, the write counterpart to `reads`: request
  and page totals, `requests_by_page_count`, `pages_per_request`,
  `peak_outstanding`, and `peak_submitted`. It counts **all** validated
  `Write` requests in the admission window regardless of timing sampling;
  extension and explicit sync operations are not page writes.
- `resources.json`: 250 ms `/proc` samples of only the owned PostgreSQL process
  tree, service process (including its threads), pgbench, and runner. CPU is
  sampled user+system time; 100% means one core. Short-lived processes and CPU
  between the last observation and exit can be missed. RSS is summed process
  RSS, not unique memory; shared mappings are double-counted. Raw samples,
  observed-process counts, transient exits and lineage changes are retained.
  At most 512 snapshots and 1,024 observed process identities are allowed;
  sampling failures fail the case rather than producing fabricated metrics.

The PostgreSQL fixture sets restart-only `pg_spd.profile_io_every` to the same
interval. Standalone service users can opt in with
`--profile-every N --profile-output NEW_FILE`; send the one-shot start/stop
signals only to that service's own PID. Without these flags, signals are not
registered and service profiling is disabled.

Histograms have 56 power-of-two microsecond buckets. Means use actual summed
nanoseconds; p50/p95/p99 are **bucket upper bounds**, not exact percentiles.
Subtract counters/buckets before calculating window percentiles, never subtract
percentiles. Client waiting overlaps server execution, so client/server stages
must not be added together. Returned transport errors/non-OK service statuses
and server storage failures have different meanings; these counters do not
replace pgbench error counts.

Compare identical profiling-off/on runs to measure observer overhead.
Request-ID sampling can alias periodic workloads; compare another interval if
the results depend on selection.
CPU flamegraphs and off-CPU tracing are complementary, not automatically collected.
On restricted shared hosts, do not change perf policy or acquire privileges
automatically. Use separately authorized profiling with debug-symbol builds,
and do not substitute those binaries into an unchanged benchmark comparison.

For a transaction-lifetime diagnostic, run `just bench-attribution 32`, or set
`--queries-per-transaction 1..64` explicitly. The default 1 preserves pgbench's
built-in select-only workload. Larger values use a saved `workload.sql` containing
one `BEGIN`/`COMMIT` around that many independently randomized point reads. Both
md and the service run the same grouped script. This changes transaction/statement
overhead without changing production code. With process-lifetime clients it no
longer amortizes a fresh service connection per transaction; that interpretation
applies only to historical transaction-scoped builds.

Grouped runs report both transaction TPS and point reads per second
(`TPS * queries_per_transaction`). Latency percentiles still describe whole
transactions, not individual reads. Grouped and ungrouped TPS are not comparable
units of SQL work; use point-read throughput and retain both labels. Grouping
also changes transaction/statement overhead, so it is a controlled diagnostic,
not proof that all improvement comes from one implementation detail.

### OpenTelemetry overhead

Keep the ordinary service profiler off when measuring the independent
`telemetry` feature. For a local release check, three pairs of four-client
point-read runs used the OCF service with `--poll-ipc --read-depth 4`, the
default scale-1, 4 MiB PostgreSQL fixture, `/dev/shm` IPC, one second of
warmup and five seconds of measurement. Both binaries received a loopback
OTLP endpoint. The control omitted `telemetry`; the other exported all
request metrics every two seconds and sampled 1% of traces with a one-second
batch delay. The local receiver acknowledged HTTP requests during the run
and decoded the protobuf bodies afterwards.

All six cases passed verification (618,334 transactions). Median TPS was
20,996 off vs 20,576 on (-2.0%); median transaction p99 was 0.387 vs
0.398 ms. Paired TPS changes ranged from -4.6% to +4.6%. These short,
unpinned runs do not establish a fixed overhead or cover slow collectors.
No OTLP requests arrived from the feature-off binary.

### Sequential scans and batching

```sh
target/release/pg_spd_bench --workload seq-scan --modes md,file-service \
    --clients 1 --warmup 2 --seconds 10 --repetitions 3 \
    --profile-io-every 64 --ipc-root /dev/shm
```

Repeat with `--clients 4` to compare backend concurrency. Each transaction is
one `SELECT sum(abalance) FROM pgbench_accounts`; the heap (scale 1 by default),
indexes, `io_method=sync`, nonparallel plan and durability settings are matched.
The runner saves and checks the `EXPLAIN (FORMAT JSON)` plan and requires the
heap to exceed `shared_buffers`. Heap size is `pg_class.relpages` immediately
after `VACUUM (ANALYZE)` times the server block size; the data is read-only
thereafter. The service does not implement filesystem-based `pg_relation_size`.

In `result.json`, `scan.logical_mib_per_second` is heap MiB times successful
scans/sec, **not** bytes read from the service or device. Latencies are per
whole scan. CPU ms per logical MiB divides sampled PostgreSQL or service CPU
by successful scans times heap MiB; unavailable groups/sampling are null.
For both modes `bulkread_operations` and `bulkread_bytes` are measurement-window
deltas from `pg_stat_io` for client-backend relation bulk reads. Routed modes
also report actual `readv`/`startreadv` calls and blocks. Compare these with
service admissions and pages/request in `service-profile.json`; do not infer
request count from SQL scans. Multiple clients can share PostgreSQL buffers
and synchronized scans. OS/device caches are uncontrolled. `--workload
point-read` remains the default; grouped point reads cannot be combined with
`seq-scan`.

The 4 MiB default can constrain PostgreSQL's per-backend pin budget enough
to allow only one page per read, even when `io_combine_limit` is larger.
To test combining, use `--scan-buffers-mib 8` and compare
`--scan-combine-pages 1` versus `--scan-combine-pages 16` **at that same buffer
size**. Both controls are scan-only; they accept 4-12 MiB at scale 1 (4-24 MiB
with `--scan-scale 2`) and 1-16 PostgreSQL blocks respectively.
The combine setting is an upper bound, not an observed batch
size. Compare read bytes per successful scan as well as pages/request; changing
buffer size alone changes how much work reaches storage.

#### Measured batching on the scale-1 scan

On the assertion-enabled PG19 build with release Rust binaries, the heap was
1,640 pages (12.81 MiB). Each number below is the median of three independent
10-second measurements, after 2 seconds of warmup, with timing sampled every
64 requests and IPC metadata on tmpfs. Throughput is logical heap MiB/s.

| Buffers / clients / combine limit | md MiB/s | Service MiB/s | Service scan p95 (ms) | Pages/read RPC | Read RPCs/scan |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 MiB / 1 / 16 | 1,841 | 140 | 113.4 | 1.00 | 1,165 |
| 4 MiB / 4 / 16 | 2,386 | 421 | 143.9 | 1.00 | 316 |
| 8 MiB / 1 / 1 | 2,266 | 256 | 53.6 | 1.00 | 651 |
| 8 MiB / 1 / 16 | 2,451 | 781 | 18.2 | 4.72 | 137 |

Why didn't the 4 MiB fixture combine reads? The [backend's fair-share pin
limit](../postgres/src/backend/storage/buffer/bufmgr.c) was `512 / 76 = 6`
(integer division), below its conservative eight-pin reservation.
The [read stream](../postgres/src/backend/storage/aio/read_stream.c) still
allows one pin to make progress. At 8 MiB the budget is `1024 / 76 - 8 = 5`;
five was the largest observed request despite the 16-page limit. The service
did not split larger callbacks: across the three combined runs, 250,962
`startreadv` calls carrying 1,183,737 pages matched the wire counts.

At **fixed 8 MiB**, actual service reads were 5.09 vs 5.07 MiB/scan, yet
combining was 3.05x faster at peak outstanding depth **one**. PostgreSQL CPU
fell from 2.17 to 0.81 ms/logical MiB; service CPU from 1.79 to 0.46.
At 4 MiB, adding clients sometimes took admitted depth to two but submitted
depth never exceeded one; service read volume fell from 9.10 to 2.47 MiB/scan.
Do not interpret the higher four-client logical throughput as parallel device
I/O. These are profiled, OS-cache-uncontrolled scans, not point lookups or
device-cold results. The following comparison tests larger batches with enough
pin headroom and a heap that still exceeds shared buffers.

#### Exercising full 16-page reads

Use the same scale-2 fixture for both arms. With 16 MiB of shared buffers,
the pin budget permits 16-page requests (`2048 / 76 - 8 = 18`).
Check the wire histogram, not just the pin calculation:

```sh
for pages in 1 16; do
    target/release/pg_spd_bench --workload seq-scan --scan-scale 2 \
        --scan-buffers-mib 16 --scan-combine-pages "$pages" --scan-restart-before-warmup \
        --clients 1 --modes md,file-service --warmup 20 --seconds 10 \
        --repetitions 3 --profile-io-every 64 --ipc-root /dev/shm
done
```

The optional restart is a clean shutdown/start of only the owned PostgreSQL
instance, **after** load verification and **before** the declared warmup. It
removes shared-buffer contents left by provisioning without changing the
service incarnation or evicting OS/device caches. Compare actual read MiB/scan
even with this preparation. With only 2 seconds of warmup, the one-page and
combined service arms read 11.39 vs 9.88 MiB/scan without a restart, and
14.71 vs 9.93 after restart. The slower arm was still warming during
measurement. Do not use either short-warmup throughput ratio to isolate batching.

With the 20-second warmup above, the 3,279-page (25.62 MiB) heap produced
nearly equal service bytes per scan. Medians of three profiled 10-second
measurements, release Rust and assertion-enabled PG19:

| Combine limit | md logical MiB/s | Service logical MiB/s | Service p95 ms | Service MiB read/scan | RPCs/scan | Pages/RPC |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 page | 2,231 | 277 | 97.0 | 9.91 | 1,268 | 1.00 |
| 16 pages | 2,528 | 1,021 | 27.7 | 9.88 | 87 | 14.54 |

Across the combined runs, 88.4% of 104,111 RPCs carried exactly 16 pages.
Both arms peaked at one outstanding and one submitted read. Batching improved
logical scan throughput 3.69x without overlapping requests; service CPU fell
from 1.69 to 0.23 ms/logical MiB. This is not a storage-device bandwidth result.

#### Overlap at fixed batch size

Separately, to isolate overlapping warm read RPCs from SQL, buffer hits and
synchronized scans, run the opt-in fixed-work service diagnostic:

```sh
cargo test --release --locked -p pg_spd_io --test service \
    read_overlap::fixed_work_16_page_reads -- --exact --ignored --nocapture
```

Each cell starts its own file service. One or two persistent typed clients
read the same two disjoint, prewarmed 128 KiB ranges (in one relation fork
or in two separate relation forks). They perform 16,384 reads in total and
check the returned bytes. The measurement excludes setup and teardown; there
is no SQL or device-cache reset. Each `read_overlap` JSON row records verified
payload MiB/s and the service's observed peak queued-plus-submitted and
submitted-but-not-reaped reads. Case order reverses on alternate repetitions.
This tests overlapping **independent clients**, not PostgreSQL async scans.

To compare two service builds, set `PG_SPD_COMPARE_SERVICE` to the absolute
path to a second optimized `pg_spd_io` executable and run the same command.
Both builds need the read timing fields from service profile schema 3 or later. The test pairs the executables in
each cell and reverses their order on the middle repetition. Rows identify
the executable and include sampled read counts and nanosecond totals for
submission-to-worker-start and worker-finish-to-coordinator. Pool each total
over the corresponding sample count before converting to microseconds.

| Disjoint ranges | 1 client, payload MiB/s | 2 clients, payload MiB/s | Speedup | 2-client peak outstanding / submitted |
| --- | ---: | ---: | ---: | --- |
| Same fork | 1,402 | 1,697 | 1.21x | 2 / 1 |
| Different forks | 1,414 | 1,747 | 1.24x | 2 / 2 |

These are medians of three fixed-work release runs per cell. Overlap helped
even when both reads could not enter the file workers together. Conversely,
seeing two submitted jobs did not double throughput. Neither result predicts
what a PostgreSQL backend would gain from pipelining, or how a slower device
would behave.

#### Where a 128 KiB SQL read spends time

For the staged adapter baseline (schema 3), using the settled scale-2 configuration above,
compare `--modes file-service`
and `--scan-combine-pages 16` with `--profile-io-every 0` versus `64`. Run
three fresh pairs, reversing the off/on order for the middle pair. Both arms
read 9.88 MiB/scan and averaged about 14.55 pages per RPC. Median logical
throughput was 979 MiB/s off and 982 MiB/s on; the paired changes ranged
from -0.9% to +2.0%. This does not resolve a throughput penalty from profiling.

Pooling stage totals for **1,387 successful exact-size samples** across the
three profiled runs (not mixing smaller RPCs):

| PostgreSQL-side stage | Mean wall time per 128 KiB chunk |
| --- | ---: |
| Whole adapter chunk | 178.54 us |
| Staging allocation | 2.63 us |
| Typed exchange, including the reply copy below | 167.00 us |
| Shared-memory reply to owned frame | 52.08 us |
| Validated owned frame to staging | 3.32 us |
| Scatter into PostgreSQL buffers | 5.09 us |

Staging allocation plus owned-to-staging copy took 5.96 us (3.3% of the
chunk). All three payload copies plus staging allocation accounted for 63.13 us
(35.4%). The largest was **materializing the shared-memory reply**, not the
last scatter. Its 52.08 us includes allocating the destination and touching the
source and destination memory; this is neither pure CPU memcpy time nor time
that a different implementation would necessarily save.

#### Direct scatter comparison

The direct adapter copies each successful reply from shared memory into the
PostgreSQL pages, without allocating an owned frame or staging vector.
It still reads the shared memory and writes all destination bytes. The
[validation and lifetime contract](storage-service.md#client-behavior-and-recovery)
applies before any destination in that request is touched.

Three staged/direct pairs used the same PostgreSQL, file service, and
unprofiled runner binaries. The extension hashes were `f40854109c` (staged)
and `2f799b6af8` (direct). The order reversed in the middle pair. Each scan
used the scale-2, 16 MiB buffer fixture, a clean restart, 20 s warmup, and
10 s measurement. Point reads used the default scale-1 fixture, 2 s warmup,
and 10 s measurement. Medians with profiling **off**:

| Metric | Staged | Direct |
| --- | ---: | ---: |
| Scan logical MiB/s | 955 | 1,289 |
| Whole scan p95 (ms) | 30.36 | 21.69 |
| Actual service MiB read/scan | 9.879 | 9.876 |
| Pages/read request | 14.57 | 14.57 |
| Point reads/s | 7,504 | 7,619 |
| Point-read p95 (us) | 204 | 200 |

Scan throughput rose **35%** (paired gains 23-41%). The point-read difference
was small (+1.5%); this is primarily a multiblock scan improvement. Neither
the number of outstanding reads nor the file service was changed.

Separate matched runs sampled every 64th request, using the corresponding
schema 3/4 runner for profile decoding. Both arms peaked at one outstanding
read; 88.4% of requests carried 16 pages. Pooled whole-chunk means were
175.77 us staged (1,405 exact-size samples) and 113.63 us direct (1,798
samples). The staged reply-to-owned step alone took 51.57 us; the direct
loan-to-destination scatter took 5.25 us. PostgreSQL CPU fell from 0.750
to 0.543 ms per logical MiB. These are elapsed timings and sampled CPU on a
warm file service, not device bandwidth, async I/O, or a zero-copy claim.

#### Where the file service spends reply time

With the direct-scatter extension held fixed, run three scan triplets on the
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

#### Dedicated file workers versus Tokio dispatch

The comparison changed only the service's file-job dispatch: the candidate
used two long-lived threads, one bounded input channel per worker and a
bounded completion channel back to the coordinator. As before, only prepared
jobs and owned buffers crossed threads. Same-fork ordering, lifecycle barriers,
housekeeping, and ownership of IPC loans did not change.

Both services ran the fixed-work diagnostic above. Per arm and cell: three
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

#### Durable overwrites at fixed byte count

On Linux, choose a **disk-backed** temporary directory; `/tmp` can be tmpfs.
The diagnostic checks the actual store filesystem with GNU `stat` and refuses
tmpfs/ramfs. For example, on a disk-backed checkout:

```sh
TMPDIR="$PWD/.pgrx" cargo test --release --locked -p pg_spd_io --test service \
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

#### What a PostgreSQL checkpoint actually sends

The fixed-work checkpoint diagnostic uses a fresh file-service cluster per
repetition, not pgbench. Select a disk-backed `PGRX_HOME` and release
binaries for the patched PostgreSQL, extension, and service:

```sh
PG_SPD_BENCH_TEST_PG_CONFIG="$PGRX_HOME/pg19/bin/pg_config" \
PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_io" \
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

This matches PostgreSQL's [buffer checkpoint loop](../postgres/src/backend/storage/buffer/bufmgr.c),
which flushes one buffer at a time, and the adapter waits for its durable
reply. The service never had a second write from this checkpoint to share a
flush with. Waiting longer at the service cannot make that requester submit
its next page. Measure contiguous same-fork runs before considering a
PostgreSQL-side vectored checkpoint write. Concurrent foreground writers or
a buffer-pressure workload could present different opportunities; this probe
does not justify acknowledging writes before sync.

#### Comparing the intermediary under checkpoint durability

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

##### SPDK AIO checkpoint writes

Use the same fixed dirty heap and a release SPDK service on a disk-backed
work root. This selector alternates durable and buffered overwrites without
file-worker profiling or OCF. It verifies the checkpoint-hook count and
rechecks the heap after PostgreSQL restart.

```sh
PG_SPD_BENCH_TEST_PG_CONFIG="$PGRX_HOME/pg19/bin/pg_config" \
PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_spdk_io" \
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

#### Transaction updates across checkpoints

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

##### SPDK updates across checkpoints

Use the same update workload and checkpoint schedule with a single release
SPDK service built with the `ocf` feature. Set `PGRX_HOME` to a short,
disk-backed work path and `PG_SPD_BENCH_TEST_PG_CONFIG` to the matching
checkpoint-enabled PG19 `pg_config`. With the [SDK environment](spdk-page-io-design.md#file-backed-blobstore-probe)
configured, run:

```sh
cargo build --release --locked -p pg_spd_spdk --features ocf
export PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_spdk_io"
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
[IPC loop](../crates/io/src/reactor.rs) ran at depth one, waiting for each
reply before receiving the next request. The [Blobstore binding](../rust-spdk-io/spdk-io/src/blob.rs)
used for these measurements also permitted only one pending operation per
mount. The [SPDK service](storage-service.md#spdk-file-backed-service) now
supports opt-in concurrent page I/O; these results do not measure that mode.

##### Concurrent SPDK buffered overwrites

With the same release setup as the SPDK checkpoint comparison, run:

```sh
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::compare_spdk_buffered_concurrency -- --exact --ignored
```

All arms enable `pg_spd.checkpoint_writes`. For each device, three repetitions
rotate serial execution, `--read-depth 4` (concurrent reads only), and
`--io-depth 4` (concurrent reads and disjoint buffered overwrites). Each
fresh fixture uses four clients, a 4 MiB PostgreSQL pool, 3,072 seeded
`pgbench -N` updates and three in-workload checkpoints. Every checkpoint
must include checkpointer writes and exactly one service barrier.

On the ext4 fixture with SPDK 26.09, all 55,296 transactions and 54 measured
checkpoints succeeded. All 18 runs had the same account digest after restart.
Medians of three runs; elapsed time includes the final checkpoint, TPS and
transaction p99 exclude it:

| Device | Scheduling | TPS | p99 ms | Final checkpoint s | Elapsed s |
|---|---|---:|---:|---:|---:|
| AIO | Serial | 430 | 57.5 | 0.39 | 7.60 |
| AIO | Reads 4 | 473 | 30.8 | 0.38 | 6.93 |
| AIO | Mixed 4 | 590 | 24.1 | 0.35 | 5.61 |
| OCF WT | Serial | 546 | 35.7 | 0.42 | 6.05 |
| OCF WT | Reads 4 | 575 | 25.9 | 0.34 | 5.73 |
| OCF WT | Mixed 4 | 749 | 22.3 | 0.35 | 4.71 |

At the same admission depth, allowing buffered overwrites to overlap raised
median throughput by 24.7% on AIO and 30.2% on OCF. Including the final
checkpoint, elapsed time fell by 19.1% and 17.8%, respectively. Mixed mode
had higher throughput than both controls in every repetition. These results
do not establish a benefit for durable writes, other workloads or native NVMe.

##### Mixed SPDK writes vs upstream during checkpoints

Use the SPDK release environment above, an extension built with
[`retained-token`](storage-service.md#client-owner-checks), and a separate
`PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG` for unmodified PG19. Run without
`taskset`, like the preceding 4 MiB checkpoint probes:

```sh
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
  checkpoint_writes::updates::compare_upstream_mixed_io -- --exact --ignored
```

The probe rotates vanilla md and two OCF WT `--io-depth 4` configurations
with `pg_spd.checkpoint_writes=on`. Only the IPC polling policy differs
between the SPDK arms. With the same builds as the [equal-CPU comparison](#mixed-spdk-io-vs-upstream),
all 27,648 transactions and 27 in-workload checkpoints succeeded. Each of
the 18 SPDK checkpoints issued exactly one service barrier. All nine
post-restart history and balance checks produced the same digest.

| Median of three runs | TPS | % of vanilla | p99 ms | Final checkpoint s | Elapsed incl. final checkpoint s |
|---|---:|---:|---:|---:|---:|
| Vanilla | 910 | 100% | 48.00 | 0.308 | 3.716 |
| SPDK `--poll-ipc` | 773 | 84.9% | 20.21 | 0.338 | 4.320 |
| SPDK `--poll-ipc-yield` | 776 | 85.2% | 21.27 | 0.392 | 4.410 |

Yielding made little difference to foreground updates and did not reduce
end-to-end time. Vanilla's three checkpoint windows totaled 0.925 s at
the median, versus 2.089 s with yielding. Median throughput during / between
those windows was 298 / 1,144 TPS for vanilla and 767 / 776 for yielding.
This is a fresh comparison: vanilla was slower here than the historical
1,227 TPS run. Do not attribute the entire change in relative throughput
to the SPDK implementation.

#### Where update backends wait

For a separate diagnostic, use the same release binaries and
`PG_SPD_BENCH_TEST_PG_CONFIG` / `PG_SPD_BENCH_TEST_SERVICE` as above:

```sh
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::profile_foreground_waits -- --exact --ignored
```

This repeats the four-client update case three times each for native and
buffered service, alternating order. Only the tagged pgbench connections
enable `track_io_timing` and `track_wal_io_timing`; `pgbench -r` records
per-command elapsed time. The primary TPS comparison remains uninstrumented.
`foreground.json` contains before/after `pg_stat_io` deltas for normal-context
client backends, excluding the checkpointer and WAL writer. Operation counts
cover the fixture's client backends, while I/O timers cover the tagged
connections. These are **whole-workload backend milliseconds per committed
transaction**, not the time of one syscall or a phase-specific latency.

An independent connection polls `pg_stat_activity` for only the tagged
backends, sleeping 10 ms after each query. `wait-samples.json` retains the
query's start and end times and all reported events, including idle/client
waits and no reported wait. `foreground.json` splits observations into
checkpoint and between-checkpoint phases: polls must be wholly inside the
logged transaction span and must not straddle a checkpoint boundary.
Percentages below are shares of **backend observations**, not shares of
transactions or an exact timeline. No reported wait does not imply CPU use.

All six local ext4 cases passed the same restart and digest checks
(18,432 updates, 18 checkpoints). Medians of the three per-case results:

| Four clients | Native md | Buffered service |
| --- | ---: | ---: |
| Foreground relation read ms/transaction | 0.009 | 0.771 |
| Foreground relation write ms/transaction | 0.007 | 0.240 |
| Foreground relation extend ms/transaction | <0.001 | 0.257 |
| Foreground WAL write ms/transaction | 0.015 | 0.017 |
| Foreground WAL fsync ms/transaction | 0.784 | 0.769 |
| pgbench mean `UPDATE` latency (ms) | 0.154 | 1.331 |
| pgbench mean `END` (commit) latency (ms) | 2.957 | 2.247 |
| Between checkpoints: `LWLock:WALWrite` / `IO:WalSync` | 57.0% / 23.5% | 35.0% / 19.2% |
| `Extension:PgSpdIpc`, between / during checkpoints | 0% / 0% | 24.6% / 47.1% |

WAL synchronization was expensive in both modes, but its measured cost per
transaction did **not** increase with the service. The largest measured
increase was relation reads, despite similar read counts (3,491 native vs
3,475 buffered per case). Infrequent relation growth also mattered: just 48
foreground extends per case in both modes. The `UPDATE` got slower, not the
commit. These timers and sampled waits overlap; do not add them. `PgSpdIpc`
includes waiting for the storage owner to schedule and finish work, not just
message transit. The next comparison should separate service queue delay
(especially around durable grow and checkpoint barriers) from file-job and
reply time on the foreground read path, keeping the WAL settings fixed.

#### Why foreground reads wait

With the same release binaries and environment, select
`checkpoint_writes::updates::profile_read_path`. This runs only the four-client
buffered policy, three times. It samples every page exchange, enables the
service's bounded `--trace-reads` option, and signals the service window
around measured pgbench work (excluding the final checkpoint and restart).
These diagnostic runs are not the primary throughput comparison.

`read-path.json` selects the four tagged pgbench backend PIDs observed inside
the transaction interval. The service uses one monotonic clock for read
milestones and exclusive lifecycle spans. The latter run from dispatch until
the coordinator regains the store, **not** just the time in `fsync`. For each
read the probe intersects its admission-to-selection interval with each hold.
Only the overlap counts: a read admitted midway through a growth operation
is not charged for the entire grow. `Sync` is counted as a checkpoint barrier
only for the fixture's checkpointer PID. The probe rejects dropped samples,
undelivered reads, overlapping lifecycle holds, or a mismatch with the
client read count or service histogram totals. SQL checkpoint intervals and
wire-level `Sync` holds are different measurements.

All three runs reconciled after restart: 9,216 transactions, nine checkpoint
barriers, and 10,215 one-page read replies, all to the four pgbench backends.
Median of per-run **mean microseconds per read** on the local ext4 fixture:

| Service read stage | us/read |
| --- | ---: |
| Admitted, waiting for coordinator selection | 513.1 |
| Preparing the file job | 3.4 |
| Submitted, waiting for a worker | 26.9 |
| Executing the file job | 4.7 |
| Worker completion to coordinator reap | 17.2 |
| Coordinator reap through reply/notification | 18.3 |
| Total, admission through reply | 582.9 |

Queueing accounted for **88%** of service elapsed time. The median individual
queue wait was only 1.1 us, but p99 was 10.8 ms. In each repetition 48 growth
operations and three checkpoint syncs held the whole store exclusively. About
**67% of total read queue time** overlapped growth and **28%** overlapped the
checkpointer's `Sync` (medians of per-run shares). Growth affected only
81-94 reads per run. Of the growth-overlap time, **66%** was spent waiting
for a *different* relation fork to grow (range 62-72%); all the rest was for
reads below the requested growth start on the same fork. The latter does not
by itself prove that it is safe to bypass ordering.

The client exchange averaged 676 us/read including its host wait; do not add
this to service time. Service timing excludes setup, transport backlog before
admission, and PostgreSQL resumption after notification. Per-read wait totals
can overlap across clients; they are not wall time saved by removing a hold.
The next targeted experiment is to serve **already-existing pages of other
forks** while a growth operation runs, preserving journal publication,
same-fork ordering, error fencing, and the checkpoint-wide `Sync` barrier.
This tests the observed source of delay without weakening durability to
speed up an already short file read.

#### Overlapping unrelated reads with growth

Select `checkpoint_writes::updates::growth_read_comparison` in the same
release test command. Both arms use buffered writes and the same four-client
workload; the only scheduler difference is the service's opt-in
[`--growth-reads`](storage-service.md#bounds-notifications-and-ownership).
The probe alternates arm order across three repetitions, first with profiling
off, then in separate traced fixtures. It rejects reads selected during a
same-fork growth or any other lifecycle operation, and requires at least one
unrelated read to be selected **and replied to within the growth worker's
execution interval** in every enabled trace. Merely delaying collection of an
already finished growth does not count.

| Median of three four-client runs | Exclusive growth | Overlap enabled |
| --- | ---: | ---: |
| Overall TPS, profiling off | 959 | 985 |
| Overall transaction p95 / p99, ms, profiling off | 8.19 / 45.28 | 7.83 / 46.40 |
| Between checkpoints p95 / p99, ms, profiling off | 7.10 / 35.99 | 5.81 / 33.69 |
| Mean service read queue, us/read, traced | 553 | 453 |
| Service read queue p99, ms, traced | 12.75 | 7.55 |
| Queue time overlapping growth of another fork, ms/transaction, traced | 0.248 | 0.154 |

Across the three enabled traces **247** foreground reads finished during
growth (72, 95, 80); none did in the control arm. All 12 cases reconciled
after restart: 36,864 updates and 36 in-workload checkpoints. This confirms
the queueing mechanism, not a large application speedup: unprofiled TPS
increased 2.7% by the medians, the per-run TPS ranges overlapped, and overall
p99 did not improve. Reads can still wait behind earlier writes, lookups,
syncs, another read, or growth of their own fork. The option remains off by
default. Before loosening ordering further, measure allocation/zero-fill,
the data barrier and the journal barrier inside each growth operation.

#### Where growth time goes

Run `checkpoint_writes::updates::profile_read_path` with matching release
binaries as above. It now writes `growth-cost.json` alongside `read-path.json`.
This diagnostic uses buffered overwrites, the default exclusive growth
scheduler, four pgbench clients, and the same fixed number of updates and
checkpoints. Service schema 8 reports actual `posix_fallocate` work (a
capacity hit does not count), positional writes, and both barriers. The
summary checks that each successful grow synced its data object and wrote
and synced one 128-byte length record. Disjoint stages must fit inside the
worker interval; file/directory `sync_all` times must fit inside their
respective barrier. **Do not add nested fsync times to barrier totals.**

All three ext4 runs reconciled after restart (9,216 updates, nine checkpoints).
Each had 48 single-page zero-extends: 384 KiB zeroed, 416 KiB physically
reserved by 13 allocations, and 6 KiB of length records. The table gives the
median of three per-run means over **all** growths, not just operations that
needed another allocation.

| Worker stage | ms/growth | Share of worker time |
| --- | ---: | ---: |
| Physical allocation | 0.015 | 0.10% |
| Zero fill | 0.023 | 0.14% |
| Data barrier, before writing the length record | 12.526 | 80.33% |
| Writing the length record | 0.017 | 0.11% |
| Journal barrier, before publishing EOF | 2.994 | 19.20% |
| Whole growth worker | 15.594 | 100% |

Across 144 grows, the data barrier synced the growing object 144 times and
other dirty objects **106 times**. Exactly 72 grows synced at least one other
object. Per growth, 6.56 ms was spent syncing the growing object and 5.97 ms
syncing other objects (38% of worker time). The journal barrier synced only
the metadata object, once per grow; neither barrier synced the directory in
this workload. There were no supplied payload writes. Barrier time accounted
for 99.3-99.6% of growth worker time across repetitions.

This identifies a candidate, not a measured TPS gain. The next comparison
should test growth-specific persistence of the data object followed by the
journal. Narrowing only the first barrier would just let the second global
barrier flush the same unrelated objects. A prototype must keep unrelated
buffered writes marked dirty for the explicit store-wide `Sync`, preserve
data-before-EOF and failure fencing, and pass crash/reopen tests before
comparing transaction latency **including the final checkpoint**. No barrier
was narrowed or removed in this measurement.

#### Scoping the two growth syncs

Select `checkpoint_writes::updates::scoped_growth_comparison` in the same
release test command. Both arms use buffered overwrites, exclusive growth,
four clients and 3,072 seeded updates. Only the experimental arm passes
[`--scoped-growth-sync`](storage-service.md#bounds-notifications-and-ownership).
The probe alternates arm order over three pairs, then repeats the comparison
in separate traced fixtures. It verifies account balances against history
after a PostgreSQL restart and compares the digest across arms. Performance
comes from the unprofiled runs: the total includes all three in-workload
checkpoints and the separately timed final checkpoint. The trace window
excludes that final checkpoint. `growth-cost.json` checks the target and
journal syncs for every grow and reports the number of dirty files covered
by each successful in-workload checkpointer `Sync`.

| Four clients, profiling off (median of three cases) | Store-wide growth | Scoped growth |
| --- | ---: | ---: |
| TPS | 968 | 1,033 |
| Transaction p95 / p99, ms | 7.92 / 46.11 | 7.68 / 38.08 |
| Final checkpoint alone, ms | 167 | 174 |
| Transactions plus final checkpoint, s | 3.384 | 3.185 |

All 12 ext4 cases reconciled after restart (36,864 updates, 36 in-workload
checkpoints). In the unprofiled comparison scoped growth improved TPS by
6.7% by the medians; total time including the final checkpoint fell 5.9%
and was lower in **each** pair. Some work moved to checkpoints, but that
doesn't explain away the gain in this workload.

The three traced cases per arm each had 48 grows. Across the 144 grows per
arm, unrelated file syncs fell from **124 to zero**; the growing file and
the journal still synced once each, in order, on every grow. Median of the
per-run mean growth worker times fell from **18.30 to 10.43 ms**. Across
the nine in-workload checkpoints per arm the dirty-file counts summed to
**19 versus 40**. These counts need not increase by 124: intervening
writes to the same file can coalesce. The file-backend failure test also
checks the distinction directly: a bad unrelated dirty descriptor doesn't
fail scoped growth, but must fail the next store-wide barrier. This is
evidence for avoiding redundant file syncs, not an estimate of IPC cost
or a power-loss qualification. The flag remains off by default.

#### Four-client updates against unmodified PostgreSQL

The earlier `md` cases used native storage with the extension unloaded **in
the patched server**. To measure a separate unmodified upstream install, use
the same release probe with one additional path:

```sh
PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG=/path/to/upstream/bin/pg_config \
PG_SPD_BENCH_TEST_PG_CONFIG=/path/to/patched/bin/pg_config \
PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_io" \
    cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::compare_upstream_updates -- --exact --ignored --nocapture
```

Only the `md` arm uses upstream binaries, with no extension or file service.
Each arm uses its own install's `postgres`, `initdb` and `pgbench`. The probe
checks the version, compiler and CFLAGS and records both installs' configure
arguments and binary hashes. It rotates the four arms over three repetitions,
with profiling off, the same 3,072 seeded updates, four clients, and three
explicit checkpoints per case. The final checkpoint is timed separately.

On local ext4, upstream was built from unmodified `REL_19_STABLE` commit
`5fb0166`, the fork point. The routed server was `4542357` with the release
extension and file service at `3a2980c`. Both PG19 builds used the same GCC
flags (`-O2`, assertions enabled) and configure options apart from install
prefix. All 12 cases completed with no failed transactions, the same balance
digest, 4 MiB shared buffers and synchronous I/O.

| Median of three runs | TPS | % of vanilla TPS | p50 / p95 / p99, ms | Elapsed incl. final checkpoint, s |
| --- | ---: | ---: | ---: | ---: |
| Unmodified PostgreSQL | 1,227 | 100.0% | 2.47 / 4.37 / 22.67 | 2.718 |
| Service, durable per write (default) | 343 | 27.9% | 8.75 / 28.41 / 40.97 | 9.836 |
| Service, buffered | 988 | 80.5% | 2.55 / 8.21 / 43.43 | 3.314 |
| Service, buffered + scoped growth sync | 1,030 | 83.9% | 2.50 / 7.10 / 36.04 | 3.197 |

The fastest service configuration took 17.6% longer end to end. Its TPS
range (1,028-1,075) did not overlap vanilla's (1,222-1,228). Median
transaction latency was nearly identical, but overall p99 was 1.59x vanilla.
The gap also exists between checkpoints: 1,160 vs 1,481 TPS and 26.50 vs
7.92 ms p99. The final checkpoint itself was not slower (176 vs 192 ms).
These are fixed-work, four-client `pgbench -N` results, not estimates of
production throughput, scan performance, or pure IPC overhead.

#### SPDK AIO vs upstream with an equal CPU budget (Linux)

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
export PG_SPD_BENCH_TEST_FILE_SERVICE=/path/to/release/pg_spd_io
export PG_SPD_BENCH_TEST_SERVICE=/path/to/release/pg_spd_spdk_io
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

In the original two-arm run on the resized 4-vCPU VM (two physical cores, SMT2), the unmodified upstream
server at `5fb0166` and patched server at `4542357` were both PG19.0 with
matching GCC `-O2`, assertions, and configure options apart from prefix.
The extension and SPDK service were release builds; the service was at
`23228da`. Both postmasters and their backends were pinned to logical CPUs
**0,2** (one hardware thread on each physical core). All six SPDK cases
verified reactor `0`, IPC `0,2`, DPDK interrupt thread `2`. Pgbench ran on
CPU `3`, outside the server mask but sharing physical core 1 with CPU `2`.
These were affinity limits, not exclusive host CPU reservations. Persistent
data and WAL were on ext4; only IPC control files used `/dev/shm`. The account
heap was 1,640 pages (12.8 MiB). OS/device caches were not flushed.

| Clients | Workload | Vanilla TPS | SPDK AIO TPS | % of vanilla | p99 ms, vanilla / SPDK | SPDK reactor CPU |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Point read | 17,421 | 3,704 | 21.3% | 0.089 / 0.912 | 100% |
| 1 | Whole-heap scan | 186.5 | 8.21 | 4.4% | 9.27 / 198.53 | 100% |
| 1 | Insert | 672 | 532 | 79.1% | 3.96 / 10.68 | 88% |
| 1 | `pgbench -N` update | 522 | 272 | 52.2% | 6.24 / 13.72 | 52% |
| 4 | Point read | 49,167 | 5,803 | 11.8% | 0.164 / 4.249 | 100% |
| 4 | Whole-heap scan | 347.6 | 26.88 | 7.7% | 17.97 / 224.41 | 100% |
| 4 | Insert | 1,364 | 1,193 | 87.5% | 6.59 / 21.35 | 84% |
| 4 | `pgbench -N` update | 1,182 | 342 | 29.0% | 13.91 / 61.47 | 43% |

Entries are medians of three runs per arm; percentages are ratios of median
TPS. All 48 windows (468,480 measured transactions) had zero failures.
TPS excludes the separately timed final checkpoint. For 3,072 inserts,
median wall time **including** it was 4.63 vs 6.22 s (one client) and 2.32 vs
2.97 s (four). For 3,072 updates it was 6.11 vs 15.31 s and 2.86 vs 12.61 s,
respectively (vanilla first). The four-client update's final checkpoint
alone took 0.26 vs 3.77 s. The service is slower across these workloads; the
read results show a busy polling CPU, not a breakdown of the time spent on
useful I/O, IPC, or scheduling.

**Async Blobstore rerun (`rust-spdk-io` at `4c2bad3`).** The release service
used the same patched PostgreSQL and extension binaries (verified by SHA-256),
the same CPU placement, and a fresh upstream build from `5fb0166`. Median
TPS across three runs per arm:

| Workload | 1 client: vanilla / SPDK | 4 clients: vanilla / SPDK |
|---|---:|---:|
| Point read | 17,691 / 3,775 | 49,968 / 6,141 |
| Whole-heap scan | 187.3 / 8.21 | 350.5 / 26.78 |
| Insert | 663 / 534 | 1,402 / 1,223 |
| `pgbench -N` update | 516 / 273 | 1,025 / 360 |

Four-client point reads were 5.8% faster than the preceding SPDK median,
the only case where the two SPDK run ranges did not overlap. Four-client
updates still took 12.70 s including the final checkpoint (12.61 s previously;
3.28 s for vanilla in the rerun). All 468,480 measured transactions succeeded,
and each pair's account balances matched after restart.

##### Matched durable file service vs SPDK AIO

The three-arm run used release services built from `53ad726` (SPDK bindings
`bb6b54f`), the same patched server and extension binaries as the async rerun,
and upstream PG19 at `5fb0166`. The server budget was again CPUs `0,2` and
pgbench ran on CPU `3`. Profiling and buffered checkpoint writes were off.
All 72 windows completed with zero failures (702,720 transactions); all
18 fixtures reconciled after restart. Each cell below is a median of three
runs; latency is the median of the per-run transaction p99s, not a pooled p99.

| Clients | Workload | Vanilla TPS | File TPS | SPDK TPS | p99 ms: vanilla / file / SPDK |
|---:|---|---:|---:|---:|---:|
| 1 | Point read | 17,900 | 9,949 | 4,218 | 0.087 / 0.212 / 0.634 |
| 1 | Whole-heap scan | 195.21 | 50.41 | 4.50 | 7.91 / 36.78 / 338.39 |
| 1 | Insert | 740 | 636 | 619 | 3.06 / 9.48 / 9.86 |
| 1 | `pgbench -N` update | 539 | 322 | 302 | 9.74 / 12.31 / 13.69 |
| 4 | Point read | 53,074 | 18,989 | 5,426 | 0.148 / 0.543 / 1.383 |
| 4 | Whole-heap scan | 360.35 | 125.83 | 15.26 | 15.05 / 49.99 / 382.64 |
| 4 | Insert | 1,503 | 1,358 | 1,372 | 4.83 / 14.83 / 12.86 |
| 4 | `pgbench -N` update | 1,173 | 423 | 377 | 23.46 / 39.09 / 54.80 |

Including the final checkpoint, the 3,072 inserts took **4.22 / 5.19 / 5.32 s**
at one client and **2.11 / 2.63 / 2.61 s** at four (vanilla / file / SPDK).
Updates took **6.02 / 13.51 / 14.00 s** and **3.09 / 10.70 / 11.52 s**.
Both services paid a similar four-client update checkpoint cost: 3.56 s for
file and 3.47 s for SPDK, versus 0.45 s for vanilla.

The largest service-to-service gap was the one-client scan: the file service
completed **11.2x** as many scans/s, despite both services seeing the same
median 178.5 PostgreSQL read callbacks per scan and 3.76 pages per callback.
Measure time in the service queue, device I/O, and reply path before changing
PostgreSQL's requests. This run does not isolate cache effects or measure
performance on native NVMe.

**Removing barriers from writeback hints.** In a separate fixed-heap
checkpoint, five hints previously sent five extra `Sync` requests to the file
service. With hints ignored, all three profiled repetitions had zero `Sync`
requests and 88 durable write-job fsyncs. Buffered mode still sent one
checkpoint `Sync`. A separate syscall trace on the SPDK AIO image confirmed
the physical effect: for 87 write callbacks and four hints in both arms,
successful image fsyncs fell from 91 to 87.

For timing, three alternating before/after pairs per service ran 3,072 seeded
`pgbench -N` updates at four clients, on fresh scale-1 databases with 8 MiB
shared buffers and the same CPU masks as above. Both arms used durable writes
and identical service binaries; no syscall tracing was active. Balances and
history reconciled after restart. Medians before / after:

| Service | TPS | Final checkpoint, s | Updates including final checkpoint, s |
|---|---:|---:|---:|
| File | 432 / 423 | 3.75 / 3.51 | 10.80 / 10.79 |
| SPDK AIO | 379 / 381 | 3.57 / 3.47 | 11.57 / 11.55 |

This removes redundant barriers without a clear end-to-end speedup in these
runs. It does not change or explain the scan results.

##### Does the Linux page cache explain the scan gap?

On the same ext4 host and release service binaries, the file service's open
object descriptors did **not** have `O_DIRECT`. The SPDK service held two
descriptors for the same image inode: the lock descriptor was buffered, but
every traced `io_submit` read used the other descriptor. Its live
`/proc/<pid>/fdinfo/<fd>` flags were `0140002`, including `O_DIRECT`.

With one client, the same CPU placement and 8 MiB shared buffers, each of
three untraced windows per service started after a restart, two warmup scans
and a checkpoint. Per 128 scans, the kernel charged **zero storage read
bytes** to the file service, versus **794,542,080 bytes** to SPDK. PostgreSQL
requested nearly identical amounts: 96,990-97,026 blocks per window.
Median wall time per scan (reciprocal of pgbench TPS) was 19.04 ms for file
and 250.62 ms for SPDK AIO.

To isolate the open flag, capture a separate 128-scan SPDK window with
`strace -f -qq -s 0 -v -y -e trace=io_submit`. Keep the ordered offsets and
lengths of successful `IOCB_CMD_PREADV` submissions on the verified image
descriptor. The 20,484 reads totaled 794,828,800 bytes, exactly the 97,025
PostgreSQL blocks reported for that window. After clean shutdown, replay
against that same image read-only on CPU 0: one aligned iovec, one Linux AIO
submission and one full-length completion at a time. Open the image both
with and without `O_DIRECT`; warm each mode with the entire sequence and
verify both return the same SHA-256 over all bytes. Time six pairs, alternating
which mode goes first, without tracing, hashing or dropping host caches.

| Same image and read sequence | Median time for sequence | Time per scan equivalent | Kernel storage read bytes per replay |
|---|---:|---:|---:|
| Buffered | 0.057 s | 0.44 ms | 0 |
| `O_DIRECT` | 31.72 s | 247.80 ms | 794,828,800 |

The raw read-mode penalty (247 ms/scan) is enough to account for the observed
SQL gap (232 ms/scan). This strongly implicates page-cache bypass on this
**warm, file-backed** workload, not write synchronization. The replay omits
PostgreSQL, IPC and Blobstore and waits for AIO completions rather than using
SPDK's polling loop; its times are not additive SQL stage measurements.
Kernel read accounting does not establish a physical-media cache miss or
predict performance on native NVMe or a dataset larger than host RAM.

##### PostgreSQL memory control before adding an SPDK cache

Run `spdk_comparison::postgres_memory_control` in place of `equal_cpu_budget`
in the command above. It needs the patched PostgreSQL install and both services,
but not the vanilla install. Use a new output directory. This read-only control
intentionally allows the heap to fit in `shared_buffers`; the ordinary scan
benchmark still requires a larger-than-pool heap.

On the same ext4 host and binary builds as the direct-I/O diagnostic, one
client used the scale-1 accounts heap (1,640 pages, 12.81 MiB). Each fixture
was provisioned at 8 MiB, then PostgreSQL was restarted at the measured size
before **each** workload. `scan-plan.json` records that size and the serial
scan plan. The combine limit was four pages for every size; CPU placement,
durability and the services were unchanged. OS caches were not cleared.
We rotated pool sizes across three repetitions. Point reads had 16,384
untimed lookups followed by 32,768 measured; scans had two untimed scans
followed by 128 measured. All 592,128 measured transactions succeeded.

| PG pool | Point TPS: file / SPDK | Routed pages per lookup | Scans/s: file / SPDK | Routed pages per scan |
|---|---:|---:|---:|---:|
| 8 MiB | 9,898 / 4,108 | 0.552 | 46.33 / 3.98 | 757.8 |
| 16 MiB | 17,677 / 17,186 | 0.0058 | 88.43 / 9.50 | 309.4 |
| 64 MiB | 19,843 / 17,798 | 0 | 232.06 / 230.01 | 0 |

These are medians, not claims about a cold device. Routed page counts matched
between backends at each size. At 64 MiB every measured window had **zero**
routed page reads. The point TPS difference there is not backing-device
throughput. At 8 MiB the warmed file service was charged zero storage-read
bytes by Linux; SPDK was charged 758 MiB per 128-scan window (median).

**Time to warm matters.** A 16 MiB pool can hold the heap, but it still
qualifies for PG19's [bulk-read strategy](../postgres/src/backend/access/heap/heapam.c)
because the heap exceeds a quarter of the pool. At 64 MiB it does not.
In a separate 16 MiB check, both services read 39,600 routed pages during
the initial 128 scans. In the **next 64 scans without restarting**, both
served all 104,960 heap-page accesses from PostgreSQL, with zero routed
reads and zero storage-read bytes in all three repetitions. Median throughput
was 230 scans/s for file and 231 for SPDK. Thus, for this fitting working set,
the large initial gap was a warmup cost, not a steady-state SPDK limit.
This tests RAM in PostgreSQL, not OCF or competing placements of the same RAM.

##### Write-through OCF with PostgreSQL unchanged

The opt-in [OCF service](storage-service.md#spdk-file-backed-service) caches
the AIO image below Blobstore. First test the storage path without SQL:
set `PG_SPD_OCF_TRACE` to the captured `offset<TAB>length` sequence described
above and `PG_SPD_OCF_OUTPUT` to a new result directory. With the OCF-enabled
SDK selected, run:

```sh
cargo test --release --locked -p pg_spd_spdk --features ocf --test ocf_replay \
  ocf_bdev_replay -- --exact --ignored --nocapture
```

Three pairs alternate order. Each arm starts a fresh process on CPU 0 with
the same 1 GiB reservation and uses the same private 256 MiB ext4 image
filled with deterministic, nonzero data. The scan trace has 20,484 reads
(758 MiB of payload) covering 12.81 MiB of distinct data. Queue depth is
one, with identical offsets and sizes. The first pass starts with empty OCF
state, the next is warm, and an untimed pass checks every returned word.
A separate control reads 1,024 previously untouched, nonoverlapping 32 KiB
ranges in a permuted order. It measures OCF misses, not necessarily
physical-media misses. No OS cache was cleared. The default sequential cutoff
was not changed.

| Replay phase | Plain AIO / WT, median seconds | WT hits / requests | Core bytes read, plain / WT |
|---|---:|---:|---:|
| First trace pass | 31.72 / 0.683 | 20,135 / 20,484 | 758.01 / 12.81 MiB |
| Warm trace pass | 31.76 / 0.142 | 20,484 / 20,484 | 758.01 / 0 MiB |
| Disjoint misses | 1.338 / 1.337 | 0 / 1,024 | 32 / 32 MiB |

Warm request p99 fell from 1,773 to 12.3 microseconds. The core-volume
read counters agreed with Linux `read_bytes`; OCF reported no errors or
dirty data. Median warm process RSS was 632 MiB plain vs 747 MiB cached,
so the cost is not just the 64 MiB cache payload.

For the matched SQL probe, use the equal-CPU environment above with
`PG_SPD_BENCH_TEST_SERVICE` pointing at the **OCF-linked** release binary.
The `spdk_comparison::ocf_write_through` selector needs only the patched
PG install and that one binary. It alternates plain `serve` and
`serve --ocf-wt` while keeping the 8 MiB PostgreSQL pool, durability, CPU
placement, workload sizes, and checkpoint schedule fixed.

On the ext4 AIO fixture, all 48 SQL windows succeeded (468,480 measured
transactions), and balances matched across each pair after PostgreSQL restart.
An earlier, incomplete matrix was discarded after a clean shutdown outlasted
the fixture's 10-second teardown limit; the rerun allowed 60 seconds for
untimed shutdown. Medians of three runs per arm:

| Clients | Workload | Plain TPS | WT TPS | p99 ms, plain / WT |
|---:|---|---:|---:|---:|
| 1 | Point read | 3,970 | 10,461 | 0.676 / 0.180 |
| 1 | Whole-heap scan | 4.44 | 64.68 | 355.5 / 26.4 |
| 1 | Insert | 623 | 623 | 9.63 / 9.68 |
| 1 | `pgbench -N` update | 319 | 318 | 12.28 / 14.26 |
| 4 | Point read | 5,374 | 11,923 | 1.97 / 1.10 |
| 4 | Whole-heap scan | 14.96 | 100.56 | 405.2 / 67.2 |
| 4 | Insert | 1,328 | 1,282 | 12.40 / 17.75 |
| 4 | `pgbench -N` update | 375 | 401 | 58.15 / 47.48 |

At one client, both services received the same median 22,476 scan read
callbacks (86,605 pages); backing storage reads fell from 676.6 MiB to zero.
At four clients, concurrent SQL scans did not produce identical callback
counts, so use the fixed physical replay for per-request attribution.
Including the final checkpoint, four-client inserts took 2.70 / 2.79 s and
updates took 11.70 / 11.09 s (plain / WT). The cache helps this fitting read
working set; it does not eliminate per-write durability costs or establish a
gain on cold misses or native NVMe.

##### SPDK service read depth

Use the same equal-CPU environment and OCF-linked release service as the
write-through comparison, with a fresh `PG_SPD_BENCH_OUTPUT` directory:

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::read_depth \
  -- --exact --ignored --nocapture
```

This varies only the [service read depth](storage-service.md#spdk-file-backed-service)
within each device configuration. Four clients can keep up to four requests
outstanding; one client cannot exercise overlap. In each of three repetitions
the probe alternates which device runs first and rotates depths `1,2,4` so
each depth occupies each position once per device. It checks the depth in
the service readiness line and records `read_depth` in `rows.json`. This is
an admission limit, **not** measured device queue depth.

Each arm starts a fresh scale-1 fixture with 8 MiB shared buffers and runs
the same fixed SQL work as the equal-CPU comparison. Writes remain exclusive
and durable. Each write window ends with a separately timed checkpoint.
The probe checks inserts and balances after PostgreSQL restart and compares
account digests across all six arms of each repetition.

With service `533da55`, binding `a7c55c0`, SPDK 26.09 and the same ext4 VM
placement (server CPUs `0,2`, pgbench `3`), all 72 windows completed:
702,720 measured transactions, zero failures, and all 18 fixtures reconciled.
The account heap was 1,640 pages in every arm. Entries are medians of three
runs at each depth; p99 is the median of the three transaction p99s.

| Device | Workload | TPS at depth 1 / 2 / 4 | p99 ms at depth 1 / 2 / 4 |
|---|---|---:|---:|
| AIO | Point read | 5,216 / 5,005 / 5,416 | 3.16 / 5.35 / 2.18 |
| AIO | Whole-heap scan | 14.85 / 14.98 / 14.59 | 411 / 407 / 426 |
| AIO | Insert | 1,347 / 1,322 / 1,306 | 17.19 / 18.98 / 13.38 |
| AIO | Update | 353 / 394 / 390 | 61.30 / 46.17 / 52.36 |
| OCF WT | Point read | 11,628 / 11,847 / 11,241 | 1.19 / 1.21 / 1.26 |
| OCF WT | Whole-heap scan | 98.73 / 96.73 / 97.95 | 63.99 / 67.65 / 77.19 |
| OCF WT | Insert | 1,190 / 1,214 / 1,300 | 18.52 / 13.04 / 15.63 |
| OCF WT | Update | 378 / 408 / 417 | 48.76 / 43.17 / 44.23 |

At depth four update TPS rose about 10% on both devices and exceeded depth
one in each repetition. Including the final checkpoint reduced the advantage:
median elapsed time at depths 1 / 2 / 4 was **12.06 / 11.62 / 11.43 s** on
AIO and **11.76 / 11.34 / 11.12 s** on OCF. This comparison changes IPC
admission as well as read execution. In particular, inserts issued **no**
routed page reads, so their differences cannot be credited to read overlap.

Keep depth one as the default. Scans did not consistently improve, and
depth four slowed OCF point reads in all three repetitions. In the second
depth-four AIO run, point reads fell to 3,804 TPS and four simultaneous
scans took about 2.33 s each. That run is included; the cause of the stall
is unknown. These file-backed results do not predict native NVMe behavior.

##### Polling IPC on the SPDK reactor

Using the same equal-CPU environment and OCF-linked release binary as the
read-depth probe, set a fresh `PG_SPD_BENCH_OUTPUT` and run:

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::poll_ipc \
  -- --exact --ignored --nocapture
```

This compares the default separate IPC thread with `serve --poll-ipc` on
the same binary. Both use `--read-depth 4`, four clients, 8 MiB shared
buffers and durable writes. The middle repetition reverses the order.
On the ext4 SPDK 26.09 fixture with server CPUs `0,2` and pgbench on `3`,
all 48 unprofiled windows succeeded (468,480 transactions); all 12 fixtures
reconciled after PostgreSQL restart. Affinity reports confirmed the IPC
thread was absent only in polling mode. Medians of three runs per arm:

| Device | Workload | TPS threaded / polled | p99 ms threaded / polled |
|---|---|---:|---:|
| AIO | Point read | 5,461 / 5,460 | 1.92 / 2.02 |
| AIO | Whole-heap scan | 14.85 / 14.88 | 412.81 / 402.58 |
| AIO | Insert | 1,267 / 1,236 | 17.22 / 18.44 |
| AIO | Update | 372 / 382 | 50.30 / 49.02 |
| OCF WT | Point read | 11,450 / 15,903 | 1.25 / 0.58 |
| OCF WT | Whole-heap scan | 96.33 / 110.35 | 64.53 / 47.97 |
| OCF WT | Insert | 1,280 / 1,217 | 13.87 / 20.98 |
| OCF WT | Update | 386 / 409 | 48.80 / 49.15 |

Polling improved OCF point throughput by 38.9% and scans by 14.6%, with
gains in every pair. Plain AIO reads were effectively flat. Keep polling
opt-in: OCF inserts lost 4.9% throughput and their p99 rose. Including the
final checkpoint, OCF inserts took 2.81 / 2.96 s and updates 11.79 / 11.27 s.
These measurements do not cover buffered overwrites or native NVMe.

**Where the time went (service schema 1).** Separate `--modes spdk-service --clients 4
--warmup 2 --seconds 8 --profile-io-every 8 --ipc-root /dev/shm` runs used
the same release service, with a launcher appending `--read-depth 4` and
the selected `--ocf-wt` and `--poll-ipc` flags to `serve` only. These
diagnostics were unpinned, with the runner's default 4 MiB point pool and
`--scan-buffers-mib 8` for scans. They explain costs, not the throughput
comparison above. Mean microseconds per sampled read, threaded / polled:

| Device and workload | Client exchange | Service total | Blobstore | Reactor to IPC |
|---|---:|---:|---:|---:|
| AIO point | 1,219 / 1,213 | 1,155 / 1,161 | 1,119 / 1,144 | 14.65 / 0.87 |
| AIO scan | 1,217 / 1,252 | 1,122 / 1,180 | 1,072 / 1,158 | 25.48 / 0.98 |
| OCF point | 129.96 / 87.84 | 43.79 / 27.55 | 11.47 / 10.65 | 18.35 / 3.40 |
| OCF scan | 99.78 / 74.99 | 38.61 / 29.91 | 11.81 / 12.76 | 11.98 / 0.88 |

For OCF point reads, the service's two payload copies together averaged
0.75 / 0.41 us. The client owner-token check alone averaged 31.55 / 30.96 us.
The check still runs before every send. Client waiting overlaps service
execution; do not sum these columns or attribute the entire exchange change
to a single stage.

##### Retaining client owner-token descriptors

The `spdk_comparison::ipc_client` probe uses the equal-CPU environment
above, with `PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG` instead of the vanilla
install. Use two private patched PG19 installs with identical server
binaries, one with the default extension (control) and the other with
[`retained-token`](storage-service.md#client-owner-checks)
(`PG_SPD_BENCH_TEST_PG_CONFIG`). The probe checks server and extension
hashes. Supply the same release file and OCF-capable SPDK services for
both clients and a new output directory.

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::ipc_client \
  -- --exact --ignored --nocapture
```

On the four-vCPU VM, the initial comparison against `380dcff` used CPUs
`0,2` for PostgreSQL and storage, `3` for pgbench, four clients, 8 MiB
shared buffers and durable writes. SPDK used OCF WT, read depth four and
reactor polling. The middle repetition reversed the client order. All
48 unprofiled windows succeeded (468,480 transactions); all 12 fixtures
reconciled after restart. Medians of three runs, control / retained:

| Service | Workload | TPS | p99 ms |
|---|---|---:|---:|
| File | Point read | 18,405 / 19,932 | 0.588 / 0.528 |
| File | Whole-heap scan | 119.13 / 125.43 | 49.04 / 48.72 |
| File | Insert | 1,335 / 1,353 | 13.34 / 14.91 |
| File | Update | 421 / 431 | 38.59 / 37.45 |
| SPDK OCF WT | Point read | 16,527 / 15,946 | 0.544 / 0.582 |
| SPDK OCF WT | Whole-heap scan | 117.18 / 118.97 | 47.54 / 55.22 |
| SPDK OCF WT | Insert | 1,350 / 1,341 | 14.27 / 15.18 |
| SPDK OCF WT | Update | 427 / 442 | 43.54 / 42.98 |

Keep the feature opt-in. File point reads improved in all pairs, but
SPDK point throughput fell 3.5% at the median and scan tails varied
(one retained SPDK run reached 123.84 ms p99). For 32,768 SPDK point
transactions, median PostgreSQL CPU time fell from 2.24 to 2.13 s while
service CPU rose from 1.52 to 1.78 s. A faster client probe does not
guarantee a faster workload under a shared CPU budget.

Separate unpinned release diagnostics with the final feature switch used
`--clients 4 --warmup 1 --seconds 5 --ipc-root /dev/shm --profile-io-every 8`.
For SPDK point reads (4 MiB pool, same OCF and polling settings), mean
pre-send token time fell from 28.11 to 10.43 us and exchange time from
83.90 to 64.74 us. For file scans (`--scan-buffers-mib 8`), token time
fell from 17.83 to 5.05 us and exchange time from 91.06 to 77.85 us.
All 39,807 sampled reads completed with one pre-send token and one
server-ID check each. A separate Linux syscall trace showed six calls
per steady remote probe (three path stats, one positional read and two
lock queries) instead of 13, with no per-probe opens or closes.

##### Yielding an idle SPDK reactor

Use the same two patched installs as `ipc_client` above, a single OCF-capable
release service, and a fresh output directory. No file service is needed.
`ocf-control` uses the default client and `spdk-ocf-wt` uses `retained-token`.
Both run `--ocf-wt --read-depth 4` with either `--poll-ipc` or
`--poll-ipc-yield`. The middle repetition reverses both orders.

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::idle_yield \
  -- --exact --ignored --nocapture
```

The comparison reads `/proc/PID/task/PID/schedstat` outside the hot path
at the start and end of each window, including the final checkpoint for
writes. `rows.json` records the main reactor thread's `reactor_schedstat`
deltas: CPU runtime (`runtime_ns`), time runnable but waiting for a CPU
(`runnable_ns`), and timeslices. These measure scheduling, **not** useful
I/O time, idle polls, or calls to `sched_yield`. The new probe requires
Linux scheduler accounting; other comparisons report `null` when the file
is unavailable or the arm has no SPDK reactor.

With the same four-client 8 MiB fixed work, server CPUs `0,2`, reactor on
`0`, pgbench on `3`, durable writes and profiling off, all 48 windows
succeeded (468,480 transactions) and all 12 restarts reconciled. Medians
of three runs, continuous polling / yielding only when idle:

| Client | Workload | TPS | p99 ms |
|---|---|---:|---:|
| Default | Point read | 16,235 / 17,593 | 0.563 / 0.519 |
| Default | Whole-heap scan | 113.14 / 130.58 | 46.47 / 45.34 |
| Default | Insert | 1,378 / 1,332 | 11.23 / 15.24 |
| Default | Update | 439 / 430 | 44.90 / 43.14 |
| Retained | Point read | 15,665 / 17,768 | 0.588 / 0.552 |
| Retained | Whole-heap scan | 124.99 / 150.72 | 43.02 / 41.61 |
| Retained | Insert | 1,362 / 1,347 | 12.47 / 12.42 |
| Retained | Update | 440 / 440 | 43.13 / 44.80 |

For retained-client point reads, yielding reduced median reactor runtime
from 1.818 to 1.422 s while runnable delay rose from 0.317 to 0.437 s.
All point windows routed 17,711 to 17,972 single-page reads for 32,768
transactions. Runtime plus runnable delay accounted for essentially the
whole point window. This supports CPU contention as a factor, not a claim
that each transfer needs less work. Scans did not route identical numbers
of pages: concurrent scans can share PostgreSQL buffers. Both read workloads
improved in every pair; writes did not. These results are for sharing a CPU,
not a dedicated reactor core or native NVMe.

##### Mixed SPDK I/O vs upstream

Use the [equal-CPU environment](#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with a fresh `PG_SPD_BENCH_OUTPUT`, the unmodified upstream and patched
`pg_config` paths, a [`retained-token` extension](storage-service.md#client-owner-checks),
and an OCF-enabled release SPDK service. No file service is needed.

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::mixed_upstream \
  -- --exact --ignored --nocapture
```

The three arms rotate over three repetitions with four clients, 8 MiB
shared buffers, server CPUs `0,2` and pgbench on `3`. Vanilla is a fresh
build of unmodified PG19 `5fb0166`, with no preload. The patched server
`4542357` uses the same GCC flags and assertions. Both SPDK arms use the
same release service from `a735974`, SPDK 26.09 file-backed AIO with
`--ocf-wt --io-depth 4` and `pg_spd.checkpoint_writes=on`. Unlike the
earlier durable `--read-depth` probes, disjoint buffered overwrites can
overlap reads. `rows.json` reports `io_depth`, not `read_depth`, for these
arms. WAL, synchronous commit, checksums, fsync and full-page writes stay on.

All 351,360 transactions succeeded across 36 windows; all nine restarts
reconciled. The twelve SPDK write windows each recorded one final
`checkpoint_sync`. Medians of three runs; TPS excludes the final checkpoint.
Latency columns are vanilla / continuous polling / idle yielding.

| Workload | Vanilla TPS | `--poll-ipc` TPS | `--poll-ipc-yield` TPS | Yield / vanilla | p99 ms |
|---|---:|---:|---:|---:|---:|
| Point read | 52,329 | 15,703 | 18,831 | 36.0% | 0.143 / 0.626 / 0.533 |
| Whole-heap scan | 355.13 | 117.83 | 151.27 | 42.6% | 16.28 / 44.11 / 40.74 |
| Insert | 1,485 | 1,356 | 1,309 | 88.2% | 4.67 / 13.04 / 18.91 |
| Update | 1,153 | 937 | 968 | 84.0% | 26.33 / 16.54 / 17.02 |

Yielding improved point reads by 19.9% and scans by 28.4% over continuous
polling. Inserts slowed in all pairs. Keep the outliers: all four clients
had overlapping 1.20-1.22 s transactions in the third yielding insert run
(695 TPS), and overlapping 427-598 ms transactions in the first continuous
polling update run (778 TPS). The causes were not established.

Including the final checkpoint, inserts took 2.145 / 2.414 / 2.509 s and
updates took 3.116 / 4.528 / 4.364 s. For updates, yielding thus reached
**71.4% of vanilla end-to-end throughput**, not 84.0%. Median final
checkpoint duration was 0.435 / 1.175 / 1.156 s. PostgreSQL reported
213 / 1,149 / 1,130 ms of checkpoint write time versus 185 / 4 / 5 ms
of sync time. These are PostgreSQL phases, not device timings. See also
the [separate 4 MiB in-workload checkpoint test](#mixed-spdk-writes-vs-upstream-during-checkpoints).

##### Native PostgreSQL direct I/O vs SPDK

These Linux probes use the [equal-CPU setup](#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with `PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG` pointing to unmodified PostgreSQL,
`PG_SPD_BENCH_TEST_PG_CONFIG` to the patched install with `retained-token`,
and `PG_SPD_BENCH_TEST_SERVICE` to one OCF-enabled release SPDK binary.
Use a disk-backed `PGRX_HOME` and `PG_SPD_BENCH_WORK`. No file service
is needed. Run separately, with a fresh `PG_SPD_BENCH_OUTPUT` for the first:

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::direct_io \
  -- --exact --ignored --nocapture

cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
  checkpoint_writes::updates::compare_direct_io -- --exact --ignored --nocapture
```

The native arms use the same upstream PG19 `5fb0166` build without an
extension. Only the direct arm sets `debug_io_direct='data'`, a developer
setting affecting native relation files (including catalogs), not WAL.
This is independent of `io_method=sync`, which is common to all arms.
The SPDK arms use patched PG19 `4542357` and release code at `2dbc1e2`,
`--io-depth 4 --poll-ipc-yield`, and `pg_spd.checkpoint_writes=on`.
Only the cached arm adds `--ocf-wt` (64 MiB RAM, write-through).
SPDK 26.09 bypasses the Linux page cache for the routed AIO image, not
PostgreSQL's other files. All arms retain PostgreSQL shared buffers,
buffered WAL, synchronous commit, fsync, checksums and full-page writes.

Each fixture saves `data-io.json` before timing. The probe checks the
running GUC and reads `/proc/PID/fdinfo` for the actual accounts heap or
SPDK image. All 28 fixtures passed: native flags were `02100002` buffered
and `02140002` direct. SPDK had `0140002` on the direct descriptor and
`02504002` on its separate buffered lock descriptor. See the earlier
[submission trace](#does-the-linux-page-cache-explain-the-scan-gap)
for the distinction between those image descriptors.

**Fixed work, 8 MiB shared buffers.** Four clients, server CPUs `0,2`,
pgbench on `3`, four rotations so every arm runs in every position.
All 64 windows (624,640 transactions) succeeded and all 16 restarts
reconciled. Each cell is median TPS / median per-run p99 in milliseconds.
Write TPS excludes the separately timed final checkpoint.

| Workload | PG buffered | PG direct | SPDK AIO | SPDK AIO + OCF |
|---|---:|---:|---:|---:|
| Point read | 50,402 / 0.152 | 5,557 / 1.670 | 5,502 / 1.509 | 17,615 / 0.551 |
| Whole-heap scan | 346.78 / 15.97 | 15.31 / 392.02 | 15.31 / 397.74 | 147.24 / 42.93 |
| Insert | 1,425 / 5.28 | 1,423 / 6.73 | 1,321 / 16.60 | 1,335 / 14.01 |
| Update | 1,089 / 26.10 | 794 / 11.05 | 831 / 17.51 | 964 / 15.02 |

Against native direct I/O, uncached SPDK was 1.0% slower on point reads
and effectively tied on scans. That is throughput parity, not CPU parity:
for 32,768 point reads, median sampled PostgreSQL plus service CPU was
8.30 s for SPDK AIO versus 1.90 s for native direct. For 128 scans it was
9.37 vs 1.04 s. Polling consumes CPU while waiting for I/O. With OCF,
the kernel charged zero storage read bytes to the service in all measured
point and scan windows, versus medians of 139.6 and 196.9 MiB without OCF.
Neither the scan work nor the cache hits imply identical physical reads.

| Median elapsed seconds | PG buffered | PG direct | SPDK AIO | SPDK AIO + OCF |
|---|---:|---:|---:|---:|
| 3,072 inserts incl. checkpoint | 2.236 | 2.328 | 2.488 | 2.462 |
| 3,072 updates incl. checkpoint | 3.260 | 4.989 | 4.981 | 4.431 |
| Final update checkpoint alone | 0.426 | 1.091 | 1.262 | 1.253 |

Plain SPDK's 4.7% foreground update advantage over native direct nearly
disappeared including checkpoint time. With OCF, end-to-end update
throughput was 12.6% higher than native direct, still below buffered PG.

**Updates across checkpoints, 4 MiB shared buffers.** The second probe
uses the unpinned [checkpoint workload](#mixed-spdk-writes-vs-upstream-during-checkpoints),
four clients and three rotations. All 36,864 transactions, 36 in-workload
checkpoints and 12 restart reconciliations passed. Each SPDK in-workload
checkpoint recorded one service barrier.

| Median of three runs | TPS | p99 ms | Elapsed incl. final checkpoint s |
|---|---:|---:|---:|
| PG buffered | 891 | 44.50 | 3.791 |
| PG direct | 596 | 15.49 | 5.510 |
| SPDK AIO | 609 | 22.42 | 5.466 |
| SPDK AIO + OCF | 753 | 21.19 | 4.472 |

Do not infer a sustained-update win for plain SPDK from this small
difference. Native direct ranged from 329 to 655 TPS. Its second run had
a 2.74 s final checkpoint; plain SPDK's first had a 2.62 s one. Both
outliers are included. These are warm, file-backed VM measurements, not
a test of native NVMe or a recommendation to enable direct I/O by default.

##### Queued SPDK writes

Compare `--io-depth 4` (wait for completion) against
[`--queue-writes`](storage-service.md#spdk-file-backed-service) (reply on
successful single-page submission) on plain AIO and OCF write-through.
All arms use `--poll-ipc-yield`, `pg_spd.checkpoint_writes=on`, and the
same release service. Use the equal-CPU environment with the patched
PG19 `pg_config`, an OCF-enabled service and a fresh output directory.
Neither probe needs an upstream install. Run the second probe unpinned
with a disk-backed `PGRX_HOME`.

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::queued_writes \
  -- --exact --ignored --nocapture

cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
  checkpoint_writes::updates::compare_queued_writes -- --exact --ignored --nocapture
```

**Fixed work.** Four clients, 8 MiB shared buffers, retained-token client,
SPDK 26.09 on ext4, CPUs `0,2` for server processes and `3` for pgbench.
Each cell is the median of four rotations, completion / queued. All
624,640 measured transactions succeeded, all 16 restarted fixtures
reconciled and each write window recorded one final service barrier.

| Workload | AIO TPS | OCF WT TPS | AIO elapsed s | OCF WT elapsed s |
|---|---:|---:|---:|---:|
| Point read | 5,495 / 5,519 | 18,015 / 17,749 | 5.985 / 5.956 | 1.844 / 1.864 |
| Whole-heap scan | 15.21 / 15.13 | 148.01 / 145.70 | 8.437 / 8.493 | 0.889 / 0.900 |
| Insert | 1,366 / 1,348 | 1,349 / 1,363 | 2.400 / 2.358 | 2.439 / 2.329 |
| Update | 842 / 866 | 981 / 1,050 | 4.813 / 3.978 | 4.310 / 3.362 |

TPS excludes the final checkpoint; elapsed time includes it. The final
update checkpoint fell from 1.183 to 0.397 s on AIO and 1.179 to 0.413 s
on OCF WT. All eight pairs improved, even though median checkpointer
write calls increased slightly. Median end-to-end update time fell by
17.4% and 22.0% respectively. Read-only TPS moved by less than 2%.

**During checkpoints.** Three rotations with four clients, 4 MiB shared
buffers, 3,072 updates and three in-workload checkpoints per case.
All 36,864 transactions and 36 in-workload checkpoints succeeded. Every
checkpoint included checkpointer writes and exactly one service barrier;
all 12 post-restart balance digests matched.

| Device | TPS | p99 ms | Three checkpoints combined s | Elapsed incl. final checkpoint s |
|---|---:|---:|---:|---:|
| AIO | 623 / 647 | 23.37 / 20.32 | 2.216 / 1.499 | 5.344 / 4.908 |
| OCF WT | 796 / 842 | 20.15 / 21.56 | 2.064 / 1.245 | 4.179 / 3.850 |

The queue shortened checkpoints but did not improve every latency
percentile. It remains opt-in. These tests check process recovery and
file-backed performance, not power-loss safety or native NVMe.

#### Isolating transport with a matched request replay

The Linux replay compares the complete iceoryx2 data path with a bounded
in-process request channel, not with native PostgreSQL `md`. Capture one
four-client, 3,072-transaction update case using the release binaries and
`PG_SPD_BENCH_TEST_PG_CONFIG` / `PG_SPD_BENCH_TEST_SERVICE` above:

```sh
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::capture_replay_input -- --exact --ignored --nocapture

# Substitute the capture directory printed by the first command.
PG_SPD_REPLAY_INPUT="<capture-directory>/buffered-4-1/replay-input.json" \
PG_SPD_REPLAY_OUTPUT="$PGRX_HOME/bench-results/transport-replay" \
TMPDIR="$PGRX_HOME" cargo test --release --locked -p pg_spd_io --lib \
    coordinator::replay::compare_transports -- --exact --ignored --nocapture
```

Use a new output directory and disk-backed `TMPDIR` with at least 1 GiB free.
The capture includes only headers, not PostgreSQL page contents. The replay
initializes a single clean seed store by applying the captured setup geometry
operations with zero-filled pages, then uses a fresh offline copy for each
case. Measured request IDs are replaced with global ordinals for order and
reply checking. Writes use a distinct deterministic pattern for each page
and request. A separate model checks reply identity, status, counts and every
returned byte. After an additional final `Sync` and service shutdown, every
live fork is reopened and its logical length and contents checked.

Both arms use the same release test executable, request/response codec,
validation, admission order, scheduler, two file workers, buffered overwrites
and durability barriers. Both run the coordinator's normal event loop and
housekeeping. The iceoryx2 drivers run in a separate process, including
normal liveness checks, shared-memory loans, notifications and `EventWait`.
The control drivers run in the coordinator process, using a bounded Rust
channel, eventfd wakeup and a reply channel. It still encodes/decodes the
frames and wakes workers. One connected driver thread per captured requester
issues at most one outstanding request; setup/teardown are outside timing.

To keep admission concurrency equal, group consecutive requests only when
they coexisted in the capture. The driver drains each batch; a test-only
admission gate releases a complete batch in captured order to the coordinator.
The run rejects differences in actual admission-depth histograms, cumulative
work or expected results. This preserves order, sizes and real overlap within
batches, **not** PostgreSQL interarrival timing or all cross-batch overlap.
One captured stream had 6,906 requests from seven requester IDs (four SQL
clients plus other backends): 3,413 reads, 3,202 buffered writes, 48
zero-extends, three checkpoint syncs and 240 other requests. Admissions at
depths 1 through 5 were 5,046/1,443/339/65/13 originally and
5,325/1,263/253/56/9 in **every** replay arm.

Six pairs ran sequentially on local ext4, alternating which transport went
first. `summary.json` records capture and binary hashes, process placement,
depth histograms and per-arm metrics. Medians over six runs:

| Same request stream | Cross-process iceoryx2 | In-process queue |
| --- | ---: | ---: |
| Request phase wall time | 1.890 s | 1.644 s |
| Storage requests/s (not SQL TPS) | 3,655 | 4,200 |
| Wall time including final sync | 1.965 s | 1.719 s |
| Mean read exchange | 713 us | 648 us |
| Mean buffered write exchange | 387 us | 334 us |

The in-process arm finished faster in **all six pairs**. The median paired
saving was **0.241 s (12.9%)** in the request phase, range 0.212-0.397 s;
including final sync it was **0.243 s (12.5%)**. This measures replacing the
whole transport/wakeup path under the matched schedule, not pure message
transit or an IPC fraction of the SQL throughput gap. Both arms include file
syncs, queueing, scheduling and driver overhead. Neither executes SQL, WAL
commit waits, PostgreSQL's `PgWait`, or original client think time. Keep the
uninstrumented pgbench policy comparison as the application-level result.

##### Which file-service requests could overlap?

Analyze the original four-client update capture without starting a service
or replaying any I/O:

```sh
PG_SPD_REPLAY_INPUT="<capture-directory>/buffered-4-1/replay-input.json" \
    cargo test --locked -p pg_spd_io --lib \
    coordinator::replay::overlap::analyze_admissions -- --exact --ignored --nocapture
```

The [diagnostic](../crates/io/src/coordinator/replay/overlap.rs) uses the
validated replay plan but counts **original admissions**, not replay batches
or request pairs. It excludes setup, non-page arrivals and the synthetic
final `Sync`. Each read or overwrite is compared with **all** earlier
requests that had not yet received a reply. The first pending non-page
request in admission order takes precedence, matching the default scheduler's
ordering boundary. Otherwise, same-fork durable writes remain exclusive,
overlapping ranges with a write conflict, and reads may share any range.
Among disjoint candidates a write/write pair takes precedence over a mixed
pair, then read/read. `one_predecessor` counts arrivals with exactly one
earlier outstanding request, not the number of workers in use.

Two successful buffered update captures (3,072 transactions each, SHA-256
prefixes `fb44731a40ff` and `8dbab0af8ebd`) contained 13,197 page requests.
9,607 arrived alone. Of the 3,590 with earlier outstanding work:

| Earlier work at admission | Capture 1 | Capture 2 | Total |
| --- | ---: | ---: | ---: |
| Other forks only, already eligible for overlap | 456 | 481 | 937 |
| Same fork, reads only on that fork | 443 | 439 | 882 |
| Same fork, disjoint read and buffered write | 421 | 451 | 872 |
| Same fork, disjoint buffered writes | 316 | 258 | 574 |
| Conflicting page range or same-fork durable write | 0 | 0 | 0 |
| Growth / Sync / other non-page boundary | 130 / 8 / 16 | 136 / 12 / 23 | 325 |

The current one-ticket-per-fork rule serializes 2,328 potential overlaps
(64.8% of concurrent page admissions, 17.6% of all page admissions).
Of these, 1,862 had just one predecessor. A first experiment could allow
two reads on one fork while retaining exclusive writes and all lifecycle
barriers. The capture does not distinguish queued from running work or
measure elapsed blocking time. Rare growth and sync holds can still dominate
[queue time](#where-update-backends-wait). These counts predict neither a
TPS gain nor the overlap available on the serial SPDK path.

### Runner limits and outputs

Current bounds are 1-4 clients, 1-60 measured seconds, 0-30 warmup seconds,
1-5 repetitions, a permanent scale-1 dataset (or scale 2 for scans only), and 64 MiB of output per
case. Disk preflight reserves space for the fixture and bounded case logs.
PostgreSQL defaults to 4 MiB shared buffers and uses one pgbench worker, prepared queries,
no parallel query or autovacuum, and the durability/checkpoint settings below.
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

## Comparison modes

Run one mode at a time on the same host and storage placement:

| Mode | PostgreSQL and routing | Purpose |
| --- | --- | --- |
| `md` | Patched PostgreSQL, no extension preload, normal md tablespace | Primary baseline |
| `md-preload` | Same binary, extension preloaded, routing disabled | Preload/hook overhead |
| `md-adapter` | Same binary, selected tablespace routed through the md wrapper; `pg_spd.sync_reads=off` | Adapter/counter overhead |
| `file-service` | Same binary, selected tablespace served by `pg_spd_io` | Complete current implementation |
| `spdk-service` | [Opt-in SPDK service](storage-service.md#spdk-file-backed-service) | File-backed AIO only; use the equal-budget comparison for upstream and reactor CPU |

The primary `md` baseline isolates the storage changes but is not an unpatched
upstream build. A separate optional upstream baseline must use the recorded
PostgreSQL base revision, matching configure/compiler options and settings.
Label it explicitly; do not call the patched baseline an upstream measurement.

Keep the SQL, dataset seed, client count, connection protocol, storage device,
filesystem/mount options, WAL placement, and cache preparation identical.
Record all intentional differences. Use `io_method=sync` in the primary
comparison because the service requires it; an md worker-AIO comparison is a
separate experiment, not a replacement baseline.

### Durability is part of the result

All modes keep checksums, `fsync=on`, `full_page_writes=on`,
`synchronous_commit=on`, `wal_level=replica`, and `max_wal_senders=0`.
WAL remains on ordinary local storage.

Matching these settings does not make the page-write policies equivalent.
The file service synchronizes mutations before acknowledging them, including
prepared existing-page writes; md normally defers relation-file durability to
checkpoint processing. This is stronger page-write behavior, not stronger SQL
commit semantics than PostgreSQL's WAL-based guarantees. Do not disable service
barriers to make a chart look comparable.

Report transaction-phase performance and the time/bytes needed for a final
`CHECKPOINT` separately. Also report elapsed transaction-plus-final-checkpoint
time for write runs. Neither short transactions nor a high TPS number prove
that substantial service page writes occurred. A future equal-policy
microbenchmark can isolate IPC cost without changing production semantics.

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

Use the [documented service startup sequence](storage-service.md#restricted-postgresql-storage-mode).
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

Limits come from the [service defaults](../crates/io/src/lib.rs) and
[transport contract](storage-service.md). Drop/truncate does not reclaim the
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
in the runs above. This is a workload-specific limit, not the file service's
eight-record-per-transaction allowance or a measurement of free blob clusters.

Use the debug/assertion-enabled development PostgreSQL build only for smoke
validation unless clearly labeled. Publish performance results from a separately
prepared optimized PostgreSQL build with recorded configure options and Rust
release binaries. All comparison modes must use matching build profiles.
Do not overwrite another project's installation to prepare those binaries.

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
