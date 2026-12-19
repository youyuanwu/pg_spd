# Benchmark profiling

Use the [release setup](README.md#run-the-initial-smoke-milestone) before
collecting timings. Keep the main throughput comparison uninstrumented.

## Connection and transaction attribution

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

## Optional steady-state profiling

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
  For [adaptive reads](../service/ipc.md#request-and-reply-notifications)
  on polling servers, `notification` records zero elapsed time and
  `response_poll` includes the bounded spin. Server-to-client reply
  notifications are still sent.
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
  [OpenTelemetry](../service/telemetry.md#opentelemetry) `blobstore.read` and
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

## OpenTelemetry overhead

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
