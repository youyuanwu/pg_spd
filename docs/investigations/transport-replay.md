# Transport overhead and request overlap

**Question.** How much does changing the transport save for the same captured file-service requests?

**Decision.** Keep the in-process queue as a diagnostic control only. Its replay savings are not SQL speedups.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Isolating transport with a matched request replay

The Linux replay compares the complete iceoryx2 data path with a bounded
in-process request channel, not with native PostgreSQL `md`. Capture one
four-client, 3,072-transaction update case using the release binaries and
`PG_SPD_BENCH_TEST_PG_CONFIG` / `PG_SPD_BENCH_TEST_SERVICE` from the
[file-service checkpoint probe](checkpoint-writes.md#what-a-postgresql-checkpoint-actually-sends):

```sh
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::capture_replay_input -- --exact --ignored --nocapture

# Substitute the capture directory printed by the first command.
PG_SPD_REPLAY_INPUT="<capture-directory>/buffered-4-1/replay-input.json" \
PG_SPD_REPLAY_OUTPUT="$PGRX_HOME/bench-results/transport-replay" \
TMPDIR="$PGRX_HOME" cargo test --release --locked -p pg_spd_service_file --lib \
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

### Results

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

### Which file-service requests could overlap?

Analyze the original four-client update capture without starting a service
or replaying any I/O:

```sh
PG_SPD_REPLAY_INPUT="<capture-directory>/buffered-4-1/replay-input.json" \
    cargo test --locked -p pg_spd_service_file --lib \
    coordinator::replay::overlap::analyze_admissions -- --exact --ignored --nocapture
```

The [diagnostic](../../crates/service-file/src/coordinator/replay/overlap.rs) uses the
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
[queue time](update-contention.md#where-update-backends-wait). These counts predict neither a
TPS gain nor the overlap available on the serial SPDK path.
