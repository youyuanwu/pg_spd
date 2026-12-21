# Single-ID event service

**Question.** Can we reduce the [notification drain cost](response-polling.md)
without deferring drains, dropping events or changing how clients wait?

**Decision.** Set the maximum event ID to `0` when building `pg_spd/events`.
The protocol targets listeners by name and calls `notify()` with the default
ID `0`. Neither peer sends another ID. This changes the size of the listener's
event counters, not the number of clients, messages or in-flight requests.

## Why the drain was expensive

The pinned iceoryx2 0.10.1 IPC event backend uses a Unix datagram trigger
and a shared counting bit set. Its default maximum ID is 255, inclusive.
`try_wait` empties the notification buffer, resets the notification state
and calls `reset_all`, which atomically swaps **every counter** to zero,
even when no events arrived. The [event builder](../../crates/protocol/src/shm.rs)
now requests one counter instead of 256. No drain or server notification
was removed. In particular, the pipeline still drains before scanning all
pending responses, so a later reply can wake the next wait.

The maximum is set when the service is created. Opening an existing
service requests a minimum supported ID range, not a resize. The SQL
comparison used the same unmodified client with both service builds.
A separate probe opened both capacities with the updated code, checked
targeted request/reply delivery and verified that eight consecutive
notifications of ID `0` drained with count eight.

## Measurements

An isolated same-process listener probe on CPU `2` alternated two orders
of the two capacities. Medians of four runs per capacity, each with 20,000
empty drains and 20,000 notify/drain pairs, microseconds per call:

| Operation | 256 IDs | 1 ID |
| --- | ---: | ---: |
| Empty drain | 2.075 | 0.471 |
| Drain after notification | 2.058 | 0.502 |
| Notify | 0.669 | 0.683 |

This removes about 1.6 us per drain, not per SQL transaction. A read that
blocks can drain more than once. A separate private [timing build](response-polling.md#reproduction-and-limits)
measured the following mean microseconds **per routed read**, including all
drains in the exchange. Each cell is **256 IDs / 1 ID**:

| Clients | Workload | Event drain | Response poll | Host wait |
| ---: | --- | ---: | ---: | ---: |
| 1 | Point | 3.27 / 1.56 | 12.15 / 10.60 | 2.54 / 1.59 |
| 1 | Scan | 4.82 / 1.75 | 10.87 / 7.89 | 21.93 / 21.25 |
| 4 | Point | 3.61 / 1.98 | 12.90 / 11.14 | 7.02 / 6.63 |
| 4 | Scan | 4.96 / 3.35 | 11.69 / 11.64 | 72.86 / 106.15 |

Drain time is part of response polling, not an additional cost. The
four-client scan diagnostic saw longer host waits despite cheaper drains.
The separate standard profile instead measured 75.40 / 74.23 us of host
wait. Neither single diagnostic pass establishes a scan latency trend.

## Fixed-work PostgreSQL results

Four unprofiled pairs per client count, reversing order each pair. Medians
of per-run throughput and transaction p99, excluding final checkpoints.
The last column counts pairs where the single-ID service had higher throughput.

| Clients | Workload | Transactions/s, 256 IDs / 1 ID | p99 ms, 256 IDs / 1 ID | Faster pairs |
| ---: | --- | ---: | ---: | ---: |
| 1 | Point | 14,181 / 14,490 | 0.124 / 0.117 | 4/4 |
| 1 | Scan | 83.75 / 85.25 | 20.023 / 19.183 | 4/4 |
| 1 | Insert | 652 / 658 | 8.848 / 8.933 | 3/4 |
| 1 | Update | 532 / 532 | 8.831 / 8.895 | 2/4 |
| 4 | Point | 11,987 / 12,222 | 0.653 / 0.643 | 4/4 |
| 4 | Scan | 138.78 / 141.69 | 43.583 / 43.886 | 3/4 |
| 4 | Insert | 1,422 / 1,435 | 15.568 / 11.977 | 2/4 |
| 4 | Update | 1,166 / 1,176 | 13.877 / 13.987 | 2/4 |

Point throughput rose 2.2% at one client and 2.0% at four. The four-client
scan median rose 2.1%, but one pair lost 17.2%. Write throughput differences
were under 1% by median. These are short, warm, file-backed OCF comparisons
on a VM, not a guarantee of a speedup on other systems.

## Reproduction

Use the [isolated-reactor setup](owner-checks.md#reproduction) with one
patched PG19 `aea9f0b` installation and a release extension built with
`retained-token,adaptive-poll`. Set `PG_SPD_BENCH_TEST_PG_CONFIG` to that
installation. No control PG installation is needed. Build the two
`pg_spd_service_spdk` executables in release mode with `ocf`:

- `PG_SPD_BENCH_TEST_CONTROL_SERVICE`: `7699504` (default maximum ID 255).
- `PG_SPD_BENCH_TEST_SERVICE`: the single-ID build (maximum ID 0).

Use a short disk-backed `PG_SPD_BENCH_WORK` and a new `PG_SPD_BENCH_OUTPUT`
for each run. Run the first selector twice for four pairs, then the second
once for the standard profile.

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::event_drain \
  -- --exact --ignored --nocapture

PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::event_drain_profile \
  -- --exact --ignored --nocapture
```

The selectors check distinct service hashes and the live event maximum
in each fresh namespace (`events.json`). SPDK 26.09 polls CPU `0` with
`--queue-writes --poll-ipc --ocf-wt`, PostgreSQL uses CPU `2`, and pgbench
uses its SMT sibling `3`. Both arms use the same [fixed work](five-way.md#reproduction)
and checkpoint durability. The two throughput runs, standard profile and
extra diagnostic pass completed 96 windows, 936,960 transactions and 24
post-restart reconciliations. The microbenchmark and per-stage timers were
private diagnostics, not additional runtime options.
