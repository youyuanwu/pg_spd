# SPDK IPC polling and CPU contention

**Question.** What do thread handoffs, client liveness checks and reactor scheduling cost?

**Decision.** Keep polling, retained descriptors and idle yielding optional. Gains depend on the workload and CPU placement.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Polling IPC on the SPDK reactor

Using the same [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
and OCF-linked release binary as the [read-depth probe](spdk-concurrency.md#spdk-service-read-depth),
set a fresh `PG_SPD_BENCH_OUTPUT` and run:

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

## Retaining client owner-token descriptors

The `spdk_comparison::ipc_client` probe uses the
[equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux),
with `PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG` instead of the vanilla
install. Use two private patched PG19 installs with identical server
binaries, one with the default extension (control) and the other with
[`retained-token`](../storage-service.md#client-owner-checks)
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

## Yielding an idle SPDK reactor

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
