# SPDK read and write concurrency

**Question.** Which workloads benefit from more than one outstanding storage operation?

**Decision.** Keep depth one by default. Mixed I/O helped buffered updates, but increasing read depth alone did not consistently help reads.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## SPDK service read depth

Use the same [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
and OCF-linked release service as the [write-through comparison](spdk-page-cache.md#write-through-ocf-with-postgresql-unchanged),
with a fresh `PG_SPD_BENCH_OUTPUT` directory:

```sh
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::read_depth \
  -- --exact --ignored --nocapture
```

This varies only the [service read depth](../storage-service.md#spdk-file-backed-service)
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

## Concurrent SPDK buffered overwrites

With the [SPDK checkpoint setup](checkpoint-writes.md#spdk-updates-across-checkpoints), run:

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

## Mixed SPDK writes vs upstream during checkpoints

Use the [SPDK checkpoint setup](checkpoint-writes.md#spdk-updates-across-checkpoints), an extension built with
[`retained-token`](../storage-service.md#client-owner-checks), and a separate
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

## Mixed SPDK I/O vs upstream

Use the [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with a fresh `PG_SPD_BENCH_OUTPUT`, the unmodified upstream and patched
`pg_config` paths, a [`retained-token` extension](../storage-service.md#client-owner-checks),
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
