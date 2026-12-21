# PostgreSQL 19 with a dedicated storage CPU

**Question.** How close is the current service to unmodified PostgreSQL
when the SPDK reactor polls continuously without taking a CPU away from
PostgreSQL?

**Decision.** Use this comparison for deployments that reserve a CPU for
storage. Keep the [shared-budget run](five-way.md) for the different
question of equal total CPU allocation. Buffered vanilla led every workload
here. At four clients, SPDK OCF reached 81% of its point reads, 76% of scans,
87% of inserts and 94% of updates. Its insert p99 was 13.08 ms versus
4.66 ms, so the throughput gap understates the tail latency gap.

## SQL results

Five rotations at each client count, 200 timed windows, 1,952,000 successful
transactions and 50 post-restart reconciliations. Each configuration ran
in each position once per client count. Cells are **transactions per second
/ transaction p99 in ms**. Both are medians of five runs, not pooled
percentiles, and exclude the final checkpoint.

| Clients | Workload | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 17,632 / 0.084 | 5,041 / 0.480 | 11,781 / 0.149 | 4,314 / 0.565 | 14,393 / 0.119 |
| 1 | Scan | 195.70 / 6.470 | 21.09 / 90.440 | 70.59 / 26.339 | 16.62 / 119.482 | 87.53 / 18.971 |
| 1 | Insert | 773 / 2.872 | 761 / 3.326 | 640 / 9.171 | 647 / 9.173 | 659 / 8.813 |
| 1 | Update | 576 / 4.588 | 414 / 6.245 | 506 / 9.854 | 466 / 9.357 | 519 / 8.979 |
| 4 | Point | 15,149 / 0.456 | 11,000 / 0.814 | 12,027 / 0.611 | 10,503 / 0.917 | 12,211 / 0.634 |
| 4 | Scan | 185.55 / 32.393 | 67.73 / 87.627 | 131.54 / 44.447 | 52.86 / 122.849 | 141.22 / 42.400 |
| 4 | Insert | 1,647 / 4.659 | 1,574 / 6.208 | 1,483 / 12.345 | 1,418 / 11.675 | 1,434 / 13.083 |
| 4 | Update | 1,261 / 8.075 | 772 / 10.219 | 1,137 / 18.957 | 1,080 / 12.630 | 1,181 / 12.196 |

Against **direct** PG at four clients, OCF delivered 11% more points,
2.09 times the scans, 9% fewer inserts and 53% more updates. These are not
uncached device comparisons. Uncached SPDK AIO reached 95% of native direct
points and 78% of direct scans. The file and OCF services recorded zero
storage read bytes in the timed read windows, while uncached AIO recorded
positive reads in every window.

The single-client OCF scan rate was only 45% of buffered PG's. Concurrent
scans can share PostgreSQL buffers. For the same 128 scans, median accounts
heap blocks read fell from 86,604 to 26,039 on OCF but changed from 86,579
to 89,274 on buffered PG. The smaller four-client gap does not imply that
individual SPDK requests became faster.

## Write completion

**Final checkpoint ms / elapsed seconds including checkpoint.** With four
clients the 3,072 OCF updates finished 14.3% later than buffered PG, but
earlier than direct PG. The file service finished slightly earlier than OCF
despite its lower transaction-phase throughput.

| Clients | Workload | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Insert | 32 / 4.014 | 123 / 4.180 | 35 / 4.847 | 53 / 4.825 | 57 / 4.723 |
| 1 | Update | 136 / 5.496 | 1,071 / 8.507 | 181 / 6.287 | 334 / 6.942 | 342 / 6.293 |
| 4 | Insert | 30 / 1.919 | 129 / 2.100 | 38 / 2.124 | 58 / 2.251 | 52 / 2.209 |
| 4 | Update | 165 / 2.621 | 1,071 / 5.071 | 190 / 2.896 | 351 / 3.230 | 367 / 2.997 |

## CPU allocation and use

The VM exposes two physical cores, each with two logical CPUs. Every
postmaster and its backends used CPU `2`. All active storage-service threads
used CPU `0` on the other core, including the SPDK reactor and DPDK interrupt
thread. Single-threaded pgbench ran on `3`, an SMT sibling of `2`. The
runner verified these masks in every fixture. This is process affinity, not
exclusive ownership of the VM's cores.

**PostgreSQL / additional service CPU seconds**, separate medians including
final checkpoints. Vanilla columns show only PostgreSQL. Sampling `/proc`
every 250 ms can miss short-lived processes or the last ticks before exit.

| Clients | Workload | PG buffered | PG direct | File service | SPDK AIO | SPDK OCF WT |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 1.25 | 1.75 | 1.60 / 0.46 | 1.82 / 7.61 | 1.51 / 2.30 |
| 1 | Scan | 0.51 | 0.98 | 0.93 / 0.64 | 1.12 / 7.71 | 0.92 / 1.47 |
| 1 | Insert | 0.25 | 0.26 | 0.28 / 0.03 | 0.29 / 4.37 | 0.30 / 4.29 |
| 1 | Update | 0.89 | 1.00 | 1.08 / 0.16 | 1.12 / 6.71 | 1.05 / 6.06 |
| 4 | Point | 2.04 | 2.38 | 2.55 / 0.41 | 2.28 / 3.14 | 2.56 / 2.70 |
| 4 | Scan | 0.48 | 0.78 | 0.73 / 0.20 | 0.89 / 2.45 | 0.75 / 0.93 |
| 4 | Insert | 0.26 | 0.26 | 0.27 / 0.02 | 0.27 / 2.05 | 0.28 / 1.99 |
| 4 | Update | 1.02 | 1.17 | 1.17 / 0.14 | 1.16 / 3.09 | 1.12 / 2.87 |

Continuous SPDK polling occupied about one logical CPU during reads by
design. At four clients, PostgreSQL itself used 93% of its CPU for buffered
points and 94% for OCF points. This is a constrained backend CPU comparison,
not a measurement of maximum device IOPS.

## Reproduction

Runtime `e27c999`, SPDK 26.09, Rust 1.100.1, GCC 15.2 and ext4. Build vanilla
PG19 `453e5b3` and its patched child `aea9f0b` as in the
[five-way setup](five-way.md#reproduction). Use matching `-O2`, assertions,
debug and injection points. Only the fork enables `--enable-pg-spd`.
Use the four binary paths and fresh work/output paths in the
[benchmark environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux).
Install the release extension with `retained-token,adaptive-poll` and build
both release services with OCF support enabled for SPDK.

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::dedicated_five_way \
  -- --exact --ignored --nocapture
```

Each fresh scale-1 fixture used an 8 MiB buffer pool, a 1,640-page heap,
seed 42, prepared SQL and synchronous reads. The timed work was 32,768
points, 128 serial whole-heap scans, 3,072 inserts and 3,072 `-N` updates.
All arms retained checksums, fsync, full-page writes, synchronous commit
and local WAL. Direct PG used `debug_io_direct=data`. All services used
checkpoint writes and event ID `0` only. Both SPDK modes used
`--queue-writes --poll-ipc`; only OCF added `--ocf-wt`.

Inspect `builds.json`, `rows.json`, `affinity.json`, `events.json` for
services, live descriptor flags in `data-io.json` and the per-window
snapshots. The probe checked the transaction logs, table placement, scan
plan and post-restart balances, history, inserts and matching balance
digests. These short, warm, file-backed runs do not measure native NVMe,
cold storage, crash durability or power-loss behavior.
