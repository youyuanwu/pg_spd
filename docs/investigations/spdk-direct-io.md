# Direct I/O on PostgreSQL and SPDK

**Question.** How does file-backed SPDK compare when native PostgreSQL also bypasses the Linux page cache?

**Decision.** Use direct I/O as a control, not the default baseline. Compare CPU time as well as throughput.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Native PostgreSQL direct I/O vs SPDK

These Linux probes use the [equal-CPU setup](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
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
[submission trace](spdk-page-cache.md#does-the-linux-page-cache-explain-the-scan-gap)
for the distinction between those image descriptors.

### Fixed-work results

Four clients, 8 MiB shared buffers, server CPUs `0,2`,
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

### Updates across checkpoints

With 4 MiB shared buffers, the second probe
uses the unpinned [checkpoint workload](spdk-concurrency.md#mixed-spdk-writes-vs-upstream-during-checkpoints),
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
