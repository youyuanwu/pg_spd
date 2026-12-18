# Asynchronous buffered writes on SPDK

**Question.** Can a single checkpointer overlap writes without changing PostgreSQL?

**Decision.** Keep the four-slot queue opt-in. It shortened checkpoints but did not improve every latency percentile.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Queued SPDK writes

Compare `--io-depth 4` (wait for completion) against
[`--queue-writes`](../storage-service.md#spdk-file-backed-service) (reply on
successful single-page submission) on plain AIO and OCF write-through.
All arms use `--poll-ipc-yield`, `pg_spd.checkpoint_writes=on`, and the
same release service. Use the [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with the patched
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

### Fixed-work results

Four clients, 8 MiB shared buffers, retained-token client,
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

### Updates across checkpoints

Three rotations with four clients, 4 MiB shared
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
