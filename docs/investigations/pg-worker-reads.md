# PostgreSQL worker-owned service reads

**Question.** Does executing non-FD reads through PostgreSQL 19's I/O workers
close the read gap on file-backed SPDK?

**Decision.** Keep [worker reads](../service/README.md#worker-reads) opt-in.
Workers made progress independently of the issuer, but OCF scans gained only
2.3% and AIO scans lost 2.2%. PostgreSQL requested synchronous execution for
point lookups. A worker handoff cannot overlap those dependent reads.

## SQL results

Four rotations, 64 timed windows, 624,640 successful transactions and 16
post-restart reconciliations. Each cell is **sync / worker**, medians of
four runs. TPS and transaction percentiles exclude the final checkpoint.
CPU sums sampled PostgreSQL (including workers) and service CPU per run,
including the final checkpoint, not pgbench. Percentiles are not pooled.

| Backend / workload | TPS | p95 ms | p99 ms | CPU seconds |
| --- | ---: | ---: | ---: | ---: |
| AIO point | 10,598 / 10,458 | 0.758 / 0.774 | 0.915 / 0.934 | 5.345 / 5.450 |
| AIO scan | 50.83 / 49.72 | 102.380 / 108.469 | 120.025 / 133.284 | 3.400 / 3.440 |
| AIO insert | 1,437 / 1,449 | 3.710 / 3.629 | 10.631 / 11.558 | 2.290 / 2.285 |
| AIO update | 1,059 / 1,063 | 5.792 / 5.924 | 14.966 / 13.489 | 4.215 / 4.220 |
| OCF point | 19,996 / 19,332 | 0.398 / 0.405 | 0.516 / 0.524 | 3.010 / 3.130 |
| OCF scan | 157.23 / 160.81 | 32.351 / 29.082 | 39.558 / 39.097 | 1.530 / 1.500 |
| OCF insert | 1,445 / 1,440 | 3.648 / 3.526 | 13.921 / 15.149 | 2.270 / 2.255 |
| OCF update | 1,143 / 1,150 | 5.232 / 5.235 | 13.351 / 13.099 | 4.035 / 4.015 |

| Write window | Final checkpoint s | Elapsed including checkpoint s |
| --- | ---: | ---: |
| AIO insert | 0.054 / 0.055 | 2.212 / 2.193 |
| AIO update | 0.355 / 0.352 | 3.275 / 3.268 |
| OCF insert | 0.055 / 0.059 | 2.198 / 2.204 |
| OCF update | 0.367 / 0.353 | 3.112 / 3.048 |

Across timed worker-mode scans, 94.9% of AIO and 88.9% of OCF `startreadv`
calls ran on workers. The rest ran locally. Median blocks per scan read
were 3.76 / 3.74 on AIO and 3.68 / 3.43 on OCF. All point-read windows
had zero worker calls. For every window the `worker_readv` and `sync_readv`
counter deltas summed to `startreadv`, and the `fd` delta was zero.
These are dispatch counts, not simultaneous device transfers.

Each worker uses one ordinary PostgreSQL-aware IPC client. This does **not**
measure the [standalone single-port pipeline](read-pipeline.md). The worker
setting also changes how PostgreSQL handles ordinary md reads. Four short
rotations cannot establish that the small differences are stable. In
particular, direct AIO throughput here differed materially from the
[older run](spdk-direct-io.md); do not divide these results by a historical
vanilla baseline. This experiment did not run vanilla or native NVMe.

## Reproduction

Use PostgreSQL fork `89efbe0` (smgr API 4), matching headers and extension,
and the [equal-CPU setup](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux).
Build the release extension with `retained-token,adaptive-poll` and the
release SPDK 26.09 service with `ocf`. Set `PG_SPD_BENCH_TEST_PG_CONFIG`,
`PG_SPD_BENCH_TEST_SERVICE`, `PG_SPD_BENCH_WORK` and a fresh `PG_SPD_BENCH_OUTPUT`.
No upstream installation is needed.

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::worker_reads \
  -- --exact --ignored --nocapture
```

Four clients, scale 1, 8 MiB shared buffers, ext4, IPC in `/dev/shm`.
Each fresh fixture runs 32,768 point transactions, 128 whole-heap scans,
3,072 inserts and 3,072 updates. All arms use 16 client slots,
`--queue-writes --poll-ipc-yield` and `pg_spd.checkpoint_writes=on`.
OCF arms add `--ocf-wt`. Worker arms set `io_method=worker` and
`pg_spd.worker_reads=on` together. Worker limits were 2 to 8,
`effective_io_concurrency=16` and `io_combine_limit=16` pages. See
`rows.json`, `settings.json` and window `stats-before.json` / `stats-after.json`.

## Progress and failures

With matching installed PG19 and injection points, run the file-service
cases below. Repeat with `PG_SPD_TEST_SPDK_SERVICE` set to a service wrapper
adding `--ocf-wt --queue-writes --poll-ipc-yield` to `serve` only.

```sh
cargo test --locked --release -p pg_spd_e2e --test smgr \
  ipc_wait::worker_read -- --ignored --test-threads=1
```

The test limits requests to one page to expose multiple handles; the SQL
benchmark does not. Initially the worker wakeup heuristic could leave both
reads submitted behind a single paused worker. External reads now wake an
idle peer when more work is queued. The test observes a later handle reach
shared completion first, stops the issuer, and verifies that another backend
waiting on the earlier page gets correct data before the issuer resumes.
Other checks cover forced local execution, cancellation, live IPC timeout,
owner death and fencing, worker ERROR, checksum failure and repair, and
WAL replay. They do not simulate every possible worker crash or queue
saturation pattern.
