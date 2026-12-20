# OCF sizing across working sets

**Question.** Does increasing the write-through cache help both sequential
scans and random point reads as the heap grows?

**Decision.** Keep `--ocf-wt` at 64 MiB by default and allow
[`--ocf-cache-mib 64..80`](../service/spdk.md) on `serve`. At scale 2,
72 MiB eliminated timed backing reads and 80 MiB provided no clear
additional gain. At scale 4, 80 MiB improved point throughput by 40%
over 64 MiB, but scans still passed almost entirely through to AIO.
Choose a size based on measured access patterns, not just heap size.

## SQL results

Single client, fixed 8 MiB PostgreSQL pool. Cells show **transactions/s
/ transaction p99 ms**, separate medians of three runs. A scan transaction
aggregates the whole accounts heap. With only 64 scan transactions per
window, its nearest-rank p99 is the maximum; do not read small tail
differences as stable effects.

| Heap | Workload | 64 MiB | 72 MiB | 80 MiB |
| --- | --- | ---: | ---: | ---: |
| 12.81 MiB | Scan | 83.84 / 19.920 | 84.25 / 19.559 | 83.47 / 20.694 |
| 12.81 MiB | Point | 13,547.10 / 0.147 | 14,227.19 / 0.119 | 14,534.13 / 0.113 |
| 25.62 MiB | Scan | 5.44 / 245.339 | 29.10 / 44.498 | 29.12 / 44.592 |
| 25.62 MiB | Point | 8,229.34 / 0.448 | 12,541.70 / 0.134 | 12,528.24 / 0.131 |
| 51.23 MiB | Scan | 2.36 / 528.209 | 2.43 / 453.606 | 2.35 / 497.327 |
| 51.23 MiB | Point | 3,116.11 / 0.788 | 3,658.46 / 0.743 | 4,377.48 / 0.712 |

At each scale PostgreSQL sent nearly identical read volumes across cache
sizes. Bulk pages read per 64 scans ranged from 45,456 to 45,458 at
scale 1, 150,352 to 150,357 at scale 2 and 360,208 to 360,219 at scale 4.
At scale 1 all timed reads hit OCF; the modest point-rate differences
cannot be explained by eliminating backing reads. Do not compare absolute
rates to the [16 MiB pool experiment](large-scans.md) as a speedup.

## Device capacity and read paths

With 4 KiB cache lines, the 64, 72 and 80 MiB devices provided 28.375,
36.375 and 44.125 MiB of usable space respectively. The runner checks that
the sum of live occupied and free lines plus logged device metadata equals
the requested size. A nominally fitting heap can still see pass-through:
other objects use the device and OCF can bypass admission. The counters
do not identify the specific policy responsible.

Median **OCF full read hits / pass-through**, percent of read requests
at the bdev. The remainder are full or partial misses. These are not
PostgreSQL shared-buffer hits.

| Scale | Workload | 64 MiB | 72 MiB | 80 MiB |
| ---: | --- | ---: | ---: | ---: |
| 1 | Both | 100 / 0 | 100 / 0 | 100 / 0 |
| 2 | Scan | 0.53 / 99.47 | 100 / 0 | 100 / 0 |
| 2 | Point | 87.32 / 3.17 | 100 / 0 | 100 / 0 |
| 4 | Scan | 0.18 / 99.78 | 0.18 / 99.78 | 0.18 / 99.78 |
| 4 | Point | 49.52 / 1.93 | 61.56 / 1.93 | 71.88 / 1.93 |

Use `bdev_ocf_get_stats` counter deltas in each workload's `stats-before.json`
and `stats-after.json`: divide `rd_hits` and `rd_pt` by `rd_total + rd_pt`.
OCF core-volume read bytes matched Linux service `read_bytes` in all 54
windows. At scale 4 the median backing traffic per point window fell from
48.41 to 26.97 MiB, while each scan window still read about 2,812 MiB.
All windows had zero OCF errors and no dirty lines at either boundary.
This is a warm, file-backed AIO comparison, not a power-loss or NVMe test.

## Reproduction

Use the patched PG19 `aea9f0b` build, release extension with
`retained-token,adaptive-poll`, and SPDK 26.09 as in the
[dedicated setup](dedicated-five-way.md#reproduction). Set
`PG_SPD_BENCH_TEST_PG_CONFIG`, `PG_SPD_BENCH_TEST_SERVICE`, a disk-backed
`PG_SPD_BENCH_WORK` and a new `PG_SPD_BENCH_OUTPUT`. No upstream or file
service binary is required.

```sh
cargo build --release --locked -p pg_spd_service_spdk --features ocf
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::ocf_capacity -- --exact --ignored --nocapture
```

Each fresh fixture pins PostgreSQL and workers to CPU 2, pgbench to its
SMT sibling 3 and the continuously polling service to CPU 0. The service
uses 16 slots, queued writes, write-through OCF and the same 1 GiB SPDK
reservation. PostgreSQL uses worker reads, an eight-page combine limit,
checksums and synchronous commits. Scale 4 is restricted to this disposable
SPDK probe, not the general runner.

Scale and device order rotate over three passes. Each fixture restarts PG
after provisioning, runs 16 warmup then 64 measured scans, followed by
128 warmup then 8,192 measured prepared `pgbench -S` transactions with
seed 42. The point phase inherits cache state from scans. The runner
restarts PG and checks contents and placement afterward. Total: 222,912
successful measured transactions and 27 restart checks.

To check that the same image survives a change of size, run the separate
service test. It writes with the default cache, reopens and overwrites at
each whole-MiB size, then verifies the last page through plain AIO.

```sh
TMPDIR=/var/tmp PG_SPD_TEST_SPDK_SERVICE="$PG_SPD_BENCH_TEST_SERVICE" \
  cargo test --release --locked -p pg_spd_service_file --test service \
  ocf_device_size_changes_preserve_the_same_backing_store -- --exact --ignored
```
