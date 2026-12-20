# Larger scans: worker overlap and OCF capacity

**Question.** With enough PostgreSQL pins for several combined reads,
can the existing workers overlap them? How close does one SQL client get
to unmodified, buffered PostgreSQL?

**Decision.** Keep workers optional and investigate cache sizing before
changing the fork. Workers overlapped 96% of eight-page-limit AIO reads
but none at the 16-page limit. The larger effect was cache capacity:
only 28.375 MiB of the 64 MiB OCF device held cache lines. Increasing the
device to 80 MiB in a private build eliminated timed backing reads and
raised eight-page worker throughput from 19.06 to 65.78 scans/s. Upstream
with the same settings reached 86.08. No service defaults changed.

## Single-client SQL

One 3,279-page heap (25.62 MiB), 16 MiB shared buffers, serial aggregate.
Columns are `io_combine_limit` in 8 KiB pages. Cells are **scans/s / scan
p99 ms**, separate medians of three unprofiled 128-scan windows. Each
window used a fresh fixture after 32 warmup scans. The p99 is the 127th
ordered latency in each window, not a pooled percentile.

| Backend | PG method | 4 | 8 | 16 |
| --- | --- | ---: | ---: | ---: |
| Buffered upstream | Sync | 89.43 / 14.056 | 92.06 / 15.735 | 91.16 / 14.049 |
| Buffered upstream | Worker | 79.41 / 16.856 | 86.08 / 14.573 | 87.50 / 15.227 |
| SPDK AIO | Sync | 9.00 / 162.125 | 14.56 / 97.065 | 21.04 / 76.342 |
| SPDK AIO | Worker | 20.08 / 80.450 | 18.59 / 76.456 | 20.81 / 79.665 |
| OCF WT 64 MiB | Sync | 8.87 / 170.586 | 14.75 / 108.237 | 20.77 / 79.374 |
| OCF WT 64 MiB | Worker | 19.56 / 83.480 | 19.06 / 77.901 | 21.17 / 75.023 |
| OCF WT 80 MiB (private) | Sync | 40.49 / 37.868 | 51.44 / 26.142 | 57.48 / 25.965 |
| OCF WT 80 MiB (private) | Worker | 55.54 / 26.379 | 65.78 / 22.038 | 64.69 / 23.504 |

All 72 unprofiled windows averaged 1,387.8-1,388.3 PostgreSQL bulk-read
pages per scan. AIO workers improved four-page throughput 2.23x, but did
not beat 16-page synchronous AIO. At 16 pages, synchronous reads needed
about 93 operations/scan versus 350 at four pages. On the larger cache,
eight-page workers reached 76.4% of upstream worker throughput or 71.4%
of upstream sync throughput at that limit. Eight- and 16-page worker
results overlapped across repetitions (60.79-67.76 and 61.41-66.84
scans/s); the medians do not establish a preferred limit.

**PostgreSQL / additional service CPU ms per scan**, median sampled CPU
seconds divided by completed scans and converted to ms. Upstream has no
additional service. Linux process samples every 250 ms can miss short-lived
processes and final ticks. Continuous reactor polling is intentional.

| Backend | PG method | 4 | 8 | 16 |
| --- | --- | ---: | ---: | ---: |
| Buffered upstream | Sync | 10.08 | 10.08 | 10.08 |
| Buffered upstream | Worker | 12.11 | 10.31 | 10.23 |
| SPDK AIO | Sync | 17.81 / 111.02 | 14.14 / 68.91 | 12.58 / 47.66 |
| SPDK AIO | Worker | 19.30 / 49.84 | 15.94 / 53.83 | 13.44 / 48.12 |
| OCF WT 64 MiB | Sync | 17.58 / 112.81 | 14.69 / 67.89 | 12.50 / 48.12 |
| OCF WT 64 MiB | Worker | 19.38 / 51.17 | 15.78 / 52.50 | 13.59 / 47.34 |
| OCF WT 80 MiB (private) | Sync | 16.33 / 24.77 | 12.81 / 19.45 | 11.56 / 17.50 |
| OCF WT 80 MiB (private) | Worker | 17.11 / 18.20 | 13.75 / 15.31 | 11.88 / 15.55 |

## What the workers overlapped

The [smaller scan](scan-replay.md) had room for about five additional
pins. The [16 MiB pool](scan-batching.md#exercising-full-16-page-reads)
typically permits 18. This is consistent with fitting two eight-page
requests but only one 16-page request. It is not a promise of concurrency.

One separate 32-scan capture per SPDK configuration, with **overlapping
heap admissions / peak outstanding read loans**. A read overlaps if an
earlier read still has an IPC loan at its admission. This is neither
PostgreSQL's staged handle count nor device queue depth. All synchronous
captures were 0% / 1.

| Worker backend | 4 | 8 | 16 |
| --- | ---: | ---: | ---: |
| SPDK AIO | 98.7% / 4 | 96.3% / 2 | 0% / 1 |
| OCF WT 64 MiB | 98.9% / 3 | 96.1% / 2 | 0% / 1 |
| OCF WT 80 MiB (private) | 20.3% / 4 | 18.0% / 2 | 0% / 1 |

Workers handled over 99.9% of the routed read callbacks in these captures.
Mean pages per worker read were 3.98, 7.91 and 15.51-15.52 respectively.
Fast cache hits leave less time for a second request to arrive. Even with
no overlapping loans, PostgreSQL can work while a worker waits. The shorter
captures averaged 1,763-1,765 bulk pages per scan, more than the longer
windows. Do not use their throughput or treat their overlap percentages
as exact observations of the unprofiled runs.

## Why the default cache behaved like AIO

The test reads `bdev_ocf_get_stats` on the fixture's private SPDK admin
socket outside each timed OCF window. Use counter differences, not the
cumulative percentages. In all 18 unprofiled 64 MiB windows:

- `usage.occupancy + usage.free` was 7,264 lines of 4 KiB. Startup reported
  36,480 KiB of on-device metadata, leaving 28.375 MiB for data.
- `rd_pt / (rd_pt + rd_total)` was 96.48-99.02%. These are pass-through
  requests, not ordinary full misses. Core reads supplied 98.36-99.43%
  of read bytes. Core block deltas times 4,096 matched Linux service
  `read_bytes` exactly.

The heap alone is smaller than the usable cache, but other objects and
metadata also use it. The counters demonstrate bypass, not which internal
policy triggered it. In the private 80 MiB run, 36,736 KiB of device
metadata left 44.125 MiB usable. All 18 unprofiled and six profiled
windows reported 100% read hits and zero core and Linux read bytes.
No OCF errors or dirty lines were observed. A 128 MiB attempt failed
cache attachment for insufficient free SPDK memory at the same 1 GiB
reservation and produced no measurements.

The [follow-up sizing comparison](ocf-capacity.md) tests several working
sets, including one larger than the cache, using the new opt-in size flag.
This is file-backed AIO with volatile write-through caching, not NVMe.

## Reproduction

Use the [dedicated setup](dedicated-five-way.md#reproduction) at runtime
`d29dc24`, matching unmodified PG19 `453e5b3` and patched `aea9f0b`, release
`retained-token,adaptive-poll` extension and OCF-enabled SPDK 26.09.
Set `PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG`, `PG_SPD_BENCH_TEST_PG_CONFIG`,
`PG_SPD_BENCH_TEST_SERVICE`, a disk-backed `PG_SPD_BENCH_WORK` and a new
`PG_SPD_BENCH_OUTPUT`. No file-service executable is needed.

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::large_scans -- --exact --ignored --nocapture
PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
  --bin pg_spd_bench spdk_comparison::large_scans_profile -- --exact --ignored --nocapture
```

PostgreSQL and its workers shared CPU 2, pgbench used its SMT sibling 3,
and the service polled on CPU 0 on a separate physical core. All arms
used scale 2, `effective_io_concurrency=16`, checksums, fsync and a
verified serial plan. The service used 16 slots, `--queue-writes --poll-ipc`
and checkpoint writes. PG restarted after loading and again for account
and routing checks after measurement. Backend and limit order rotated;
worker/sync order reversed on the middle pass. Captures used a shorter
window to stay within the header budget. Their private range files can
exceed the old 2,048-page standalone replay fixture.

For the private capacity control only, change `CacheRam.num_blocks`
from 16,384 to 20,480 in a separate [service build](../../crates/service-spdk/src/lib.rs).
Leave the 4 KiB lines, write-through policy and memory reservation unchanged.
Repeat just the OCF cases with fresh output directories. This pass ran
after the default tests, not interleaved. Across both capacities and all
controls: 9,216 unprofiled scans, 576 captured scans, 90 restart checks.
