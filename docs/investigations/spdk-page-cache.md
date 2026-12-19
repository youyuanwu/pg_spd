# SPDK AIO and the Linux page cache

**Question.** Why do scans run faster through the file service, and can a write-through cache close the gap?

**Decision.** Offer OCF write-through for fitting working sets. Keep the direct image authoritative and measure cold misses separately.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Original equal-CPU baseline

Use the [equal-CPU setup and command](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
for the three-arm comparison. The first two runs below predate the file-service arm.

In the original two-arm run on the resized 4-vCPU VM (two physical cores, SMT2), the unmodified upstream
server at `5fb0166` and patched server at `4542357` were both PG19.0 with
matching GCC `-O2`, assertions, and configure options apart from prefix.
The extension and SPDK service were release builds; the service was at
`23228da`. Both postmasters and their backends were pinned to logical CPUs
**0,2** (one hardware thread on each physical core). All six SPDK cases
verified reactor `0`, IPC `0,2`, DPDK interrupt thread `2`. Pgbench ran on
CPU `3`, outside the server mask but sharing physical core 1 with CPU `2`.
These were affinity limits, not exclusive host CPU reservations. Persistent
data and WAL were on ext4; only IPC control files used `/dev/shm`. The account
heap was 1,640 pages (12.8 MiB). OS/device caches were not flushed.

| Clients | Workload | Vanilla TPS | SPDK AIO TPS | % of vanilla | p99 ms, vanilla / SPDK | SPDK reactor CPU |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Point read | 17,421 | 3,704 | 21.3% | 0.089 / 0.912 | 100% |
| 1 | Whole-heap scan | 186.5 | 8.21 | 4.4% | 9.27 / 198.53 | 100% |
| 1 | Insert | 672 | 532 | 79.1% | 3.96 / 10.68 | 88% |
| 1 | `pgbench -N` update | 522 | 272 | 52.2% | 6.24 / 13.72 | 52% |
| 4 | Point read | 49,167 | 5,803 | 11.8% | 0.164 / 4.249 | 100% |
| 4 | Whole-heap scan | 347.6 | 26.88 | 7.7% | 17.97 / 224.41 | 100% |
| 4 | Insert | 1,364 | 1,193 | 87.5% | 6.59 / 21.35 | 84% |
| 4 | `pgbench -N` update | 1,182 | 342 | 29.0% | 13.91 / 61.47 | 43% |

Entries are medians of three runs per arm; percentages are ratios of median
TPS. All 48 windows (468,480 measured transactions) had zero failures.
TPS excludes the separately timed final checkpoint. For 3,072 inserts,
median wall time **including** it was 4.63 vs 6.22 s (one client) and 2.32 vs
2.97 s (four). For 3,072 updates it was 6.11 vs 15.31 s and 2.86 vs 12.61 s,
respectively (vanilla first). The four-client update's final checkpoint
alone took 0.26 vs 3.77 s. The service is slower across these workloads; the
read results show a busy polling CPU, not a breakdown of the time spent on
useful I/O, IPC, or scheduling.

**Async Blobstore rerun (`rust-spdk-io` at `4c2bad3`).** The release service
used the same patched PostgreSQL and extension binaries (verified by SHA-256),
the same CPU placement, and a fresh upstream build from `5fb0166`. Median
TPS across three runs per arm:

| Workload | 1 client: vanilla / SPDK | 4 clients: vanilla / SPDK |
|---|---:|---:|
| Point read | 17,691 / 3,775 | 49,968 / 6,141 |
| Whole-heap scan | 187.3 / 8.21 | 350.5 / 26.78 |
| Insert | 663 / 534 | 1,402 / 1,223 |
| `pgbench -N` update | 516 / 273 | 1,025 / 360 |

Four-client point reads were 5.8% faster than the preceding SPDK median,
the only case where the two SPDK run ranges did not overlap. Four-client
updates still took 12.70 s including the final checkpoint (12.61 s previously;
3.28 s for vanilla in the rerun). All 468,480 measured transactions succeeded,
and each pair's account balances matched after restart.

## Matched durable file service vs SPDK AIO

The three-arm run used release services built from `53ad726` (SPDK bindings
`bb6b54f`), the same patched server and extension binaries as the async rerun,
and upstream PG19 at `5fb0166`. The server budget was again CPUs `0,2` and
pgbench ran on CPU `3`. Profiling and buffered checkpoint writes were off.
All 72 windows completed with zero failures (702,720 transactions); all
18 fixtures reconciled after restart. Each cell below is a median of three
runs; latency is the median of the per-run transaction p99s, not a pooled p99.

| Clients | Workload | Vanilla TPS | File TPS | SPDK TPS | p99 ms: vanilla / file / SPDK |
|---:|---|---:|---:|---:|---:|
| 1 | Point read | 17,900 | 9,949 | 4,218 | 0.087 / 0.212 / 0.634 |
| 1 | Whole-heap scan | 195.21 | 50.41 | 4.50 | 7.91 / 36.78 / 338.39 |
| 1 | Insert | 740 | 636 | 619 | 3.06 / 9.48 / 9.86 |
| 1 | `pgbench -N` update | 539 | 322 | 302 | 9.74 / 12.31 / 13.69 |
| 4 | Point read | 53,074 | 18,989 | 5,426 | 0.148 / 0.543 / 1.383 |
| 4 | Whole-heap scan | 360.35 | 125.83 | 15.26 | 15.05 / 49.99 / 382.64 |
| 4 | Insert | 1,503 | 1,358 | 1,372 | 4.83 / 14.83 / 12.86 |
| 4 | `pgbench -N` update | 1,173 | 423 | 377 | 23.46 / 39.09 / 54.80 |

Including the final checkpoint, the 3,072 inserts took **4.22 / 5.19 / 5.32 s**
at one client and **2.11 / 2.63 / 2.61 s** at four (vanilla / file / SPDK).
Updates took **6.02 / 13.51 / 14.00 s** and **3.09 / 10.70 / 11.52 s**.
Both services paid a similar four-client update checkpoint cost: 3.56 s for
file and 3.47 s for SPDK, versus 0.45 s for vanilla.

The largest service-to-service gap was the one-client scan: the file service
completed **11.2x** as many scans/s, despite both services seeing the same
median 178.5 PostgreSQL read callbacks per scan and 3.76 pages per callback.
Measure time in the service queue, device I/O, and reply path before changing
PostgreSQL's requests. This run does not isolate cache effects or measure
performance on native NVMe.

**Removing barriers from writeback hints.** In a separate fixed-heap
checkpoint, five hints previously sent five extra `Sync` requests to the file
service. With hints ignored, all three profiled repetitions had zero `Sync`
requests and 88 durable write-job fsyncs. Buffered mode still sent one
checkpoint `Sync`. A separate syscall trace on the SPDK AIO image confirmed
the physical effect: for 87 write callbacks and four hints in both arms,
successful image fsyncs fell from 91 to 87.

For timing, three alternating before/after pairs per service ran 3,072 seeded
`pgbench -N` updates at four clients, on fresh scale-1 databases with 8 MiB
shared buffers and the same CPU masks as above. Both arms used durable writes
and identical service binaries; no syscall tracing was active. Balances and
history reconciled after restart. Medians before / after:

| Service | TPS | Final checkpoint, s | Updates including final checkpoint, s |
|---|---:|---:|---:|
| File | 432 / 423 | 3.75 / 3.51 | 10.80 / 10.79 |
| SPDK AIO | 379 / 381 | 3.57 / 3.47 | 11.57 / 11.55 |

This removes redundant barriers without a clear end-to-end speedup in these
runs. It does not change or explain the scan results.

## Does the Linux page cache explain the scan gap?

On the same ext4 host and release service binaries, the file service's open
object descriptors did **not** have `O_DIRECT`. The SPDK service held two
descriptors for the same image inode: the lock descriptor was buffered, but
every traced `io_submit` read used the other descriptor. Its live
`/proc/<pid>/fdinfo/<fd>` flags were `0140002`, including `O_DIRECT`.

With one client, the same CPU placement and 8 MiB shared buffers, each of
three untraced windows per service started after a restart, two warmup scans
and a checkpoint. Per 128 scans, the kernel charged **zero storage read
bytes** to the file service, versus **794,542,080 bytes** to SPDK. PostgreSQL
requested nearly identical amounts: 96,990-97,026 blocks per window.
Median wall time per scan (reciprocal of pgbench TPS) was 19.04 ms for file
and 250.62 ms for SPDK AIO.

To isolate the open flag, capture a separate 128-scan SPDK window with
`strace -f -qq -s 0 -v -y -e trace=io_submit`. Keep the ordered offsets and
lengths of successful `IOCB_CMD_PREADV` submissions on the verified image
descriptor. The 20,484 reads totaled 794,828,800 bytes, exactly the 97,025
PostgreSQL blocks reported for that window. After clean shutdown, replay
against that same image read-only on CPU 0: one aligned iovec, one Linux AIO
submission and one full-length completion at a time. Open the image both
with and without `O_DIRECT`; warm each mode with the entire sequence and
verify both return the same SHA-256 over all bytes. Time six pairs, alternating
which mode goes first, without tracing, hashing or dropping host caches.

| Same image and read sequence | Median time for sequence | Time per scan equivalent | Kernel storage read bytes per replay |
|---|---:|---:|---:|
| Buffered | 0.057 s | 0.44 ms | 0 |
| `O_DIRECT` | 31.72 s | 247.80 ms | 794,828,800 |

The raw read-mode penalty (247 ms/scan) is enough to account for the observed
SQL gap (232 ms/scan). This strongly implicates page-cache bypass on this
**warm, file-backed** workload, not write synchronization. The replay omits
PostgreSQL, IPC and Blobstore and waits for AIO completions rather than using
SPDK's polling loop; its times are not additive SQL stage measurements.
Kernel read accounting does not establish a physical-media cache miss or
predict performance on native NVMe or a dataset larger than host RAM.

## PostgreSQL memory control before adding an SPDK cache

Run `spdk_comparison::postgres_memory_control` in place of `equal_cpu_budget`
in the [baseline command](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux).
It needs the patched PostgreSQL install and both services,
but not the vanilla install. Use a new output directory. This read-only control
intentionally allows the heap to fit in `shared_buffers`; the ordinary scan
benchmark still requires a larger-than-pool heap.

On the same ext4 host and binary builds as the direct-I/O diagnostic, one
client used the scale-1 accounts heap (1,640 pages, 12.81 MiB). Each fixture
was provisioned at 8 MiB, then PostgreSQL was restarted at the measured size
before **each** workload. `scan-plan.json` records that size and the serial
scan plan. The combine limit was four pages for every size; CPU placement,
durability and the services were unchanged. OS caches were not cleared.
We rotated pool sizes across three repetitions. Point reads had 16,384
untimed lookups followed by 32,768 measured; scans had two untimed scans
followed by 128 measured. All 592,128 measured transactions succeeded.

| PG pool | Point TPS: file / SPDK | Routed pages per lookup | Scans/s: file / SPDK | Routed pages per scan |
|---|---:|---:|---:|---:|
| 8 MiB | 9,898 / 4,108 | 0.552 | 46.33 / 3.98 | 757.8 |
| 16 MiB | 17,677 / 17,186 | 0.0058 | 88.43 / 9.50 | 309.4 |
| 64 MiB | 19,843 / 17,798 | 0 | 232.06 / 230.01 | 0 |

These are medians, not claims about a cold device. Routed page counts matched
between backends at each size. At 64 MiB every measured window had **zero**
routed page reads. The point TPS difference there is not backing-device
throughput. At 8 MiB the warmed file service was charged zero storage-read
bytes by Linux; SPDK was charged 758 MiB per 128-scan window (median).

**Time to warm matters.** A 16 MiB pool can hold the heap, but it still
qualifies for PG19's [bulk-read strategy](../../postgres/src/backend/access/heap/heapam.c)
because the heap exceeds a quarter of the pool. At 64 MiB it does not.
In a separate 16 MiB check, both services read 39,600 routed pages during
the initial 128 scans. In the **next 64 scans without restarting**, both
served all 104,960 heap-page accesses from PostgreSQL, with zero routed
reads and zero storage-read bytes in all three repetitions. Median throughput
was 230 scans/s for file and 231 for SPDK. Thus, for this fitting working set,
the large initial gap was a warmup cost, not a steady-state SPDK limit.
This tests RAM in PostgreSQL, not OCF or competing placements of the same RAM.

## Write-through OCF with PostgreSQL unchanged

The opt-in [OCF service](../service/spdk.md#spdk-file-backed-service) caches
the AIO image below Blobstore. First test the storage path without SQL:
set `PG_SPD_OCF_TRACE` to the captured `offset<TAB>length` sequence described
above and `PG_SPD_OCF_OUTPUT` to a new result directory. With the OCF-enabled
SDK selected, run:

```sh
cargo test --release --locked -p pg_spd_service_spdk --features ocf --test ocf_replay \
  ocf_bdev_replay -- --exact --ignored --nocapture
```

Three pairs alternate order. Each arm starts a fresh process on CPU 0 with
the same 1 GiB reservation and uses the same private 256 MiB ext4 image
filled with deterministic, nonzero data. The scan trace has 20,484 reads
(758 MiB of payload) covering 12.81 MiB of distinct data. Queue depth is
one, with identical offsets and sizes. The first pass starts with empty OCF
state, the next is warm, and an untimed pass checks every returned word.
A separate control reads 1,024 previously untouched, nonoverlapping 32 KiB
ranges in a permuted order. It measures OCF misses, not necessarily
physical-media misses. No OS cache was cleared. The default sequential cutoff
was not changed.

| Replay phase | Plain AIO / WT, median seconds | WT hits / requests | Core bytes read, plain / WT |
|---|---:|---:|---:|
| First trace pass | 31.72 / 0.683 | 20,135 / 20,484 | 758.01 / 12.81 MiB |
| Warm trace pass | 31.76 / 0.142 | 20,484 / 20,484 | 758.01 / 0 MiB |
| Disjoint misses | 1.338 / 1.337 | 0 / 1,024 | 32 / 32 MiB |

Warm request p99 fell from 1,773 to 12.3 microseconds. The core-volume
read counters agreed with Linux `read_bytes`; OCF reported no errors or
dirty data. Median warm process RSS was 632 MiB plain vs 747 MiB cached,
so the cost is not just the 64 MiB cache payload.

For the matched SQL probe, use the [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux) with
`PG_SPD_BENCH_TEST_SERVICE` pointing at the **OCF-linked** release binary.
The `spdk_comparison::ocf_write_through` selector needs only the patched
PG install and that one binary. It alternates plain `serve` and
`serve --ocf-wt` while keeping the 8 MiB PostgreSQL pool, durability, CPU
placement, workload sizes, and checkpoint schedule fixed.

On the ext4 AIO fixture, all 48 SQL windows succeeded (468,480 measured
transactions), and balances matched across each pair after PostgreSQL restart.
An earlier, incomplete matrix was discarded after a clean shutdown outlasted
the fixture's 10-second teardown limit; the rerun allowed 60 seconds for
untimed shutdown. Medians of three runs per arm:

| Clients | Workload | Plain TPS | WT TPS | p99 ms, plain / WT |
|---:|---|---:|---:|---:|
| 1 | Point read | 3,970 | 10,461 | 0.676 / 0.180 |
| 1 | Whole-heap scan | 4.44 | 64.68 | 355.5 / 26.4 |
| 1 | Insert | 623 | 623 | 9.63 / 9.68 |
| 1 | `pgbench -N` update | 319 | 318 | 12.28 / 14.26 |
| 4 | Point read | 5,374 | 11,923 | 1.97 / 1.10 |
| 4 | Whole-heap scan | 14.96 | 100.56 | 405.2 / 67.2 |
| 4 | Insert | 1,328 | 1,282 | 12.40 / 17.75 |
| 4 | `pgbench -N` update | 375 | 401 | 58.15 / 47.48 |

At one client, both services received the same median 22,476 scan read
callbacks (86,605 pages); backing storage reads fell from 676.6 MiB to zero.
At four clients, concurrent SQL scans did not produce identical callback
counts, so use the fixed physical replay for per-request attribution.
Including the final checkpoint, four-client inserts took 2.70 / 2.79 s and
updates took 11.70 / 11.09 s (plain / WT). The cache helps this fitting read
working set; it does not eliminate per-write durability costs or establish a
gain on cold misses or native NVMe.
