# Read batching and page copies

**Question.** Does PostgreSQL combine reads, and how much does copying the reply cost?

**Decision.** Measure the actual batch sizes at a fixed buffer budget. Scatter validated replies directly into PostgreSQL pages.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Sequential scans and batching

```sh
target/release/pg_spd_bench --workload seq-scan --modes md,file-service \
    --clients 1 --warmup 2 --seconds 10 --repetitions 3 \
    --profile-io-every 64 --ipc-root /dev/shm
```

Repeat with `--clients 4` to compare backend concurrency. Each transaction is
one `SELECT sum(abalance) FROM pgbench_accounts`; the heap (scale 1 by default),
indexes, `io_method=sync`, nonparallel plan and durability settings are matched.
The runner saves and checks the `EXPLAIN (FORMAT JSON)` plan and requires the
heap to exceed `shared_buffers`. Heap size is `pg_class.relpages` immediately
after `VACUUM (ANALYZE)` times the server block size; the data is read-only
thereafter. The service does not implement filesystem-based `pg_relation_size`.

In `result.json`, `scan.logical_mib_per_second` is heap MiB times successful
scans/sec, **not** bytes read from the service or device. Latencies are per
whole scan. CPU ms per logical MiB divides sampled PostgreSQL or service CPU
by successful scans times heap MiB; unavailable groups/sampling are null.
For both modes `bulkread_operations` and `bulkread_bytes` are measurement-window
deltas from `pg_stat_io` for client-backend relation bulk reads. Routed modes
also report actual `readv`/`startreadv` calls and blocks. Compare these with
service admissions and pages/request in `service-profile.json`; do not infer
request count from SQL scans. Multiple clients can share PostgreSQL buffers
and synchronized scans. OS/device caches are uncontrolled. `--workload
point-read` remains the default; grouped point reads cannot be combined with
`seq-scan`.

The 4 MiB default can constrain PostgreSQL's per-backend pin budget enough
to allow only one page per read, even when `io_combine_limit` is larger.
To test combining, use `--scan-buffers-mib 8` and compare
`--scan-combine-pages 1` versus `--scan-combine-pages 16` **at that same buffer
size**. Both controls are scan-only; they accept 4-12 MiB at scale 1 (4-24 MiB
with `--scan-scale 2`) and 1-16 PostgreSQL blocks respectively.
The combine setting is an upper bound, not an observed batch
size. Compare read bytes per successful scan as well as pages/request; changing
buffer size alone changes how much work reaches storage.

### Measured batching on the scale-1 scan

On the assertion-enabled PG19 build with release Rust binaries, the heap was
1,640 pages (12.81 MiB). Each number below is the median of three independent
10-second measurements, after 2 seconds of warmup, with timing sampled every
64 requests and IPC metadata on tmpfs. Throughput is logical heap MiB/s.

| Buffers / clients / combine limit | md MiB/s | Service MiB/s | Service scan p95 (ms) | Pages/read RPC | Read RPCs/scan |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 MiB / 1 / 16 | 1,841 | 140 | 113.4 | 1.00 | 1,165 |
| 4 MiB / 4 / 16 | 2,386 | 421 | 143.9 | 1.00 | 316 |
| 8 MiB / 1 / 1 | 2,266 | 256 | 53.6 | 1.00 | 651 |
| 8 MiB / 1 / 16 | 2,451 | 781 | 18.2 | 4.72 | 137 |

Why didn't the 4 MiB fixture combine reads? The [backend's fair-share pin
limit](../../postgres/src/backend/storage/buffer/bufmgr.c) was `512 / 76 = 6`
(integer division), below its conservative eight-pin reservation.
The [read stream](../../postgres/src/backend/storage/aio/read_stream.c) still
allows one pin to make progress. At 8 MiB the budget is `1024 / 76 - 8 = 5`;
five was the largest observed request despite the 16-page limit. The service
did not split larger callbacks: across the three combined runs, 250,962
`startreadv` calls carrying 1,183,737 pages matched the wire counts.

At **fixed 8 MiB**, actual service reads were 5.09 vs 5.07 MiB/scan, yet
combining was 3.05x faster at peak outstanding depth **one**. PostgreSQL CPU
fell from 2.17 to 0.81 ms/logical MiB; service CPU from 1.79 to 0.46.
At 4 MiB, adding clients sometimes took admitted depth to two but submitted
depth never exceeded one; service read volume fell from 9.10 to 2.47 MiB/scan.
Do not interpret the higher four-client logical throughput as parallel device
I/O. These are profiled, OS-cache-uncontrolled scans, not point lookups or
device-cold results. The following comparison tests larger batches with enough
pin headroom and a heap that still exceeds shared buffers.

### Exercising full 16-page reads

Use the same scale-2 fixture for both arms. With 16 MiB of shared buffers,
the pin budget permits 16-page requests (`2048 / 76 - 8 = 18`).
Check the wire histogram, not just the pin calculation:

```sh
for pages in 1 16; do
    target/release/pg_spd_bench --workload seq-scan --scan-scale 2 \
        --scan-buffers-mib 16 --scan-combine-pages "$pages" --scan-restart-before-warmup \
        --clients 1 --modes md,file-service --warmup 20 --seconds 10 \
        --repetitions 3 --profile-io-every 64 --ipc-root /dev/shm
done
```

The optional restart is a clean shutdown/start of only the owned PostgreSQL
instance, **after** load verification and **before** the declared warmup. It
removes shared-buffer contents left by provisioning without changing the
service incarnation or evicting OS/device caches. Compare actual read MiB/scan
even with this preparation. With only 2 seconds of warmup, the one-page and
combined service arms read 11.39 vs 9.88 MiB/scan without a restart, and
14.71 vs 9.93 after restart. The slower arm was still warming during
measurement. Do not use either short-warmup throughput ratio to isolate batching.

With the 20-second warmup above, the 3,279-page (25.62 MiB) heap produced
nearly equal service bytes per scan. Medians of three profiled 10-second
measurements, release Rust and assertion-enabled PG19:

| Combine limit | md logical MiB/s | Service logical MiB/s | Service p95 ms | Service MiB read/scan | RPCs/scan | Pages/RPC |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 page | 2,231 | 277 | 97.0 | 9.91 | 1,268 | 1.00 |
| 16 pages | 2,528 | 1,021 | 27.7 | 9.88 | 87 | 14.54 |

Across the combined runs, 88.4% of 104,111 RPCs carried exactly 16 pages.
Both arms peaked at one outstanding and one submitted read. Batching improved
logical scan throughput 3.69x without overlapping requests; service CPU fell
from 1.69 to 0.23 ms/logical MiB. This is not a storage-device bandwidth result.

### Overlap at fixed batch size

Separately, to isolate overlapping warm read RPCs from SQL, buffer hits and
synchronized scans, run the opt-in fixed-work service diagnostic:

```sh
cargo test --release --locked -p pg_spd_service_file --test service \
    read_overlap::fixed_work_16_page_reads -- --exact --ignored --nocapture
```

Each cell starts its own file service. One or two persistent typed clients
read the same two disjoint, prewarmed 128 KiB ranges (in one relation fork
or in two separate relation forks). They perform 16,384 reads in total and
check the returned bytes. The measurement excludes setup and teardown; there
is no SQL or device-cache reset. Each `read_overlap` JSON row records verified
payload MiB/s and the service's observed peak queued-plus-submitted and
submitted-but-not-reaped reads. Case order reverses on alternate repetitions.
This tests overlapping **independent clients**, not PostgreSQL async scans.

To compare two service builds, set `PG_SPD_COMPARE_SERVICE` to the absolute
path to a second optimized `pg_spd_service_file` executable and run the same command.
Both builds need the read timing fields from service profile schema 3 or later. The test pairs the executables in
each cell and reverses their order on the middle repetition. Rows identify
the executable and include sampled read counts and nanosecond totals for
submission-to-worker-start and worker-finish-to-coordinator. Pool each total
over the corresponding sample count before converting to microseconds.

| Disjoint ranges | 1 client, payload MiB/s | 2 clients, payload MiB/s | Speedup | 2-client peak outstanding / submitted |
| --- | ---: | ---: | ---: | --- |
| Same fork | 1,402 | 1,697 | 1.21x | 2 / 1 |
| Different forks | 1,414 | 1,747 | 1.24x | 2 / 2 |

These are medians of three fixed-work release runs per cell. Overlap helped
even when both reads could not enter the file workers together. Conversely,
seeing two submitted jobs did not double throughput. Neither result predicts
what a PostgreSQL backend would gain from pipelining, or how a slower device
would behave.

### Where a 128 KiB SQL read spends time

For the staged adapter baseline (schema 3), using the settled scale-2 configuration above,
compare `--modes file-service`
and `--scan-combine-pages 16` with `--profile-io-every 0` versus `64`. Run
three fresh pairs, reversing the off/on order for the middle pair. Both arms
read 9.88 MiB/scan and averaged about 14.55 pages per RPC. Median logical
throughput was 979 MiB/s off and 982 MiB/s on; the paired changes ranged
from -0.9% to +2.0%. This does not resolve a throughput penalty from profiling.

Pooling stage totals for **1,387 successful exact-size samples** across the
three profiled runs (not mixing smaller RPCs):

| PostgreSQL-side stage | Mean wall time per 128 KiB chunk |
| --- | ---: |
| Whole adapter chunk | 178.54 us |
| Staging allocation | 2.63 us |
| Typed exchange, including the reply copy below | 167.00 us |
| Shared-memory reply to owned frame | 52.08 us |
| Validated owned frame to staging | 3.32 us |
| Scatter into PostgreSQL buffers | 5.09 us |

Staging allocation plus owned-to-staging copy took 5.96 us (3.3% of the
chunk). All three payload copies plus staging allocation accounted for 63.13 us
(35.4%). The largest was **materializing the shared-memory reply**, not the
last scatter. Its 52.08 us includes allocating the destination and touching the
source and destination memory; this is neither pure CPU memcpy time nor time
that a different implementation would necessarily save.

### Direct scatter comparison

The direct adapter copies each successful reply from shared memory into the
PostgreSQL pages, without allocating an owned frame or staging vector.
It still reads the shared memory and writes all destination bytes. The
[validation and lifetime contract](../service/ipc.md#client-behavior-and-recovery)
applies before any destination in that request is touched.

Three staged/direct pairs used the same PostgreSQL, file service, and
unprofiled runner binaries. The extension hashes were `f40854109c` (staged)
and `2f799b6af8` (direct). The order reversed in the middle pair. Each scan
used the scale-2, 16 MiB buffer fixture, a clean restart, 20 s warmup, and
10 s measurement. Point reads used the default scale-1 fixture, 2 s warmup,
and 10 s measurement. Medians with profiling **off**:

| Metric | Staged | Direct |
| --- | ---: | ---: |
| Scan logical MiB/s | 955 | 1,289 |
| Whole scan p95 (ms) | 30.36 | 21.69 |
| Actual service MiB read/scan | 9.879 | 9.876 |
| Pages/read request | 14.57 | 14.57 |
| Point reads/s | 7,504 | 7,619 |
| Point-read p95 (us) | 204 | 200 |

Scan throughput rose **35%** (paired gains 23-41%). The point-read difference
was small (+1.5%); this is primarily a multiblock scan improvement. Neither
the number of outstanding reads nor the file service was changed.

Separate matched runs sampled every 64th request, using the corresponding
schema 3/4 runner for profile decoding. Both arms peaked at one outstanding
read; 88.4% of requests carried 16 pages. Pooled whole-chunk means were
175.77 us staged (1,405 exact-size samples) and 113.63 us direct (1,798
samples). The staged reply-to-owned step alone took 51.57 us; the direct
loan-to-destination scatter took 5.25 us. PostgreSQL CPU fell from 0.750
to 0.543 ms per logical MiB. These are elapsed timings and sampled CPU on a
warm file service, not device bandwidth, async I/O, or a zero-copy claim.
