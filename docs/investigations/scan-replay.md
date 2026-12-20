# SQL scan overlap and matched read replay

**Question.** Does a single PostgreSQL scan keep the depth-four SPDK
service busy with multiple reads? What could overlapping the same ranges
save outside PostgreSQL?

**Decision.** Test more PostgreSQL read-ahead headroom before changing the
fork. With the 8 MiB pool, **no single-client heap read overlapped another
at service admission**, even when PostgreSQL dispatched 94% of reads to
workers. Replaying the same ranges at depth four delivered 2.21x the OCF
read throughput of a blocking client, but nearly doubled request p99.
This is not a SQL speedup. Keep the existing read policy and combine limit.

## SQL capture

One instrumented pass per configuration. Each used the
[dedicated CPU fixture](dedicated-five-way.md): PostgreSQL on CPU 2,
SPDK continuously polling on 0, pgbench on 3 (an SMT sibling of 2).
The service used 16 client slots, `--queue-writes --poll-ipc`, event ID
maximum zero, and optionally `--ocf-wt`. The [worker mode](pg-worker-reads.md)
changes both `io_method` and `pg_spd.worker_reads`. Each fixture ran the
usual point, scan, insert and update windows and passed restart reconciliation.
Only the 128 timed scans were captured, after warmup and checkpoint.

**Overlap** counts heap reads admitted while an earlier read still held a
service IPC slot. It does not measure PostgreSQL staged handles, requests
waiting for admission or native device queue depth. No admission exceeded
depth two. The one-client windows also had one non-heap single-page read
each, included in the timings and excluded from heap replay.

| Clients | Backend | PG reads | Heap reads | Pages | Overlap | Scans/s |
| ---: | --- | --- | ---: | ---: | ---: | ---: |
| 1 | AIO | Sync | 22,462 | 86,628 | 0 | 16.07 |
| 1 | AIO | Worker | 22,470 | 86,628 | 0 | 16.20 |
| 1 | OCF | Sync | 22,462 | 86,628 | 0 | 84.89 |
| 1 | OCF | Worker | 22,470 | 86,628 | 0 | 78.60 |
| 4 | AIO | Sync | 6,717 | 25,203 | 0 | 52.46 |
| 4 | AIO | Worker | 6,750 | 25,426 | 53 | 48.43 |
| 4 | OCF | Sync | 7,094 | 26,279 | 3 | 93.44 |
| 4 | OCF | Worker | 7,233 | 26,084 | 1 | 138.62 |

Four clients read far fewer heap pages for the same number of scans.
Do not attribute the throughput differences to overlap. Four-client OCF
sync was particularly variable (139.22 scans/s in an earlier eight-slot
capture). Use the uninstrumented five-rotation comparison for throughput.

The one-client sync **ordered block/count pairs were identical** on AIO
and OCF. Counts for 1 through 5 pages were 4,009, 1,948, 1,323, 1,156
and 14,026 respectively (3.86 pages/read). In both one-client worker
windows, three processes issued reads and 21,203 of 22,471 callbacks ran
on workers, yet the service still saw one read at a time.

Mean microseconds per read, one client, synchronous PG:

| Backend | Client exchange | Host wait | Response poll | Service total | Reactor | IPC payload copy | Notification |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AIO | 318.37 | 304.73 | 6.91 | 297.74 | 286.08 | 0.86 | 5.29 |
| OCF | 35.69 | 22.11 | 7.44 | 20.09 | 9.43 | 0.84 | 4.57 |

Service time overlaps client waiting; do not add them. The OCF client
spent about 6.26 ms per scan in read exchanges. The service recorded zero
underlying storage read bytes in OCF scan windows and positive bytes for AIO.
These are file-backed tests, not native NVMe measurements.

## One-port replay

Replay submitted the one-client sync heap ranges in admission order,
without SQL execution, scan boundaries, PostgreSQL pins or think time.
Each arm read the same 22,462 ranges from a prefilled 16 MiB synthetic
relation and copied and verified every byte against the requested block
pattern. One client thread on CPU 2, service threads on CPU 0, private
ext4 test directory (including IPC metadata, versus tmpfs for SQL).
Profiling was off. Each service stayed up for four balanced rotations;
718,784 verified requests in 32 windows.

Cells are median **requests/s / per-run p99 in microseconds**. Latency
runs from submission start to reply consumption and copy, before byte
comparison; throughput includes comparison. The blocking control uses
adaptive polling. Pipeline depth one uses the split-phase wait path, not
the blocking control's spin loop.

| Backend | Blocking | Pipeline 1 | Pipeline 2 | Pipeline 4 |
| --- | ---: | ---: | ---: | ---: |
| AIO | 3,871 / 451 | 3,783 / 463 | 4,721 / 794 | 8,128 / 1,029 |
| OCF | 28,584 / 57 | 26,725 / 58 | 47,499 / 67 | 63,276 / 103 |

OCF replay took 0.786 s blocking, 0.473 s at depth two and 0.355 s at
depth four. Deeper queues trade individual latency for throughput. The
replay knows future ranges that a PostgreSQL backend may not yet have
identified or pinned.

## Does combining limit overlap?

The [buffer manager](../../postgres/src/backend/storage/buffer/bufmgr.c)
reserves a fair share of pins per backend. The
[read stream](../../postgres/src/backend/storage/aio/read_stream.c)
can shrink look-ahead when it hits that limit and prefers to grow a
pending read while other buffers are pinned. The [8 MiB fixture](scan-batching.md)
typically has room for five additional pins, not 16 full-size reads.
This is not a hard wire limit: some four-client worker reads were larger.

A separate one-client diagnostic held the pool, 1,640-page heap and CPU
placement fixed. In a private copy of `scan_capture`, restrict client counts
to `[1]`, use 32 timed scans in **both** passes to fit the capture budget,
and set `opts.scan_combine_pages` to `Some(16)` then `Some(2)` before
fixture creation. Check live `io_combine_limit` in `settings.json`.
Each cell is **overlapping admissions / heap reads; scans/s**.

| Backend | PG reads | Limit 16 | Limit 2 |
| --- | --- | ---: | ---: |
| AIO | Sync | 0 / 7,906; 12.23 | 0 / 13,899; 6.99 |
| AIO | Worker | 0 / 7,913; 11.73 | 13,276 / 13,902; 16.35 |
| OCF | Sync | 0 / 7,911; 71.94 | 0 / 13,905; 62.40 |
| OCF | Worker | 0 / 7,915; 63.60 | 163 / 13,884; 63.59 |

All eight windows read 24,408-24,429 heap pages each. Smaller requests
exposed overlap on slow AIO (95.5% with workers, including 5,527 depth-four
admissions), but generated about 76% more IPC exchanges. OCF worker overlap
was only 1.17%. One pass does not establish a stable throughput gain.
The [larger heap and pool experiment](large-scans.md) tests multiple
combined reads with both sizes fixed across arms. Preserve independent PostgreSQL
completion progress; an issuer-only reaper is [unsafe](../architecture/postgresql-smgr-api.md#asynchronous-service-reads).

## Reproduction

Use patched PG19 `aea9f0b`, release extension with `retained-token,adaptive-poll`,
and SPDK 26.09 with OCF. Follow the [dedicated setup](dedicated-five-way.md#reproduction)
for `PG_SPD_BENCH_TEST_PG_CONFIG`, `PG_SPD_BENCH_TEST_SERVICE`, disk-backed
`PG_SPD_BENCH_WORK` and a new `PG_SPD_BENCH_OUTPUT`. No upstream build or
file-service binary is required.

```sh
cargo build --release --locked -p pg_spd_service_spdk --features ocf
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c 0,2 cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
  spdk_comparison::scan_capture -- --exact --ignored --nocapture

export PG_SPD_TEST_SPDK_SERVICE="$PG_SPD_BENCH_TEST_SERVICE"
export PG_SPD_SCAN_READS="$PG_SPD_BENCH_OUTPUT/1-1-ocf-sync-d4-poll/scan-reads.json"
TMPDIR=/var/tmp taskset -c 2 cargo test --release --locked -p pg_spd_service_file \
  --features retained-token,pg_spd_protocol/adaptive-poll --test service \
  read_overlap::scan_replay -- --exact --ignored --nocapture
```

`rows.json` includes heap size and depth histograms in each scan's `capture`
field. The [private header capture](../service/spdk.md) is `replay-input.json`;
`scan-reads.json` contains only ordered `[block, count]` pairs. Keep both
private. The replay accepts 1-16 pages per request within 2,048 pages.
Compare `scan/client-profile.json`, `service-profile.json`, and scan
snapshot deltas, not whole-fixture counters.
