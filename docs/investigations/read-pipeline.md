# Independent reads through one IPC port

**Question.** Can a single client overlap reads on the existing SPDK
reactor, without more connections, larger requests or PostgreSQL changes?

**Decision.** Keep the [read pipeline](../service/ipc.md#standalone-read-pipeline)
explicit. Depth four improved small-read throughput, but it did not help
128 KiB direct reads and made their tail latency much worse. Do not infer
SQL throughput from this test.

## Setup and reproduction

Use the [SPDK SDK environment](../service/spdk.md#file-backed-blobstore-probe)
with OCF enabled, an ext4 work directory supporting direct I/O and the
repo's release toolchain. CPU 0 must be available to the SPDK reactor.

```sh
cargo build --release --locked -p pg_spd_service_spdk --features ocf
export PG_SPD_TEST_SPDK_SERVICE="$PWD/target/release/pg_spd_service_spdk"
TMPDIR=/var/tmp taskset -c 0,2 cargo test --release --locked \
  -p pg_spd_service_file --features retained-token --test service \
  read_overlap::single_port_pipeline -- --exact --ignored --nocapture
```

The [probe](../../crates/service-file/tests/service/read_overlap.rs) starts one fresh
service per device with `--max-clients 1 --read-depth 4 --poll-ipc-yield`.
The second service adds `--ocf-wt`. A setup client fills a 16 MiB relation
with block-specific contents, reads it back and disconnects. Every window
uses one new port, one client thread and the same service within each
device. The client uses `retained-token`, not `adaptive-poll`.

Each window reads 1,024 ranges, either single pages at stride 977 modulo
2,048 pages or sequential 16-page requests wrapping at EOF. The same
sequence is submitted in every arm. The control uses synchronous
`Client::read_pages` (output depth 0); the other arms refill one pipeline
as replies arrive. Four rotations put each arm in each position. Connection,
setup and teardown are untimed. Throughput includes copying and checking
every byte. Per-request latency runs from before submission to consumption
and matching, before the byte comparison; it includes time spent processing
other completions. It is not device latency.

## Results

All 65,536 reads across 64 windows verified. Medians of four runs, in
**requests per second** (one 128 KiB request counts once):

| Backing / request | Synchronous | Pipeline 1 | Pipeline 2 | Pipeline 4 |
| --- | ---: | ---: | ---: | ---: |
| AIO / 8 KiB | 5,142 | 5,044 | 6,602 | 13,957 |
| AIO / 128 KiB | 2,013 | 2,008 | 2,022 | 2,018 |
| OCF WT / 8 KiB | 26,980 | 26,019 | 58,863 | 87,923 |
| OCF WT / 128 KiB | 11,767 | 11,796 | 17,308 | 18,756 |

Median of per-run **p99 in microseconds**:

| Backing / request | Synchronous | Pipeline 1 | Pipeline 2 | Pipeline 4 |
| --- | ---: | ---: | ---: | ---: |
| AIO / 8 KiB | 239.2 | 247.7 | 372.9 | 372.0 |
| AIO / 128 KiB | 649.5 | 548.2 | 10,711.0 | 12,655.5 |
| OCF WT / 8 KiB | 51.1 | 50.8 | 59.4 | 76.7 |
| OCF WT / 128 KiB | 107.5 | 107.6 | 144.2 | 254.6 |

At depth four, 8 KiB throughput was 2.71x synchronous on AIO and 3.26x
on OCF. For the same 1,024 requests, median combined client-thread and
reactor CPU fell from 220.1 to 92.8 ms on AIO and 57.5 to 22.8 ms on
OCF. These are Linux `schedstat` runtime deltas for those two threads,
not full process accounting. The OCF windows were short.

For 128 KiB reads, OCF throughput rose 1.59x. On plain AIO it was flat,
while p99 rose from 0.65 ms to 12.66 ms. The probe does not isolate
device scheduling, reactor delays or client reaping as the cause.
Configured window size is not measured native queue depth.

This experiment supplies independent requests in advance. A dependent
point lookup cannot necessarily do that. PostgreSQL's buffer pins,
lookahead, checksums, concurrent waiters and SQL execution are outside the
measurement. See [PG19 integration requirements](../architecture/postgresql-smgr-api.md#asynchronous-service-reads)
before using these results to plan a database experiment.
