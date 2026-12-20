# IPC latency references

**Question.** Are pg_spd read round trips close to the underlying library
or to published shared-memory IPC figures?

**Decision.** Keep iceoryx2. On this VM the pg_spd protocol took about
4-5 us more per median call than a simple iceoryx2 peer with similar
payload copying and wakeups. That is substantial for one page, less so
for larger replies. Waking two sleeping processes was much more expensive
than the difference between the two protocols. Neither comparison is
an estimate of recoverable SQL time.

## What other projects measure

- The [iceoryx2 v0.10.1 data](https://github.com/eclipse-iceoryx/iceoryx2/blob/v0.10.1/internal/plots/benchmark_mechanism_comparison_i7_13700h.dat)
  show 0.094 us at 8 KB on an i7-13700H. The [publish/subscribe loop](https://github.com/eclipse-iceoryx/iceoryx2/blob/v0.10.1/benchmarks/publish-subscribe/src/main.rs)
  busy-polls between threads and divides elapsed time by twice the
  iterations. Passing a loan is not copying and validating a page.
  Even the pinned [request/response benchmark](https://github.com/eclipse-iceoryx/iceoryx2/blob/v0.10.1/benchmarks/request-response/src/main.rs)
  measures request ping-pong and an established response stream separately
  with `u64` payloads. Neither is a full read RPC.
- The earlier [C++ iceperf example](https://github.com/eclipse-iceoryx/iceoryx/blob/9f9fb0d359f1805cdd38006c8aba6af6dbc2209e/iceoryx_examples/iceperf/README.md)
  reports 0.61 us for iceoryx and 6 us for Unix domain sockets at 8 kB
  on a Xeon E3-1505M v5. Both are [half the ping-pong time](https://github.com/eclipse-iceoryx/iceoryx/blob/9f9fb0d359f1805cdd38006c8aba6af6dbc2209e/iceoryx_examples/iceperf/base.cpp).
- A closer reference is FastIPC's [Linux x86-64 results](https://github.com/fastipc/fastipc/blob/26e07a8305c836a03b3ce07bb9987879ec4c2244/bench/alternatives/results/linux.json)
  for `service-1x1-16` and `service-1x1-1024` on an i9-13900H under WSL2.
  Its [native Rust client/server](https://github.com/fastipc/fastipc/blob/26e07a8305c836a03b3ce07bb9987879ec4c2244/bench/alternatives/rust/src/main.rs)
  measured iceoryx2 0.10.0 at 1.052 and 1.259 us p50 **round trip**,
  respectively. FastIPC's own figures were 0.262 and 0.448 us. This is
  a project-authored comparison, not a universal latency target.

## Same-machine controls

Two separate processes on the benchmark VM (Xeon Platinum 8573C, Linux
7.0.0-1024-azure). One outstanding request, server CPU 0, client CPU 2
on a different physical core, private `/dev/shm` namespaces, release Rust
1.100.1 and the workspace lockfile at `9c058ee`. The small-message control
used byte slices, one client slot, one server, polling and the library's
`loan_slice_uninit` plus `write_from_slice` on each side. Round-trip p50
was 1.985 us for 16 B each way and 2.294 us for 1 KiB each way. This is
the same order of magnitude as the external Rust service results, but
about 1.8-1.9x slower even without pg_spd. Hardware, scheduling, library
versions, clock sampling and build flags differ.

For the page controls, cells are **p50 / p99 microseconds per complete
call**, medians of ten windows. No disk, SPDK, PostgreSQL or worker queue
in any row. Each peer serves alternating in-memory patterns.

| Path | 8 KiB | 32 KiB | 128 KiB |
| --- | ---: | ---: | ---: |
| Bare iceoryx2, both spin | 3.960 / 4.597 | 9.323 / 16.162 | 29.477 / 36.770 |
| Bare iceoryx2, polled server and adaptive client | 4.048 / 4.835 | 9.116 / 16.064 | 35.076 / 47.745 |
| pg_spd, polled server and adaptive client | 8.090 / 14.732 | 13.273 / 22.111 | 40.156 / 54.686 |
| Bare iceoryx2, blocking both ways | 26.840 / 39.046 | 30.737 / 44.877 | 46.066 / 68.343 |
| pg_spd, blocking both ways | 31.804 / 45.504 | 35.800 / 53.315 | 51.088 / 68.892 |

The page controls use 105 request bytes and a 105-byte header plus the
page data in the reply. Both paths use initialized slice loans with the
same maximum message size, eight client slots, depth four, and one active
client. Both stage the reply from a warm buffer and copy it out at the
client. The bare peer checks a sequence number and echoes the header. The
pg_spd peer uses `Client::read_pages`, the normal server receive and reply
paths, request decoding, target checks, full response validation and fresh
owner checks. It is a test peer, not a page store.

The adaptive controls poll the server continuously, notify the client on
reply and spin for up to 10 us after an empty initial poll, skipping 16
opportunities after four misses. The bare peer has dedicated event
channels; pg_spd targets named listeners. The blocking controls signal
both ways and sleep on empty receives. The comparison includes these
differences, not just encoding. It uses standalone `EventWait`, not the
PostgreSQL latch adapter. Compare matched rows, not the fastest one
with a sleeping endpoint.

Two passes of five rotations, 512 warmups then 8,192 timed requests each.
Time from immediately before the client call through copy-out. Verify
every returned byte after timing. In all, 1,392,640 timed calls in 170
windows, excluding a separate instrumented pass. The 128 KiB results
were noisier: one pg_spd polling window had a 59.4 us median.

## Where to look next

In five additional instrumented windows per typed case, the median
**mean** 8 KiB polling exchange was 8.899 us. The fresh pre-send token
check took 2.901 us, exact server-ID check 0.211 us, request send 0.273 us
and host wait 0.031 us. The 1.060 us copy-out is inside the 4.106 us
response poll. In blocking mode, host wait alone averaged 20.429 us.
These nested wall times do not establish savings from deleting a stage.
Preserve [node and server identity checks](owner-checks.md).

The [PostgreSQL profile](backend-path.md) measured a different boundary:
one-client **mean exchange per routed read**, including the service and
backend wakeup. Compute it from `exchange_total.total_ns / samples`, not
per SQL transaction. OCF points averaged 18.61 us (18,329 reads), file
points 48.39 us (18,327). OCF scans averaged 34.88 us, of which 21.04 us
was host wait, with 86,629 pages in 22,463 calls. That wait overlaps
service execution. Do not subtract the test-peer medians from these
means to estimate device or IPC time.

For small requests, test whether the fixed client work can be reduced
without weakening liveness. For larger transfers, examine initialized
loan writes and the transition from polling to sleep. Evaluate one change
at a time against all four SQL workloads, including write tails and
checkpoints. A busy-spin transport benchmark alone cannot justify
dedicating another CPU to each PostgreSQL backend.

The isolated probe was a private integration test, not a production
transport or shipped benchmark selector. The local evidence archive
`ipc-reference-26.09` includes `latency.rs`, raw windows and `summary.py`.
To repeat with that source in a disposable checkout, place `latency.rs`
in `crates/protocol/tests` alongside the existing `support` module. Build
with `cargo test --release --locked -p pg_spd_protocol --features adaptive-poll,retained-token --test latency --no-run`.
Run the emitted test binary twice with `TMPDIR=/dev/shm taskset -c 2`
and `--exact latency --nocapture --test-threads=1`, then once with
`PROFILE=1` for stage timing. Use disk-backed temporary storage for builds.
