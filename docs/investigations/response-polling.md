# Client polling and page copies

**Question.** What accounts for the roughly 12 us of `response_poll` time
in the [isolated-reactor comparison](owner-checks.md)? Would a shorter
polling path improve SQL throughput?

**Decision.** Keep adaptive polling optional. Copying an 8 KiB point reply
took about 1.2 us. Most of the time went to spinning and draining events.
Spinning avoided a host wait for most cached point reads but rarely found
large scan replies. A private two-page spin limit improved four-client scans
in all four pairs, but the mixed workload results do not justify shipping a
fixed cutoff.

## Where the time went

In a separate diagnostic pair, mean microseconds per routed read with
the existing adaptive client were:

| Clients | Workload | Event drain | Receive | Spin | Decode and validate | Page copy | Response poll | Host wait |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 3.18 | 0.21 | 7.25 | 0.24 | 1.19 | 12.19 | 0.97 |
| 1 | Scan | 4.88 | 0.47 | 3.22 | 0.21 | 2.05 | 11.02 | 21.58 |
| 4 | Point | 3.82 | 0.37 | 7.03 | 0.31 | 1.19 | 12.84 | 10.80 |
| 4 | Scan | 5.03 | 0.49 | 3.54 | 0.23 | 2.44 | 11.90 | 73.90 |

`response_poll` includes the five preceding stages and timing overhead.
`host_wait` is separate. These are wall times, not CPU costs. The drain
clears queued listener events before the ordinary receive, including any
event left by a previous spin hit. Receive includes checking the sender.
Spin includes its repeated receives and overlaps service execution. Decode
and validation exclude the nested copy from the validated IPC loan into
PostgreSQL buffers. Scan exchanges can carry multiple pages.

The spin loop returned the reply for 95.5% of one-client and 92.3% of
four-client point exchanges, versus 12.7% and 13.7% for scans. These
fractions include exchanges that skipped spinning. With standard profiling
only, disabling the spin reduced one-client point `response_poll` from
12.30 to 6.91 us but increased host wait from 1.36 to 21.46 us. The full
exchange grew from 20.60 to 35.49 us. Cutting measured spin time is not
the same as reducing latency.

### Scan hits by request size

Successful spin receives / attempted spins, **not** all reads. Counts pool
the unchanged adaptive arm of both diagnostic comparisons. The client
backs off after misses; it did not attempt a spin for every request.

| Pages per request | One client | Four clients |
| ---: | ---: | ---: |
| 1 | 4,219 / 4,425 | 1,266 / 1,341 |
| 2 | 904 / 1,911 | 405 / 687 |
| 3 | 61 / 1,053 | 2 / 336 |
| 4 | 1 / 683 | 1 / 385 |
| 5 | 7 / 6,765 | 1 / 2,195 |

## Fixed-work SQL results

Each comparison used four unprofiled pairs per client count, reversing order
within each two-pair run. Each cell is **control / candidate**. Throughput
and per-run transaction p99 are medians, excluding final checkpoints. Use
only within-comparison controls: these were separate runs on a shared VM.

### No spin versus current adaptive spin

Both builds skip the request event for eligible reads and still notify on
replies. The no-spin control goes from the first empty poll to the existing
connection checks and host wait without entering the spin loop.

| Clients | Workload | Transactions/s | p99 ms |
| ---: | --- | ---: | ---: |
| 1 | Point | 12,603 / 14,306 | 0.135 / 0.120 |
| 1 | Scan | 79.60 / 81.63 | 20.899 / 20.063 |
| 1 | Insert | 625 / 642 | 9.495 / 9.015 |
| 1 | Update | 509 / 518 | 9.172 / 9.126 |
| 4 | Point | 12,164 / 12,076 | 0.601 / 0.634 |
| 4 | Scan | 138.26 / 126.90 | 42.709 / 48.608 |
| 4 | Insert | 1,405 / 1,392 | 11.900 / 10.074 |
| 4 | Update | 1,154 / 1,144 | 12.116 / 13.180 |

One-client point throughput rose 13.5% and improved in every pair. At four
clients it fell 0.7% with all backends sharing one logical CPU. Four-client
scans varied: adaptive polling lost 17.8% and 30.5% in the first two pairs,
then gained 1.5% and 1.2% on repeat. Do not treat the median loss as a
stable scan penalty.

### Current adaptive spin versus spinning only for one or two pages

The private candidate bypassed the spin loop for larger requests without
updating its miss count. In the four-client scan diagnostic this increased
the fraction of all reads completed by spinning from 10.3% to 20.3% while
reducing mean spin time from 3.19 to 2.38 us per exchange.

| Clients | Workload | Transactions/s | p99 ms |
| ---: | --- | ---: | ---: |
| 1 | Point | 14,298 / 14,462 | 0.122 / 0.119 |
| 1 | Scan | 81.96 / 83.73 | 20.649 / 20.860 |
| 1 | Insert | 651 / 652 | 8.880 / 8.925 |
| 1 | Update | 524 / 528 | 8.962 / 8.927 |
| 4 | Point | 12,172 / 12,045 | 0.631 / 0.641 |
| 4 | Scan | 136.37 / 144.20 | 43.813 / 42.163 |
| 4 | Insert | 1,430 / 1,387 | 9.981 / 13.233 |
| 4 | Update | 1,178 / 1,132 | 12.269 / 13.602 |

Four-client scans gained 5.7%, but inserts and updates were 3.0% and 3.9%
slower by median. Inserts had no routed reads and point reads were all
single-page. The cutoff cannot directly explain differences in these
unchanged paths. Test more workloads and uncached storage before drawing
a general conclusion. A useful next target is listener drain overhead,
while preserving wakeups and bounded event queues.

## Reproduction and limits

Use the [owner-check selectors and CPU placement](owner-checks.md#reproduction)
with the same isolated SPDK 26.09 service, patched PG19 `aea9f0b`, and
`retained-token,adaptive-poll` in **both** release extensions. Runtime
baseline `7699504`. The reactor polls continuously on CPU `0`, PostgreSQL
uses `2` and pgbench uses SMT sibling `3`. Same [fixed work](five-way.md#reproduction)
and warm file-backed OCF throughout. This is not direct NVMe evidence.

The selectors compare the supplied installations, not hard-coded client
features. For private variants change only the local `read_poll` filter
in `exchange_inner` in [shm.rs](../../crates/protocol/src/shm.rs):
always false for no spin, unchanged for adaptive, or additionally require
`header.count <= 2` for the size trial. Leave the capability in `submit`
unchanged; disabling `adaptive-poll` would also change request notifications.
Use `PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG` for the left column and
`PG_SPD_BENCH_TEST_PG_CONFIG` for the right. Run `owner_checks` twice per
comparison with fresh output paths. Run `owner_checks_profile` separately.

The extra diagnostic builds counted first-poll and spin hits, attempts
and waits per request size. They timed event draining and ordinary receive
separately, used the existing spin and delivery timer boundaries and kept
the existing nested copy timer. No clocks were added inside the spin loop.
Per-backend totals at exit matched the sampled exchange counts, requested
blocks and full poll, wait and exchange durations. All profiles retained
one fresh token and exact server-ID check per send. Neither private variant
nor the extra instrumentation is a production option.

Four throughput runs, one standard profile and two detailed profiles
completed 176 windows, 1,717,760 transactions and 44 restart checks.
