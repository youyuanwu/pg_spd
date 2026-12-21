# SPDK reply scheduling and idle CPU

**Question.** Does the [five-way IPC profile](five-way.md#ipc-diagnostic)
show an expensive notification operation, or time waiting to run? Can the
reactor use less CPU without slowing SQL?

**Decision.** Run the SPDK reactor on a [dedicated CPU isolated from PostgreSQL](../service/spdk.md#ipc-scheduling).
Continuous polling can use 100% of that CPU by design. For comparisons
with vanilla PostgreSQL, keep PostgreSQL's CPU allocation fixed and report
the additional reactor CPU separately.

The experiment below instead divided a fixed two-CPU budget. Restricting
PostgreSQL to one CPU shortened cached point exchanges but cost 35% of point
throughput. That result does not measure the effect of adding a dedicated
reactor CPU.

## Sharing versus splitting two server CPUs

The SPDK reactor ran on CPU `0` throughout. **Shared** allowed PostgreSQL
on `0,2`; **split** restricted PostgreSQL to `2`, leaving `0` for the
reactor. No extra CPU was added. The load generator stayed on CPU `3`,
an SMT sibling of `2`. This tests the cost of partitioning a small VM,
not the benefit of adding a physical core.

Four unprofiled pairs, reversing order each pair. Medians are **shared /
split**. CPU is PostgreSQL plus service CPU per run for the same fixed work,
including final checkpoints. Transaction p99 and throughput exclude them.

| OCF workload | Transactions/s | p99 ms | CPU seconds |
| --- | ---: | ---: | ---: |
| Point | 18,812 / 12,212 | 0.537 / 0.628 | 3.190 / 5.265 |
| Scan | 150.57 / 142.74 | 43.420 / 42.847 | 1.575 / 1.650 |
| Insert | 1,410 / 1,398 | 14.584 / 12.333 | 2.345 / 2.350 |
| Update | 1,132 / 1,152 | 12.349 / 12.064 | 4.080 / 4.130 |

Point and scan throughput fell in all four pairs. Median reactor runnable
delay during points fell from 468 ms to 0.17 ms **per window**, but
reactor runtime rose from 1.29 to 2.70 s. PostgreSQL used 1.91 / 2.56 CPU
seconds in 1.76 / 2.71 wall seconds. On the split mask it nearly saturated
its one CPU. Faster service replies did not compensate for lost backend time.

## What notification time measures

Two separate profiled pairs sampled every page exchange. Service profiling
covered point warmup and measurement only; the client deltas below exclude
warmup. Means in microseconds, averaged across the two runs per configuration:

| Stage | Shared | Split |
| --- | ---: | ---: |
| Client point exchange | 70.18 | 41.95 |
| Client host wait | 44.17 | 10.25 |
| Client response poll, validation and copy | 11.48 | 12.89 |
| Service admission through notification | 31.26 | 12.61 |
| Service reply notification | 14.50 | 2.00 |
| Service payload copy into IPC | 0.13 | 0.12 |

The service sends the response **before** notifying. A polling client can
consume it before notification returns. Host wait overlaps service work;
these are not additive costs. The improvement did not generalize to scans:
mean client scan exchanges took 78.83 / 89.50 us.

Two more diagnostic pairs used a private service build bracketing the
existing notification timer with `CLOCK_THREAD_CPUTIME_ID` and the sum of
voluntary and involuntary switches from `getrusage(RUSAGE_THREAD)`. Pooled
across successful single-page point read replies including warmup:

| Measurement | Shared | Split |
| --- | ---: | ---: |
| Notifications spanning a switch | 16,637 / 37,144 | 12 / 37,050 |
| Share of notification wall time in those calls | 89.37% | 0.13% |
| Mean notification wall time (us) | 14.62 | 1.90 |
| Mean wall time without a switch (us) | 2.81 | 1.89 |
| Mean CPU time including probe overhead (us) | 4.26 | 2.49 |

On shared CPUs, calls spanning a switch averaged 29.17 us. The 89% is
**not** a fraction spent off CPU: it includes work before and after each
switch. The outer CPU interval includes extra clock/accounting calls and can
exceed the inner wall interval. The probe cannot tell which thread ran next.
It does show why treating the full notification duration as removable CPU
work would overstate the opportunity.

## Private idle-backoff trial

With `--poll-ipc-yield`, the reactor still consumed essentially **100% of
one logical CPU** during a one-second quiet interval with unchanged storage
manager counters. Linux can immediately reschedule a yielding thread.

In a private build only, the existing idle branch kept yielding for 100 us
after first observing no loans and no active storage group, then requested
a 20 us sleep per idle pass. Receiving a request reset the timer. The
outstanding-I/O guard was unchanged. Both arms shared `0,2`. The requested
sleep is not an upper bound on wakeup latency.

Four reversed-order pairs with four clients and OCF. Median **yield /
backoff**. Idle reactor use fell to **7.8%** of one CPU.

| Workload | Transactions/s | p99 ms | CPU seconds |
| --- | ---: | ---: | ---: |
| Point | 18,249 / 22,274 | 0.552 / 0.475 | 3.235 / 2.395 |
| Scan | 156.40 / 165.93 | 41.155 / 38.886 | 1.565 / 1.050 |
| Insert | 1,437 / 1,412 | 15.364 / 15.804 | 2.290 / 0.665 |
| Update | 1,148 / 1,178 | 13.138 / 12.671 | 4.015 / 2.645 |

Both read workloads improved in every pair, but the point control ranged
from 13,766 to 19,637/s. Two additional reversed-order pairs per configuration
exposed regressions. Changes below compare throughput medians:

| Configuration | Point | Scan | Insert | Update |
| --- | ---: | ---: | ---: | ---: |
| One client, OCF | -15.2% | -0.2% | -2.6% | -3.7% |
| Four clients, uncached AIO | -1.0% | -3.8% | -4.8% | -8.7% |

One-client point p99 rose from 0.143 to 0.182 ms. AIO update time including
checkpoint rose from 3.19 to 3.47 s. Keep this prototype out of the service.
An event-driven experiment must account for [adaptive polling](../service/ipc.md#request-and-reply-notifications):
eligible reads currently skip the request event on polling ports. Simply
blocking on the listener could strand them. A wakeable design must also
keep polling native work after a queued write releases its IPC loan.

## Reproduction and scope

Use the [five-way release builds and environment](five-way.md#reproduction)
with the patched PG19 installation and OCF-enabled service only. Runtime
code `9e6e8b9`, PG19 `aea9f0b`, SPDK 26.09. The two permanent benchmark
selectors use `--queue-writes --poll-ipc-yield --ocf-wt` and checkpoint
writes. Use a fresh output path:

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::reactor_placement \
  -- --exact --ignored --nocapture

PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::reactor_placement_profile \
  -- --exact --ignored --nocapture
```

Inspect `affinity.json`, `idle.json`, `rows.json`, `service-profile.json`
and per-workload `client-profile.json`. The thread-clock and sleep variants
were temporary experiments, not settings enabled by these commands.
All six runs together covered 128 windows, 1,249,280 successful transactions
and 32 post-restart reconciliations. These are short, warm, file-backed
experiments; none establishes NVMe performance or power-loss safety.
