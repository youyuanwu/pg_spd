# IPC round trips with a polling SPDK server

**Question.** Can the client avoid waking an already polling server, and
should PostgreSQL poll briefly for a read reply before sleeping?

**Decision.** Encode request and response headers once. Keep the default
wait behavior. Offer [adaptive polling](../service/ipc.md#request-and-reply-notifications)
only as an opt-in client feature: skip the read request event on polling
servers and back off after repeated spin misses. A fixed spin interval
helped point reads but slowed scans.

## Reproduction

Use two private installations of the same patched PostgreSQL `4542357`
binary. Install the `74b488c` control extension in one and the candidate
in the other. Build each release extension with `retained-token` and its
matching SPDK service with `ocf`. Enable `adaptive-poll` on the candidate
extension only. Use the [equal-CPU setup](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with `PG_SPD_BENCH_TEST_PG_CONFIG` and `PG_SPD_BENCH_TEST_SERVICE` pointing
to the candidate. Neither unmodified PostgreSQL nor the file service is needed.

```sh
export PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG=/path/to/control/bin/pg_config
export PG_SPD_BENCH_TEST_CONTROL_SERVICE=/path/to/control/pg_spd_service_spdk
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::ipc_round_trip \
  -- --exact --ignored --nocapture
```

Both arms use `--ocf-wt --queue-writes --poll-ipc-yield` with
`pg_spd.checkpoint_writes=on`. Four clients, 8 MiB shared buffers,
scale 1, ext4, server CPUs `0,2`, pgbench CPU `3`. Each fresh fixture
runs 32,768 point reads, 128 whole-heap scans, 3,072 inserts and
3,072 updates. The middle of three pairs reverses order. The runner checks
affinity, compares server hashes and verifies data after restart. TPS and
transaction p99 exclude the final checkpoint; CPU includes it and sums
PostgreSQL and service time per run before taking medians.

## Complete change vs main

The final comparison used the release client feature, not the adjustable
prototype. All 234,240 transactions succeeded across 24 windows; all six
fixtures reconciled after restart. Each cell is control / candidate.

| Workload | TPS | Transaction p99 (ms) | CPU (s) | Elapsed (s) |
| --- | ---: | ---: | ---: | ---: |
| Point read | 18,107 / 19,827 | 0.541 / 0.521 | 3.24 / 3.13 | 1.842 / 1.672 |
| Whole-heap scan | 138.28 / 152.74 | 42.825 / 43.613 | 1.54 / 1.55 | 0.948 / 0.850 |
| Insert | 1,446 / 1,443 | 11.271 / 15.137 | 2.26 / 2.26 | 2.192 / 2.213 |
| Update | 1,166 / 1,155 | 12.063 / 12.464 | 4.01 / 4.00 | 3.026 / 3.054 |

Point reads improved in all three pairs (+9.5% by medians). Scans improved
in two pairs (+10.5% by medians), but the control varied from 133.56 to
155.24 scans/s and the fastest control beat every candidate. Write TPS
changed by less than 1%; insert p99 increased. These are not grounds for
changing the default or projecting a speedup on other storage devices.

### Where the time went

Separate unpinned [profile runs](../benchmarks/profiling.md#optional-steady-state-profiling)
used one second of warmup, five measured seconds, four clients, `/dev/shm`
IPC and `--profile-io-every 8`. A wrapper added the same three SPDK flags
to `serve` only. The ordinary CLI used 4 MiB shared buffers for point reads
and `--scan-buffers-mib 8` for scans. Mean microseconds per sampled read:

| Stage | Point control / candidate | Scan control / candidate |
| --- | ---: | ---: |
| Encoding | 0.24 / 0.18 | 0.24 / 0.19 |
| Pre-send token check | 10.45 / 10.37 | 5.88 / 5.75 |
| Notify server | 2.73 / 0 | 1.88 / 0 |
| Response polling, validation and copy | 9.09 / 12.37 | 9.39 / 12.01 |
| Host wait | 38.69 / 37.42 | 34.06 / 34.51 |
| Whole exchange | 65.26 / 64.43 | 55.49 / 56.56 |

All 45,652 returned samples had one pre-send token and one server-ID check.
The notification disappeared, but polling cost more. This diagnostic did
not show a comparable drop in average exchange time. It runs under different
CPU placement and does not explain the entire fixed-work TPS difference.

## Why not suppress every event?

An initial build skipped all client-to-server request events on polling
ports. Point reads improved in all three pairs (median 17,811 to 18,253/s).
Inserts and updates were slower in all three, with medians of 1,435 to
1,415 and 1,146 to 1,111 TPS respectively. That small sample does not
establish causality. The narrower change leaves writes and control requests
on their existing notification path. Neither build skips the per-request
owner-token or server-ID checks.

Skipping just the read event without spinning did not establish a gain.
Across three new pairs, point reads were 18,048 / 17,969 per second and
scans 157.68 / 153.37 per second (control / candidate). Inserts were
1,460 / 1,433 TPS and updates 1,174 / 1,167 TPS. Saving the notify call
does not guarantee an earlier reply.

## Bounded client polling experiment

A separate diagnostic build varied only the initial read wait. On the first
empty poll for a polled server, it checked the pending response in a CPU
spin loop for at most the configured budget, bounded by the exchange
deadline and next liveness check. It did not drain the event descriptor
on each spin. A miss returned to the ordinary wait path. The server still
notified the client. These budgets are **not** production options.

Four rotations moved each budget through each position. The probe checked
the active budget after restarting PostgreSQL for each fixture. All 624,640
transactions and 16 restart reconciliations succeeded. Medians:

| Spin budget | Point reads/s | Point p99 (ms) | Scans/s | Scan p99 (ms) | Inserts/s | Updates/s | Point / scan CPU (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 us | 17,779 | 0.532 | 155.49 | 41.41 | 1,437 | 1,146 | 3.46 / 1.525 |
| 2 us | 19,719 | 0.508 | 148.79 | 42.03 | 1,382 | 1,130 | 3.11 / 1.570 |
| 5 us | 20,166 | 0.479 | 142.25 | 43.29 | 1,411 | 1,147 | 3.03 / 1.635 |
| 10 us | 20,959 | 0.455 | 143.60 | 43.04 | 1,425 | 1,139 | 2.80 / 1.625 |

At 10 us, point throughput rose 17.9% but scan throughput fell 7.6%.
Both directions held in all four rotations. Scan CPU rose while point CPU
fell. These results are for shared CPUs and a warm OCF working set, not a
dedicated polling core, cold direct I/O or NVMe. Spinning still allows
only one outstanding exchange per PostgreSQL process; it does not enable
asynchronous reads.

## Adaptive backoff

The next prototype reset its miss count on a spin hit. After four misses
it skipped 16 opportunities before probing again. Against a zero-spin
control with the same read notification suppression, three pairs gave
17,424 / 18,363 point reads per second and 149.02 / 154.23 scans per
second. Combined CPU seconds were 3.44 / 3.18 and 1.55 / 1.54 respectively.
Inserts were 1,430 / 1,433 TPS and updates 1,145 / 1,160 TPS. This small
experiment motivates testing the complete change against the original
client rather than treating the prototype's gain as a general speedup.
