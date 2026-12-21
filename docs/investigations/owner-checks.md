# Owner checks on an isolated SPDK reactor

**Question.** Can Linux `pidfd` replace the per-request owner probe? Does
the [previously observed](reactor-placement.md#what-notification-time-measures)
point-read latency represent work we could remove?

**Decision.** Keep fresh token and exact server-ID checks. Keep
`retained-token` opt-in: it improved reads here, but not all writes or
[earlier shared-CPU workloads](spdk-ipc-polling.md#retaining-client-owner-token-descriptors).
The four-client token mean includes long delays that moved to an unrelated
system call when measured separately. Do not budget the entire mean as
recoverable CPU time.

## Process lifetime is not token lifetime

The pinned iceoryx2 0.10.1 IPC monitor uses `FileLockMonitoring`. The
[retained path](../../crates/protocol/src/shm/token.rs) binds the original
state, cleaner and context files. It checks their identities, rereads the
16-byte context and inspects both POSIX locks on every probe. The client
also verifies the exact server port separately.

In a private Linux variant of
[`replaced_owner_context_rejects_mutation_even_with_live_server`](../../crates/service-file/tests/service.rs),
open a pidfd for the test's file-service child. Replace its context path
with a byte-identical copy on a new inode. Zero-timeout `poll(POLLIN)` on
the pidfd reported no exit both before and after the bound client rejected
`create` with `NotConnected`. Restore the original context: a fresh client
confirmed no relation was created. The pidfd became readable when the child
exited. Process-exit notification alone would miss this failure. It could
supplement a pending wait, but would not eliminate the pre-send checks.

## Matched SQL comparison

Both clients use `adaptive-poll`. **CAL / retained** below changes only
the extension's `retained-token` feature. Two pairs per client count,
reversing order. Medians of per-run measurements; transaction throughput
and p99 exclude the final checkpoint. PostgreSQL CPU is sampled per fixed
window including the final checkpoint, excluding pgbench and the dedicated
polling reactor.

| Clients | Workload | Transactions/s | Change | p99 ms | PG CPU seconds |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Point | 12,856 / 14,315 | +11.3% | 0.153 / 0.120 | 1.735 / 1.520 |
| 1 | Scan | 71.41 / 82.09 | +15.0% | 23.472 / 20.809 | 1.175 / 1.025 |
| 1 | Insert | 646 / 652 | +0.9% | 8.998 / 8.894 | 0.300 / 0.290 |
| 1 | Update | 512 / 525 | +2.6% | 9.017 / 9.054 | 1.235 / 1.090 |
| 4 | Point | 11,046 / 12,100 | +9.5% | 0.731 / 0.633 | 2.835 / 2.570 |
| 4 | Scan | 126.76 / 138.53 | +9.3% | 46.828 / 42.795 | 0.735 / 0.750 |
| 4 | Insert | 1,457 / 1,408 | -3.3% | 11.792 / 10.447 | 0.275 / 0.305 |
| 4 | Update | 1,163 / 1,155 | -0.7% | 12.276 / 13.324 | 1.235 / 1.210 |

Point and scan throughput increased in both pairs at both client counts.
Four-client inserts fell in both pairs; update direction varied. The
four-client backends shared one logical CPU, so the lower point throughput
than at one client is not a device scaling measurement. The two pairs are
exploratory, not a stability claim.

## Where the time went

One separate profiled pair per client count, mean microseconds per routed
read exchange, **CAL / retained**. `response_poll` includes bounded spinning,
validation and copying. All 150,659 sampled page exchanges across reads and
writes returned with one pre-send token probe and one server-ID check each.

| Clients | Workload | Token | Server ID | Response poll | Host wait | Total exchange |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 14.32 / 3.46 | 0.36 / 0.38 | 12.08 / 12.02 | 1.64 / 1.74 | 31.31 / 20.44 |
| 1 | Scan | 13.31 / 3.09 | 0.22 / 0.25 | 10.42 / 10.46 | 21.83 / 22.49 | 48.43 / 39.01 |
| 4 | Point | 29.10 / 13.14 | 0.47 / 0.49 | 12.72 / 12.85 | 14.83 / 8.25 | 61.55 / 38.95 |
| 4 | Scan | 13.15 / 3.40 | 0.16 / 0.18 | 11.26 / 11.45 | 75.32 / 81.68 | 102.38 / 99.21 |

Three additional private diagnostic builds timed the retained pre-send
read probe. Each ran separately from the throughput and standard profile
passes. Per-backend aggregates were emitted at client teardown and checked
against the window's returned read count.

1. **Wall time only.** At one client the probe averaged 3.67 us: 2.51 for
   three path checks, 0.51 for the context read, 0.33 for the cleaner lock
   and 0.32 for the state lock. At four clients, 938 of 17,869 point probes
   exceeded 32 us. These 5.25% of probes accounted for 63.38% of probe time.
   The others averaged 5.43 us. The slow probes averaged 169.72 us, of
   which 167.05 us appeared in path checks.
2. **First-syscall control.** Insert a timed `gettid` syscall immediately
   before those same checks. Of 17,821 four-client point probes, 893 exceeded
   32 us. In this slow group, `gettid` now accounted for 154.37 us and the
   paths only 5.21 us. Total mean probe time including `gettid` was 13.39 us
   versus 14.06 us without it. This is not a proposed optimization.
3. **Accounting overhead.** Bracketing with `getrusage(RUSAGE_THREAD)` and
   `CLOCK_THREAD_CPUTIME_ID` also changed where the delay appeared: the inner
   four-client point probe averaged 5.11 us but the enclosing token timer
   averaged 18.05 us. Those extra system calls perturb the interval, so this
   is not a direct estimate of time descheduled.

The tail is consistent with contention at a kernel scheduling boundary,
not proof of a particular scheduler cause or a slow filesystem. For the
next client-side experiment, separate adaptive spinning from receive,
validation and copy costs. Keep the same PostgreSQL CPU allocation and
check both point and scan workloads.

## Reproduction

Use the [equal-CPU environment](../benchmarks/methodology.md#spdk-aio-vs-upstream-with-an-equal-cpu-budget-linux)
with **two private, stopped copies of the same patched PG19 installation**.
Set `PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG` to the CAL copy and
`PG_SPD_BENCH_TEST_PG_CONFIG` to the retained copy. Set
`PG_SPD_BENCH_TEST_SERVICE` to the release OCF-enabled SPDK executable.
No vanilla or file-service executable is needed for the SQL comparisons.

```sh
cargo pgrx install --release -p pg_spd --features adaptive-poll \
  --pg-config "$PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG" --cargo=--locked
cargo pgrx install --release -p pg_spd --features retained-token,adaptive-poll \
  --pg-config "$PG_SPD_BENCH_TEST_PG_CONFIG" --cargo=--locked

export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::owner_checks \
  -- --exact --ignored --nocapture

PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-profile" \
  taskset -c "$PG_SPD_BENCH_SERVER_CPUS" cargo test --release --locked \
  -p pg_spd_bench --bin pg_spd_bench spdk_comparison::owner_checks_profile \
  -- --exact --ignored --nocapture
```

The selectors verify distinct extension hashes, matching PG executables,
CPU masks, direct image I/O and checkpoint writes. Runtime `7699504`,
PG19 `aea9f0b`, SPDK 26.09 `--queue-writes --poll-ipc --ocf-wt`. Reactor
on CPU `0`, PostgreSQL on `2`, pgbench on its SMT sibling `3`. The reactor
polls continuously, not in yield mode. Same [fixed work](five-way.md#reproduction)
per fixture, scale 1, 8 MiB shared buffers, warm file-backed OCF, not NVMe.
The two selectors cover 312,320 unprofiled and 156,160 profiled transactions.
Including the three temporary diagnostic passes, all 936,960 transactions
and 24 post-restart reconciliations succeeded. The pidfd test and extra
timers are not part of the production client.
