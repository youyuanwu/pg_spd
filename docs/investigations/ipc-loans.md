# Owner lookups and single-pass IPC loans

**Question.** Can we reduce the [measured IPC cost](ipc-reference.md)
without changing ownership checks, request sizes or PostgreSQL behavior?

**Decision.** Keep the existing protocol. Preparing token paths once saved
only 0.13 us on an 8 KiB round trip. Avoiding default initialization of
shared-memory loans helped large transfers, but not 8 KiB reads. The SQL
scan gain was small and did not consistently reproduce. Neither result
justifies new unsafe code on the storage path.

## Two independent experiments

Control: `7add986`, release Rust, iceoryx2 0.10.1, `retained-token,adaptive-poll`.
Use the [two-process probe](ipc-reference.md) with just the two typed modes.
For each prototype run control, candidate, candidate, control, five windows
per size and mode per run. Each window has 512 warmups and 8,192 timed
reads with byte verification after timing. Run one additional instrumented
pass per build separately. Server CPU 0, client CPU 2, private tmpfs IPC.

1. **Owner lookup only.** Store the three absolute token paths as C strings
   at bind time and call Linux `lstat` instead of `symlink_metadata`.
   Keep all three path identity comparisons, the context read, both lock
   queries and the exact server check on every submission. The median
   instrumented mean token time for polling 8 KiB fell from 2.900 to
   2.772 us. Uninstrumented p50 RTT went from 8.048 to 7.917 us. Stop here:
   this still requires the same six token syscalls. No SQL claim.
2. **Loan writes only.** Restore the original owner checks. Replace
   `loan_slice` with `loan_slice_uninit` on requests and replies. Split
   the exact loan at the encoded header length, initialize both slices
   with `write_copy_of_slice`, then call `assume_init`. Use the safe
   `write_from_slice` for contiguous raw messages. No staging allocation,
   wire change or change to targeting, validation or wakeups.

Full RTT in us for experiment 2, **p50 / p99**, medians of ten windows:

| Mode | Size | Control | Single pass |
| --- | ---: | ---: | ---: |
| Poll | 8 KiB | 8.03 / 14.97 | 8.04 / 14.67 |
| Poll | 32 KiB | 13.12 / 21.94 | 12.79 / 21.28 |
| Poll | 128 KiB | 39.91 / 53.50 | 37.49 / 50.24 |
| Block | 8 KiB | 31.64 / 45.37 | 31.92 / 46.43 |
| Block | 32 KiB | 35.24 / 50.65 | 35.26 / 49.54 |
| Block | 128 KiB | 50.86 / 69.86 | 48.27 / 64.81 |

## PostgreSQL: single-pass loans versus control

Two passes of four pairs at each client count, alternating order, with
the same binary hashes across passes. Fresh scale-1 fixtures, 8 MiB shared
buffers, synchronous reads, checkpoint writes, isolated polling SPDK OCF
write-through with queued writes at depth four. Same assertion-enabled
PG19 `aea9f0b` on CPU 2, service on CPU 0, pgbench on CPU 3 (shares a
physical core with PG). See the [backend comparison](backend-path.md)
for workload definitions. This compares **two routed builds**, not vanilla.

Medians of eight unprofiled windows per cell, **control / single pass**.
TPS and transaction p99 exclude the final checkpoint; sampled CPU seconds
include it. CPU measurements can miss short-lived processes.

| Clients | Work | TPS | Change | p99 ms | PG CPU s | Service CPU s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Point | 14,425 / 14,364 | -0.42% | 0.1165 / 0.1175 | 1.505 / 1.510 | 2.290 / 2.305 |
| 1 | Scan | 87.52 / 88.31 | +0.91% | 18.79 / 18.89 | 0.930 / 0.940 | 1.470 / 1.470 |
| 1 | Insert | 653 / 639 | -2.12% | 9.01 / 9.04 | 0.295 / 0.300 | 4.315 / 4.425 |
| 1 | Update | 522 / 519 | -0.71% | 9.05 / 8.88 | 1.085 / 1.095 | 6.000 / 6.050 |
| 4 | Point | 12,204 / 12,221 | +0.14% | 0.6235 / 0.6340 | 2.570 / 2.570 | 2.685 / 2.710 |
| 4 | Scan | 141.04 / 142.65 | +1.14% | 42.03 / 42.68 | 0.740 / 0.730 | 0.925 / 0.910 |
| 4 | Insert | 1,404 / 1,440 | +2.55% | 12.84 / 12.74 | 0.290 / 0.285 | 2.040 / 2.000 |
| 4 | Update | 1,170 / 1,169 | -0.08% | 12.33 / 12.47 | 1.155 / 1.170 | 2.880 / 2.860 |

One-client scans improved in all four initial pairs (median rates
86.13 to 88.40/s), but only two repeat pairs (89.34 to 88.17/s).
Four-client scans improved in seven of eight pairs, but point p99 was
higher in seven of eight. Four-client insert p99 changed direction between
passes. These small differences do not establish general gains or losses.

| Clients | Work | Final checkpoint ms | Wall time including checkpoint s |
| ---: | --- | ---: | ---: |
| 1 | Insert | 55 / 56 | 4.767 / 4.881 |
| 1 | Update | 338 / 338 | 6.233 / 6.286 |
| 4 | Insert | 55 / 56 | 2.254 / 2.203 |
| 4 | Update | 367 / 361 | 3.012 / 3.015 |

Both one-client paths had median 22,459 routed reads for 86,605 pages
per 128 scans, about 31 KiB per request, not 128 KiB. Four clients
shared more buffers (median 26,173 / 26,134.5 pages). Neither service
build recorded Linux storage read bytes during timed reads.

In a **separate** instrumented pair per client count, the one-client
service mean read loan time across the fixture fell from 1.816 to
0.632 us, but payload copy rose from 0.492 to 0.945 us. Looking only
at loan acquisition overstates the saving. One-client scan exchanges
averaged 36.86 / 34.45 us, including 22.88 / 20.67 us of host wait.
That wait includes service work and scheduling; it is not all avoidable
wakeup overhead. Both arms issued 22,536 scan reads for 86,614 pages
with a fresh token and server-ID check per submission.

Across both passes and the separate profile: 1,249,280 unprofiled plus
156,160 profiled successful transactions and 36 restart reconciliations.
These are clean restarts, not crash tests.

## Reproduce a paired IPC comparison

Use the [owner-check setup](owner-checks.md#reproduction) with two stopped
copies of the same patched PG19 installation. Install both release extensions
with `--features retained-token,adaptive-poll`. Build and preserve a separate
`cargo build --release --locked -p pg_spd_service_spdk --features ocf`
executable for each revision. Set `PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG`
and `PG_SPD_BENCH_TEST_CONTROL_SERVICE` to the control paths and
`PG_SPD_BENCH_TEST_PG_CONFIG` and `PG_SPD_BENCH_TEST_SERVICE` to the
candidate. The selectors require at least one differing extension or service hash,
identical PostgreSQL executables and event ID maximum zero in both arms.
Use an existing disk-backed work root and new output directories:

```sh
export PG_SPD_BENCH_SERVER_CPUS=0,2 PG_SPD_BENCH_CLIENT_CPU=3
for pass in first profile repeat; do
  selector=ipc_pair
  if [ "$pass" = profile ]; then selector=ipc_pair_profile; fi
  PG_SPD_BENCH_OUTPUT="$PG_SPD_BENCH_OUTPUT-$pass" \
    taskset -c 0,2 cargo test --release --locked -p pg_spd_bench \
    --bin pg_spd_bench "spdk_comparison::$selector" -- --exact --ignored --nocapture
done
```

The rejected prototypes are not runtime options. The local evidence archive
`ipc-loans-26.09` contains their patches, probe, raw logs, SQL snapshots,
hashes and validation script.
