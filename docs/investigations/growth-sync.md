# File growth and synchronization

**Question.** Can unrelated reads proceed during growth, and must growth sync unrelated dirty files?

**Decision.** Keep both experiments opt-in. Scoped sync still orders data before the journal and leaves other dirty files for a later barrier.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Overlapping unrelated reads with growth

Select `checkpoint_writes::updates::growth_read_comparison` in the
[foreground wait probe's release command](update-contention.md#where-update-backends-wait).
Both arms use buffered writes and the same four-client
workload; the only scheduler difference is the service's opt-in
[`--growth-reads`](../storage-service.md#bounds-notifications-and-ownership).
The probe alternates arm order across three repetitions, first with profiling
off, then in separate traced fixtures. It rejects reads selected during a
same-fork growth or any other lifecycle operation, and requires at least one
unrelated read to be selected **and replied to within the growth worker's
execution interval** in every enabled trace. Merely delaying collection of an
already finished growth does not count.

| Median of three four-client runs | Exclusive growth | Overlap enabled |
| --- | ---: | ---: |
| Overall TPS, profiling off | 959 | 985 |
| Overall transaction p95 / p99, ms, profiling off | 8.19 / 45.28 | 7.83 / 46.40 |
| Between checkpoints p95 / p99, ms, profiling off | 7.10 / 35.99 | 5.81 / 33.69 |
| Mean service read queue, us/read, traced | 553 | 453 |
| Service read queue p99, ms, traced | 12.75 | 7.55 |
| Queue time overlapping growth of another fork, ms/transaction, traced | 0.248 | 0.154 |

Across the three enabled traces **247** foreground reads finished during
growth (72, 95, 80); none did in the control arm. All 12 cases reconciled
after restart: 36,864 updates and 36 in-workload checkpoints. This confirms
the queueing mechanism, not a large application speedup: unprofiled TPS
increased 2.7% by the medians, the per-run TPS ranges overlapped, and overall
p99 did not improve. Reads can still wait behind earlier writes, lookups,
syncs, another read, or growth of their own fork. The option remains off by
default. Before loosening ordering further, measure allocation/zero-fill,
the data barrier and the journal barrier inside each growth operation.

## Where growth time goes

Run `checkpoint_writes::updates::profile_read_path` with matching release
binaries as above. It now writes `growth-cost.json` alongside `read-path.json`.
This diagnostic uses buffered overwrites, the default exclusive growth
scheduler, four pgbench clients, and the same fixed number of updates and
checkpoints. Service schema 8 reports actual `posix_fallocate` work (a
capacity hit does not count), positional writes, and both barriers. The
summary checks that each successful grow synced its data object and wrote
and synced one 128-byte length record. Disjoint stages must fit inside the
worker interval; file/directory `sync_all` times must fit inside their
respective barrier. **Do not add nested fsync times to barrier totals.**

All three ext4 runs reconciled after restart (9,216 updates, nine checkpoints).
Each had 48 single-page zero-extends: 384 KiB zeroed, 416 KiB physically
reserved by 13 allocations, and 6 KiB of length records. The table gives the
median of three per-run means over **all** growths, not just operations that
needed another allocation.

| Worker stage | ms/growth | Share of worker time |
| --- | ---: | ---: |
| Physical allocation | 0.015 | 0.10% |
| Zero fill | 0.023 | 0.14% |
| Data barrier, before writing the length record | 12.526 | 80.33% |
| Writing the length record | 0.017 | 0.11% |
| Journal barrier, before publishing EOF | 2.994 | 19.20% |
| Whole growth worker | 15.594 | 100% |

Across 144 grows, the data barrier synced the growing object 144 times and
other dirty objects **106 times**. Exactly 72 grows synced at least one other
object. Per growth, 6.56 ms was spent syncing the growing object and 5.97 ms
syncing other objects (38% of worker time). The journal barrier synced only
the metadata object, once per grow; neither barrier synced the directory in
this workload. There were no supplied payload writes. Barrier time accounted
for 99.3-99.6% of growth worker time across repetitions.

This identifies a candidate, not a measured TPS gain. The next comparison
should test growth-specific persistence of the data object followed by the
journal. Narrowing only the first barrier would just let the second global
barrier flush the same unrelated objects. A prototype must keep unrelated
buffered writes marked dirty for the explicit store-wide `Sync`, preserve
data-before-EOF and failure fencing, and pass crash/reopen tests before
comparing transaction latency **including the final checkpoint**. No barrier
was narrowed or removed in this measurement.

## Scoping the two growth syncs

Select `checkpoint_writes::updates::scoped_growth_comparison` in the same
release test command. Both arms use buffered overwrites, exclusive growth,
four clients and 3,072 seeded updates. Only the experimental arm passes
[`--scoped-growth-sync`](../storage-service.md#bounds-notifications-and-ownership).
The probe alternates arm order over three pairs, then repeats the comparison
in separate traced fixtures. It verifies account balances against history
after a PostgreSQL restart and compares the digest across arms. Performance
comes from the unprofiled runs: the total includes all three in-workload
checkpoints and the separately timed final checkpoint. The trace window
excludes that final checkpoint. `growth-cost.json` checks the target and
journal syncs for every grow and reports the number of dirty files covered
by each successful in-workload checkpointer `Sync`.

| Four clients, profiling off (median of three cases) | Store-wide growth | Scoped growth |
| --- | ---: | ---: |
| TPS | 968 | 1,033 |
| Transaction p95 / p99, ms | 7.92 / 46.11 | 7.68 / 38.08 |
| Final checkpoint alone, ms | 167 | 174 |
| Transactions plus final checkpoint, s | 3.384 | 3.185 |

All 12 ext4 cases reconciled after restart (36,864 updates, 36 in-workload
checkpoints). In the unprofiled comparison scoped growth improved TPS by
6.7% by the medians; total time including the final checkpoint fell 5.9%
and was lower in **each** pair. Some work moved to checkpoints, but that
doesn't explain away the gain in this workload.

The three traced cases per arm each had 48 grows. Across the 144 grows per
arm, unrelated file syncs fell from **124 to zero**; the growing file and
the journal still synced once each, in order, on every grow. Median of the
per-run mean growth worker times fell from **18.30 to 10.43 ms**. Across
the nine in-workload checkpoints per arm the dirty-file counts summed to
**19 versus 40**. These counts need not increase by 124: intervening
writes to the same file can coalesce. The file-backend failure test also
checks the distinction directly: a bad unrelated dirty descriptor doesn't
fail scoped growth, but must fail the next store-wide barrier. This is
evidence for avoiding redundant file syncs, not an estimate of IPC cost
or a power-loss qualification. The flag remains off by default.

## Four-client updates against unmodified PostgreSQL

The earlier `md` cases used native storage with the extension unloaded **in
the patched server**. To measure a separate unmodified upstream install, use
the same release probe with one additional path:

```sh
PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG=/path/to/upstream/bin/pg_config \
PG_SPD_BENCH_TEST_PG_CONFIG=/path/to/patched/bin/pg_config \
PG_SPD_BENCH_TEST_SERVICE="$PWD/target/release/pg_spd_io" \
    cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::compare_upstream_updates -- --exact --ignored --nocapture
```

Only the `md` arm uses upstream binaries, with no extension or file service.
Each arm uses its own install's `postgres`, `initdb` and `pgbench`. The probe
checks the version, compiler and CFLAGS and records both installs' configure
arguments and binary hashes. It rotates the four arms over three repetitions,
with profiling off, the same 3,072 seeded updates, four clients, and three
explicit checkpoints per case. The final checkpoint is timed separately.

On local ext4, upstream was built from unmodified `REL_19_STABLE` commit
`5fb0166`, the fork point. The routed server was `4542357` with the release
extension and file service at `3a2980c`. Both PG19 builds used the same GCC
flags (`-O2`, assertions enabled) and configure options apart from install
prefix. All 12 cases completed with no failed transactions, the same balance
digest, 4 MiB shared buffers and synchronous I/O.

| Median of three runs | TPS | % of vanilla TPS | p50 / p95 / p99, ms | Elapsed incl. final checkpoint, s |
| --- | ---: | ---: | ---: | ---: |
| Unmodified PostgreSQL | 1,227 | 100.0% | 2.47 / 4.37 / 22.67 | 2.718 |
| Service, durable per write (default) | 343 | 27.9% | 8.75 / 28.41 / 40.97 | 9.836 |
| Service, buffered | 988 | 80.5% | 2.55 / 8.21 / 43.43 | 3.314 |
| Service, buffered + scoped growth sync | 1,030 | 83.9% | 2.50 / 7.10 / 36.04 | 3.197 |

The fastest service configuration took 17.6% longer end to end. Its TPS
range (1,028-1,075) did not overlap vanilla's (1,222-1,228). Median
transaction latency was nearly identical, but overall p99 was 1.59x vanilla.
The gap also exists between checkpoints: 1,160 vs 1,481 TPS and 26.50 vs
7.92 ms p99. The final checkpoint itself was not slower (176 vs 192 ms).
These are fixed-work, four-client `pgbench -N` results, not estimates of
production throughput, scan performance, or pure IPC overhead.
