# Foreground waits during updates

**Question.** Why do reads stall while the file service handles updates?

**Decision.** Measure queueing separately from file execution. Test unrelated growth and read overlap before changing write ordering.

[Benchmark guide](../benchmarks/README.md) | [Methodology](../benchmarks/methodology.md)

## Where update backends wait

For a separate diagnostic, use the same release binaries and
`PG_SPD_BENCH_TEST_PG_CONFIG` / `PG_SPD_BENCH_TEST_SERVICE` as the
[file-service checkpoint probe](checkpoint-writes.md#what-a-postgresql-checkpoint-actually-sends):

```sh
cargo test --release --locked -p pg_spd_bench --bin pg_spd_bench \
    checkpoint_writes::updates::profile_foreground_waits -- --exact --ignored
```

This repeats the four-client update case three times each for native and
buffered service, alternating order. Only the tagged pgbench connections
enable `track_io_timing` and `track_wal_io_timing`; `pgbench -r` records
per-command elapsed time. The primary TPS comparison remains uninstrumented.
`foreground.json` contains before/after `pg_stat_io` deltas for normal-context
client backends, excluding the checkpointer and WAL writer. Operation counts
cover the fixture's client backends, while I/O timers cover the tagged
connections. These are **whole-workload backend milliseconds per committed
transaction**, not the time of one syscall or a phase-specific latency.

An independent connection polls `pg_stat_activity` for only the tagged
backends, sleeping 10 ms after each query. `wait-samples.json` retains the
query's start and end times and all reported events, including idle/client
waits and no reported wait. `foreground.json` splits observations into
checkpoint and between-checkpoint phases: polls must be wholly inside the
logged transaction span and must not straddle a checkpoint boundary.
Percentages below are shares of **backend observations**, not shares of
transactions or an exact timeline. No reported wait does not imply CPU use.

### Results

All six local ext4 cases passed the same restart and digest checks
(18,432 updates, 18 checkpoints). Medians of the three per-case results:

| Four clients | Native md | Buffered service |
| --- | ---: | ---: |
| Foreground relation read ms/transaction | 0.009 | 0.771 |
| Foreground relation write ms/transaction | 0.007 | 0.240 |
| Foreground relation extend ms/transaction | <0.001 | 0.257 |
| Foreground WAL write ms/transaction | 0.015 | 0.017 |
| Foreground WAL fsync ms/transaction | 0.784 | 0.769 |
| pgbench mean `UPDATE` latency (ms) | 0.154 | 1.331 |
| pgbench mean `END` (commit) latency (ms) | 2.957 | 2.247 |
| Between checkpoints: `LWLock:WALWrite` / `IO:WalSync` | 57.0% / 23.5% | 35.0% / 19.2% |
| `Extension:PgSpdIpc`, between / during checkpoints | 0% / 0% | 24.6% / 47.1% |

WAL synchronization was expensive in both modes, but its measured cost per
transaction did **not** increase with the service. The largest measured
increase was relation reads, despite similar read counts (3,491 native vs
3,475 buffered per case). Infrequent relation growth also mattered: just 48
foreground extends per case in both modes. The `UPDATE` got slower, not the
commit. These timers and sampled waits overlap; do not add them. `PgSpdIpc`
includes waiting for the storage owner to schedule and finish work, not just
message transit. The next comparison should separate service queue delay
(especially around durable grow and checkpoint barriers) from file-job and
reply time on the foreground read path, keeping the WAL settings fixed.

## Why foreground reads wait

With the same release binaries and environment, select
`checkpoint_writes::updates::profile_read_path`. This runs only the four-client
buffered policy, three times. It samples every page exchange, enables the
service's bounded `--trace-reads` option, and signals the service window
around measured pgbench work (excluding the final checkpoint and restart).
These diagnostic runs are not the primary throughput comparison.

`read-path.json` selects the four tagged pgbench backend PIDs observed inside
the transaction interval. The service uses one monotonic clock for read
milestones and exclusive lifecycle spans. The latter run from dispatch until
the coordinator regains the store, **not** just the time in `fsync`. For each
read the probe intersects its admission-to-selection interval with each hold.
Only the overlap counts: a read admitted midway through a growth operation
is not charged for the entire grow. `Sync` is counted as a checkpoint barrier
only for the fixture's checkpointer PID. The probe rejects dropped samples,
undelivered reads, overlapping lifecycle holds, or a mismatch with the
client read count or service histogram totals. SQL checkpoint intervals and
wire-level `Sync` holds are different measurements.

All three runs reconciled after restart: 9,216 transactions, nine checkpoint
barriers, and 10,215 one-page read replies, all to the four pgbench backends.
Median of per-run **mean microseconds per read** on the local ext4 fixture:

| Service read stage | us/read |
| --- | ---: |
| Admitted, waiting for coordinator selection | 513.1 |
| Preparing the file job | 3.4 |
| Submitted, waiting for a worker | 26.9 |
| Executing the file job | 4.7 |
| Worker completion to coordinator reap | 17.2 |
| Coordinator reap through reply/notification | 18.3 |
| Total, admission through reply | 582.9 |

Queueing accounted for **88%** of service elapsed time. The median individual
queue wait was only 1.1 us, but p99 was 10.8 ms. In each repetition 48 growth
operations and three checkpoint syncs held the whole store exclusively. About
**67% of total read queue time** overlapped growth and **28%** overlapped the
checkpointer's `Sync` (medians of per-run shares). Growth affected only
81-94 reads per run. Of the growth-overlap time, **66%** was spent waiting
for a *different* relation fork to grow (range 62-72%); all the rest was for
reads below the requested growth start on the same fork. The latter does not
by itself prove that it is safe to bypass ordering.

The client exchange averaged 676 us/read including its host wait; do not add
this to service time. Service timing excludes setup, transport backlog before
admission, and PostgreSQL resumption after notification. Per-read wait totals
can overlap across clients; they are not wall time saved by removing a hold.
The [growth experiment](growth-sync.md) tests serving **already-existing pages of other
forks** while a growth operation runs, preserving journal publication,
same-fork ordering, error fencing, and the checkpoint-wide `Sync` barrier.
This tests the observed source of delay without weakening durability to
speed up an already short file read.
