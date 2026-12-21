# Why read overlap increased insert tail latency

**Question.** In the [private growth experiment](async-growth.md), why
did serving unrelated reads during growth raise four-client OLTP insert
p99 from 12.84 to 18.07 ms?

**Finding.** More backends reached the same table's extension lock while
another backend was still adding pages. Some queued behind several
successive holders before doing their own growth. This was the largest
change in the slowest inserts. Commit WAL flushes were occasionally slow,
but did not explain the regression with read overlap.

**Decision.** Keep the prototype private. Test shortening the time under
the extension lock by combining the zero writes for a single existing
multi-page request. Keep both durability barriers, the requested page
count and PostgreSQL's locking unchanged. This is a candidate, not a
measured fix.

## Original SQL result versus separate diagnostic

Use the four [prototype arms](async-growth.md#what-changed-in-the-experiment):
Control, asynchronous image flush only (Async), other-fork reads during
zero growth only (Reads), and both changes (Both). Each arm ran four
times with 1,024 inserts per OLTP window. The original unprofiled logs
show a change at the extreme tail rather than a uniform slowdown.

| Four clients | Median window p99 ms | Mean ms | Over 10 ms | Over 20 ms |
| --- | ---: | ---: | ---: | ---: |
| Control | 12.84 | 2.702 | 69 | 17 |
| Async | 11.66 | 2.779 | 84 | 15 |
| Reads | 18.07 | 2.717 | 67 | 32 |
| Both | 18.10 | 2.828 | 68 | 38 |

The original timestamps could show that a slow insert coincided with
another backend's growth. They could not tell whether PostgreSQL was
waiting for a lock, flushing WAL or doing other work. The remaining
tables use **new diagnostic runs**, not the throughput measurements.

## Direct attribution

Trace PostgreSQL's [extension lock](../../postgres/src/backend/storage/lmgr/lmgr.c),
the actual [WaitOnLock path](../../postgres/src/backend/storage/lmgr/lock.c),
and the [commit XLogFlush call](../../postgres/src/backend/access/transam/xact.c).
Join them to the SQL transaction, client IPC and service timeline.
Count only queued `LOCKTAG_RELATION_EXTEND` waits within the matching
acquisition, not the whole lock hold. Each wait includes the time until
the backend resumes. Lock **hold** time contains storage calls and is
not another additive category.

Take the slowest 11 inserts per window, including the nearest-rank p99
observation. Pool those 44 inserts per arm. Times are means in ms across
all 44, including zero waits. IPC includes all calls by the insert, not
just zero growth. Other includes the rest of SQL and pgbench elapsed time.

| Four clients | Waited | Waited across multiple holders | Lock wait | IPC | Commit flush | Other | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Control | 16 | 3 | 3.71 | 12.18 | 3.24 | 0.42 | 19.55 |
| Async | 17 | 7 | 5.11 | 12.62 | 10.26 | 0.46 | 28.46 |
| Reads | 40 | 24 | 13.30 | 14.00 | 1.58 | 0.39 | 29.28 |
| Both | 38 | 19 | 11.14 | 14.57 | 1.75 | 0.45 | 27.91 |

Reads had more mean tail lock wait than Control in every rotation.
Across **all** four-client inserts, 43 waited in Reads versus 17 in
Control. In Reads, another backend held the same table's extension lock
for 589 of 599 ms of accumulated wait. Of the 36 inserts over 20 ms,
35 waited. Median commit flush across all inserts was 2.09 ms in Reads
and 2.08 ms in Control. Async had eight tail inserts with WAL flush over
10 ms, including one over 80 ms; those outliers are retained.

The observed median window p99 in this diagnostic was 12.28 / 12.20 /
16.97 / 18.27 ms in table order. As an accounting check, remove each
insert's measured lock wait from **that insert**, then recompute window
percentiles. The resulting medians were 11.94 / 11.81 / 11.20 / 11.95 ms.
This is not a prediction of performance without locking: changing the
schedule would change other work too.

## How a read gets ahead of a waiting insert

In 15 of the 43 waiting Reads inserts and 19 of the 43 waiting Both
inserts, the same client had just completed an unrelated point read
during another backend's growth of the insert table, then joined the
lock queue **before that growth finished**. Neither exclusive arm had
such a sequence. This directly identifies one path to contention; it
does not explain every arrival.

One four-client Reads example, times relative to the peer's growth start:

| Time ms | Event |
| ---: | --- |
| 1.059 | Unrelated point read exchange finishes |
| 4.762 | Same client begins an insert |
| 4.789 | Insert enters the extension lock wait |
| 8.346 | First peer's growth finishes |
| 26.879 | Wait returns after overlapping three holders |
| 27.043-36.176 | This insert's own four-page growth executes |
| 37.980 | Insert transaction finishes, 33.218 ms after it began |

PostgreSQL [selects a batch size](../../postgres/src/backend/access/heap/hio.c)
before acquiring the extension lock. Its
[lock count](../../postgres/src/backend/storage/lmgr/lock.c) uses
`nRequested`, which includes granted requests, not only sleeping backends.
The [buffer manager](../../postgres/src/backend/storage/buffer/bufmgr.c)
limits additional pins, then holds the lock from the EOF lookup through
`smgrzeroextend`. Extra pages can serve later inserts, but already queued
extenders can still do their own growth.

| Four clients, main fork only | Growth calls | Pages | Multi-page calls | Median execution ms |
| --- | ---: | ---: | ---: | ---: |
| Control | 105 | 124 | 17 | 7.23 |
| Async | 103 | 128 | 17 | 8.04 |
| Reads | 61 | 136 | 42 | 8.36 |
| Both | 71 | 138 | 43 | 8.87 |

Every measured main-fork batch matched one plus the sampled request
count, capped at five pages in this fixture. In Reads, mean zero-fill
time was 1.09 / 2.19 / 3.06 / 4.13 ms for 1 / 2 / 3 / 4 pages. The
prototype issued one write per 8 KiB page. Combining those writes could
shorten multi-page holds, but would not remove the two barriers or
eliminate queueing behind single-page extensions.

At two clients only 2 of 4,096 Control inserts waited versus 27 in Reads.
At eight clients contention was already frequent among growth operations:
44 Control inserts waited versus 45 in Reads, with median waits among
waiters of 16.77 and 24.20 ms. Do not extrapolate the four-client
frequency change to every concurrency level.

## Reproduction and checks

Use the [mixed schedules](mixed-polling.md#fixed-work) and the private
traced builds from [async growth](async-growth.md#validation-and-reproduction).
In a disposable copy of patched PG19 `aea9f0b`, apply `pgprobe.patch`
alongside the private pgbench logging change. Build with the same
assertions, debug, injection points and `--enable-pg-spd` configuration.
Use the same `retained-token,adaptive-poll` client, CPU placement and
OCF service. The traced service hash matched the previous diagnostic.

Run `spdk_comparison::workload_mix_profile` privately with four rotating
arm orders, each at 4, 2 and 8 clients. Write monotonic timestamps to
bounded process-local buffers only in tagged OLTP sessions; flush at
exit. Match backend PID and transaction intervals to the original fixed
schedule, request IDs, relation/fork and growth phases. Check every
extension wait is inside lock acquisition, every insert growth is inside
the corresponding hold, and wait, IPC and commit flush do not overlap.

The 48 fresh fixtures completed 1,972,224 transactions and reconciled
after restart. All 49,152 OLTP inserts matched one commit flush across
224 backend sessions. No service backing reads were recorded during
timed windows. The local `insert-locks-26.09` archive contains the
diagnostic patch, validation scripts, SQL logs and selected OLTP traces.
Replaying the compact archive reproduced all insert records byte for
byte. No runtime or submodule change is required for normal builds.
