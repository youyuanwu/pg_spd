# What blocks an unrelated read during a write?

**Question.** The [mixed SQL comparison](mixed-polling.md) found that
most slow OLTP points started during a long write. Did the read actually
wait behind that write, and was there a page conflict?

**Finding.** In the two write mixes, 649 of 696 routed read exchanges
longer than 4.096 ms (93.2%) spent more than half their time waiting
before execution during another backend's `ZeroExtend`. Of those 649,
362 waited on a different relation or fork. The rest read ranges below
the growth start on the same fork. None of the 696 overlapped an active
buffered write to the same range while waiting. A further 29 spent more
than half their exchange waiting during `Create`; 18 remain unattributed
by that criterion. No slow read waited across a `Sync` execution.

**Decision.** Keep the existing ordering. Changing the spin budget,
raising IPC depth or prioritizing reads inside a page-I/O group cannot
remove an exclusive operation already in progress. There are two separate
constraints: global exclusion during growth and synchronous image flushes
on the polling thread. Neither dropping a barrier nor acknowledging
uncommitted EOF is a safe fix.

## Match the request, not just the transaction

Run both polling clients at 1, 2, 4 and 8 clients with the same four
[transaction schedules](mixed-polling.md#fixed-work), CPU placement,
queued checkpoint writes and OCF write-through. These are instrumented
diagnostics, not throughput measurements. Use the earlier uninstrumented
comparison for SQL rates. All counts below pool both policies unless noted.

| Timed window | Routed reads | Over 4.096 ms | Majority waiting during growth |
| --- | ---: | ---: | ---: |
| Scan only | 82,954 | 4 | 0 |
| Point + scan | 280,824 | 3 | 0 |
| Point + update | 75,438 | 348 | 318 |
| OLTP | 34,584 | 348 | 331 |

The threshold is a [profile histogram](../benchmarks/profiling.md)
boundary, not a timeout. All 703 long exchanges agreed in count with the
window histogram deltas. Growth dominated 332/351 slow reads with adaptive
polling and 317/345 with solo polling in write windows. No one-client
write window had a read over the threshold.

At four clients, **146 OLTP point transactions** exceeded 4.096 ms.
137 issued at least one routed read. For 115, growth overlapped the
pre-execution wait of their reads for more than half the **whole SQL
transaction**. For 75, growth of a different relation or fork alone
accounted for that much. This excludes update statements' own reads and
counts a point with multiple reads only once.

## Before admission versus after admission

The [reactor scheduler](../../crates/service-file/src/reactor.rs) can
run disjoint reads and buffered overwrites together. On a control or
lifecycle boundary it drains the group and awaits exclusive dispatch
before starting more storage work. The IPC frontend can still accept
loans while the storage future is pending, up to four outstanding.

Mean times **only for the 649 growth-delayed reads**. Admission delay
is from client submission return to frontend receipt, floored at zero
if the owner already received it. Queue time runs from receipt until
the first execution of the storage future. Growth overlap cuts across
both intervals; do not add it to them.

| Clients | Reads | Before admission ms | Admitted queue ms | Read execution us | Growth overlap ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 114 | 0.396 | 6.477 | 34.9 | 6.838 |
| 4 | 227 | 0.550 | 6.362 | 45.5 | 6.773 |
| 8 | 308 | 4.123 | 4.045 | 42.0 | 7.922 |

At eight clients, four loans were outstanding for **98.2%** of aggregate
pre-admission delay in this subset, versus 34.4% at four clients and
zero at two. Count a loan from receipt through response send return.
This is not the lifetime of the native write: **17,466** buffered writes
started during the write windows and all sent their reply before the
storage future completed. Check range conflicts through actual completion.
More frontend slots could move time from one queue to another.

## Where growth stops progress

The [page store](../../crates/storage/src/store.rs) ensures capacity,
zeros the new pages, persists the data, writes a length record and
persists the journal before exposing EOF. Inside the timed transaction
spans, 447 growths took 3,487 ms in total:

| Stage | Total ms |
| --- | ---: |
| Ensure capacity | 81 |
| Zero fill | 678 |
| Data barrier | 1,181 |
| Length-record write | 513 |
| Journal barrier | 1,032 |

The two barriers occupied 63.5% of growth time. The service was not
simply yielding an async task. Across the full service trace (463 growths,
including work outside timed transaction spans), gaps over 100 us between
frontend loop iterations covered 99.6% of data barrier time and 99.8%
of journal barrier time, but only 1.8% of zero-fill time.

Why: the [Rust flush future](../../rust-spdk-io/spdk-io/src/bdev.rs)
submits `spdk_bdev_flush_blocks` on the owner thread. In the pinned SPDK
26.09 [Linux AIO flush implementation](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/aio/bdev_aio.c#L309-L315)
the submission path calls `fsync` **before** completing the bdev I/O.
The linked `bdev_aio_submit_request` also contained that call.

In an independent four-client repeat, match successful `store.aio`
`fsync` calls on the reactor TID to the two barrier intervals. All 109
growths in the service trace (105 inside timed windows) had exactly one
image `fsync` per barrier. These calls covered 95.4% of data barrier
time and 96.3% of journal barrier time. Of 231 slow reads in write
windows, 226 were growth-delayed. **All 226** waited across an actual
image `fsync`, averaging 4.83 ms of overlap. Overlaps can charge the
same syscall to several readers. This is file-backed AIO, not NVMe.

## Reproduction and limits

The private build used the [mixed profile runner](../../crates/bench/src/spdk_comparison/mixed.rs)
with only the two service arms. No changes to PostgreSQL, the protocol
or the runtime are required in the working tree. The local evidence
archive `reactor-blocking-26.09` contains the diagnostic patches, raw
events, scripts, settings and hashes. To repeat in a disposable copy:

1. Apply `instrument.patch` to the mixed benchmark sources. Apply
   `pgbench.patch` to a private copy of PG19 `pgbench.c` and build it
   against the matching PG19 frontend objects. Only the diagnostic
   log changes: column four is the backend PID, and the end timestamp
   is the scheduled start plus measured latency on the monotonic clock.
2. Build both extensions and the SPDK service as in the mixed comparison.
   Set `QUEUE_TRACE` to a new private directory and run
   `spdk_comparison::workload_mix_profile`. Use separate output directories
   for each run. Buffer timestamps and operation identifiers locally,
   without page contents. Flush on process exit.
3. Use `analyze.py results trace` to match per-client transaction ordinals,
   backend PIDs, request IDs, operation and range. Require every read to
   fit in its transaction and agree with service and client counters.
   Intersect exclusive execution with the interval from the earlier of
   submission return and service receipt through storage execution start.
4. Repeat at four clients only under `strace -f --seccomp-bpf -ttt -T -yy
   -e trace=fsync`. Record the realtime-minus-monotonic offset before and
   after (difference below 1 us here). Use `analyze.py verify verify-trace`,
   `fsync.py` and `slots.py` on the captured output. Keep syscall tracing
   separate from the primary pass.

All 40 workload scripts matched the earlier comparison byte for byte.
The two passes matched 473,800 and 95,932 routed reads, completed 410,880
SQL transactions and reconciled ten fresh fixtures after clean restart.
No Linux backing reads were recorded in timed windows.

The [private prototype](async-growth.md) separates nonblocking flush
progress from read concurrency during growth. Require actual unrelated read
**replies** before growth finishes, as in the [file-service experiment](growth-sync.md),
while preserving data-before-EOF ordering, fencing, and checkpoint
drains. A nonblocking flush alone still leaves the scheduler exclusive.
The pinned [uring bdev](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/uring/bdev_uring.c#L732-L746)
does not advertise FLUSH, so it is not a drop-in durability control.
