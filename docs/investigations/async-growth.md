# Private prototype: asynchronous flush and unrelated reads during growth

**Question.** The [reactor trace](reactor-blocking.md) found two reasons
for a stalled read: exclusive growth and a blocking image flush. What
happens if we remove each constraint separately?

**Decision.** Keep both changes private. An asynchronous flush really did
let the reactor make progress, but did not by itself let a read pass a
growth operation. Read overlap alone gave the best four-client OLTP
point latency and throughput, at the cost of worse insert tails. Adding
async flush did not improve that tradeoff. Neither the installed SDK nor
the submodules nor the shipping runtime were changed.

## What changed in the experiment

One private Linux service binary, four configurations:

| Label | Image flush | Reads during `ZeroExtend` |
| --- | --- | --- |
| Control | Blocking `fsync` | Exclusive growth |
| Async | Linux AIO `IOCB_CMD_FSYNC` | Exclusive growth |
| Reads | Blocking `fsync` | Other live forks only |
| Both | Linux AIO `IOCB_CMD_FSYNC` | Other live forks only |

The native prototype replaced only the Linux flush submission path in
a private build of the [pinned SPDK AIO bdev](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/aio/bdev_aio.c#L249-L318).
It used `io_prep_fsync` on the bdev's existing descriptor and submitted
one request on its existing channel. Require one accepted submission,
track it as in flight and require a zero result through the normal AIO
completion path. No `RWF_NOWAIT` flag on flush, no `fdatasync`, and no
direct sync on the separate image lock descriptor. The Rust barrier
still goes through the SPDK descriptor, OCF write-through and the core
bdev. A separate syscall check verified full `IOCB_CMD_FSYNC` submissions
on the image. Initial image and directory creation still use `fsync`.

The Rust prototype only relaxed scheduling during queued **zero growth**.
Drain prior native writes and ensure capacity exclusively. Keep the
original logical EOF until zero fill, the data barrier, the 128-byte
length record and the journal barrier all succeed. During those four
phases, use cached handles to serve up to three reads on other live forks
within their existing EOF. Reserve one slot for growth. Stop at the first
ineligible request, including a same-fork read, control or write. Hold it
for normal dispatch, drain the selected readers before leaving the scope
and fence on uncertain growth. No same-fork shortcut, new allocation
policy, write merging, early growth acknowledgement or change to `Sync`.

## End-to-end PostgreSQL results

Use the [fixed mixes](mixed-polling.md#fixed-work), seed, SQL scripts,
CPU placement and durability settings unchanged. All arms used one
patched assertion-enabled PG19 build with `retained-token,adaptive-poll`
and the same service binary. The control selects the original algorithms
in that binary; it is not vanilla PostgreSQL. Fresh scale-1 fixtures,
8 MiB shared buffers, 64 MiB OCF device, queued writes at depth four,
PG on CPU 2, polling service on CPU 0, pgbench on CPU 3. Four rotations
per client count put every variant in every run position. No underlying
Linux service read bytes in any unprofiled window.

**OLTP mix**, medians of four unprofiled windows. TPS and per-class p99
exclude the final checkpoint. Each window has 6,144 points, 1,024
updates and 1,024 inserts. Last column pools points over 4.096 ms across
the four windows (24,576 points per row).

| Clients | Arm | TPS | Point p99 ms | Update p99 ms | Insert p99 ms | Slow points |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Control | 1,874 | 0.89 | 8.46 | 9.06 | 1 |
| 1 | Async | 1,824 | 0.91 | 9.94 | 10.25 | 0 |
| 1 | Reads | 1,858 | 0.91 | 8.76 | 8.87 | 4 |
| 1 | Both | 1,846 | 0.90 | 9.56 | 10.19 | 1 |
| 2 | Control | 2,517 | 1.32 | 9.51 | 9.12 | 173 |
| 2 | Async | 2,451 | 1.28 | 10.20 | 11.05 | 174 |
| 2 | Reads | 2,491 | 1.34 | 9.42 | 10.23 | 50 |
| 2 | Both | 2,539 | 1.00 | 10.30 | 14.51 | 63 |
| 4 | Control | 3,961 | 6.30 | 11.58 | 12.84 | 408 |
| 4 | Async | 3,760 | 7.42 | 12.97 | 11.66 | 417 |
| 4 | Reads | 4,162 | 2.11 | 11.42 | 18.07 | 190 |
| 4 | Both | 3,950 | 2.47 | 13.08 | 18.10 | 189 |
| 8 | Control | 4,587 | 8.53 | 18.95 | 25.49 | 472 |
| 8 | Async | 4,603 | 9.12 | 20.98 | 27.89 | 503 |
| 8 | Reads | 4,793 | 6.46 | 19.98 | 26.43 | 332 |
| 8 | Both | 4,783 | 7.65 | 18.97 | 27.94 | 317 |

At four clients both overlap arms improved point p99 in every pair.
Reads gained 5.1% TPS by medians, winning three pairs. Both lost 0.3%
by medians and worsened insert p99 in all four pairs. At eight clients
Both gained 4.3% TPS, winning all four pairs. Do not attribute all of
these changes to a shorter wait on identical I/O. With four clients
the median number of `zeroextend` callbacks was 40.5 / 44.5 / 30 / 31.5
in table order. Changing concurrency can change physical growth even
with the same committed SQL work. Insert p99 was noisy: 12.02-22.16 ms
for Reads at four clients.

Four-client OLTP cost per window, including final checkpoint. CPU is
sampled and can miss the last ticks of short-lived backends.

| Arm | PG CPU s | Service CPU s | Checkpoint ms | Elapsed s |
| --- | ---: | ---: | ---: | ---: |
| Control | 1.005 | 2.110 | 220 | 2.308 |
| Async | 1.085 | 2.405 | 209 | 2.407 |
| Reads | 1.050 | 2.060 | 225 | 2.216 |
| Both | 1.065 | 2.290 | 203 | 2.295 |

Other mixes, transactions/s, **Control / Async / Reads / Both**:

| Clients | Scans | Point + scan | Point + update |
| ---: | --- | --- | --- |
| 1 | 86.25 / 85.93 / 85.54 / 87.38 | 4,905 / 4,845 / 4,874 / 4,898 | 4,616 / 4,548 / 4,675 / 4,577 |
| 2 | 127.88 / 127.77 / 127.71 / 127.91 | 6,979 / 6,870 / 6,983 / 7,013 | 7,707 / 7,707 / 7,675 / 7,689 |
| 4 | 141.42 / 142.48 / 144.28 / 144.95 | 6,620 / 6,534 / 6,562 / 6,554 | 7,455 / 7,218 / 7,553 / 7,471 |
| 8 | 142.17 / 143.58 / 141.48 / 140.93 | 6,057 / 6,071 / 6,121 / 6,103 | 6,785 / 6,641 / 6,850 / 6,770 |

There is no general read-only improvement. Four-client point + update
point p99 was 1.11 / 1.27 / 1.10 / 1.09 ms but update p99 was 12.82 /
14.35 / 14.58 / 14.51 ms. Checkpoints took 172 / 158 / 170 / 167 ms;
elapsed including checkpoint was 2.392 / 2.450 / 2.359 / 2.384 s.

## Proving actual overlap

A separate [matched trace](reactor-blocking.md#match-the-request-not-just-the-transaction)
at four and eight clients measured the following across both write
mixes. Count a reply only if the read ran on another fork, was sent
and was received before the journal flush returned, **not** merely
before the scheduler finished draining. Gap share is the fraction of
barrier wall time covered by frontend loop gaps over 100 us.

| Arm | Growths | Mean growth ms | Two barriers ms/growth | Gap share | Early read replies |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control | 98 | 8.03 | 4.88 | 99.65% | 0 |
| Async | 111 | 9.10 | 6.04 | 0.13% | 0 |
| Reads | 83 | 8.35 | 4.85 | 99.48% | 265 |
| Both | 95 | 9.13 | 5.67 | 0.22% | 258 |

Async restored reactor progress but the barriers took longer on this
VM. With Reads, 261 of 265 replies landed during zero fill or journal
write. The other four fell inside the high-level barrier future, which
includes dispatch and completion outside the blocking syscall.

An independent repeat of Reads and Both timestamped the native module
itself. For Both the interval began after `io_submit` accepted a flush
and ended when the completion poller observed its result. **232 complete
client read exchanges** fit inside such an interval (193 at four clients,
39 at eight). There were 237 server replies within those intervals.
No reply occurred within a blocking `fsync` in Reads. This demonstrates
progress while the request was outstanding to the module, not the exact
kernel completion time. Both traces checked the depth bound, write-range
ordering, no same-fork growth overlap, no skipped earlier control/write,
and reader drain before leaving growth.

## Validation and reproduction

The private `async-growth-26.09` evidence archive holds deltas, driver
scripts, hashes, logs and analysis. These are experimental inputs, not
installed features. Use disposable copies of the working tree with the
[mixed benchmark](../../crates/bench/src/spdk_comparison/mixed.rs) and
SPDK `0bbb7fe4dccfb31e8d446da8822360704949d1e9`:

1. Apply `native.patch` to the Linux AIO module. Compile it against the
   matching installed headers and config; archive the new object with
   the existing AIO RPC object as `libprobe_aio.a`. Apply `prototype.patch`
   in the private project copy. Link only that test service with the
   private archive and use the four `arm` launchers. Check the actual
   native and scheduler flags in every service log.
2. Run `spdk_comparison::workload_mix` with the mixed benchmark CPU
   settings and the adaptive client. Recompute class counts and latency
   percentiles from raw logs; compare SQL script hashes with the original
   mix. Keep these rates separate from the diagnostic runs.
3. In a second copy apply `trace.patch` and use the prior private
   `pgbench.patch` for monotonic transaction and backend correlation.
   Run `spdk_comparison::workload_mix_profile`. For the extra timestamp
   pass add `clock.patch` to the native prototype and limit the runner
   to Both and Reads. Use `analyze.py` and `verify.py` on the traces.

The main run completed 2,629,632 transactions; the two diagnostics
added 328,704 and 164,352. All 76 fixtures reconciled after restart.
Five PostgreSQL scenarios covered WAL and checkpoint recovery, service
loss, cancellation and client reuse. Nine reactor tests passed.

In a separate fault build, report `EIO` instead of a successful native
completion for either the data or journal flush. Both cases rejected
growth, fenced subsequent read, sync and ping, and preserved earlier
contents on plain AIO reopen. Data-flush failure recovered the old EOF;
journal-flush failure recovered the new EOF with zeros. The latter is an
uncertain mutation, not rollback: the real flush succeeded before the
synthetic error. This does not test media failure or physical power loss.

The [follow-up insert trace](insert-locks.md) separates PostgreSQL
extension-lock waits, storage work and commit flush time. Keep the
synchronous control. Do not trade
away the [durability contract](../architecture/durability.md).
