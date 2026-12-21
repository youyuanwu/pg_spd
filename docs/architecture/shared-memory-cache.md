# Proposed shared-memory page cache

**Decision: prototype a bounded, service-owned read cache that PostgreSQL
can read directly.** On a hit, avoid asking the service to send bytes
already in memory. On a miss, use the existing iceoryx2 request/response
path. The service remains the only writer and the authority for storage
ordering, logical length and durability.

This is a design, not a runtime option. The experiments used immutable
snapshots, not a cache that can safely serve a changing database. Start
with synchronous reads on the single-reactor SPDK service. Leave the
file service, worker reads and recovery on their existing paths.

## Why put the cache here?

PostgreSQL already caches pages in `shared_buffers`. A hit there never
reaches pg_spd. On a miss today, even a warm OCF hit requires a backend
to send a request, the reactor to fetch and package the page, and the
backend to receive and validate the reply. Shared-memory **transport**
still requires both processes to run. A shared-memory **cache** lets
the backend satisfy a hit without scheduling a request on the reactor.

Three measurements led to this choice:

1. **The extension hooks were not the main cost.** The [six-path SQL
   comparison](../investigations/backend-path.md) put the md adapter
   within 1% of upstream on single-client points and scans. With warm
   SPDK, PostgreSQL instead spent about 6 ms more per scan in reads.
2. **Faster IPC alone did not close the gap.** [Loan and owner lookup
   changes](../investigations/ipc-loans.md) gave little repeatable SQL
   benefit. [Pipelining the captured scan](../investigations/scan-replay.md)
   delivered 2.21 times the OCF request throughput in replay, but the
   actual single-client SQL scan had no overlapping service admissions.
   Overlap is still useful to investigate for misses; it does not remove
   the cost of a hit.
3. **The location of the cached bytes mattered.** The [read-only
   comparison](../investigations/read-ceiling.md) held the SQL, buffer
   pool and CPU placement fixed. Memory IPC served pages from a sealed
   mapping through the normal service queue and reply path. Direct
   copied from a mapping in the backend with fresh owner checks.

| Single-client path | Points/s | Scans/s | Point + scan TPS |
| --- | ---: | ---: | ---: |
| Unmodified PG19, buffered md | 17,626 | 194.69 | 9,513 |
| Current SPDK with warm OCF | 14,412 | 85.38 | 4,884 |
| Memory IPC | 15,031 | 121.06 | 6,420 |
| Direct shared memory | 16,368 | 168.18 | 8,270 |

Memory IPC improved scans by 42% over OCF. Removing the page round
trip improved them another 39% over Memory IPC. The three routed paths
read the same median number of account blocks. This is evidence for
changing the warm read path, not evidence of an SPDK device limit or
a forecast for a cache with misses and invalidation.

**Throughput is not sufficient.** In the separate [CPU placement
study](../investigations/read-smt.md), four clients on two PostgreSQL
hardware threads reached 12,963 mixed TPS with Direct versus 9,387 with
OCF, but point p99 was 1.228 versus 0.373 ms. Backend CPU queueing
dominated 146 of the 163 slowest Direct points in the diagnostic pass.
Both threads shared one physical core. Measure mixed latency on more
physical cores before deciding whether to adopt the cache.

## Read path and ownership

```text
PostgreSQL buffer manager
    shared_buffers hit -> use PostgreSQL's page
    miss -> pg_spd smgr read
                |
                +-- complete, validated cache hit -> copy into PG buffers
                |
                +-- miss or concurrent change -> iceoryx2 Read
                                                     |
                                            service scheduler
                                                     |
                                          page store -> Blobstore
                                                     -> OCF (optional) -> device
                                                     |
                                          reply + optional cache fill

Writes, lifecycle operations and Sync -> iceoryx2 -> service scheduler
```

- **PostgreSQL** owns dirty buffers, pins, WAL, page verification and
  completion. The cache holds copies of storage pages, not tuples,
  transaction snapshots or pointers into PostgreSQL. It is not a
  write-back cache or a DMA target.
- **The service** allocates a private, fixed-size mapping per mount.
  It alone publishes, invalidates and evicts entries. Use bounded lookup
  and replacement, with no reader-maintained LRU or reader locks. If
  there is no space, skip the fill; never delay a storage operation to
  reclaim a slot. Account for metadata as well as page bytes.
- **Each post-fork client** negotiates support when binding to the
  service and maps the cache read-only outside critical sections.
  Validate layout version, bounds, cluster system ID, page size, exact
  server incarnation and a fresh mount ID. Use offsets, not process
  pointers. An unnegotiated cache leaves ordinary IPC unchanged. A
  mismatched advertised mapping is an error, not a cache miss.

The shared directory mirrors the [page store](page-store.md): map
`(tablespace, database, relfilenumber, fork)` to a live object ID,
generation and logical EOF. A page must match that incarnation and
block number. A physical allocation, hash match or reused locator alone
never proves a page is readable. `Nblocks` and `Exists` still ask the
service.

## When a hit is valid

Treat one existing read chunk as the unit of lookup and completion.
Never split a partially cached chunk into multiple requests.

1. Check the PostgreSQL storage fence, interrupt state and deadline.
   Read the mount health and a stable publication sequence. Check the
   live fork, entire range below EOF and every page tag.
2. Copy the pages while PostgreSQL still owns the incomplete I/O.
   Before accepting the copy, perform the [fresh owner-token and exact
   server-ID checks](../service/ipc.md#client-owner-checks), recheck
   health, both fences, deadline and sequence. Only a stable, healthy
   snapshot can complete through the [normal PostgreSQL callbacks](postgresql-smgr-api.md#synchronous-completion-without-a-file-descriptor).
3. On absence, eviction, a busy range or a changed sequence, discard
   the speculative result. Send **one ordinary read of the whole chunk**
   under the original deadline, with normal request validation and
   liveness checks. Overwrite every destination before success. Do not
   spin for a publisher. A failed health or identity check is a storage
   error, never permission to retry on another owner or md.

For a first prototype, use a single mount publication sequence. The
service marks it odd before a change and publishes a new even value
afterwards. Never hold it odd across device I/O. Readers must observe
the same even value around the whole copy. This can cause unrelated
misses, but a paused or dead backend cannot block eviction. Never wrap
a version back to a value an old reader could accept.

**A version check does not make a racing byte copy safe.** Use a
reviewed process-shared atomic representation for concurrently accessed
metadata and page words, with ordering that brackets the copy, or prove
immutable slot lifetime before reuse. Do not race ordinary Rust slices
or `memcpy` against a writer and rely on a later retry. Validate this
protocol and measure its copy cost before assuming the snapshot results
carry over.

## Ordering with writes and lifecycle changes

All mutations, including those from clients that never read the cache,
pass through the same scheduler. Publish invalidation **at admission,
before a mutation can wait in the queue, change storage or be acknowledged**.
A hit validated before invalidation may finish as an earlier read. A
later reader must miss and enter normal conflict ordering.

| Event | Service action |
| --- | --- |
| Successful storage read | Fill only from a complete successful read. Capture the fork's mutation generation at admission; reject a late fill if it changed, the object or EOF changed, or a conflicting mutation is pending. |
| `Write` or `BufferedWrite` | Invalidate the entire range and advance the mutation generation. Keep it unavailable through all earlier and overlapping writes. Refill only from a subsequent ordered read, not from the submitted write buffer. |
| `Extend`, `ZeroExtend`, `Truncate` | Conservatively invalidate the fork and block fills. Publish its new generation and EOF only after the page store commits the change. Regrowth cannot reveal a retained pre-truncate page. |
| Create, drop or redo recreation | Retire the old directory entry and all its pages. Publish only a live, committed mapping with the current object ID. Preserve tombstones and redo rules. |
| `Sync` or checkpoint | Drain and flush as today. Cache contents are disposable; they can never satisfy a barrier. |

For example, a [queued overwrite](../service/spdk.md#io-depth-and-queued-writes)
can return success while the native write is still in flight. Its old
page must already be unreachable. A reader arriving after the reply
goes through IPC and waits behind the reserved range. An older read
finishing late cannot put the old bytes back. A deferred write failure
fences the **whole mount**, including unrelated cached pages.

## Failure and recovery

A live owner is not proof of healthy storage. Make the service's
terminal fence visible in the mapping as part of the same failure
transition, not via a later notification. Cover native completion
failures, uncertain mutations, cancellation and shutdown. Once fenced,
no new hit or fill can succeed. A dead owner may leave apparently
healthy bytes behind; the independent liveness checks remain mandatory.

Never adopt a replacement mapping in a running cluster. Discard the
cache on service restart, reopen the authoritative journal and start
empty. Bypass hits and fills during WAL replay; replay mutations must
still invalidate any affected entries. Preserve the [durability and
controlled recovery contract](durability.md), including WAL-before-data,
data-before-EOF and no automatic replay of uncertain mutations.

## What would justify adoption?

1. **Prove correctness first.** Pause readers during copy, race fills
   with overwrites and eviction, stop a backend, truncate and regrow,
   drop and redo-create. Inject deferred write errors, owner replacement
   and service death. Verify exact bytes, checksums, EOF, fencing,
   checkpoint restart and WAL recovery against the uncached path.
2. **Measure the real memory tradeoff.** Compare cache off/on, OCF
   reduced or disabled, and spending the same RAM on `shared_buffers`.
   Keep total memory and CPU budgets comparable. Test cold and warm
   data, working sets larger than the cache and partial-hit vectors.
   Record complete hits, misses, invalidations, discarded fills, actual
   routed blocks, backing reads and CPU use.
3. **Decide on end-to-end SQL.** Repeat points, scans, mixed reads,
   updates and inserts with an isolated reactor and separate physical
   cores for PostgreSQL and the driver. Include per-class p99 and
   checkpoint time. Keep the cache off by default unless the measured
   benefit survives coherency costs without unacceptable latency or
   write regressions. Async misses and [growth stalls](../investigations/reactor-blocking.md)
   remain separate problems.
