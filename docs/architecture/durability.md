# Durability and recovery

The [page store](page-store.md) owns journal and logical length ordering.
The [physical backend](storage-backend.md) supplies the durability barrier.
For operational steps after service failure, see [controlled recovery](../service/README.md#failure-and-controlled-recovery).

## Durability and failure contract

- Preserve WAL-before-data ordering in PostgreSQL's existing write paths. Keep
  `fsync`, full-page writes, and normal crash recovery enabled.
- An SPDK write callback does not by itself prove power-loss durability.
  Implement a tested, ordered device flush or equivalent supported guarantee.
  `spdk_blob_sync_md()` synchronizes blob metadata; it is not a substitute for
  proving data-cache flush semantics.
- By default, acknowledge mutations only after their data and
  required metadata are durable. This is intentionally expensive. Honor the
  callers' guarantees even when choosing stronger behavior than `skipFsync`
  requires. Group flushing concurrent requests is a compatible optimization:
  acknowledge only requests whose completed data and metadata are covered by
  the successful barrier. Track the durable frontier to avoid redundant flushes.
- With [checkpoint writes](../service/README.md#checkpoint-writes), only
  existing-page overwrites can use `BufferedWrite`. Success promises ordered
  visibility, not durability. A [queued SPDK write](../service/spdk.md#io-depth-and-queued-writes)
  can still be in flight after its reply. `Sync` must drain earlier writes,
  check their results and flush the store. A deferred failure fences the
  mount; it cannot be hidden by a successful flush.
- Checkpoint success must imply all required page and storage-metadata changes
  are durable. During recovery, start the service before PostgreSQL needs the
  selected relations and reopen the same mapping before WAL replay.
- Report service disconnects, I/O failures, corruption, and full-device errors
  using PostgreSQL's appropriate storage-error paths. Preserve cleanup work when
  a post-commit operation cannot be completed. Never report success or fall back
  to another backend after an uncertain write.
- A timed-out request may have executed. Do not automatically replay mutations
  across reconnects without an idempotency/recovery protocol. Treat loss of
  storage connectivity as a failed experiment requiring controlled recovery.

Clean shutdown, process crashes, and actual power-loss durability are separate
claims. A file-backed bdev smoke test cannot establish the last one.

## Recovery and failure correctness

Complete and test the shared metadata/replay transitions before claiming a
recoverable backend. Run the recovery suite with each backend. Enable checksums
and verify data after checkpoints, PostgreSQL restarts, forced
PostgreSQL/service termination, full-device failures, and interrupted lifecycle
operations. Test concurrent clients and background writes. Check acknowledged
transactions, WAL replay, fork contents, logical EOF, and mapping consistency.
Include a crash after a completed checkpoint so an incorrect checkpoint cannot
be hidden by replaying older retained WAL.

Initially exclude physical backup/restore, replication, database copying,
tablespace migration, database/tablespace deletion, and unlogged tables. Fence
unsupported paths explicitly, including `DROP DATABASE` and `DROP TABLESPACE`;
database-directory removal does not automatically delete external objects.
Expand this list only after their storage assumptions and recovery tests pass.
