# Experimental PostgreSQL smgr interface

Project-specific documentation belongs in this root repository's `docs/`
directory. Keep the PostgreSQL submodule's changes code-only; leave upstream
documentation unchanged.

## Build switch

The fork defaults to upstream storage behavior. `just init` passes
`--enable-pg-spd` to configure. For Meson use `-Dpg_spd=true`. Both set
`USE_PG_SPD` in the installed `pg_config.h`, so the server, extension headers
and pgrx bindings see the same API. Do not set it with a compiler flag or
define it in an extension. Rebuild the server and reinstall the extension
after changing the switch. It is independent of the runtime routing GUCs.

Keep registration, checkpoint barriers, buffer invalidation and non-FD AIO
under this one switch. With it off, the callback table is private to `smgr.c`,
the extra operations and exported entry points are absent, and PostgreSQL
uses the upstream buffer and worker paths. The Rust build checks `pg_config.h`
first because the unpreprocessed storage headers contain the guarded API
version even when the feature is disabled.

When updating the fork, review `git -C postgres diff <upstream-base> HEAD`
against the exact PG19 base. Keep one definition of the callback table and
reuse upstream AIO staging. Regenerate `configure` and `src/include/pg_config.h.in`
with the Autoconf version required by `configure.ac` when the option changes.
Check both builds in separate directories:

- **Off:** configure without `--enable-pg-spd`, build, and run
  `make -C src/test/regress check-tests TESTS='test_setup create_table'`.
  Verify that `smgrregister` is absent from the server and that building
  the extension against this installation fails with the enable-switch hint.
- **On:** run `just init`, `just install-release`, then
  `PG_SPD_TEST_PG_CONFIG="$PWD/.pgrx/pg19/bin/pg_config" cargo test --locked --release -p pg_spd_e2e --test smgr -- --include-ignored --test-threads=1`
  from the parent repository with its default `PGRX_HOME`.

## Callback registration and ownership

The PostgreSQL development branch exposes `f_smgr` in
[storage/smgr.h](../../postgres/src/include/storage/smgr.h) and adds
`smgrregister()` and `smgrget()`. It follows Neon's extensible-smgr pattern, but
is a separate, PG19-specific experimental interface, not a compatible Neon or
upstream ABI. The current `PG_SPD_SMGR_API_VERSION` is 4. Rebuild the server
with `just init` and reinstall the extension; do not mix callback-table layouts.

An extension loaded through `shared_preload_libraries` can copy the table
returned by `smgrget(SMGR_MD)`, replace callbacks, and register it with a unique
name and an `smgr_owns` callback. Registration copies the table and name into
postmaster-lifetime memory. Do not retain `smgrget()` pointers across further
registrations. For an md wrapper, leave init and shutdown NULL: the built-in
manager already invokes `mdinit()`.

When opening a new `SMgrRelation`, `smgropen()` tests registered ownership
callbacks in reverse registration order and caches the chosen manager ID for
that object's lifetime. If none claims the locator, it uses md. Ownership must
be stable across processes and restarts and must not consult catalogs: callers
include recovery and auxiliary processes. Relation persistence is not an
argument to this experimental API; it must not be inferred solely from the
temporary-backend identifier.

All callbacks except init, shutdown and `smgr_worker_readv` are required.
Version 4 adds that optional executor for [worker reads](#asynchronous-service-reads).
The API preserves the existing md-oriented AIO and sync interfaces.

Version 3 changes `DropRelationsAllBuffers()` to choose its optimized path from
cached sizes only. When any fork size is unknown it scans the buffer pool
instead of issuing a storage existence lookup. Deletion can run after a
transaction has committed, where a failed remote lookup must not raise ERROR
before the warning-only unlink callback is reached.

The optional `PG_SPD_CHECKPOINT_SYNC_CALLBACK` in `storage/sync.h` is additive;
it does not change `f_smgr` or the buffer-writing loop. At shared preload,
`RegisterCheckpointSyncCallback()` adds a mandatory barrier. At the end of
`ProcessSyncRequests()`, PostgreSQL invokes every registered callback with
interrupts held, after buffer writes/queued fsyncs and before publishing the
checkpoint or recovery restartpoint. This includes shutdown checkpoints.
Registration cannot replace an earlier barrier. An error prevents completion.
Builds without this callback API retain
durable service writes but reject `pg_spd.checkpoint_writes=on`. Use matching
headers, server, and extension binaries.

## Rust adapter and error boundaries

The extension uses pgrx's generated `pg_sys::f_smgr` and callback signatures
directly. `crates/extension/src/smgr.rs` owns registration, md delegation, routing,
and shared counters/failure fencing. PostgreSQL atomics protect counters and
the fence; pgrx's `PgSpinLock` protects the shared service incarnation.
`admission.rs` owns the utility/function hooks, and `service.rs` calls the
typed IPC client directly. There is no private ASCII-operation dispatcher or
hand-written C/Rust request structure.

Rust callbacks use `#[pg_guard]`; calls through saved PostgreSQL function
pointers additionally use `pg_guard_ffi_boundary`, just like generated
`pg_sys` calls. A failure guard fences storage when a service operation unwinds,
after its owned client/loans have been released.

There is no extension-side C shim. The wait set has a Rust RAII owner and no
transaction resource owner. The client's wait preparation hook creates it
outside critical sections and before submitting a request. Successful clients
and their wait sets are process-owned: commit/abort/prepare preserve them,
while process exit releases them. This keeps prepared resources available for
physical truncation after the size lookup, including post-transaction cleanup.
Relation close must not discard a client needed by another cached redo size.
Failed exchanges/unwinding release the client and fence storage; there is no
automatic reconnect/replay. Idle connected processes retain service admission
slots, so configure bounded service capacity with background/diagnostic headroom.
Optional `pg_spd.profile_io_every` sampling updates fixed-size shared histograms
after transport loans are released, outside iceoryx2 library frames. It adds no
PostgreSQL allocation or resource-owner attachment to critical callbacks.
Its snapshot function exposes cumulative counters; benchmark windows subtract
counter/bucket snapshots, not percentiles.
Unlink uses `PgTryBuilder` to
handle native PostgreSQL ERRORs and Rust panics after destructors run.
`PgTryBuilder` clears handled PostgreSQL error state; the callback then restores
the saved memory context/interrupt holdoffs and reports WARNING. Default md
errors are rethrown unchanged. Do not substitute plain `catch_unwind`, which
does not perform PostgreSQL error-state cleanup.

smgr's interrupt protection is either an interrupt holdoff or a critical
section. In particular, `RelationTruncate()`/redo enter a critical section
without necessarily adding a holdoff. Service failures there unwind into a
`PgTryBuilder` handler that reports PANIC with `ErrorContext` selected, so
pgrx diagnostic allocation is allowed without permitting normal allocations
in the critical path. Cold/unprepared critical I/O is rejected explicitly.
Redo truncation uses the supplied current size to ignore older targets beyond
an already-shorter EOF, rather than asking the store to grow it.

The Rust build script verifies the installed smgr API header and derives the
injection-point cfg from `pg_config.h`. Injection calls use a guarded Rust FFI
declaration (pgrx omits that header) and compile to a no-op when PostgreSQL was
built without injection support, matching its C macro semantics.
Tests check descriptor cleanup across repeated cancellation and injected
unlink-error handling followed by WAL cleanup.

## Synchronous completion without a file descriptor

The development branch additionally exposes `pgaio_io_complete_readv_sync()` in
[storage/aio.h](../../postgres/src/include/storage/aio.h) for completing an
already-read result with `io_method=sync`, without storing an FD or using an I/O
method to issue another read.

The caller sets the target and registers appropriate result callbacks, performs
the synchronous read, and passes the result in the units expected by those
callbacks to the completion helper. The md spike registers md's byte-to-block
callback and supplies bytes; the external service supplies successful blocks
directly without an md callback. Service read failures raise a storage ERROR
before staging. Stage and completion callbacks then transfer/release AIO
pins, validate pages, and wake waiters normally. During the read, the handle
remains handed out and buffer I/O remains owned by the caller's resource owner;
an ERROR unwinds through its existing abort cleanup. This read bridge does not
provide asynchronous completion or change checkpoint durability.

The default md proof still uses `mdreadv()` and md's error reporter.
Service reads use only the ordinary buffer completion/verification callbacks;
they never report an RPC failure as an md file-path error or supply an FD.

### Asynchronous service reads

The [standalone pipeline](../service/ipc.md#standalone-read-pipeline) does
not make `smgrstartreadv()` asynchronous. The issuing backend alone cannot
be responsible for reaping shared-buffer replies. It could block while a
second backend waits on one of its buffers, producing an undetected deadlock.
See [PG19's progress requirement](../../postgres/src/backend/storage/aio/README.md#deadlock-and-starvation-dangers-due-to-aio)
and `WaitIO()` in [bufmgr.c](../../postgres/src/backend/storage/buffer/bufmgr.c).

With [worker reads](../service/README.md#worker-reads) enabled:

1. The issuer prepares its client for possible synchronous fallback.
   `pgaio_io_start_smgr_readv()` stages `PGAIO_OP_SMGR_READV` using the
   normal target, shared buffer iovecs, pin transfer and handle generation.
   The shared handle identifies the preload-registered manager by ID; it
   never owns a Rust client, loan or process-local function pointer.
2. The [worker](../../postgres/src/backend/storage/aio/method_worker.c)
   wakes an idle peer for pending work before an external round trip,
   even if the ordinary fast-I/O heuristic would suppress that wakeup.
   The [executor](../../postgres/src/backend/storage/aio/aio_io.c) skips FD
   reopening and calls `smgr_worker_readv`. Each worker connects after fork,
   outside completion's critical section, with the same incarnation fence,
   deadlines and wait adapter as an ordinary backend. Forced synchronous
   execution and queue overflow use the issuer's prepared client, never md.
3. A validated reply is scattered before loan release. The executor returns
   a block count on success or `-EIO` on failure. The smgr result callback
   converts failure into a zero-block AIO error before buffer verification;
   the issuer can report it without treating a blob as an md file. The worker
   retains its submitted handle for native ERROR recovery until
   [completion](../../postgres/src/backend/storage/aio/aio.c). Normal buffer
   callbacks release pins, wake waiters and handle checksums. IPC failures
   fence storage; cancellation does not invalidate outstanding destinations.

This is concurrent execution across worker ports, not pipelining on one port.
See [SQL results and progress tests](../investigations/pg-worker-reads.md).

## Service-wait integration probe

The extension's superuser-only `pg_spd_service_ping()` diagnostic validates a
separate PostgreSQL-aware IPC wait adapter without changing smgr routing.
It waits on the iceoryx2 notification descriptor, backend latch, and
postmaster-death event, and runs guarded PostgreSQL interrupt checks outside
iceoryx2 calls. Pending response loans and the process-local client are dropped
on query cancellation; detecting postmaster death releases them before exiting
the orphan backend. See the [service wait probe](../service/README.md#postgresql-wait-probe)
for setup and tests.

The opt-in [restricted service mode](../service/README.md#restricted-postgresql-storage-mode)
uses this wait machinery under smgr's existing interrupt protection. It drains
accepted work before allowing cancellation at the caller's safe boundary, and
fences external I/O across processes on failure or service-incarnation change.
Unlike the SQL probe, it does not interrupt an outstanding callback just to
cancel a query. Its wait set is explicitly freed and not attached to the
releasing transaction resource owner, allowing post-transaction cleanup.
IPC setup/teardown still performs synchronous library/filesystem operations.

See the [page-I/O design](overview.md) for scope and architecture, and
the [development workflow](../../README.md) for setup, configuration, and tests.

## PostgreSQL integration work

The patch covers more than read/write callbacks. The following boundaries
determine which operations the [service mode](../service/README.md#restricted-postgresql-storage-mode)
can support.

1. **Storage-manager installation and selection.** The preload-only callback
   registration and physical-locator ownership interface is implemented, with md
   as the default and no changes to `SMgrRelationData`'s layout. Registration
   copies tables into postmaster-lifetime memory; the most recently registered
   claimant wins and the selected ID is cached for each SMgrRelation's lifetime.
   The wrapper copies md callbacks, omits duplicate md initialization/shutdown,
   and delegates directly. Custom per-relation state remains future work.
   Ownership cannot change per session or depend on catalogs.
2. **Complete lifecycle coverage.** The restricted service implements open/close, create/exists/unlink,
   read/write, extend/zero-extend, block count, truncate, prefetch, writeback,
   synchronization, and bounded vector/combine operations. Unlink failures warn
   and fence rather than raise an unsafe post-commit ERROR. Core API 3 removes
   existence probes from the buffer-drop optimization. A read/write-only
   callback pair is insufficient.
3. **AIO compatibility.** This baseline routes buffer reads through
   `smgrstartreadv()` even with `io_method=sync`. Its normal implementation uses
   file-descriptor-based AIO and completion callbacks. Therefore setting that
   GUC alone does not make an SPDK adapter work. The explicit synchronous bridge
   is now implemented and exercised by the md-backed spike: a distinct
   `PGAIO_OP_READV_SYNC` completion-only operation carries the supplied result
   through ordinary synchronous staging without an FD or a second read.
   Synchronous reading precedes AIO staging; the resource owner still owns buffer
   I/O until the completion helper transfers pins and calls ordinary callbacks.
   This bridge requires `io_method=sync`. Service failures raise ERROR before staging;
   successful block counts go directly to buffer callbacks, without md's
   byte/error callback. smgr interrupt holdoffs/critical sections drain requests
   before query cancellation. Transaction/startup clients prepare notification
   wait resources outside critical sections, including before VACUUM truncation.
   Critical failures report PANIC from ErrorContext; redo never regrows a fork
   for an older truncation target. Never invent a file descriptor for a blob.
4. **Sync and checkpoint integration.** Do not enqueue Blobstore objects into
   `md.c`'s filesystem-specific fsync machinery. The initial design makes every
   acknowledged data mutation durable and implements sync requests as real
   ordering/durability barriers. Later evaluate a service-wide durability barrier
   after checkpoint buffer writes and before checkpoint completion. It could
   avoid per-relation dirty tracking in PostgreSQL, but still needs core
   integration, ordered service-side tracking, immediate-sync semantics, and
   error handling.
5. **Filesystem assumptions outside smgr.** Audit relation-number collision
   detection, database/tablespace operations, size reporting, backup, and direct
   file-copy paths. For example, `GetNewRelFileNumber()` currently checks a
   filesystem pathname. For the disposable experiment, retain occupied
   identities/tombstones and fail non-redo creation on collisions rather than
   overwrite storage. This can defer allocator integration and reclamation, at
   the cost of bounded store growth and possible DDL failure. General reuse must
   account for external identities. Do not assume exposing smgr fixes those paths.

Useful starting points in this checkout:

- [Storage-manager dispatch](../../postgres/src/backend/storage/smgr/smgr.c)
  and [relation state/API](../../postgres/src/include/storage/smgr.h).
- [Buffer-manager read path](../../postgres/src/backend/storage/buffer/bufmgr.c),
  [AIO interfaces](../../postgres/src/include/storage/aio.h), and
  [existing md callbacks](../../postgres/src/backend/storage/smgr/md.c).
- [Relation-number allocation](../../postgres/src/backend/catalog/catalog.c).
