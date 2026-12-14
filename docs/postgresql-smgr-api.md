# Experimental PostgreSQL smgr interface

Project-specific documentation belongs in this root repository's `docs/`
directory. Keep the PostgreSQL submodule's changes code-only; leave upstream
documentation unchanged.

## Callback registration and ownership

The PostgreSQL development branch exposes `f_smgr` in
[storage/smgr.h](../postgres/src/include/storage/smgr.h) and adds
`smgrregister()` and `smgrget()`. It follows Neon's extensible-smgr pattern, but
is a separate, PG19-specific experimental interface, not a compatible Neon or
upstream ABI. The current `PG_SPD_SMGR_API_VERSION` is 3; rebuild with `just init`.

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

All callbacks except init and shutdown are required. The API preserves the
existing md-oriented AIO and sync interfaces.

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
Builds without this callback API retain API-3
durable service writes but reject `pg_spd.checkpoint_writes=on`. Use matching
headers, server, and extension binaries.

## Rust adapter and error boundaries

The extension uses pgrx's generated `pg_sys::f_smgr` and callback signatures
directly. `crates/core/src/smgr.rs` owns registration, md delegation, routing,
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
[storage/aio.h](../postgres/src/include/storage/aio.h) for completing an
already-read result with `io_method=sync`, without storing an FD or using an I/O
executor.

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

## Service-wait integration probe

The extension's superuser-only `pg_spd_service_ping()` diagnostic validates a
separate PostgreSQL-aware IPC wait adapter without changing smgr routing.
It waits on the iceoryx2 notification descriptor, backend latch, and
postmaster-death event, and runs guarded PostgreSQL interrupt checks outside
iceoryx2 calls. Pending response loans and the process-local client are dropped
on query cancellation; detecting postmaster death releases them before exiting
the orphan backend. See the [service wait probe](storage-service.md#postgresql-wait-probe)
for setup and tests.

The opt-in [restricted service mode](storage-service.md#restricted-postgresql-storage-mode)
uses this wait machinery under smgr's existing interrupt protection. It drains
accepted work before allowing cancellation at the caller's safe boundary, and
fences external I/O across processes on failure or service-incarnation change.
Unlike the SQL probe, it does not interrupt an outstanding callback just to
cancel a query. Its wait set is explicitly freed and not attached to the
releasing transaction resource owner, allowing post-transaction cleanup.
IPC setup/teardown still performs synchronous library/filesystem operations.

See the [page-I/O design](spdk-page-io-design.md) for scope and architecture, and
the [development workflow](../README.md) for setup, configuration, and tests.
