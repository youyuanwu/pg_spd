# Experimental PostgreSQL smgr interface

Project-specific documentation belongs in this root repository's `docs/`
directory. Keep the PostgreSQL submodule's changes code-only; leave upstream
documentation unchanged.

## Callback registration and ownership

The PostgreSQL development branch exposes `f_smgr` in
[storage/smgr.h](../postgres/src/include/storage/smgr.h) and adds
`smgrregister()` and `smgrget()`. It follows Neon's extensible-smgr pattern, but
is a separate, PG19-specific experimental interface, not a compatible Neon or
upstream ABI. The current `PG_SPD_SMGR_API_VERSION` is 2.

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

## Synchronous completion without a file descriptor

The development branch additionally exposes `pgaio_io_complete_readv_sync()` in
[storage/aio.h](../postgres/src/include/storage/aio.h) for completing an
already-read result with `io_method=sync`, without storing an FD or using an I/O
executor.

The caller sets the target and registers appropriate result callbacks, performs
the synchronous read, and passes its byte count (or negative errno) to the
completion helper. Stage and completion callbacks then transfer/release AIO
pins, validate pages, and wake waiters normally. During the read, the handle
remains handed out and buffer I/O remains owned by the caller's resource owner;
an ERROR unwinds through its existing abort cleanup. No asynchronous completion
or custom checkpoint durability is provided.

The pg_spd proof uses `mdreadv()` and md's byte-result callback/error reporter.
A non-filesystem backend must define its own error semantics rather than assume
md's file-path messages are appropriate.

## Service-wait integration probe

The extension's superuser-only `pg_spd_service_ping()` diagnostic validates a
separate PostgreSQL-aware IPC wait adapter without changing smgr routing.
It waits on the iceoryx2 notification descriptor, backend latch, and
postmaster-death event, and runs guarded PostgreSQL interrupt checks outside
iceoryx2 calls. Pending response loans and the process-local client are dropped
on query cancellation; detecting postmaster death releases them before exiting
the orphan backend. See the [service wait probe](storage-service.md#postgresql-wait-probe)
for setup and tests.

This is not yet a safe drop-in for smgr callbacks. Each callback needs explicit
interrupt/lock/critical-section and accepted-write draining rules; abandoning a
response does not cancel service-side I/O. Relation pages still use md, and
IPC setup/teardown still performs synchronous library/filesystem operations.

See the [page-I/O design](spdk-page-io-design.md) for scope and architecture, and
the [development workflow](../README.md) for setup, configuration, and tests.
