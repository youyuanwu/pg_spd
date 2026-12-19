# Running a storage service

Start with a [disposable file store](#run-a-disposable-service) or a
[file-backed SPDK image](spdk.md). To connect PostgreSQL, read the
[restrictions](#unsupported-operations) and use the cluster's actual system
identifier **before initializing the store**.

| Task | Guide |
| --- | --- |
| Size the file store and understand worker scheduling | [File service](file.md) |
| Build with the SPDK SDK, enable OCF or queue writes | [SPDK service](spdk.md) |
| Check client identity, liveness or the message format | [Shared-memory IPC](ipc.md) |
| Export service metrics and traces | [OpenTelemetry](telemetry.md) |
| Connect a disposable PostgreSQL cluster | [Storage mode](#restricted-postgresql-storage-mode) |
| Recover after a failed exchange | [Controlled recovery](#failure-and-controlled-recovery) |

## Service and client

`pg_spd_service_file` serves the shared page store through
[iceoryx2 0.10.1 request/response](https://docs.rs/iceoryx2/0.10.1/iceoryx2/service/port_factory/request_response/index.html).
It replaces the application's Unix-stream transport; there is no socket or
gRPC fallback. iceoryx2 owns the shared-memory queues, loans, request/response
association, and resource lifecycle. Its platform-specific event implementation
is an implementation detail, not a second application data transport.

`pg_spd_protocol` contains shared relation/operation types, a vercode header
codec, and the synchronous shared-memory client. The default `shm` feature
enables iceoryx2. The storage engine disables default protocol features so its
standalone backend/engine build does not require the IPC implementation.
Neither crate calls PostgreSQL APIs. Only IPC headers use vercode; page payloads
remain raw and the independently versioned storage journal is unchanged.

PostgreSQL uses md by default. An opt-in restricted mode connects its selected
tablespace's full smgr lifecycle to this file service, with PostgreSQL-aware
waits, interrupt draining, and shared failure/incarnation fencing. The
standalone default blocking client must not be used directly in a PostgreSQL
callback. The file service remains the default. The opt-in [SPDK service](spdk.md#spdk-file-backed-service)
implements the same IPC and store contract in a separate executable.

## Run a disposable service

Create separate private storage and IPC directories:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
install -d -m 700 "$PWD/.pgrx/io-demo/store" "$PWD/.pgrx/io-demo/ipc"
cargo run --package pg_spd_service_file --locked -- \
    init "$PWD/.pgrx/io-demo/store" 12345
cargo run --package pg_spd_service_file --locked -- \
    serve "$PWD/.pgrx/io-demo/store" "$PWD/.pgrx/io-demo/ipc" 12345 --max-clients 16
```

`12345` is a disposable example cluster system identifier. Initialization and
opening remain distinct: `serve` never initializes missing/corrupt metadata,
and repeated `init` fails instead of overwriting storage. The CLI uses 8192-byte
pages; library users can construct another supported page size.

For a larger or smaller disposable store, pass `--store-mib N` to **both**
`init` and `serve` (1-512, default 64). This caps aggregate object lengths,
not resident memory, and provisions 64 journal records per MiB. The persisted
journal size uniquely identifies the chosen capacity: a different value on
reopen is an error, not a resize. Omitting the flag opens existing default
stores without a format change.

`serve --max-clients N` configures 1-128 client ports (default 8). This bounds
registered connections, not just concurrent requests. Size it for every
PostgreSQL process that may use external storage, including idle ordinary
backends, startup, checkpointer/background writer, workers, and diagnostics.
Reserve headroom and constrain PostgreSQL connections/workers accordingly;
the service does not evict idle clients or grow capacity automatically.
For example, 16 slots can cover 12 ordinary connections plus four reserved
storage/diagnostic users, if that covers the configured worker population.
Exhausted admission is an explicit error and fences PostgreSQL external I/O;
it is not a signal to reconnect or replay. A different capacity cannot be
adopted while an existing request service remains registered. Stop all users
and use a fresh private IPC namespace when changing such a service's capacity;
keep the persistent store and its recovery identity unchanged.

The IPC directory must already exist, be absolute, and be owned by the service
user with no group/other permission bits. Its canonical path and directory
identity select a distinct iceoryx2 resource prefix. Nodes use an explicit
configuration scoped to that directory, never the default/global iceoryx2
namespace. Cleanup enumerates only that private namespace and asks iceoryx2 to
remove resources of demonstrably dead nodes. Each removal makes a non-waiting
ownership attempt. Concurrent-cleaner contention is reported as deferred,
not a storage failure; genuine permission/internal failures are still surfaced.
Cleanup never force-removes live nodes or resets an incompatible service.

See [client owner checks](ipc.md#client-owner-checks) for the per-request
liveness checks and optional retained-token client build.

For performance experiments, put this transient IPC directory on a RAM-backed
filesystem, separate from the persistent store. On Linux, `mktemp -d
/dev/shm/pg-spd-ipc.XXXXXX` creates a fresh private namespace parent suitable for
the CLI. iceoryx2 synchronizes control files during client creation; a disk-backed
IPC directory can add storage latency even to read-only SQL. Never move relation
data into that directory, delete it while users are live, or treat its loss as
permission to reconnect/replay an uncertain request. See the
[benchmark placement controls](../benchmarks/README.md#run-the-initial-smoke-milestone).

### Shutdown and restart

SIGINT/SIGTERM stops admitting requests, then drains already accepted queued and
executing storage operations before releasing IPC or store ownership.
Signal handlers are registered only in the standalone binary.
iceoryx2 nodes explicitly disable library signal handling, including on the
client side. The coordinator checks the caller's shutdown flag on its timer;
client wait interruptions fail the request explicitly.

SIGKILL can leave IPC resources. The next node cleans dead resources in the same
private directory, so service restart does not require deleting a socket or
resetting the storage directory. Do not remove the IPC directory while users
are live. An incompatible iceoryx2 upgrade may require a new IPC directory after
stopping its old users; this does not migrate or replace relation storage.
iceoryx2 intentionally retains a tiny node-ID management object for each IPC
namespace across restarts. Disposable tests remove that object with the
library's test cleanup API only after all their ports and child processes are
gone; normal service cleanup never resets a live namespace's ID counter.

## PostgreSQL wait probe

With the extension preloaded and installed in a disposable PostgreSQL cluster,
obtain its actual system identifier:

```sql
SELECT system_identifier FROM pg_control_system();
```

Use that identifier instead of `12345` when initializing/serving the disposable
store above, then run as a PostgreSQL superuser:

```sql
SELECT pg_spd_service_ping('/absolute/private/ipc/directory', 5000);
```

The function creates a fresh process-local client after fork, validates cluster
identity/page size with `Hello`, sends `Ping`, and drops the client. A successful
call returns `true`; setup, protocol, transport, and deadline failures raise SQL
errors. The positive timeout (default 5000 ms) bounds each exchange, not the
entire two-exchange call or synchronous setup filesystem operations. No live
node or port is created in the postmaster or inherited by another process.

The protocol client's `Wait` hook runs host interrupt checks outside iceoryx2
library frames. The PostgreSQL implementation uses `WaitEventSetWait` with
the notification descriptor, backend latch, timeout, and postmaster-death event.
Its visible wait event is `Extension / PgSpdIpc`. Latch reset precedes the
interrupt check to avoid losing a cancellation wakeup. PostgreSQL ERRORs cross
pgrx's FFI guard as Rust unwinding, releasing the pending response and client
before the error reaches SQL. On postmaster death the adapter first releases
those resources, then exits the orphan backend. A transport failure, timeout,
or host interruption never automatically reconnects or replays a request.
Abandoning a response does not cancel storage work the service already accepted.

`just smgr-test` checks real service notifications, cancellation repeated beyond
the IPC client-port limit, statement timeout, application deadline, service
SIGKILL, and postmaster SIGKILL while a backend is waiting. Protocol tests also
exercise host-error and unwind cleanup after acceptance of a mutation.

The diagnostic itself does not change relation routing or prove WAL recovery.
It runs at an ordinary SQL interrupt boundary, unlike the interrupt-held
callbacks below. IPC setup/teardown still performs synchronous library and
filesystem operations; only request waiting uses PostgreSQL's wait machinery.

## Restricted PostgreSQL storage mode

Use a fresh disposable cluster and a fresh dedicated tablespace. Do not enable
this over an existing md dataset, move data by changing configuration, or
disable the mode while its relations remain. An existing md fork is rejected
on open rather than migrated or used as a fallback.

While the extension is preloaded with service mode still off:

```sql
CREATE EXTENSION pg_spd;
CREATE TABLESPACE spd_target LOCATION '/absolute/empty/tablespace/directory';
SELECT oid AS target_oid FROM pg_tablespace WHERE spcname = 'spd_target' \gset
SELECT system_identifier FROM pg_control_system();
```

Initialize and start the [file](#run-a-disposable-service) or
[SPDK](spdk.md#spdk-file-backed-service) service with that actual system
identifier. Configure the same cluster, then restart PostgreSQL:

```sql
ALTER SYSTEM SET pg_spd.tablespace_oid = :'target_oid';
ALTER SYSTEM SET pg_spd.ipc_directory = '/absolute/private/ipc/directory';
ALTER SYSTEM SET pg_spd.service = on;
ALTER SYSTEM SET pg_spd.service_timeout_ms = 5000;
ALTER SYSTEM SET io_method = 'sync';
ALTER SYSTEM SET max_wal_senders = 0;
```

The four `pg_spd` settings are restart-only. Startup requires a non-built-in,
positive tablespace OID, absolute IPC directory, `io_method=sync` (unless
[worker reads](#worker-reads) are enabled), `fsync=on`,
`full_page_writes=on`, `wal_level>=replica`, and `max_wal_senders=0`. Do not
change the durability settings while running; callbacks also reject unsafe
settings if observed. `pg_spd.sync_reads` controls only the old md spike;
service reads always use the non-FD path. Start/reopen the service before
PostgreSQL starts recovery of external relations.

Create new permanent relations explicitly in `spd_target`, including indexes
when those should be external. PostgreSQL places TOAST storage with its table.
Main, FSM, and VM forks use the service; ordinary and temporary relations still
use md. The service validates the actual cluster ID and `BLCKSZ`. Local
relation path strings can still describe a locator, but are not data files.

All lifecycle callbacks are implemented. Open checks for forbidden md data;
close has no relation-local handles to release. Reads/writes gather/scatter separate page
pointers in at most 256 KiB chunks. Gap filling and large zero-extension are
split into bounded requests. `maxcombine` advertises that limit. By default reads finish
before AIO staging and supply successful blocks directly to buffer validation,
pin-release, and waiter callbacks, with no md result callback or FD. Prefetch
accepts advisory hints as a no-op, matching md without prefetch support.
Returning false would instead tell recovery that a known existing block cannot
be prefetched. Hint acceptance is not evidence of a data read or durability.
Service-backed writeback hints are advisory and send no IPC. By default
each `Write` is already durable before the service replies. Immediate-sync
and register-sync remain real service-wide barriers.

### Worker reads

Experimental, off by default. Rebuild the API-4 fork and extension together.
In a service-mode cluster, set both values and restart PostgreSQL:

```sql
ALTER SYSTEM SET io_method = 'worker';
ALTER SYSTEM SET pg_spd.worker_reads = on;
```

Leave `pg_spd.sync_reads` off. To revert, set `pg_spd.worker_reads=off` and
`io_method=sync` together and restart. Mismatched settings fail startup.
Reserve additional service client slots for up to `io_max_workers` workers,
including idle ones. The issuer still needs a port for operations such as
dependent point reads and synchronous fallback. Writes and barriers are unchanged.

Use `pg_aios` (operation `smgr_readv`) for live handles. In `pg_spd_smgr_stats()`,
`startreadv` counts issued reads; `worker_readv` and `sync_readv` count worker
and local executions respectively. Do not add executions to issuances.
See the [worker contract](../architecture/postgresql-smgr-api.md#asynchronous-service-reads)
and [SQL comparison](../investigations/pg-worker-reads.md) before enabling it.

### Checkpoint writes

**Experimental checkpoint writes** (`pg_spd.checkpoint_writes=on`, restart
required, off by default) require service routing and the fork's
[checkpoint sync hook](../architecture/postgresql-smgr-api.md). Only existing-page overwrites
use `BufferedWrite`: OK guarantees ordered visibility, **not** durability.
Later reads must observe the write or fail, even with early replies. The file
service keeps the object dirty until a successful barrier or a later durable
write syncing that object. SPDK serializes buffered writes unless mixed
I/O is enabled with `--io-depth` or `--queue-writes`. It flushes the bdev on a successful `Sync`,
without a dirty-object list.
Immediate-sync and register-sync still perform real barriers, including for
bulk operations; extend, truncate, create, drop and journal ordering are
unchanged. Neither acknowledgement policy relies on `skipFsync` to avoid a
required barrier.

Before PostgreSQL can finish **each** checkpoint or recovery restartpoint,
the hook issues a synchronous, store-wide `Sync` to the bound owner, even if
the checkpointer did not write any routed buffers itself. This covers earlier
foreground and background writes without a backend-local dirty list. The
coordinator drains preceding file jobs and holds later jobs behind that
barrier; only dirty objects and a changed namespace need filesystem sync.
The hook does not change WAL flush ordering, WAL commit acknowledgement, or
turn buffered writes into an atomic group. A lost owner, failed fsync, timeout
or ambiguous reply is not success; the existing fence and PostgreSQL
data-sync error severity apply. Never switch modes to bypass a failed
checkpoint. Switch after clean shutdown; after an unclean stop use the same
store and mode for controlled recovery before changing configuration.

### Client lifetime and interrupts

Clients are created lazily, only after fork and on first external-storage I/O.
Each PostgreSQL process retains at most one successful client until process
exit, including ordinary backends, startup/recovery and background storage
users. Commit, abort, and prepare do not release a healthy client. Autocommit
queries therefore reuse the connection, Hello result, notification ports and
PostgreSQL wait set rather than rebuilding them per query. Unrelated SQL errors
do not discard a healthy connection. Failed exchanges/unwinding drop the active
client and fence storage; a process that observes the shared fence releases its
cached client before reporting the error. There is no failed-client reuse.
Idle connected backends retain client/event/service-node admission slots and
static buffers, so capacity must cover connected storage users rather than
only active transactions. Exit releases the client and its local node; there
is no separately retained bare node in PostgreSQL. Standalone diagnostic
clients remain short-lived and can still reuse a bare node explicitly.
Namespace permissions and directory identity are checked on connection creation;
the original owner-token and exact server-ID checks still run on every request.
On resource-admission pressure, one scoped nonwaiting dead-node cleanup and
admission retry are allowed before any request is sent. Requests themselves are
never replayed. Implicit iceoryx2 service-open cleanup is disabled: otherwise
opening request/event services would enumerate node details and could perform
blocking cleanup on every connection. Fresh-node initialization, explicit
admission cleanup, and the server's periodic housekeeping own that work.
The first noncritical exchange prepares its notification wait set before
submission. PostgreSQL's pre-truncation size lookup therefore prepares the
client/wait resources that the critical truncate callback reuses. An unprepared
critical callback fails explicitly rather than allocating PostgreSQL resources.
Closing one relation does not discard resources needed by other forks with
cached redo sizes. Post-transaction cleanup and nontransactional background
storage calls also reuse the process-owned client.
The first client binds shared PostgreSQL state to the service incarnation;
later connections/processes must match it, and failed clients are never cached.
The configured client bound includes idle backend/recovery clients, background
storage users, and diagnostics. Service replacement still requires controlled
PostgreSQL restart; persistent connections cannot adopt a new incarnation.
Rust callbacks use the generated PostgreSQL bindings and typed client methods
directly; the former private C/Rust request dispatcher has been removed.

PostgreSQL protects smgr callbacks with interrupt holdoffs or critical sections.
Physical VACUUM truncation uses the latter without necessarily incrementing the
holdoff counter. The adapter honors either protection and drains the current request instead of throwing a query
cancel while pages/locks are in an unsafe state. The caller handles pending
cancellation after reaching its normal safe boundary. Postmaster death still
terminates the backend. The wait set uses no transaction resource owner and is
freed by its Rust owner, so commit/abort cleanup can wait safely.
Deadlines apply to each exchange, not an entire multi-request callback; setup
and filesystem calls are not made cancellable by these waits.

### Failure and controlled recovery

Any dispatched service error, deadline, or incarnation change fences external
I/O across PostgreSQL processes. There is no reconnect/replay after failure,
no md fallback, and no SQL operation to clear the fence. Unlink reports failures
as WARNING after commit/abort while retaining the fence; ordinary requests use
ERROR and sync failures honor PostgreSQL's data-sync severity. The API-3 core
patch avoids remote existence probes in post-commit buffer invalidation, so
that unlink is reached without an unsafe post-commit ERROR.
If an unexpected PostgreSQL ERROR escapes unlink, guarded Rust unwinds first;
`PgTryBuilder` clears the handled error state before the Rust callback restores
its saved context/interrupt holdoffs and reports WARNING. Wait sets use Rust
RAII cleanup, including on query-cancellation unwinding.
Outside the submitted AIO path, critical-section failures are caught after Rust resources unwind, then reported
as PANIC using PostgreSQL's allocation-permitted `ErrorContext`. The normal
critical path does not create wait sets or register wait events there.
During redo, a truncate target beyond the supplied current size is a no-op,
as in md; it must not regrow an already-durably-shorter fork.

For controlled recovery, stop PostgreSQL (a fenced shutdown checkpoint may
require immediate shutdown), stop/drain the service and verify it has exited,
reopen the **same** store, then start PostgreSQL for WAL replay. Never initialize
over an uncertain store or delete its journal/IPC resources while users live.
The test harness covers replay finishing a committed deletion that timed out
before external unlink could be acknowledged.

### Unsupported operations

This mode installs conservative **cluster-wide** admission fences, including
for ordinary tablespaces: unlogged table/CTAS creation; relation persistence,
access-method, and tablespace changes; `REINDEX` with a tablespace target;
database create/drop/ALTER DATABASE properties; tablespace create/drop; and
standard physical backup functions are rejected. Replication-protocol physical
backups are disabled by requiring zero WAL senders. Filesystem-based relation,
index, table, database, and tablespace size functions are rejected instead of
returning a misleading zero. Logical SQL exports are unaffected. This is not a
security sandbox: copying PostgreSQL files manually/offline or using
third-party filesystem-oriented extensions is unsupported, not made safe.

### PostgreSQL validation

`just smgr-test` verifies actual service-side bytes and absence of an md main
file, heap/btree/TOAST and all supported forks, checkpoint/cold reads, clean
service/PostgreSQL reopen, rollback, truncate/regrow, WAL crash replay,
cancellation draining, admission/configuration/physical-backup rejection,
cross-process incarnation fencing, and failed post-commit deletion recovery.
Dedicated cases verify actual decreasing EOF across two VACUUM tail shrinks,
default recovery-prefetch callbacks, restart from their WAL records, redo's
already-shorter-fork no-op contract, and service loss while critical truncation
is paused. The latter must log PANIC, not a forbidden-allocation assertion,
and subsequent WAL replay must finish the truncation.
This covers the tested file-backend scenarios, not exhaustive recovery or
power-loss correctness, SPDK, space reclamation, migration, or backups.

## Validation and remaining work

`just storage-test` runs codec, IPC client, engine/backend, and real service
process tests without PostgreSQL or SPDK. Cases cover maximum payloads and
rejection above limits, concurrent clients, loan/pending-request limits, client
deadlines, malformed messages, healthy/fenced readiness, clean/forced service
restart, and old-client rejection after owner replacement. More clients than
the configured port limit are killed and reclaimed sequentially to check that
dead ports do not exhaust the service. Killed children also retain borrowed
responses, exceeding the response-pool size across repeated reclamation cycles.
A retained active loan is read after
requester SIGKILL and dead-node cleanup, then its mutation is persisted/reopened.
Child-process probes verify that caller-installed signal handlers remain active.
Deterministic worker gates prove simultaneous independent-fork execution and
the two-job limit, ordering of same-fork writes, lifecycle drain/barrier ordering,
and fencing plus shutdown draining after an injected worker panic.
Regression cases also hold housekeeping in progress while both file workers
complete and deliver replies. A separate process holds a real iceoryx2 cleanup
lease while the service continues reads/writes; contention is deferred and the
service remains healthy.

These standalone tests do not cover PostgreSQL latch/postmaster death,
external-storage WAL recovery, or hardware power loss. See the separate
[PostgreSQL checks](#postgresql-validation), [SPDK recovery test](spdk.md#postgresql-recovery-test),
[shared engine](../architecture/page-store.md),
[physical backend](../architecture/storage-backend.md), and [architecture](../architecture/overview.md).
