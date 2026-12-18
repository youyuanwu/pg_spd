# Standalone file-storage service and shared-memory IPC

`pg_spd_io` serves the shared page store through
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
callback. The file service remains the default. The opt-in [SPDK service](#spdk-file-backed-service)
implements the same IPC and store contract in a separate executable.

## SPDK file-backed service

On Linux, configure the [pinned SPDK SDK](spdk-page-io-design.md#file-backed-blobstore-probe)
and build the optional binary. Use existing private mode-0700 directories on
a filesystem supporting direct I/O (tested on ext4). For example:

```sh
cargo build -j 2 --locked -p pg_spd_spdk --bin pg_spd_spdk_io
service="${CARGO_TARGET_DIR:-target}/debug/pg_spd_spdk_io"
root=$(mktemp -d /var/tmp/pg-spd-demo.XXXXXX)
install -d -m 700 "$root/store" "$root/ipc"
"$service" init "$root/store" 12345
"$service" serve "$root/store" "$root/ipc" 12345 --max-clients 8
```

For PostgreSQL use its actual system identifier in place of `12345`.
`init` exclusively creates `store.aio` (256 MiB logical image, 129 object
slots including the journal). `serve` only opens it. Both hold the inode lock,
attach that same file via `/proc/self/fd`, disable PCI/hugepages and use a
private SPDK administration socket inside the store directory. No raw device
or PostgreSQL/extension changes are required.

**Optional RAM cache (Linux, experimental).** The pinned SPDK 26.09 SDK
includes OCF by default. For an older CMake build directory with OCF disabled,
reconfigure with `-DSPDK_WITH_OCF=ON` and rebuild the SDK. Point
`PKG_CONFIG_PATH` and `LD_LIBRARY_PATH` at that SDK. Build the service with
`cargo build --release --locked -p pg_spd_spdk --features ocf`. Format the
private image normally. To cache it, add `--ocf-wt` to **serve**, not `init`.
The default build does not link OCF; it rejects the flag, and even an
OCF-enabled binary uses plain AIO unless requested.

The cache is a fresh 64 MiB malloc bdev in write-through mode with 4 KiB
lines; the AIO image remains the backing store. Neither the cache contents nor
the cache device must survive a restart. Blobstore still issues explicit
flushes through the selected bdev; never switch the live cache mode or treat
RAM as persistent. The OCF-linked binary reserves 1 GiB of SPDK memory even
in its plain mode: the pinned module's request pools initialize at startup
and failed to initialize with 512 MiB on the test VM. The normal, non-OCF
build retains its 512 MiB setting. See the [cache comparison](investigations/spdk-page-cache.md#write-through-ocf-with-postgresql-unchanged).
`cargo test --locked -p pg_spd_spdk --features ocf --test blob_reopen`
formats the plain core and reopens through a fresh cache, including injection
of a failed flush below OCF. PostgreSQL WAL recovery and crashes on either
side of the checkpoint barrier were also tested with `serve --ocf-wt`.

**Do not use volatile OCF write-back.** The normal bdev flush can succeed
with dirty pages and journal records still in RAM. The
[cache-loss probe](storage-backend.md#volatile-ocf-write-back) lost both
acknowledged overwrites and a length change on reopen. There is no
`--ocf-wb` service flag. A successful clean shutdown is not a test of this
boundary.

**Optional concurrent reads.** `serve --read-depth 2` or `--read-depth 4`
allows consecutive reads from multiple clients to overlap on one SPDK
reactor, even for the same pages of one fork. The default `--read-depth 1`
is serial. The setting works with both plain AIO and `--ocf-wt`. It does
not change PostgreSQL requests or the per-client limit of one exchange.

**Optional concurrent buffered writes.** Use `serve --io-depth 2` or
`--io-depth 4` **instead of** `--read-depth` to also overlap existing-page
`BufferedWrite` requests. This does not enable checkpoint writes in PostgreSQL
or change `Write` durability. Reads may overlap each other. If either request
is a buffered write, they must target different relation forks or disjoint
page ranges. The scheduler checks the complete range against both active
and earlier queued requests, so a read cannot pass a waiting overwrite of
the same page. Independent requests can still pass that waiter.

**Optional queued writes.** `serve --queue-writes` replaces both depth
flags. It selects mixed I/O at depth four, and allows the service to reply
to a **single-page** `BufferedWrite` after validation, copying into owned DMA
memory and successful Blobstore submission. PostgreSQL must still have
`pg_spd.checkpoint_writes=on` to issue buffered writes. For example:

```sh
pg_spd_spdk_io serve "$store" "$ipc" "$cluster_id" --queue-writes --poll-ipc-yield
```

The checkpointer can now send the next page before the preceding transfer
completes. There are at most four active page operations, **not** four per
client. At capacity the scheduler waits for a completion before admitting
another operation. A reply releases an IPC slot, not the storage slot or
its range. Overlapping reads and writes wait for completion; there is no
cache lookup or write merging. Multi-page buffered writes still wait for
all chunks. Durable writes, growth, journal and lifecycle operations do not
use early replies. Plain AIO and OCF write-through are both supported.

Submission rejection and inline failures are reported on the original
request. An error after an early reply is logged and fences the mount:
subsequent requests, including checkpoint `Sync`, cannot succeed. There
is no second reply or automatic replay. Request telemetry measures through
the reply attempt, not the lifetime of the deferred transfer. See the
[queued write comparison](investigations/spdk-queued-writes.md#queued-spdk-writes).

**Optional reactor polling.** By default a separate IPC thread waits on
notifications and exchanges owned frames with the reactor. `serve --poll-ipc`
instead polls iceoryx2 on the existing SPDK reactor, without another polling
thread. The frontend yields to storage and native completion processing
when no reply is ready. This avoids waking a separate thread per completion,
but IPC work including periodic node cleanup now competes with storage on
one core. Client notifications, liveness checks and the wire format do not
change. See the [measured tradeoffs](investigations/spdk-ipc-polling.md#polling-ipc-on-the-spdk-reactor).

On a shared CPU, `serve --poll-ipc-yield` is an alternative to `--poll-ipc`.
Both run IPC on the storage reactor. The yielding mode asks the OS to run
another runnable thread when the completion queue is empty and **no request
loans or queued writes are outstanding**. It never sleeps or waits for an IPC event, and it
keeps polling while any accepted request needs progress. Unlike yielding a
Rust future to the SPDK executor, this can give PostgreSQL time on the same
CPU. It is not an idle power-saving mode: without competing work the OS can
immediately schedule the reactor again. Keep this opt-in; [read gains came
with mixed write results](investigations/spdk-ipc-polling.md#yielding-an-idle-spdk-reactor).

In either mode the IPC frontend binds only after store recovery. It holds no
more request loans than the selected depth. Only owned frames, slot numbers
and optional timing data reach the scheduler, not the loans themselves.
Replies can complete out of order through their original loans.
Other clients can queue at the shared-memory endpoint. Every operation outside
the selected group, including `Write`, `Sync`, growth and lifecycle changes,
drains preceding work and executes alone before later requests can start.
`Write` waits for a whole-device flush. With experimental
[checkpoint writes](#restricted-postgresql-storage-mode), `BufferedWrite`
normally waits for the Blobstore overwrite, not a flush. A subsequent
`Sync` drains all prior submissions, checks their results and flushes
the entire bdev, including through OCF. A failed flush fences the store.
The service installs its own SIGINT/SIGTERM handlers before
SPDK starts; SPDK does not replace them. They flag the IPC loop to stop
admission; accepted work completes,
the healthy store is synced and unloaded, and only then is SPDK stopped.
File-specific workers, tracing and capture options do not apply. SPDK supports
the same `serve --profile-every N --profile-output NEW_FILE` signals as the
file service, with a [read-specific report](benchmarks/profiling.md#optional-steady-state-profiling).

To run the PostgreSQL lifecycle/WAL recovery case with the installed extension
and repo-local PG19, use the absolute path of the binary just built:

```sh
TMPDIR=/var/tmp PG_SPD_TEST_SPDK_SERVICE="$(realpath "$service")" \
  cargo test --locked -p pg_spd_e2e --test smgr \
  ipc_wait::service_backed_relations_preserve_lifecycle_and_wal_recovery -- --exact
```

Without this environment variable the E2E fixture still starts the file
service. The recovery case checks cold reads, externally stored forks, checksum
failure on an intentionally damaged page, crash/WAL replay, and rejection of
a replacement service. The ignored `buffered_checkpoint_recovery_on_either_side_of_barrier`
case additionally needs a PostgreSQL installation and extension built with the
matching checkpoint callback and injection points (`PG_SPD_TEST_PG_CONFIG`).
Both sides of that checkpoint test passed on a private ext4 AIO image. This is
not a hardware power-loss test.

## OpenTelemetry

The `telemetry` Cargo feature adds OTLP/HTTP protobuf export to the two
standalone `serve` commands. It is **off by default**. Neither PostgreSQL
nor the shared storage engine initializes an SDK. Build just the service
you intend to use:

```sh
cargo build --release --locked -p pg_spd_io --features telemetry
# Alternatively, with the SPDK SDK configured:
cargo build --release --locked -p pg_spd_spdk --features telemetry,ocf
```

Start a collector with an OTLP HTTP receiver on loopback. Set the base URL
on the service process, not on the PostgreSQL server. For an initialized
file store, for example:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  target/release/pg_spd_io serve "$store" "$ipc" 12345
```

Use the same environment with `pg_spd_spdk_io serve`. Without the endpoint,
or with `OTEL_SDK_DISABLED=true`, the service starts no exporter. The
collector is not part of the storage protocol or a durability dependency.
Use a trusted local collector for plaintext HTTP and configure any remote
forwarding and TLS there.

- `pg_spd.storage.requests` counts reply attempts, `pg_spd.storage.errors`
  counts non-OK responses or failed deliveries, and
  `pg_spd.storage.duration` is a histogram of seconds from admission through
  the reply attempt. The only metric dimension is `operation`. Malformed
  frames discarded before decoding are outside this scope.
- `storage.request` server spans carry the operation, status and delivery
  result. File page jobs emit `file.execute`. SPDK page reads emit
  `blobstore.read` and `dma.copy` per chunk. Spans never contain payloads,
  SQL, relation identifiers or filenames. These are service-local traces;
  there is no trace-context field in the IPC protocol.
- By default about 1% of requests are selected before allocating a span.
  Setting `OTEL_TRACES_SAMPLER` delegates sampling to the SDK instead. Use
  `always_off` for metrics only, `always_on` for short diagnostics, or
  `parentbased_traceidratio` with `OTEL_TRACES_SAMPLER_ARG=0.05` for 5%.
  Metrics are independent of trace sampling.

The SDK aggregates metrics in process. Its periodic metric reader and
bounded batch span processor export on background threads, not on the
SPDK reactor. Defaults are a 60 s metric interval, 5 s trace delay and
2,048 queued spans. Tune `OTEL_METRIC_EXPORT_INTERVAL` and
`OTEL_BSP_SCHEDULE_DELAY` in milliseconds and `OTEL_BSP_MAX_QUEUE_SIZE`
in spans. A full queue can drop traces. Clean shutdown attempts to flush
both providers after storage stops; crashes can lose pending telemetry.
Exporter diagnostics go to stderr. The separate `--profile-every` benchmark
window does not control OTLP. See the [overhead measurement](benchmarks/profiling.md#opentelemetry-overhead).

## Run a disposable service

Create separate private storage and IPC directories:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
install -d -m 700 "$PWD/.pgrx/io-demo/store" "$PWD/.pgrx/io-demo/ipc"
cargo run --package pg_spd_io --locked -- \
    init "$PWD/.pgrx/io-demo/store" 12345
cargo run --package pg_spd_io --locked -- \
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

Clients construct a monitor for the original owner's node token using the pinned
iceoryx2 CAL monitoring API. Each request probes that live token before sending
instead of enumerating nodes and deserializing their configuration files.
The exact server-incarnation check remains separate and mandatory; another
server in the same process is not the original owner. No liveness result is
cached across requests. Recheck the node-monitor naming/configuration when
upgrading the pinned iceoryx2 version.

### Client owner checks

**Experimental retained token (64-bit Linux).** To try this with either
storage service, build the PostgreSQL **client extension** in a separate,
stopped installation:

```sh
cargo pgrx install --release --package pg_spd --features retained-token \
  --pg-config "$PGRX_HOME/pg19/bin/pg_config" --cargo=--locked
```

No service flag or wire change is required. The default still uses the
CAL monitor directly: the cheaper
probe did not consistently improve [end-to-end performance](investigations/spdk-ipc-polling.md#retaining-client-owner-token-descriptors).

After CAL verifies a remote node, the client retains three descriptors
for its `FileLockMonitoring` state, cleaner lock and context. Each probe
revalidates all three paths against the original files, rereads the
16-byte process identity, and queries both POSIX locks with `F_GETLK`.
The cleaner must be unlocked and the original owner must hold the state
write lock. A missing or changed token fails the exchange; the client
does not rebind. The independent server-ID check still runs. Same-process
owners and PIDs that cannot be matched across namespaces use CAL directly.
Closing a local lock descriptor can release that process's locks, so the
client never opens its own state guard and serializes cleaner descriptor
release with local stale-node removal. Recheck these layout and locking
assumptions on any iceoryx2 upgrade.

On an empty response poll, verify the registered server ID and pending connection.
Only the **first** such poll may omit a second token probe: the request must still
be connected, less than one 100 ms liveness interval must have elapsed since the
pre-send probe began, and the request deadline must extend beyond that interval.
The first wait is bounded by the remainder of that same interval, not another
100 ms. After any wake with no response, including a spurious wake, probe the
token and ID again before waiting. A ready reply is still checked for the bound
origin, and disconnection still allows a final response drain. This changes
when death immediately after submission can be noticed, not which owner may
execute a request or how long the client may wait between probes.

For performance experiments, put this transient IPC directory on a RAM-backed
filesystem, separate from the persistent store. On Linux, `mktemp -d
/dev/shm/pg-spd-ipc.XXXXXX` creates a fresh private namespace parent suitable for
the CLI. iceoryx2 synchronizes control files during client creation; a disk-backed
IPC directory can add storage latency even to read-only SQL. Never move relation
data into that directory, delete it while users are live, or treat its loss as
permission to reconnect/replay an uncertain request. See the
[benchmark placement controls](benchmarks/README.md#run-the-initial-smoke-milestone).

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

Initialize/start the service with that actual system identifier as described
above. Configure the same cluster, then restart PostgreSQL:

```sql
ALTER SYSTEM SET pg_spd.tablespace_oid = :'target_oid';
ALTER SYSTEM SET pg_spd.ipc_directory = '/absolute/private/ipc/directory';
ALTER SYSTEM SET pg_spd.service = on;
ALTER SYSTEM SET pg_spd.service_timeout_ms = 5000;
ALTER SYSTEM SET io_method = 'sync';
ALTER SYSTEM SET max_wal_senders = 0;
```

The four `pg_spd` settings are restart-only. Startup requires a non-built-in,
positive tablespace OID, absolute IPC directory, `io_method=sync`, `fsync=on`,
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
split into bounded requests. `maxcombine` advertises that limit. Reads finish
before AIO staging and supply successful blocks directly to buffer validation,
pin-release, and waiter callbacks, with no md result callback or FD. Prefetch
accepts advisory hints as a no-op, matching md without prefetch support.
Returning false would instead tell recovery that a known existing block cannot
be prefetched. Hint acceptance is not evidence of a data read or durability.
Service-backed writeback hints are advisory and send no IPC. By default
each `Write` is already durable before the service replies. Immediate-sync
and register-sync remain real service-wide barriers.

**Experimental checkpoint writes** (`pg_spd.checkpoint_writes=on`, restart
required, off by default) require service routing and the fork's
[checkpoint sync hook](postgresql-smgr-api.md). Only existing-page overwrites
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
Critical-section failures are caught after Rust resources unwind, then reported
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

## Bounds, notifications, and ownership

The CLI's experiment defaults are:

| Resource | Limit |
| --- | --- |
| Allocated physical object lengths | 64 MiB total, including metadata/retained objects |
| Physical objects | 256, including object zero |
| Allocation unit | 32 KiB |
| Relation-fork identities | 128, including tombstones |
| Metadata journal | 4096 records, preallocated plus header and allocation rounding |
| Shared-memory storage servers | 1 |
| Client ports | 8 by default; `serve --max-clients N`, 1-128 |
| Accepted requests, including queued/executing/completing | At most the configured client limit |
| File-I/O blocking workers / concurrently submitted page jobs | 2 / 2 |
| Housekeeping jobs / total Tokio blocking-thread cap | 1 / 3 |
| Outstanding requests / loaned requests per client | 1 / 1 |
| Buffered / borrowed responses per pending request | 1 / 1 |
| Encoded protocol header, including its length prefix | 256 bytes |
| Page payload / growth work per request | 256 KiB |
| Shared request/response slice | 262400 bytes maximum |
| Diagnostic payload | 1024 UTF-8 bytes |

Both request and response safe-overflow/overwrite modes are disabled. Full
queues and failed loans/sends produce explicit errors, never silent replacement
of storage requests. Shared-memory allocation is static: an oversized loan does
not grow a pool. Each client preallocates three maximum-sized request chunks.
The single storage owner preallocates at most `max_clients + 1` response chunks,
covering one retained completion per normal client and its current response.
At the default client limit, these payload pools account for about 8.3 MiB,
excluding iceoryx2 headers/alignment, event/control storage, and local buffers.
At capacity `N` with all clients connected, the payload-pool budget is
approximately `(4N + 1) * 262400` bytes; at 128 it is about 128.4 MiB.
This IPC memory is separate from the 64 MiB physical page-store budget.
Exhausted response pools are reported; raw callers must not retain old response
loans while issuing new requests beyond this client contract.

One event service provides **targeted** notifications to the storage owner and
the requesting client's unique listener. An idle client is not woken for other
clients' I/O. The service uses a current-thread Tokio runtime: the duplicated
notification descriptor is registered with its reactor, alongside file-job
completions and a 100 ms shutdown/maintenance timer. Synchronous clients retain
their event wait with a 100 ms peer-liveness recheck. Dead-node cleanup also runs
periodically in one bounded blocking housekeeping job, using only a cloned
private configuration. Enumeration/removal never runs on the coordinator
reactor or takes an iceoryx2 port/loan to another thread. A reserved blocking
slot prevents maintenance from occupying either file-worker slot. Completed
housekeeping is reaped and the next pass scheduled even under continuous IPC.
Shutdown joins any outstanding pass, then makes one final scoped cleanup
attempt. There are no connection worker threads. A live idle client retains its port until drop;
unlike the removed stream transport, there is no idle-connection eviction.

The Tokio coordinator alone owns iceoryx2 ports, active request loans, request
ordering, and completion delivery. Its bounded scheduler prepares existing-page
reads/writes and runs at most two file jobs using `spawn_blocking`. There is no
`Arc<Mutex<PageStore>>` and no unbounded submission to Tokio's blocking queue.
Each file job receives only owned buffers and reference-counted file/store-lock
handles, never IPC loans or PostgreSQL resources.

Optional benchmark profiling uses fixed-size histograms by default.
`serve --profile-every N --profile-output NEW_FILE` samples read/write request
IDs divisible by N (1-1,000,000). SIGUSR1 starts and SIGUSR2 stops one admission
window; selected jobs still finish and contribute after the stop signal.
The same window counts read admissions by page count and records peak
outstanding and submitted read requests independently of timing sampling.
For sampled, successful read replies, service schema 3 times worker completion
to coordinator handoff, response loan acquisition/initialization, payload copy,
send, and targeted notification. It reports both all sizes and exactly 128 KiB.
These timers do not measure client scheduling latency. File workers still own
their buffers; no response loan leaves the coordinator.
Service schema 4 also times the file worker's `write_all_at` and `sync_all`
separately for sampled existing-page writes. Both must succeed before the
service sends OK; the two timings are published only when send and notification
also succeed. Profiling neither adds a sync nor defers one.
Schema 5 also records **all** validated write admissions by request size and
peak queued-plus-submitted and submitted-but-not-reaped writes. Reads and
writes are counted separately; these are service depths, not device depths.
In schema 6 both write operations count as writes, but `successful_write_jobs.sync_all`
only counts syncs actually issued by successful durable write jobs. It does
not include object fsyncs inside a subsequent store-wide `Sync`.
With the additional `--trace-reads` flag, schema 7 includes `read_trace`:
per-delivery timestamps for successful sampled reads and exclusive lifecycle
holds, relative to one monotonic service clock. The trace contains caller
IDs, fork identities (tablespace, database, relfilenumber, fork number) and
block numbers, not page contents. It retains at most 8,192 events in total;
`omitted` counts overflow without failing storage requests. The trace is null
unless explicitly requested. See the [foreground read breakdown](investigations/update-contention.md#why-foreground-reads-wait)
for interval definitions and limits on attribution.
Schema 8 adds `growth` to successful `Extend` and `ZeroExtend` lifecycle spans
dispatched inside the trace window. It records allocation calls and bytes
added, zero and supplied-page writes, the length-record write, and the two
barriers. Each barrier includes nested `sync_all()` counts and times for the
growing object, journal, other objects, and directory. These are elapsed
times, not bytes flushed or device service times. A failed operation does not
publish a successful growth breakdown; its lifecycle status remains visible.
Ordinary runs do not allocate a growth probe or take these timestamps.
Schema 9 adds `sync_dirty_objects` to traced `Sync` spans. This is the dirty
file count at dispatch after earlier jobs drained. On success each such file
was synced; it is not a byte count and does not include directory sync.
For a disposable store served from initialization, `--capture-requests NEW_FILE`
alongside the profiling flags records pre-window geometry changes and every
validated request admitted between SIGUSR1 and SIGUSR2. It records encoded
**headers only**, the outstanding request ordinals and successful reply
counts, never page bytes. The capture still identifies the cluster, requester
PIDs, relation forks and accessed blocks; treat it as operator diagnostics.
It is a new private file, not a backup. An incomplete/overflowed capture
(32,768 setup and measured headers combined) is rejected on shutdown.
The [Linux replay control](investigations/transport-replay.md#isolating-transport-with-a-matched-request-replay)
is compiled only into the library test binary. It cannot be selected by the
service and is not an IPC fallback.
The report is written on quiescent shutdown. Without the flags, profiling and
these signal handlers are disabled. PostgreSQL's restart-only
`pg_spd.profile_io_every` defaults to zero; when enabled, its wait adapter
records returned exchange stages outside iceoryx2 library frames. Sampling
also times direct loan-to-page scatter for successful 128 KiB read chunks.
The client never scatters an unvalidated response into PostgreSQL buffers. Profiling
adds clocks/counter updates, not new wait sets, IPC ports, or storage work.
Keep it off for ordinary runs and compare matched profiling-off/on runs.
See [profiling units and limitations](benchmarks/profiling.md#optional-steady-state-profiling).

Reads and writes to different relation forks can overlap. All page I/O within
one fork is ordered by its in-flight ticket. Create, extend/zero-extend,
truncate, drop, sync, Hello/Ping, and existence/size lookups are by default global scheduling
barriers: they wait for all earlier page jobs, and later requests cannot bypass
them. Hello, Ping, Exists, and Nblocks then complete directly on the coordinator
without a blocking-worker handoff; these operations inspect only in-memory
state and do not allocate physical storage or issue filesystem I/O. Their
validation, error responses, and failure fence are unchanged.
For mutations and sync, the exclusively owned engine is temporarily transferred
to a blocking job and returned on completion; metadata is never mutated
concurrently or shared between workers. Truncate and drop still persist journal
records, so they are not eligible for the inline path. Allocation, fsync, and
journal I/O therefore do not block the coordinator's reactor.

The experimental `serve --growth-reads` flag changes **only** the ordering
of existing-page reads relative to `Extend` and `ZeroExtend`. Growth still
drains earlier jobs. Before giving the authoritative store to the growth
worker, the coordinator captures committed EOFs and already-open positional
file handles for other live forks. It can use the second worker for one
in-range read at a time; it cannot open files, write, consult a growing EOF
or service `Nblocks` through this view. A miss or same-fork read goes through
the normal store after growth. Reads do not pass an earlier queued write,
control request or checkpoint `Sync`. No later mutation starts until the
overlapping read is accounted for and the store is reclaimed.

Allocation, data sync, journal sync, and length publication use the unchanged
growth implementation. Overlap retains the store lock, and physical failure,
loss of the growth owner, or a worker panic fences the read view. The
coordinator checks the fence again before returning read data and before
acknowledging growth. Reclaim rejects mismatched or outstanding read leases.
There is no PostgreSQL ABI, protocol, disk-format, or durability-policy change.

Independently, `serve --scoped-growth-sync` changes which files the two growth
barriers cover. By default both are store-wide. With the flag, `Extend` and
`ZeroExtend` first sync the growing file (including initialized gaps and new
capacity), then write and sync the journal length record before publishing
EOF or sending OK. Create has already persisted the directory entry. No
unrelated dirty flag is cleared: a buffered overwrite on another fork can
still be lost before its own durability boundary, and checkpoint `Sync`
still drains and syncs the whole store. A failed growth sync fences the
store; reopen still validates the journal and performs a store-wide barrier.
This option neither enables overlapping reads nor changes WAL or checkpoint
ordering. It is **off by default**.

The coordinator retains active loans until storage completion, even if the
requester dies. It sends a response only after the engine's durability contract
is satisfied. An abandoned request that iceoryx2 has not delivered may be discarded;
delivery to the storage owner is the acceptance boundary. Already accepted
storage work is not cancelled merely because its response is no longer wanted.
Worker panics and uncertain writes fence the store, reject queued/new work, and
drain other outstanding jobs; Tokio cancellation is not treated as cancelling
an underlying blocking write.

Only shared-memory-compatible fixed metadata and `[u8]` payloads are placed in
shared memory, never `Vec`, `String`, process-local pointers, or SPDK handles.
The service still uses owned buffers and copies replies into IPC loans. The
PostgreSQL adapter reads directly from validated response loans; writes still
gather into contiguous staging. IPC is not direct DMA or end-to-end zero-copy. File
syscalls remain synchronous inside bounded blocking jobs. The separate SPDK service
uses its own owner-thread reactor and DMA buffers rather than sending
thread-affine channels through the Tokio blocking pool.

## Client behavior and recovery

The typed client opens an existing service and sends `Hello` to validate the
cluster ID, page size, and healthy storage state. It holds a persistent client
port, uses increasing request IDs, and permits one outstanding request at a
time. iceoryx2 supplies transport correlation; the adapter additionally checks
the echoed application request, identity, operation, and result shape.

For each read chunk, validate the transport origin, complete frame, echoed
request fields, OK status, page count and exact byte length before consuming
the payload. A scoped consumer sees a borrowed slice only for that call.
The adapter copies it once into the possibly discontiguous PostgreSQL pages;
no PostgreSQL API, wait or reentrant exchange runs in the consumer. Response
and pending loans drop before host timing observers, AIO completion or
PostgreSQL error reporting. A malformed reply never reaches the consumer;
an unwind drops the loans and leaves the client unusable. A well-formed
remote rejection returns its error without running the consumer.

Each client binds to the original iceoryx2 server/node incarnation. Requests
also target that server ID, preventing a race with service replacement from
executing a mutation on a new owner. Service loss, transport errors, timeouts,
interruptions, and mismatched completions permanently disable the typed client.
Recovery requires explicitly constructing a new client; there is no automatic
reconnect or mutation replay. A final queued reply is drained before treating
request disconnection as failure.

The caller supplies a nonzero completion deadline. Notifications and repeated
peer checks do not reset it. Setup/cleanup and kernel filesystem operations are
not cancellable PostgreSQL waits; the wait probe does not make these operations
interruptible. The smgr adapter instead retains the caller's interrupt holdoffs
and drains its exchanges. A timed-out mutation may have completed. A fenced engine rejects
even `Hello`/`Ping` with `Fenced`, rather than pretending storage is ready.
Create clients only after fork; never inherit a live node/port from postmaster.

## Message format: vercode version 2

The protocol retains pinned [vercode 0.7.0](https://docs.rs/vercode/0.7.0/vercode/)
headers. One shared-memory slice is exactly:

```text
vercode WireHeader { magic: [u8; 4] = "SPDI", version: u16 = 2, header: Header }
raw payload[payload_len]
```

All integers are little-endian. The outer struct's four-byte length prefix
includes itself and covers only the encoded header. Decoding validates its
4-256-byte bound before parsing the header, then validates payload limits and
the exact complete message length before copying its body. A truncated,
oversized, or concatenated message is not a partial stream to be resumed.
Current global headers encode to 83 bytes, relation-targeted headers to 105.

`Header` fields retain this declaration order:

| Field | Type / meaning |
| --- | --- |
| `kind` | Request or response enum |
| `operation` | Operation enum |
| `client_id` | Client incarnation, u64 |
| `request_id` | Request ID, u64 |
| `identity` | Struct containing cluster ID (u64), page size (u32) |
| `relation` | Optional relation struct: tablespace/database/relfilenumber (u32 each), fork enum |
| `mode` | Normal or redo enum |
| `status` | Result enum; requests must use OK |
| `block` | Starting block / truncate target length, u32 |
| `count` | Page count or response value, u32 |
| `payload_len` | Raw body length, u32 |

Ordinary derived enums use a four-byte length and two-byte declaration-order
tag, not the Rust `repr` discriminant. Kind tags are request=0/response=1; fork
tags are main=0/FSM=1/VM=2; mode tags are normal=0/redo=1. The defaulting integer
enum derives are deliberately not used: unknown variants must fail.
All current fields are required schema-version-0 fields. Bounded trailing
extensions may be skipped. Keep variant order and existing field types/order
stable; semantic changes require an intentional version change.

Global operations require no relation; other operations require nonzero locator
components and a supported fork. Redo mode is only valid for create/drop.
Malformed messages are logged and their active requests released without
executing storage; well-formed failing requests receive explicit status/diagnostics.

| Operation tag | Request / successful response |
| --- | --- |
| 0 Hello, 1 Ping | No range/body / empty result |
| 2 Create | Relation and mode / empty result |
| 3 Exists | Relation / response value 0 or 1 |
| 4 Nblocks | Relation / logical page count |
| 5 Read | Relation, block, count / same count and exact page bytes |
| 6 Write, 7 Extend | Relation, block, count and exact page bytes / empty result |
| 8 ZeroExtend | Relation, block, count / empty result |
| 9 Truncate | Relation and block field as target EOF / empty result |
| 10 Drop | Relation and mode / empty result |
| 11 Sync | No range/body / empty result after a real barrier |
| 12 BufferedWrite | Same shape as Write / empty result once ordered visibility is guaranteed; caller owes a successful Sync |

The new wire-v2 tag is appended; tag 6 still means durable `Write`. Use
matching binaries for the prototype. An older service cannot interpret tag
12 as a durable or buffered success; there is no fallback or retry.

Growth's 256 KiB work limit includes zero-initialized gaps, not just supplied
pages. Larger operations must be split deliberately by the caller. Status tags
remain OK=0, NotFound=1, AlreadyExists=2, InvalidInput=3, StorageFull=4,
Corruption=5, IO=6, Fenced=7, Busy=8. Errors have response value zero and a bounded
UTF-8 diagnostic, never a success-shaped empty read.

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

These are not PostgreSQL latch/postmaster-death tests, external-storage WAL
recovery tests, or hardware power-loss tests. Next connect the complete smgr
lifecycle with admission fences, PostgreSQL-compatible waits and interrupts,
and the existing non-FD completion bridge. See the [shared engine](page-store.md),
[physical backend](storage-backend.md), and [architecture](spdk-page-io-design.md).
