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

PostgreSQL still routes all pages to md. The extension's diagnostic client now
waits using PostgreSQL latches, interrupts, and postmaster-death detection.
The full smgr connection, its interrupt/lock boundaries, and recovery remain
separate gates; do not call the default blocking client from a PostgreSQL
callback. SPDK is not implemented.

## Run a disposable service

Create separate private storage and IPC directories:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
install -d -m 700 "$PWD/.pgrx/io-demo/store" "$PWD/.pgrx/io-demo/ipc"
cargo run --package pg_spd_io --locked -- \
    init "$PWD/.pgrx/io-demo/store" 12345
cargo run --package pg_spd_io --locked -- \
    serve "$PWD/.pgrx/io-demo/store" "$PWD/.pgrx/io-demo/ipc" 12345
```

`12345` is a disposable example cluster system identifier. Initialization and
opening remain distinct: `serve` never initializes missing/corrupt metadata,
and repeated `init` fails instead of overwriting storage. The CLI uses 8192-byte
pages; library users can construct another supported page size.

The IPC directory must already exist, be absolute, and be owned by the service
user with no group/other permission bits. Its canonical path and directory
identity select a distinct iceoryx2 resource prefix. Nodes use an explicit
configuration scoped to that directory, never the default/global iceoryx2
namespace. Cleanup enumerates only that private namespace and asks iceoryx2 to
remove resources of demonstrably dead nodes. Each removal makes a non-waiting
ownership attempt. Concurrent-cleaner contention is reported as deferred,
not a storage failure; genuine permission/internal failures are still surfaced.
Cleanup never force-removes live nodes or resets an incompatible service.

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
library frames. The PostgreSQL implementation uses `WaitLatchOrSocket` with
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

This is a wait-boundary diagnostic, not service-backed relation storage or
evidence of WAL recovery. The diagnostic runs at an ordinary SQL interrupt
boundary. Before using it in smgr, define the cancellation/draining rules for
each callback's locks, critical sections, interrupt holdoffs, and potentially
accepted writes. IPC setup/teardown still performs synchronous library and
filesystem operations; only request waiting uses PostgreSQL's wait machinery.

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
| Client ports | 8 |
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

Reads and writes to different relation forks can overlap. All page I/O within
one fork is ordered by its in-flight ticket. Create, extend/zero-extend,
truncate, drop, sync, and current diagnostic operations are global scheduling
barriers: they wait for all earlier page jobs, and later requests cannot bypass
them. The exclusively owned engine is temporarily transferred to a blocking
job for these operations and returned on completion; metadata is never mutated
concurrently or shared between workers. Allocation, fsync, and journal I/O
therefore do not block the coordinator's reactor.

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
The current adapter copies bytes into loans and decodes into service-owned
buffers. Shared-memory IPC is not direct DMA or end-to-end zero-copy. File
syscalls remain synchronous inside bounded blocking jobs. A future SPDK backend
must use its own owner-thread reactor and DMA buffers rather than sending
thread-affine channels through the Tokio blocking pool.

## Client behavior and recovery

The typed client opens an existing service and sends `Hello` to validate the
cluster ID, page size, and healthy storage state. It holds a persistent client
port, uses increasing request IDs, and permits one outstanding request at a
time. iceoryx2 supplies transport correlation; the adapter additionally checks
the echoed application request, identity, operation, and result shape.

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
interruptible. smgr integration still requires callback-specific interrupt and
drain boundaries. A timed-out mutation may have completed. A fenced engine rejects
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
