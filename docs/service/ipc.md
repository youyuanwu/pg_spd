# Shared-memory IPC

Both the [file](file.md) and [SPDK](spdk.md) services use iceoryx2
request/response. See [service setup](README.md#run-a-disposable-service)
for namespace permissions and connection limits.

## Client behavior and recovery

The synchronous `Client` opens an existing service and sends `Hello` to validate the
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

## Standalone read pipeline

[`ReadPipeline`](../../crates/protocol/src/client/pipeline.rs) is a separate
read-only client for independent requests. It occupies **one** port, not
one port per read. `connect` runs `Hello` and requests depth 1, 2 or 4.
Opening against a service with insufficient capacity fails rather than
silently reducing the depth. The [SPDK service](spdk.md#io-depth-and-queued-writes)
supports depths above one; the file service and ordinary PostgreSQL client
still use one outstanding request per port.

- `submit(relation, block, count)` sends a read and returns its request ID
  without waiting for data. At capacity it returns `WouldBlock` before
  sending anything. Reap one completion before refilling the window.
- `try_next` checks for a ready response without sleeping; `wait_next`
  waits for **any** response. Both supply the original request header and
  either validated borrowed bytes or a service rejection to a scoped
  callback. Match by request ID, not submission order. Copy before returning;
  the client holds no destination pointers. No executor thread is required.
- Every submission checks the original live token and server ID. The
  pipeline drains the shared listener before scanning all pending channels,
  then checks ownership again before sleeping. The earliest outstanding
  deadline bounds the wait; younger completions cannot reset it. The
  synchronous client's adaptive spin loop is not used to wait on a single
  channel in this path.
- A well-formed rejection retires that read. A malformed response, lost
  owner, transport error, expired deadline or callback unwind releases all
  pending loans and disables the pipeline. Discard all outstanding IDs in
  that case. Dropping a pipeline abandons replies, not already accepted
  server work. There is no retry, cancellation of individual reads, or
  write API on this port.

See the [single-port measurements](../investigations/read-pipeline.md) and
the [PostgreSQL completion constraints](../architecture/postgresql-smgr-api.md#asynchronous-service-reads).

## Request and reply notifications

By default clients send a targeted event after each request. Listener names
select the recipient; all wakeups use event ID `0`. A newly created
`pg_spd/events` service reserves just that ID. This [reduces drain work](../investigations/event-drain.md)
without limiting the number of listeners, outstanding requests or repeated
notifications. Existing event services with the older `0..255` range remain
compatible and keep their original capacity until recreated.

To test adaptive polling, build the **client extension** for a stopped installation:

```sh
cargo pgrx install --release --package pg_spd --features adaptive-poll \
  --pg-config "$PGRX_HOME/pg19/bin/pg_config" --cargo=--locked
```

The `adaptive-poll` feature is independent of `retained-token`. A server that
polls the request queue for its entire lifetime advertises `pg-spd-poll-reads-v1`
as its iceoryx2 **server port name**. The client reads this capability with
the original server ID when binding, before `Hello`. Only a client built
with the feature and bound to that exact name skips the event for `Read`.
Writes, control operations and raw
requests still notify. The ID and live owner token are still checked
on every send; a replacement server cannot inherit the binding.

After the first empty response poll on such a read, the client polls the
pending response for up to 10 us before the ordinary wait. This interval
cannot extend the exchange deadline or next liveness check. A spin hit
resets the miss count. After four consecutive spin misses the client skips
spinning for the next 16 eligible empty polls, then retries. This state
belongs to one client; it stores no liveness result. See the
[round-trip measurements](../investigations/ipc-round-trip.md) and the
[breakdown by request size](../investigations/response-polling.md).

This does not change wire v2 or response delivery. Older clients can still
notify a polling server, which retains its listener and drains those events.
New clients still notify unnamed servers, including older builds. The server
always notifies the requesting client after sending a reply, so PostgreSQL
can continue to block on its normal wait set.

### Experimental polling for an uncontended reader

`solo-poll` is an opt-in **extension** feature that includes `adaptive-poll`.
Build for a stopped PostgreSQL installation, for example:

```sh
cargo pgrx install --release --package pg_spd --features retained-token,solo-poll \
  --pg-config "$PGRX_HOME/pg19/bin/pg_config" --cargo=--locked
```

For synchronous reads against a polling server, the client samples the
existing shared `sync_readv` call count after the first empty poll. After
16 consecutive increments of exactly one it allows up to 22 us instead
of 10 us. A gap, repeat or missing observation at the budget check resets
the streak. This is a hint about competing readers, not a count of active
sessions. It does not change the miss backoff, deadlines, ownership checks,
reply notifications or PostgreSQL wait set. Worker mode keeps the ordinary
adaptive budget. Nonpolling services do not spin.

The [paired SQL tests](../investigations/ipc-wakeups.md) found faster
single-client cached scans at higher PostgreSQL CPU cost, not a general
throughput gain. Leave it off for the standard comparison. Rebuild with
`adaptive-poll` instead of `solo-poll` to restore the 10 us limit.

## Client owner checks

Clients construct a monitor for the original owner's node token using the pinned
iceoryx2 CAL monitoring API. Each request probes that live token before sending
instead of enumerating nodes and deserializing their configuration files.
The exact server-incarnation check remains separate and mandatory; another
server in the same process is not the original owner. No liveness result is
cached across requests. Recheck the node-monitor naming/configuration when
upgrading the pinned iceoryx2 version.

**Experimental retained token (64-bit Linux).** To try this with either
storage service, build the PostgreSQL **client extension** in a separate,
stopped installation:

```sh
cargo pgrx install --release --package pg_spd --features retained-token \
  --pg-config "$PGRX_HOME/pg19/bin/pg_config" --cargo=--locked
```

No service flag or wire change is required. The default still uses the
CAL monitor directly. Retaining descriptors improved reads with an
[isolated polling reactor](../investigations/owner-checks.md) but did not
consistently improve [shared-CPU performance](../investigations/spdk-ipc-polling.md#retaining-client-owner-token-descriptors).
Linux `pidfd` readiness detects process exit, not loss or replacement of
the original node token while the process remains alive.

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

## Shared payloads

Only shared-memory-compatible fixed metadata and `[u8]` payloads are placed in
shared memory, never `Vec`, `String`, process-local pointers, or SPDK handles.
The service still uses owned buffers and copies replies into IPC loans. The
PostgreSQL adapter reads directly from validated response loans; writes still
gather into contiguous staging. IPC is not direct DMA or end-to-end zero-copy. File
syscalls remain synchronous inside bounded blocking jobs. The separate SPDK service
uses its own owner-thread reactor and DMA buffers rather than sending
thread-affine channels through the Tokio blocking pool.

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


## Transport selection and contract

The request/completion contract is independent of `StorageBackendOps`: changing
transport must not change PostgreSQL semantics, shared lifecycle logic, or the
selected physical backend.

| Transport | Role | Conditions |
| --- | --- | --- |
| iceoryx2 request/response | Implemented storage IPC and restricted PostgreSQL storage | Bounded static loans, non-lossy backpressure, targeted event notifications, interrupt draining, and shared failure/incarnation fencing |
| PostgreSQL DSM + `shm_mq` | Not selected | Would require a PostgreSQL-managed worker with suitable startup/shutdown lifetime; not directly an external-daemon transport |

Use iceoryx2's supported shared-memory-compatible headers and byte-slice payloads,
not Rust `Vec`, `String`, process-local pointers, or SPDK handles placed directly
in shared memory. Bound payload size, clients, active requests, responses, and
total loans. Reject or backpressure full queues; never enable lossy overwrite
behavior for storage commands or completions.

Standalone clients and the default service frontends use targeted event
notifications. The [SPDK frontend](spdk.md#ipc-scheduling) can instead poll
on its reactor. Nodes explicitly disable iceoryx2 signal handling; child-process
tests preserve a caller's installed handler. The PostgreSQL wait probe uses the
notification descriptor alongside the backend latch and postmaster-death event,
with pgrx-guarded interrupt checks. This validates ordinary SQL cancellation,
not the safe interrupt/drain rules for every smgr callback. Never inherit live
state from postmaster. The service must drain IPC
without starving future SPDK completions.

For iceoryx2, the initial write path is:

```text
PostgreSQL page -> loaned shared payload -> service DmaBuf -> SPDK
```

Reads reverse that data flow. Zero-copy IPC shares the loaned payload between
processes; it does not remove the PostgreSQL-buffer and DMA-buffer boundaries or
guarantee fewer end-to-end copies than an optimized socket path. The current
`DmaBuf` API allocates SPDK-owned memory; do not wrap an arbitrary loan as a DMA buffer.
Registered shared memory and explicit buffer-ownership support are separate
future work. Keep loans and DMA buffers alive until all operations using them
complete, including when a client disconnects. A [queued write](spdk.md#io-depth-and-queued-writes)
uses its own DMA copy, so it can outlive the request loan.

Shared memory is the only implemented storage transport. Initialization failure
is reported, never hidden behind a socket fallback. In-process channels such as
`crossbeam-channel` or Tokio channels are not substitutes for cross-process IPC.
An IPC send succeeding is not a storage acknowledgement: only the common engine
may produce completion after satisfying the operation's durability contract.
