# Shared page-store engine

`pg_spd_storage::store::PageStore` implements relation identities, logical EOF,
page initialization, and durable lifecycle metadata over `StorageBackendOps`.
It does not depend on PostgreSQL or SPDK; relation types are shared with the
transport-neutral protocol. The [standalone shared-memory service](../service/README.md)
now exposes this engine, but PostgreSQL still uses md and has no service client.

## Identity and operation model

`StoreConfig` binds a store to a nonzero PostgreSQL cluster system identifier,
page size, maximum number of relation-fork identities, and fixed journal record
budget. These settings are persisted and must match exactly when reopening.
Supported page sizes are PostgreSQL's power-of-two 1-32 KiB sizes.

Within a cluster, a `RelationId` contains nonzero tablespace/database/
relfilenumber identifiers and a main, free-space-map, or visibility-map fork.
Each live identity maps to one monotonically assigned physical `ObjectId` and
logical page count. Object zero is reserved for authoritative metadata.
PostgreSQL relation persistence and unsupported-operation admission checks
remain the future adapter's responsibility; the engine does not infer that a
locator is permanent.

| Operation | Behavior and durable acknowledgement |
| --- | --- |
| Normal create | Reject live or tombstoned identities; durably reserve a new object ID, create an empty object, persist its namespace, then durably activate the mapping |
| Redo create | Leave a live identity unchanged; create a fresh empty incarnation for an absent or tombstoned identity |
| Read | Return exact whole pages inside logical EOF; never expose physical allocation slack |
| Write | Overwrite existing whole pages and establish durability before returning; prepared file jobs synchronize their exclusively held object |
| BufferedWrite (explicit opt-in) | Overwrite existing whole pages; subsequent conflicting access waits for any queued transfer. Success guarantees ordered visibility but requires a subsequent durability barrier |
| Extend | Start at or beyond EOF, explicitly zero any gap, write supplied pages, persist data/capacity, then persist the new logical EOF |
| Zero-extend | Explicitly zero every newly exposed page, including gaps and retained truncate tails; persist data before EOF |
| Truncate | Persist a smaller logical EOF without shrinking physical capacity |
| Drop | Persist a tombstone without deleting objects or making an identity reusable |
| Redo drop of an absent identity | Persist a tombstone, preventing subsequent normal creation from silently reusing it |
| Sync | Complete a real backend durability barrier |

Repeated drop of a tombstone is idempotent. Normal drop of an unknown identity
returns `NotFound`. Invalid ranges, non-page-sized/empty I/O, attempts to write
past EOF, and truncate-to-grow requests return `InvalidInput`.

The engine serializes lifecycle/metadata changes through its mutable owner.
For backends implementing `SharedIoBackend`, `read_pages_shared` and
`write_pages_buffered_shared` check the same logical EOF and health conditions
as ordinary page I/O. These shared borrows require no outstanding tickets and
exclude lifecycle operations and sync until completion. The scheduler must
order overlapping ranges involving a write for the full request, not just
one physical chunk. The backend must fence uncertain or cancelled writes.

Prepared file I/O can overlap across distinct relation forks, while
one ticket per fork serializes all its reads and writes. The ordinary borrowed
read/write API and lifecycle/sync operations return `WouldBlock` until prepared
I/O has been accounted for. The service queues conflicting requests rather than
exposing that internal scheduling condition to normal clients.

`prepare_io` validates logical EOF, captures the physical object and owned
buffer, and records an in-flight ticket. The backend-specific driver executes
the job, then the owner calls `complete_io` with the matching ticket and exact
result. Dropping a ticket without accounting for it fences the engine.
There is no store-wide busy/failure flag for healthy concurrent page I/O.

The engine does not impose a transaction protocol: the future PostgreSQL adapter must send the right
create/drop actions for commit, abort, and WAL replay. Retention and redo modes
are not by themselves proof of correct PostgreSQL deferred-unlink semantics.

## Authoritative journal

Metadata lives in reserved object zero, through the same backend primitives as
relation data. No filesystem path or backend-specific index is authoritative
for logical state.

The journal consists of one 128-byte header and a fixed number of 128-byte
records. Initialization allocates and explicitly zeros the entire configured
journal extent and establishes a barrier **before** writing and synchronizing
the header. Physical allocation rounding can exceed this extent; that slack is
not scanned or used as journal space.

All integers use little-endian encoding. Each header/record ends with a CRC32
over its first 124 bytes; reserved bytes must be zero.

| Header offset | Field |
| --- | --- |
| 0 | Eight-byte format/version magic `SPDSTR01` |
| 8 | Cluster system identifier, u64 |
| 16 | Page size, u32 |
| 20 | Maximum relation identities, u32 |
| 24 | Maximum journal records, u32 |
| 28-123 | Reserved zero bytes |
| 124 | CRC32, u32 |

| Record offset | Field |
| --- | --- |
| 0 | Eight-byte magic `SPDJRN01` |
| 8 | Contiguous one-based record sequence, u64 |
| 16 | Operation: reserve=1, activate=2, length=3, drop=4 |
| 17 | Fork: main=0, FSM=1, VM=2 |
| 18-19 | Reserved zero bytes |
| 20, 24, 28 | Tablespace, database, relfilenumber, each u32 |
| 32 | Physical object ID, u64; drop uses zero |
| 40 | Logical blocks, u32; only length records may be nonzero |
| 44-123 | Reserved zero bytes |
| 124 | CRC32, u32 |

Appending writes one record and completes a backend barrier before updating
the in-memory index or acknowledging success. For growth only, the data
barrier may cover just the already named relation object, and the length
record barrier just the journal. Neither substitutes for checkpoint `Sync`.
Unused slots must all be zero;
replay rejects gaps, bad checksums, unsupported forks, out-of-order sequences,
and invalid lifecycle transitions.

Creation reserves two journal slots before starting. Its reservation is durable
before physical object creation, so a crash cannot leave an unknown allocation
whose ID will later be reused. On reopen, a terminal reservation is completed:
create the missing object, or validate that the reserved object is still empty,
persist its namespace, then append activation. No other operation may appear
between reservation and activation. Redo recreation always uses a new object;
old allocations and all tombstones are retained.
Before persisting a reservation, the engine also checks the backend's known
object-ID collisions and configured object budget. Failure at this admission
stage changes no metadata, consumes no journal slots or object IDs, and leaves
existing relations usable/reopenable. This includes redo recreation when old
incarnations still occupy the physical object budget. Physical I/O failures
after reservation remain uncertain and use the existing recovery/fencing rules.

Reopen validates every live object's existence and sufficient capacity, then
establishes a barrier before serving requests. This also makes fully written
but previously unacknowledged records durable before an idempotent retry can
return success.

## Bounds and failures

The journal budget is fixed, preallocated, and has no compaction. Metadata
exhaustion returns `StorageFull` before beginning an operation. Existing-page
writes and sync can still proceed without new journal records. The relation
limit includes tombstones. Physical backend budgets additionally cover object
zero and every retained object/incarnation, including allocation-unit rounding.
There is no reclamation, migration, or normal identity-reuse mechanism.

Exclusive lifecycle mutations retain their existing fence-until-success rule.
Prepared page operations instead have explicit in-flight state; successful
durable completion releases that fork's ticket. An uncertain write failure,
worker panic, or abandoned ticket permanently fences the instance. Other
outstanding jobs must be drained/accounted for, and no new work admitted, before
recovery. A fully accounted read error does not itself imply an uncertain
mutation. Drop the failed instance and reopen for recovery.
A failed request may nevertheless have taken effect. The shared-memory client never
automatically reconnects or replays mutations after timeout/disconnection.

Recovery can roll forward an interrupted create and accept complete journal
records whose acknowledgement was lost. Torn/nonzero invalid records and a
malformed initialized header fail closed: this version does **not** discard a
damaged tail, guess the last committed state, or automatically repair it.
Interrupted initialization or damaged metadata requires operator intervention
in the disposable experiment. Checksums do not provide page-write atomicity,
recover erased journal sectors, or establish hardware power-loss guarantees.
Ordinary page overwrites remain subject to PostgreSQL's WAL/full-page recovery.

## Validation and next boundary

`just storage-test` includes file-backed close/reopen, independent forks,
logical EOF versus excess capacity, gap initialization, truncate/regrow,
identity retention/redo, journal exhaustion, and malformed metadata/data tests.
Object-budget rejection tests repeat failed normal creation without consuming
journal space, reopen with identical limits, and check tombstoned redo creation
and later recovery after deliberately increasing the object limit.
A separate volatile/durable in-memory backend deliberately returns dirty new
capacity and drops all non-barrier-covered writes on simulated crash. The same
engine is exercised after errors and pending-future cancellation at every
mutating backend boundary for create, extend, truncate, drop, redo-create, and
existing-page writes. Another case reopens a visible unacknowledged record,
then crashes again to verify it was made durable.
Prepared-I/O cases cover independent fork jobs, lifecycle exclusion, durable
completion, retained store ownership, abandoned jobs/tickets, and read errors.

These are deterministic contract/model tests, not actual power-loss tests or
PostgreSQL WAL recovery with external storage. The standalone service and
bounded shared-memory transport now have separate process-level tests. Next connect the
complete smgr lifecycle with admission fences, PostgreSQL-compatible waits,
and the existing non-FD completion bridge. See the
[physical backend contract](storage-backend.md) and
[architecture](overview.md).

## Storage representation and operations

This is the design contract. The [operation model](#identity-and-operation-model)
and [journal](#authoritative-journal) describe how the engine implements it.
The `Write` row describes durable requests; [checkpoint writes](durability.md)
use a distinct `BufferedWrite` operation.

Use one physical object per relation fork: an ordinary file in the file backend
or a Blobstore blob in the SPDK backend.

```text
(cluster system identifier, tablespace OID, database OID,
 relfilenumber, fork number) -> service object ID -> file or blob

byte offset = PostgreSQL block number * BLCKSZ
```

The shared engine owns a versioned, recoverable mapping and records cluster
identity, page size, logical relation length, and lifecycle state durably.
Allocation size is not the logical EOF: Blobstore allocates clusters larger than
PostgreSQL pages. Exercise excess-capacity cases in the file backend too.

Choose one authoritative metadata representation; rebuild memory indexes from
its durable records. Define ordering with physical object creation, resizing,
and deletion for each backend. Permit only one active PostgreSQL cluster owner
of a store.

| Operation | Required behavior |
| --- | --- |
| Read | Return exactly the requested existing pages; report unexpected missing/short data, never substitute zero pages |
| Write | Perform backend I/O, establish the required durability, then acknowledge; SPDK additionally needs DMA-safe buffers |
| Extend/zero-extend | Allocate capacity, initialize newly exposed pages, and persist logical length with crash-safe ordering |
| Block count | Return coherent logical length across connections, not rounded allocation size |
| Truncate | Coordinate with in-flight I/O, persist the new length, and prevent old data reappearing after regrowth |
| Create/drop | Preserve PostgreSQL commit/abort and recovery behavior; use recoverable lifecycle metadata |
| Immediate-sync/register-sync | Wait for a service-wide durability barrier |
| Writeback | Ignore the advisory range hint; it is not a durability boundary |
| Prefetch | An advisory hint only; never use its completion as proof a page is readable or durable |

Serialize conflicting lifecycle operations against reads/writes for the same
relation. Preserve PostgreSQL's deferred-unlink and relation-identity reuse
safety; immediate blob deletion is not automatically equivalent to `mdunlink`.
Initially retain tombstones and physical allocations until store reset, with a
hard space limit. Define checkpoint-aware reclamation before enabling reuse.
Retention does not remove replay requirements: redo creation must handle both
existing objects and objects deleted later in WAL, rather than always rejecting
tombstones. Specify transitions for create, aborted create, redo create, repeated
drop, and truncate/regrow. Unsupported cases must fail, not create ambiguous
mappings.

Keep PostgreSQL page contents opaque. Validate configured `BLCKSZ`, device
alignment, and Blobstore I/O units; do not assume an 8 KiB PostgreSQL write is
atomically durable on a device with a smaller atomic-write unit.
