# Physical storage backend contract

`crates/storage` implements `pg_spd_storage`, independently of pgrx, PostgreSQL,
IPC, and SPDK. It contains the byte-object contract, the first POSIX-file
implementation, and the [shared page-store engine](page-store.md).
PostgreSQL still uses md: this crate is not connected to the extension yet.

## Boundary and completion

`StorageBackendOps` stores opaque objects named by fixed-width `ObjectId(u64)`.
It deliberately does not know relation locators, forks, page size, WAL, or
logical EOF. The shared page-store engine owns those concepts, including
authoritative lifecycle records and recovery ordering.

| Operation | Contract |
| --- | --- |
| `check_create_object` | Reject known object-ID collisions and configured object-budget exhaustion without changing storage; not a guarantee against filesystem/device failures |
| `create_object` | Create an empty object; return `AlreadyExists` without overwriting an occupied ID |
| `open_object` | Resolve an existing object; distinguish `NotFound` from other I/O errors |
| `capacity` | Report physical byte capacity, never logical relation length |
| `ensure_capacity` | Grow capacity, possibly rounding up; never shrink or publish logical pages |
| `read_at` / `write_at` | Complete the exact byte range within existing capacity; reject overflow, out-of-range requests, and short I/O |
| `barrier` | Persist all prior object data, object metadata, and namespace changes before success |
| `growth_barrier` | Persist one already durably named object's data and capacity; defaults to `barrier`. Used first on the growing object, then on the journal. |
| `persist_zero_growth` | Make the requested bytes starting at logical EOF durable zeros. Defaults to explicit zero writes plus `growth_barrier`. The optional file implementation can reuse proven durable zeros, never just allocated capacity; it cannot publish EOF. |
| `close_object` | Release a cached handle, retaining its object; no implicit barrier |

Methods return futures and borrow their buffers through completion. The file
implementation completes inline using blocking filesystem calls. A future SPDK
implementation can await its owning reactor's completion without changing the
contract; its caller must keep polling that reactor. No worker thread may use
PostgreSQL buffers or call PostgreSQL APIs through this interface.

Metadata changes still use one mutable owner. `PreparedStorageBackend` adds a
separate preparation boundary for owned page-I/O jobs: the coordinator validates
the range and retains an engine ticket, then its execution driver runs the job
without borrowing the store. The associated job type is backend-specific; this
contract does not require SPDK jobs or channels to implement `Send`.

## File store

`FileBackend::open` accepts an existing private directory and explicit limits:
allocation unit, total object capacity in bytes, and number of objects. It takes
a nonblocking exclusive lock on `owner.lock`, retained until both the backend
and its outstanding jobs are dropped. Another owner receives `WouldBlock`. This advisory lock coordinates
cooperating service instances, not arbitrary filesystem writers; do not modify
a live store externally or fork after opening it.

The physical namespace is:

```text
format                       "pg_spd file backend v1\n" + allocation unit (u64 LE)
owner.lock                   service ownership lock
0000000000000000.object       object 0
0000000000000001.object       object 1
...
```

The format marker is synchronized along with its directory at initialization.
Reopening checks the marker and allocation unit, reconstructs the physical
object index from filenames, and checks aggregate limits. An incompatible
marker, unrecognized entry, symlink, or missing marker with existing objects
fails explicitly, rather than resetting or silently importing the directory.
Malformed interrupted initialization requires operator intervention in this
disposable experiment. This marker is only a physical backend identifier:
cluster identity, page size, and logical mapping belong to the shared engine's
reserved metadata object, not this physical format marker.

Object creation uses exclusive creation, never truncation. Capacity growth
rounds up to the configured unit and uses `posix_fallocate`; unsupported
allocation and filesystem errors are returned without a sparse-file fallback.
Object lengths provide the physical capacity index. The byte limit bounds
their aggregate lengths, not filesystem metadata, block-rounding overhead, or
other filesystem users. Object count bounds the index and cached handles.
An interrupted allocation may leave an unacknowledged capacity change; neither
file length nor readable zero bytes establish initialized logical pages.
The engine performs object-creation admission checks before recording a durable
reservation. Physical creation repeats the check while the backend is exclusively
owned. Configured object-budget exhaustion therefore does not leave a pending
reservation or fence an otherwise healthy store.

Reads and writes use exact positional I/O, without exposing descriptors through
the public contract. A barrier synchronizes only dirty objects, including dirty
objects whose cached handles have been closed. It synchronizes the directory
only after namespace changes. Create, allocation, and writes mark an object
dirty; all objects found on reopen start dirty so recovery covers visible but
previously unacknowledged writes. Successful barriers clear covered dirty state;
failures fence the backend and do not claim a successful durability boundary.
Closing a dirty cached descriptor syncs it before releasing it: reopening a
file later need not report the old descriptor's writeback errors. This is
not a store-wide barrier, and backend drop alone does not promise durability.

Prepared file jobs retain reference-counted positional file handles, owned
buffers, and the store lock. One job at a time may access a given object.
Independent objects can run concurrently in the service's bounded Tokio
blocking pool. A normal prepared write performs its exact write and `sync_all()` before
success, clearing only its exclusively held object's dirty state. This avoids
syncing unrelated objects or the unchanged namespace on each page write.
The distinct `BufferedWrite` job executes the same exact positional overwrite
but leaves the object dirty. Its completion is not a durability guarantee.
A subsequent ordered barrier syncs that descriptor and clears the dirty
state only after success, including when multiple writes changed the object.
Dropping an unfinished write fences the backend; completed read errors remain
ordinary read errors. Barriers and resizing reject outstanding object I/O,
preventing completion from clearing dirty state belonging to a newer mutation.

An uncertain create, allocation, write, or barrier error fences the open store;
subsequent operations fail explicitly, except closing handles for cleanup.
Reopening releases the fence, but does not resolve an uncertain higher-level
mutation. The shared engine must recover before serving requests. Validation
failures, configured capacity exhaustion, and read errors do not claim a
mutation occurred. A failed read's output buffer must not be consumed.
There is no automatic retry, backend fallback, object deletion, or ID reuse.

## Validation and remaining work

Run the standalone suite without building or starting PostgreSQL:

```sh
just storage-test
```

The backend contract tests cover exact positional reads/writes, non-overwriting
creation, independent objects, excess capacity, bounds/overflow, configured
capacity/object exhaustion, close/barrier/reopen, exclusive ownership, invalid
stores, short reads, and fencing after actual write/barrier errors. They use
only private temporary directories. `just check` includes this suite.

These physical-backend tests do not establish power-loss safety or PostgreSQL
recovery against external storage. The [shared engine tests](page-store.md)
add logical EOF, lifecycle, explicit initialization, and model-based recovery
checks. The [standalone service/transport](storage-service.md) adds real
multi-process client I/O; full smgr integration remains next. No SPDK dependency
or hardware access is needed for these standalone suites.
