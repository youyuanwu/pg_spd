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
| `close_object` | Release a cached handle, retaining its object; no implicit barrier |

Methods return futures and borrow their buffers through completion. The file
implementation completes inline using blocking filesystem calls. The standalone
SPDK implementation awaits Blobstore metadata and data callbacks. The app
drives the reactor; the backend does not poll it inside storage operations.
The callback retains each submitted DMA buffer. No worker thread may use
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

## SPDK Blobstore

The opt-in [`pg_spd_spdk`](../crates/spdk/src/lib.rs) crate implements
`StorageBackendOps`, not the file service's prepared-I/O executor. Its caller
supplies one exclusively owned bdev on an active SPDK app thread. Format and
open are distinct; **never format an existing target to recover an open error**.
The tested target is a private AIO file; the caller holds its inode lock even
across app startup and shutdown. An unexpected bdev event is fail-stop; hotplug
and live device replacement are not supported.

The backend library forbids unsafe code and checks for an active SPDK thread
before looking up the bdev. This does not acquire a device lock; exclusive
ownership remains the caller's responsibility. Format/load return an owned
handle that captures the current SPDK thread, with no reactor argument. After
storage work finishes, the caller explicitly awaits unload on that thread
before stopping it, so teardown errors are reported. The bindings retain
submitted DMA buffers until completion; the backend owns catalog validation,
flush ordering and the decision to fence. The recovery test uses the private
SPDK JSON-RPC socket to arm a failed flush after reopen, and waits for
acknowledgement before submitting the operation under test. A buffered
overwrite must be readable without consuming that failure; the subsequent
`Sync` must report it and fence the store, with or without OCF.

The physical format is a typed Blobstore with a catalog super blob. Format
pre-creates a configured number of empty blob slots, persists their native IDs
in the catalog, and only then publishes the super blob. This costs metadata
and initialization time, but no data clusters per empty slot. Creating an
object binds a never-reused slot to its `ObjectId` and flushes that assignment
before the object can be resized. There is no runtime create-before-index
orphan window and no reliance on enumeration treating an unreadable blob as
absent. Reopen requires the original slot budget and rejects duplicate
mappings. Object zero uses an ordinary slot for the shared journal. A failed
format is not resumable; discard the private image rather than retry in place.

Capacity rounds up to whole clusters and is bounded by the device. The backend
reuses one 128 KiB DMA buffer per active transfer, growing its pool on demand
up to the service admission depth. Each chunk uses an owned slice covering only the
required I/O units. Shared I/O submits immediately through `cached_blob`
and releases the handle borrow before awaiting completion. Recovery opens
every live object and creation opens new ones. Mixed concurrency requires
the page size to be a multiple of the I/O unit, so disjoint pages never
share a read-modify-write. Each write keeps its own cancellation guard
across all chunks. A failed or abandoned write fences the backend; peers
cannot clear the fence by completing successfully. Partial units are read-modify-written
under the exclusive owner, including the journal's 128-byte records. Aligned
writes skip the preliminary read. Resize synchronizes blob metadata; a barrier
awaits a whole-device flush (AIO uses `fsync`). Abandoning a submitted barrier
leaves the backend fenced, not acknowledged. Both growth barriers retain
this conservative scope. Validation errors and known space exhaustion precede
mutation; uncertain mutations or flush failures fence the backend until reopen.
Shutdown is not an acknowledgement. These tests do not establish sector
atomicity or power-loss durability. The separate [SPDK service test](storage-service.md#spdk-file-backed-service)
exercises PostgreSQL checkpoints and WAL replay on the file bdev.

With `--queue-writes`, `PageStore::submit_buffered_page` checks health,
identity, logical EOF and single-page length before the backend takes an
owned DMA copy. The returned completion borrows the store, not an IPC
loan. The scheduler reserves the range until that completion, independently
of reply delivery. Dropping even an unpolled completion fences the mount;
draining native callbacks alone is not sufficient to check their results.
The queue does not change Blobstore metadata ordering or device caching.

### Volatile OCF write-back

Keep the service's optional RAM cache in **write-through** mode. With
SPDK 26.09 and its pinned OCF, a successful `BdevDesc::flush()` is **not**
a write-back cache drain:

- [SPDK maps a bdev flush to `ocf_core_submit_flush`](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/ocf/vbdev_ocf.c#L570).
  [OCF forwards it to both devices](https://github.com/Open-CAS/ocf/blob/6ad1007e6fa47ff6468eaba0b304d77334c34d4a/src/engine/engine_flush.c#L39)
  without copying dirty cache lines to the core. A malloc bdev cannot
  preserve those lines across process exit.
- The separate [management flush](https://github.com/Open-CAS/ocf/blob/6ad1007e6fa47ff6468eaba0b304d77334c34d4a/src/mngt/ocf_mngt_flush.c#L557)
  collects dirty lines for cleaning. A successful
  [`bdev_ocf_flush_start`](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/ocf/vbdev_ocf_rpc.c#L423)
  only means the operation was accepted; wait for `bdev_ocf_flush_status`
  to report `in_progress=false` and check `status`. SPDK also
  [drains during unregister](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/module/bdev/ocf/vbdev_ocf.c#L330),
  so orderly teardown can hide a broken durability boundary.

With the [OCF SDK environment](spdk-page-io-design.md#file-backed-blobstore-probe)
and disk-backed `/var/tmp`, run the ignored [native characterization](../crates/spdk/tests/blob_reopen/ocf_flush.rs):

```sh
cargo test --release --locked -p pg_spd_spdk --features ocf \
  --test blob_reopen ocf_flush::volatile_cache_barriers -- --exact --ignored --nocapture
```

Each case starts from a fresh five-page relation on a disposable AIO
image. The writer issues a durable overwrite, a buffered overwrite with
`Sync`, and an extension to six pages followed by `Sync`. All three new
pages read back correctly through OCF before exit. The writer exits
without Blobstore unload or SPDK shutdown. A fresh process reopens the
plain image without the cache. Observed dirty counts are in 4 KiB units:

| Test mode | Dirty after `Sync` | Management status | Dirty at exit | Recovered length |
|---|---:|---:|---:|---:|
| Write-through | 0 | Not requested | 0 | 6 |
| Write-back | 7 | Not requested | 7 | 5 |
| Write-back, drain then `Sync` | 7 | 0 | 0 | 6 |
| Write-back, failed backing write during drain | 7 | -1000025 | 7 | 5 |
| Write-back, failed backing flush during drain | 7 | -1000025 | 7 | 6 |

Ordinary write-back recovered the original five pages byte for byte,
losing **both** overwrites as well as the extension. Write-through and
the successful drain recovered all six expected pages. The failed drains
illustrate why a failure must fence storage even when the new bytes happen
to be readable. Their recovered lengths are observations, not guarantees.

One drain at checkpoint time cannot protect earlier durable writes, growth
or journal publication. Even a drain at each application barrier would
need a separate crash-ordering proof: [Blobstore writes metadata chains
before their root](https://github.com/spdk/spdk/blob/0bbb7fe4dccfb31e8d446da8822360704949d1e9/lib/blob/blobstore.c#L2246),
whereas the [OCF cleaner sorts by core address](https://github.com/Open-CAS/ocf/blob/6ad1007e6fa47ff6468eaba0b304d77334c34d4a/src/utils/utils_cleaner.c#L793).
The successful diagnostic drain does not prove safety during partial
write-back or hardware power loss. Keep write-back test-only.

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

Run the [SPDK contract suite](spdk-page-io-design.md#file-backed-blobstore-probe)
separately with the pinned SDK.
