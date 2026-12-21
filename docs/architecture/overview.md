# PostgreSQL page I/O with SPDK

For setup, see the [project README](../../README.md) and
[storage service guide](../service/README.md). For an overview of the data
path, start with the [architecture diagram](#recommended-architecture).

## Status and objective

This is an experimental project, not a production-safe backend. The Rust/pgrx
bootstrap, md-backed smgr adapter, opt-in non-FD synchronous read completion
bridge, standalone physical file backend, shared relation-storage engine,
and a bounded iceoryx2 shared-memory service/client are implemented.
A restricted opt-in PostgreSQL mode routes real relation storage to the file
service with interrupt draining, shared failure/incarnation fences, and tested
WAL crash replay. md remains the default. A standalone SPDK Blobstore backend
passes physical and shared page-store tests on a file bdev. The opt-in
[SPDK service](../service/spdk.md#spdk-file-backed-service) routes PostgreSQL
page I/O through that backend with optional bounded concurrent reads and
disjoint buffered overwrites. The optional [write queue](../service/spdk.md#io-depth-and-queued-writes)
can acknowledge submitted single-page buffered writes before completion.
The `postgres` submodule's `pg-spd-smgr-pg19` development branch is based on
PostgreSQL 19 stable commit `453e5b385f798cf544ea63780f6696212bedef43`.
The development branch carries the experimental smgr interface as one patch;
`REL_19_STABLE` tracks unmodified upstream. Recheck interfaces when changing the pin.

The superproject's gitlink pins the exact commit; the branch setting in
`.gitmodules` only selects the branch for explicit remote updates. Normal
`git submodule update --init` restores the pinned source rather than following
the latest branch tip. Updating the baseline requires fetching the intended
revision and recording a new gitlink deliberately.

The objective is to send real PostgreSQL relation-page reads and writes through
SPDK while retaining PostgreSQL's buffer manager, heap/index formats, MVCC, and
WAL. Keep most implementation code in an extension and isolate unavoidable
PostgreSQL changes.

**A transparent page-I/O replacement is not possible with stock PostgreSQL's
extension API.** The unpatched PG19 dispatch table is private and static.
Our development branch exposes it for registration and ownership selection;
calling buffer APIs alone would not replace storage underneath those buffers.

### Implemented bootstrap and md adapter

- Cargo workspace with the `pg_spd` extension in `crates/extension`, following
  `pg_transport`'s workspace layout, Rust 1.100.1, and exact pgrx 0.20.1 pin.
- Repo-local PG19 build from the pinned submodule, with assertions enabled,
  isolated from `pg_transport` and other PostgreSQL installations.
- The `pg_spd_version()` SQL diagnostic and formatting, Clippy, and isolated
  extension load/restart smoke checks.
- Public `f_smgr`, preload-only `smgrregister()`, and `smgrget()` in PG19, adapting
  Neon's callback-table and reverse-ownership-selection pattern. The copied
  tables keep md as the default. No Neon WAL changes or persistence arguments
  were imported, and this is not a compatible Neon ABI.
- Rust callbacks wrap md using pgrx's generated `f_smgr` bindings with unchanged default behavior. pgrx owns
  preload setup, restart-only `pg_spd.tablespace_oid`/`pg_spd.sync_reads` GUCs,
  and the `pg_spd_smgr_stats()` SQL diagnostic.
- With `pg_spd.sync_reads=on` and `io_method=sync`, the wrapper performs md reads
  directly and completes via `pgaio_io_complete_readv_sync()`, without supplying
  an FD to AIO. Core stages and completes the result through ordinary callbacks
  for page validation, pins, and waiter notification. Before completion, buffer
  I/O remains tracked by the resource owner, so read exceptions use its normal
  abort cleanup. Other I/O methods are rejected at startup in this mode.
- Opt-in ownership by physical tablespace OID, excluding backend-local/temp
  relations. Built-in tablespaces are rejected. Shared atomic counters include
  checkpointer and startup-process contributions, count attempts/requested
  blocks, and reset on restart.
- The Rust lifecycle harness in `crates/e2e`, run with `just smgr-test`, verifies
  routing and bypass, heap/index I/O, checkpoint writes, cold sync/worker reads,
  clean restart, crash recovery, rollback, truncate/drop, and preload/startup
  errors. A scoped cluster owner stops its server on normal completion or panic
  unwinding, retaining its data if shutdown fails.
- Native PostgreSQL injection points make read failure with a waiting backend
  deterministic. Additional cases truncate the disposable relation during a
  paused read and corrupt an offline data byte to verify short-read errors,
  checksum validation, repair/retry, and AIO resource cleanup.
- `just test` runs pgrx `#[pg_test]` tests for in-server behavior, currently the
  restart-only routing and completion settings. Keep lifecycle orchestration
  out of those transaction-wrapped tests; restarting PostgreSQL would kill their
  backend.

See the [development workflow](../../README.md) for verified setup and validation
commands and the [core interface notes](postgresql-smgr-api.md)
for the patch contract. The standalone
[physical storage contract and file backend](storage-backend.md) and
[shared page-store engine](page-store.md) have direct tests and a
[restricted PostgreSQL connection](../service/README.md#restricted-postgresql-storage-mode).
Multi-process SQL tests cover real service data, clean restart, WAL replay, and
failure fencing. Service reads complete blocks without an md callback or FD.
Neither POSIX-file nor file-backed SPDK tests establish NVMe durability.

## Decisions from the design review

- Separate PostgreSQL integration, shared page-store semantics, and physical
  storage. Build a custom POSIX-file backend before the SPDK backend, behind the
  same service interface. File-backed SPDK bdev testing alone does not provide
  this separation.
- Use a small preload-only callback-table API modeled on Neon, not its full fork
  or a general storage-plugin framework. The service adapter defaults to
  synchronous non-FD completion and can instead dispatch reads through
  [PostgreSQL workers](postgresql-smgr-api.md#asynchronous-service-reads). The default md
  wrapper still preserves md's sync and worker AIO paths.
- Share lifecycle, logical-length, and recovery logic between backends rather
  than independently implementing two storage managers.
- Distinguish feasibility from durability. Routing and successful SQL prove
  integration; lifecycle fault tests and WAL replay are separate acceptance
  gates. Passing file-backend tests does not establish SPDK durability.
- Start with durable acknowledgements, then group flushes before considering
  deferred checkpoint flushing. Do not compare flush-per-write performance with
  ordinary `md.c` as if they implement the same write policy.
  The [file-service checkpoint prototype](../investigations/checkpoint-writes.md#comparing-the-intermediary-under-checkpoint-durability)
  tests deferred existing-page writes behind an explicit opt-in; the default
  contract and metadata durability remain unchanged.
- Restrict the disposable experiment instead of prematurely solving migration,
  identity reuse, or checkpoint-aware space reclamation.
- Use pgrx for the PostgreSQL extension and `rust-spdk-io` in the standalone
  service. The pinned Rust bindings provide the single-reactor Blobstore and
  explicit device flush used by the physical backend.
- Keep IPC independent of the storage backend. Use iceoryx2 request/response;
  the initial application Unix-socket transport has been removed rather than
  maintaining two transports or a socket fallback. Neither transport delivery
  nor zero-copy IPC implies durable, zero-copy device I/O.

## Integration options

| Option | PostgreSQL changes | What it demonstrates | Assessment |
| --- | --- | --- | --- |
| SQL-callable C extension using SPDK-owned blobs | None | Page-sized I/O, SPDK setup, and IPC from PostgreSQL processes | Useful preliminary harness, but does not redirect ordinary table/index I/O |
| Extension implementing an exposed storage-manager interface (`smgr`) | Required: registration, routing, and [integration work](postgresql-smgr-api.md#postgresql-integration-work) | Actual heap/index page I/O through PostgreSQL's buffer manager | Recommended target |
| Neon PostgreSQL fork plus a new storage-manager extension | Uses an existing patched fork | Similar integration with established extensibility changes | Useful reference or separate feasibility branch; its interfaces and other patches must not be assumed compatible with this baseline |
| Custom table access method | Not necessarily for its own storage | An alternative table implementation | Not a transparent heap-storage replacement; does not automatically redirect existing index access methods |
| POSIX interception with `LD_PRELOAD` | Potentially none | Unmodified PostgreSQL over an SPDK-backed file shim | Large compatibility surface: descriptors, fork, file growth, rename, and sync; not the preferred design |
| Filesystem on an SPDK-backed NVMe-oF target | None | PostgreSQL workloads against an SPDK storage server | Useful comparison, but PostgreSQL still uses its kernel filesystem/block stack |

If maintaining any PostgreSQL patch is unacceptable, stop at the SQL-callable
harness or the NVMe-oF option; neither should be described as native PostgreSQL
page-I/O replacement.

## Recommended architecture

Use an opt-in experimental tablespace, a preloaded Rust extension built with
pgrx, and a separate Rust storage service with interchangeable file and SPDK
backends. The diagram shows the target architecture. The file service is
`pg_spd_service_file`; the SPDK service is `pg_spd_service_spdk`. Today the latter uses
a file-backed AIO bdev, not a dedicated NVMe device.

```text
SQL / heap / indexes / WAL generation
                 |
         PostgreSQL buffer manager
                 |
        patched smgr dispatch
           /              \
  ordinary relations    selected tablespace
        md.c              pg_spd (pgrx)
         |                     |
  normal filesystem     transport-neutral requests
                               |
                     iceoryx2 shared memory
                               |
                     file or SPDK service
                               |
                      shared page-store engine
                  (identity, lifecycle, logical EOF)
                               |
                       StorageBackendOps
                         /           \
                  POSIX files    SPDK Blobstore
                       |               |
               private test dir    rust-spdk-io
                                       |
                              bdev / dedicated NVMe

pg_wal, catalogs, control files, and temporary files remain on normal storage.
```

Today every routed read chunk goes through the service. The
[proposed shared-memory page cache](shared-memory-cache.md) would let
PostgreSQL copy a validated hit locally while keeping misses, writes
and lifecycle operations on the path above. It is not implemented.

WAL stays local and follows normal PostgreSQL durability rules. Unlike Neon,
this design does not introduce safekeepers, a pageserver, remote WAL durability,
or page reconstruction from WAL during ordinary reads.

### Rust implementation boundaries and compatibility

- The pgrx extension owns PostgreSQL hooks, per-process transport clients, and
  buffer-I/O completion. Keep PostgreSQL/pgrx calls on the PostgreSQL process's
  main thread and use pgrx's supported guards at C/Rust callback boundaries.
  Translate Rust errors through the appropriate PostgreSQL error path only
  after handling outstanding requests and owned resources safely.
- A small shared protocol module defines fixed-width identifiers, operations,
  limits, and result categories. It must not depend on PostgreSQL or SPDK types.
  This is a shared contract, not a general RPC/plugin framework.
- The standalone service owns the common engine and physical backends.
  `rust-spdk-io` and its SPDK linkage belong only to the SPDK implementation;
  building the extension and file-backend test path must not require SPDK.
- PostgreSQL is pinned to the patched PG19 development branch; the workspace pins
  pgrx 0.20.1 and enables its PG19 feature. Compilation, routing, and recovery
  checks have been validated against this source. Rust uses the generated
  callback-table layout and signatures. Rust assertions and the build script
  require `PG_SPD_SMGR_API_VERSION == 4` and the build script checks that
  [pg_spd support](postgresql-smgr-api.md#build-switch) is enabled in the
  installed headers; there is no extension-side C shim.
  Wait sets use RAII, unlink uses `PgTryBuilder`, and injection-point calls are
  gated on the installed PostgreSQL build configuration.
  PostgreSQL errors crossing into Rust use pgrx's FFI error guard.
  Pin compatible SPDK, `rust-spdk-io`, and IPC revisions when adding them.
  Major-version alignment alone does not validate changed interfaces, and
  compatibility bypasses must not mask problems.
- The [file-backed probe](../service/spdk.md#file-backed-blobstore-probe) exercises the pinned
  safe `Blobstore`/`Blob` API and an explicit bdev flush through the
  same physical interface and page-store journal as the file implementation.

### Process and memory ownership

- Load the extension through `shared_preload_libraries`, including for crash
  recovery. Register interfaces early, but do not initialize SPDK in the
  postmaster or inherit an initialized SPDK runtime through `fork()`. Likewise,
  create live IPC clients/nodes after fork, not in postmaster initialization.
- The standalone service exclusively owns storage resources. With the SPDK
  backend, these include the test device, runtime, Blobstore, channels, and DMA
  buffers. Start with one reactor and serialize Blobstore metadata operations on
  its owning SPDK thread. The file backend requires no SPDK runtime or hugepages.
- PostgreSQL backends, the startup process, the background writer, and the
  checkpointer create independent clients when they need I/O. Never share an
  inherited live IPC node or port between PostgreSQL processes.
- `rust-spdk-io` channels and several handles are thread-affine. Run their futures
  on the owning SPDK thread/local executor; do not dispatch those handles onto an
  arbitrary multithreaded Tokio task. Receiving IPC must not block SPDK polling.
  The file service now uses a current-thread Tokio coordinator and two bounded
  blocking workers for POSIX calls, plus one separate housekeeping slot.
  Private dead-node cleanup never waits for another cleaner on the reactor.
  Prepared page jobs can overlap across forks;
  lifecycle/journal operations drain them and execute exclusively. This is the
  file execution driver, not a way to run SPDK channels on arbitrary workers.
- Initially copy between transport payloads and service-owned I/O buffers; the
  SPDK backend allocates DMA-compatible `DmaBuf` buffers. Do not pass PostgreSQL
  virtual addresses to the service or assume shared buffers are DMA-registered.
- Keep one outstanding request per PostgreSQL client. A separate
  [standalone read pipeline](../service/ipc.md#standalone-read-pipeline)
  supports up to four reads on one port. Include protocol version, client incarnation, request
  ID, operation, relation identity, fork, block range, payload length, and
  explicit completion status. Do not confuse stale completions with requests
  from a restarted client.
- Bound total connections, allocation, queue depth, and transport waits, not
  merely each connection's resource use. This matters because
  current `smgr` calls hold PostgreSQL interrupts. The service must not call back
  into a blocked PostgreSQL process to complete a request.

This deliberately trades copies and IPC overhead for a manageable correctness
boundary. Direct DMA from shared transport buffers, multiple reactors, and deep
queues are later experiments, not prerequisites. Retain the standalone service for
shutdown as well as startup: ordinary PostgreSQL background workers terminate
before the shutdown checkpoint, so they cannot simply replace an essential
storage service without lifecycle changes.

See [IPC design](../service/ipc.md#transport-selection-and-contract) and the
[backend abstraction](storage-backend.md#backend-abstraction) for the contracts on either side of the page store.

### Routing and scope

The default md wrapper retains normal semantics, including unlogged relations.
The opt-in `pg_spd.service` mode now implements the restricted file-backed
path. Its conservative cluster-wide admission fences are documented in the
[service workflow](../service/README.md#restricted-postgresql-storage-mode).

Persist the selected tablespace identity in restart-stable configuration. Route
by physical relation identity, not SQL name or a backend-local lookup. The same
decision must work without catalog access during recovery and in auxiliary
processes.

Initially support permanent relations in that tablespace, including their
indexes and TOAST relations. Verify where PostgreSQL places each dependent
object; placing a table there does not prove every associated object uses SPDK.
Support the main, free-space-map, and visibility-map forks. Temporary relations,
temporary query files, and system catalogs stay on `md.c`.

Unlogged relations and their initialization forks are initially unsupported.
The `smgropen()` interface does not carry relation persistence. The restricted
mode rejects unlogged creation, persistence changes, and tablespace moves at
utility admission; init-fork creation is also rejected at smgr. Broader
unlogged support would need a separate design. Recovery routing works without
catalog access; temporary-backend identity alone does not distinguish permanent
from unlogged relations.

Reject unsupported operations explicitly rather than silently putting an
already-routed relation on local storage. Do not migrate existing relations by
changing configuration. Start with new objects in a disposable cluster.

See [PostgreSQL integration](postgresql-smgr-api.md#postgresql-integration-work),
[storage operations](page-store.md#storage-representation-and-operations) and
the [durability contract](durability.md) for details.

## Staged implementation and acceptance gates

### 0. Stack and transport feasibility

The pinned PG19/pgrx adapter now builds and passes routing and recovery checks.
Keep those checks as the first gate when adding custom storage.
The pinned `rust-spdk-io` bindings provide the Blobstore and flush APIs. Rerun
the binding cancellation test and file-backed recovery test when updating the pin.

The standalone iceoryx2 implementation now covers multi-process startup,
bounded loans/backpressure, event wakeups, client/server exits, dead-node
reclamation, and retained request loans after requester death. A client binds
to one server incarnation and never automatically replays mutations.
The `pg_spd_service_ping()` diagnostic validates PostgreSQL-compatible waits,
query cancellation, deadlines, service death, and postmaster-death exit using
the actual file service. The restricted smgr path additionally drains callbacks
under PostgreSQL's interrupt protection and fences errors. No storage-success response may be
faked in the PostgreSQL path; an isolated IPC echo is not a storage correctness
test. The earlier socket transport is no longer maintained.

### 1. PostgreSQL adapter feasibility

The md-backed adapter milestone is implemented and covered by `just smgr-test`.
Real heap/index operations traverse the callback table, with checkpointer and
startup-process evidence. Both default md AIO and the opt-in non-FD synchronous
completion path are covered. Fault tests verify error cleanup, waiting-backend
progress, and PostgreSQL page validation. The file-service path now covers real
heap/index/TOAST storage, all supported forks, lifecycle, clean restart, WAL
replay, and failure fencing. These tests cover the restricted file scenarios,
not exhaustive PostgreSQL correctness or SPDK I/O.

### 2. Custom file backend and common contract tests

The physical `StorageBackendOps` contract and POSIX-file implementation now
exist in `crates/storage`, with future-based completion, exact positional I/O,
bounded capacity allocation, exclusive ownership, namespace barriers, and
direct reopen/failure tests. See the [implemented contract](storage-backend.md).
The [shared engine](page-store.md) now adds a bounded checksummed journal,
cluster-bound identities, durable logical EOF, explicit page initialization,
retained tombstones, redo creation, and deterministic crash/cancellation tests.
Torn metadata fails closed rather than being repaired. The
[shared-memory service/client](../service/README.md) adds bounded multi-client I/O, explicit
initialization/opening, Tokio file-job scheduling, dirty-object durability
tracking, and process-level restart/disconnect tests. Deterministic tests check
independent-fork overlap, same-fork ordering, lifecycle barriers, and failure
draining. The PostgreSQL connection adds interrupt draining, routing/admission
fences, service incarnation binding, and end-to-end WAL recovery cases.

The restricted mode connects the complete smgr lifecycle to the Rust service
without requiring SPDK dependencies. PostgreSQL buffer reads use the non-FD
IPC/completion path even though the service owns real files. Do not hand its
file descriptors to PostgreSQL and accidentally skip the path the SPDK backend
must use. Broader lifecycle support remains gated on separate designs/tests.

Test the storage contract directly as well as through PostgreSQL. Cover exact
reads/writes, excess capacity, logical EOF, zero-extension, truncate/regrow,
concurrent clients, lifecycle state, and reopening the store. Inject short I/O,
full-storage errors, delayed completions, disconnects, and crashes around
metadata and barrier boundaries. Use a simple operation model and expected SQL
results as oracles.

Run the shared-memory contract tests and the file backend's end-to-end suite.
Include client death while requests or response buffers remain in flight and
safe reclamation of their resources. Reuse these contracts for the SPDK backend,
not a second application transport.

The same contract suite and fault-injection boundaries must run against the SPDK
backend. File tests establish shared-engine and PostgreSQL-integration
correctness within their tested scope; they do not prove DMA alignment,
Blobstore metadata recovery, or NVMe flush guarantees.

### 3. Functional SPDK path

Run the [file-backed Blobstore probe](../service/spdk.md#file-backed-blobstore-probe)
before testing the [PostgreSQL integration](../service/spdk.md#postgresql-recovery-test).

#### Integrating the backend

The opt-in service connects the physical backend to a single owner reactor
without changing the pgrx adapter, transport contract, or shared lifecycle
semantics. The PostgreSQL lifecycle/WAL recovery test can now run with a
private file-backed SPDK bdev and a disposable PostgreSQL cluster.
Exercise create/insert/select/update/delete, B-tree indexes, TOAST, VACUUM, page
growth, truncate, transaction rollback, and drop. Verify explicit rejection of
unsupported features.

Force buffer misses with a dataset larger than `shared_buffers` or a controlled
server restart. Require extension/service counters showing actual SPDK reads
and writes for selected objects and no routing of ordinary objects. An SQL
benchmark fitting entirely in shared buffers is not evidence of page-I/O
integration.

### 4. Recovery and failure correctness

Apply the [recovery gates](durability.md#recovery-and-failure-correctness)
to both backends before hardware testing.

### 5. Hardware and performance

See the [benchmark methodology](../benchmarks/methodology.md) for the
comparison protocol and the [investigations](../benchmarks/README.md#investigations)
for file-backed measurements.

Only after correctness gates pass, use an explicitly designated disposable NVMe
device. Never format or rebind an existing/shared device as part of automatic
setup.

Compare the same PostgreSQL revision, dataset, WAL configuration, and durability
settings using `md.c`, the custom file backend, and the SPDK backend. Compare
the shared-memory path with the same operation sizes, concurrency, and
durability policy. Measure transport/queue wait, service execution, device I/O,
and barrier time separately. Distinguish the IPC/common-engine cost from
SPDK-specific costs, and disclose stronger
flush-per-mutation policies rather than treating matching GUCs as equivalent
write policies. Report TPS, latency percentiles,
page-I/O counts/latency, total CPU including the polling service, and memory.
Separate file-backed results from hardware results and PostgreSQL page-cache
effects from device performance. Keep allocations and build concurrency bounded;
start with one SPDK reactor and report its polling CPU cost.

The first success criterion is correct, recoverable PostgreSQL page I/O through
SPDK, not a promised speedup. Start optimization with group flushing and
redundant-barrier elimination. Optimize vectorization, queue depth, copying,
asynchronous completion, and checkpoint flushing only while preserving the
correctness gates.

## Prior art and references

- [pgrx](https://github.com/pgcentralfoundation/pgrx),
  [its pinned PostgreSQL feature declarations](https://github.com/pgcentralfoundation/pgrx/blob/v0.20.1/pgrx/Cargo.toml),
  and [background-worker example](https://github.com/pgcentralfoundation/pgrx/tree/develop/pgrx-examples/bgworker)
  provide the Rust extension and PostgreSQL process-integration starting points.
- [rust-spdk-io](https://github.com/youyuanwu/rust-spdk-io),
  [memory/thread-safety design](https://github.com/youyuanwu/rust-spdk-io/blob/main/docs/design/memory.md),
  and [exported API](https://github.com/youyuanwu/rust-spdk-io/blob/main/spdk-io/src/lib.rs)
  define the planned SPDK dependency and the API gaps to resolve.
- [iceoryx2 request/response API](https://docs.rs/iceoryx2/latest/iceoryx2/service/port_factory/request_response/index.html),
  [dynamic-payload example](https://github.com/eclipse-iceoryx/iceoryx2/tree/main/examples/rust/request_response_dynamic_data),
  and [event-notification example](https://github.com/eclipse-iceoryx/iceoryx2/tree/main/examples/rust/request_response_with_events)
  are the preferred shared-memory IPC candidate; workload and PostgreSQL
  compatibility measurements remain required.
- [Neon core changes](https://github.com/neondatabase/neon/blob/main/docs/core_changes.md)
  describe the patches exposing smgr to extensions;
  [its storage extension](https://github.com/neondatabase/neon/blob/main/pgxn/neon/pagestore_smgr.c)
  is integration prior art, not a drop-in SPDK backend.
  Its current [page client](https://github.com/neondatabase/neon/blob/main/pgxn/neon/libpagestore.c)
  keeps per-backend, per-shard connections, and its
  [communicator](https://github.com/neondatabase/neon/blob/main/pgxn/neon/communicator.c)
  pipelines prefetch requests. This establishes a persistent-connection pattern,
  not proof that its overhead is suitable for local SPDK.
  The reviewed [PG18 smgr interface](https://github.com/neondatabase/postgres/blob/a616eefea763784218a67f81395ba95bc2cf7c4d/src/include/storage/smgr.h)
  supplies the registration/ownership pattern used in our PG19 patch; no PG19
  Neon stable branch was available in the branch listing at implementation time.
- [Accelerate_fileIO / ZVFS](https://github.com/llllllhyLiang/Accelerate_fileIO)
  demonstrates PostgreSQL-facing POSIX interception, IPC, and SPDK Blobstore.
  Its README documents compatibility limitations around `pgbench -i` and file
  extension; its AIO image-backed configuration is not proof of native NVMe
  performance or complete crash safety.
- [PolarDB for PostgreSQL](https://github.com/polardb/PolarDB-for-PostgreSQL),
  [public PolarFS code](https://github.com/ApsaraDB/PolarDB-FileSystem), and the
  [PolarFS paper](https://www.vldb.org/pvldb/vol11/p1849-cao.pdf) provide filesystem
  design context. The paper's SPDK architecture does not establish that the
  complete production SPDK backend is available in the public repository.
- [SPDK Blobstore documentation](https://github.com/spdk/spdk/blob/master/doc/blob.md),
  [concurrency model](https://github.com/spdk/spdk/blob/master/doc/concurrency.md),
  and [bdev API](https://github.com/spdk/spdk/blob/master/include/spdk/bdev.h)
  define the storage, threading, and flush primitives to verify when pinning an
  SPDK revision.
