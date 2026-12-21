# Running benchmarks

Start with the [smoke run](#run-the-initial-smoke-milestone) to check the
installation. Use release builds for the [investigations](#investigations).

- [Results](results.md): current PostgreSQL and SPDK comparison, with links to the evidence.
- [Methodology](methodology.md): baselines, durability, workloads and CPU placement.
- [Runner](runner.md): current limits, outputs, fixture ownership and capacity checks.
- [Profiling](profiling.md): attribution, timing units and observer overhead.

## Status and objective

The [CLI runner](../../crates/bench) performs bounded pgbench point-read and
heap-scan comparisons with isolated PostgreSQL/service fixtures,
raw transaction logs, JSON/CSV results, and failure/interruption cleanup.
It is a smoke harness, not a published performance result. The fixed-work
write and upstream comparisons are separate, opt-in test commands.
`--modes spdk-service --service /path/to/pg_spd_service_spdk` selects
the release file-backed SPDK service. Run it separately from `file-service`;
it does not implement file-worker profiling. In the normal CLI, `md` uses the
same PostgreSQL installation as the other selected modes, not a separate
unmodified upstream build.

Measure the cost of the PostgreSQL adapter, shared-memory service, and durability
policy separately before optimizing. Answer:

- How do transaction throughput and latency compare with PostgreSQL's md path?
- What changes when reads hit shared buffers versus requiring storage?
- How much CPU, memory, copying, queueing, and synchronization does the service
  add?
- How much write work remains after the timed transactions finish?

Benchmarks do not replace the recovery suite or prove power-loss durability.
See the [architecture](../architecture/overview.md),
[service restrictions](../service/README.md#restricted-postgresql-storage-mode),
and [physical storage contract](../architecture/storage-backend.md).

## Run the initial smoke milestone

Use the repo-local patched PostgreSQL and installed extension:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
just install
just bench-smoke
```

`just bench-smoke` builds the debug runner/service before starting any fixture,
then sequentially exercises `md`, `md-preload`, `md-adapter`, and `file-service`.
Each uses one client, one second of warmup, and two seconds of measurement.
The runner itself never builds or installs software.

For an explicitly configured read-only run after `just bench-build`:

```sh
cargo run --package pg_spd_bench --locked -- \
    --pg-config "$PWD/.pgrx/pg19/bin/pg_config" \
    --modes md,file-service --clients 2 --warmup 2 --seconds 10 \
    --repetitions 3 --seed 42
```

Clap generates `--help`, `--version`, and argument validation/usage messages.
Use `--help` for all options. `--service` selects an explicit service executable;
otherwise it must be beside the runner. `--output` must name a new result
directory, and `--work-root` selects the parent of temporary fixtures. Defaults
are under `.pgrx/`; work paths must remain short for IPC and Unix sockets.
The output directory is printed even after suite failure.

`--ipc-root PATH` puts only the private IPC namespace under a separate parent.
The default keeps it inside the owned disk-backed fixture. On Linux, compare
with `--ipc-root /dev/shm`: iceoryx2 synchronizes its filesystem-backed control
metadata during node/port creation, and using disk for that transient metadata
can dominate short transactions. Each fixture creates its own mode-0700 child,
never changes the shared parent's permissions, and cleans it only after all
owned clients/processes have exited. Failed fixtures record and retain both
the data and IPC paths. The selected parent must have at least 16 MiB free;
there is no silent fallback to another path.

This does not put relation data or WAL in RAM, weaken page-store barriers, or
change the configured client bound or PostgreSQL client lifetime. Do not place the
persistent store under the IPC root or describe tmpfs IPC metadata as device I/O.

To separate development-build overhead from runtime design costs, explicitly
build/install optimized Rust components after stopping project clusters:

```sh
just install-release
just bench-release-build
cargo run --release --package pg_spd_bench --locked -- \
    --pg-config "$PWD/.pgrx/pg19/bin/pg_config" \
    --modes md,file-service --clients 1 --warmup 2 --seconds 10 \
    --repetitions 3 --attribution-samples 32 --ipc-root /dev/shm
```

`install-release` replaces the extension in the selected repo-local PostgreSQL
installation; do not run it against a live cluster. `just install` restores the
development build. The manifest fingerprints the actual installed extension
library as well as the service and runner, so a release runner cannot silently
stand in for an optimized PostgreSQL-side client. PostgreSQL itself still has
the configure options reported in the manifest, including assertions/debugging
in the default local installation. This is not a fully optimized upstream
PostgreSQL baseline.

Service-mode PostgreSQL clients now persist lazily until process exit, across
commit/abort/prepare. The fixture explicitly provisions eight service slots:
at most four pgbench clients plus control/background/diagnostic headroom.
An idle connected backend consumes a slot; the general service CLI supports
`--max-clients 1..128` for larger explicitly budgeted configurations. Manifests
record the PostgreSQL client lifetime and service capacity. Historical runs
without that lifetime field used transaction-scoped clients; retain their
binary hashes and labels when comparing results.

## Investigations

Run commands from the repository root. Each report keeps the setup, commands,
measurements and limitations together. Results describe the builds tested,
not necessarily the current defaults.

| Question | Report |
| --- | --- |
| Where does pg_spd add time to SQL execution, from the fork through external storage? | [PostgreSQL backend path and insert tails](../investigations/backend-path.md) |
| What if warm pages came from memory with or without a page RPC? | [Read-only SQL performance ceiling](../investigations/read-ceiling.md) |
| Does more PostgreSQL CPU time resolve mixed point latency with direct reads? | [Paired SMT and transaction scheduling measurements](../investigations/read-smt.md) |
| How do both services compare with upstream PG19 at fixed PostgreSQL CPU allocation? | [Dedicated storage CPU comparison](../investigations/dedicated-five-way.md) |
| What if PostgreSQL and storage share the same CPU budget? | [Five-way SQL comparison and IPC profile](../investigations/five-way.md) |
| How much reply time is scheduling, and does idle yielding save CPU? | [Reactor placement and idle backoff](../investigations/reactor-placement.md) |
| Can a process descriptor replace owner checks, and what do they cost? | [Owner checks on an isolated reactor](../investigations/owner-checks.md) |
| How much of response polling is spinning versus copying pages? | [Client polling and page copies](../investigations/response-polling.md) |
| Can we reduce notification drain work without skipping wakeups? | [Single-ID event service](../investigations/event-drain.md) |
| How many pages does a scan actually request? | [Read batching and page copies](../investigations/scan-batching.md) |
| Would dedicated file workers help? | [Dispatch and reply overhead](../investigations/file-service-overhead.md) |
| What does a checkpoint send and when must writes be durable? | [Checkpoint writes](../investigations/checkpoint-writes.md) |
| Where do update backends wait? | [Foreground contention](../investigations/update-contention.md) |
| Can growth avoid blocking unrelated work? | [File growth and sync](../investigations/growth-sync.md) |
| How much does cross-process IPC cost? | [Matched transport replay](../investigations/transport-replay.md) |
| How does pg_spd compare with bare iceoryx2 and published IPC benchmarks? | [IPC latency references](../investigations/ipc-reference.md) |
| Do cheaper token lookups or single-pass loan writes improve SQL? | [Paired IPC builds and PostgreSQL results](../investigations/ipc-loans.md) |
| When is PostgreSQL waiting for storage versus resuming after a reply? | [Matched wakeup traces and contention-sensitive polling](../investigations/ipc-wakeups.md) |
| Does solo polling help when different transactions overlap? | [Mixed workloads and backend scheduling](../investigations/mixed-polling.md) |
| What holds up a point read during another backend's write? | [SPDK growth, queueing and image fsync](../investigations/reactor-blocking.md) |
| Can unrelated reads finish during growth without relaxing durability? | [Private async flush and growth-read prototype](../investigations/async-growth.md) |
| Why did faster reads make some OLTP inserts slower? | [PostgreSQL extension-lock waits and insert tails](../investigations/insert-locks.md) |
| Why do file-backed SPDK scans miss the Linux page cache? | [AIO and OCF write-through](../investigations/spdk-page-cache.md) |
| Does a flush protect volatile OCF write-back data? | [Cache-loss and failed-drain tests](../investigations/spdk-ocf-write-back.md) |
| Does higher admission depth improve throughput? | [SPDK read and write concurrency](../investigations/spdk-concurrency.md) |
| How do CPU sharing and IPC wakeups interact? | [SPDK polling and yielding](../investigations/spdk-ipc-polling.md) |
| Can a polling server skip read notifications? Should the client spin? | [IPC round trips](../investigations/ipc-round-trip.md) |
| Can one client overlap independent reads? | [Single-port read pipeline](../investigations/read-pipeline.md) |
| Do SQL scans overlap reads, and what does replaying their exact ranges gain? | [Scan capture and pipeline replay](../investigations/scan-replay.md) |
| Do workers overlap larger reads, and how much OCF space is usable? | [Larger scans and OCF capacity](../investigations/large-scans.md) |
| When does increasing the OCF device help scans or point reads? | [OCF sizing across working sets](../investigations/ocf-capacity.md) |
| Do PostgreSQL I/O workers improve routed SQL reads? | [Worker-owned service reads](../investigations/pg-worker-reads.md) |
| What changes when PostgreSQL also uses direct I/O? | [Native direct I/O vs SPDK](../investigations/spdk-direct-io.md) |
| Can one checkpointer overlap writes? | [Queued SPDK writes](../investigations/spdk-queued-writes.md) |
