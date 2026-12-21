# pg_spd documentation

Start with the [build instructions](../README.md#setup) and
[md-backed adapter walkthrough](../README.md#try-the-adapter). Neither
requires a storage service. Use only disposable clusters for service mode.

## Run a service

- [Setup and PostgreSQL integration](service/README.md): initialize a store,
  test the connection, route a tablespace and recover after a failure.
- [File service](service/file.md): capacity, scheduling, growth and capture.
- [SPDK service](service/spdk.md): SDK setup, file-backed AIO, OCF
  write-through, I/O depth, queued writes and reactor polling.
- [Shared-memory IPC](service/ipc.md): client identity, liveness, request
  ownership and wire format.
- [OpenTelemetry](service/telemetry.md): export service metrics and spans.

## Understand the design

- [Architecture](architecture/overview.md): data path, design decisions and acceptance gates.
- [Proposed shared-memory page cache](architecture/shared-memory-cache.md):
  why bypass warm read requests, how to keep hits coherent and what remains to prove.
- [PostgreSQL interface](architecture/postgresql-smgr-api.md): fork changes,
  callback ownership and synchronous read completion.
- [Page store](architecture/page-store.md): relation identity, logical EOF,
  lifecycle operations and journal replay.
- [Storage backends](architecture/storage-backend.md): byte I/O, allocation
  and barriers for POSIX files and SPDK Blobstore.
- [Durability and recovery](architecture/durability.md): what an acknowledgement
  guarantees, when writes become durable and how to test failures.

## Measure performance

Read the [results summary](benchmarks/results.md) for the latest comparison
with unmodified PostgreSQL. To reproduce or interpret a measurement:

1. [Run the smoke benchmark](benchmarks/README.md) and check the
   [runner's limits and outputs](benchmarks/runner.md).
2. Match the [comparison methodology](benchmarks/methodology.md), especially
   CPU placement, cache state, write policy and final checkpoint timing.
3. Find the commands and evidence in the [investigation index](benchmarks/README.md#investigations).
   Use [profiling](benchmarks/profiling.md) in separate diagnostic runs.

## Where to document changes

Keep contracts in `architecture/`, operational instructions in `service/`
and reusable measurement procedures in `benchmarks/`. For a new experiment,
add a report in `investigations/` and link it from the benchmark guide.
State the question and decision first. Keep setup, reproduction commands,
results, interpretation and limitations together. Update the results summary
when a new comparison supersedes one there; retain the original report.
