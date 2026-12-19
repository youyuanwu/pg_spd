# pg_spd

Experimental PostgreSQL page I/O with Rust, pgrx, and SPDK. This is not a
production storage backend.

The extension uses a patched PostgreSQL 19 storage-manager interface.
PostgreSQL's native `md` storage remains the default. In restricted service
mode, new permanent relations in a selected tablespace use a shared page
store over iceoryx2 IPC. Choose the POSIX file service or the optional
file-backed SPDK Blobstore service. WAL stays on ordinary local storage.

Start with [setup](#setup) and [try the adapter](#try-the-adapter) in a
disposable cluster. See the [documentation index](docs/README.md) for
[architecture](docs/architecture/overview.md), [service setup and restrictions](docs/service/README.md),
[running benchmarks](docs/benchmarks/README.md) and [performance results](docs/benchmarks/results.md).

## Extension and services

| Directory | Cargo package | Runs as |
| --- | --- | --- |
| [extension](crates/extension) | `pg_spd` | PostgreSQL extension, loaded inside the server |
| [service-file](crates/service-file) | `pg_spd_service_file` | Standalone file service |
| [service-spdk](crates/service-spdk) | `pg_spd_service_spdk` | Standalone SPDK Blobstore service |

Each service executable has the same name as its package. The SPDK service
reuses the service runtime in `pg_spd_service_file`; it does not start a
second process. Both services use the [storage engine](crates/storage) and
communicate with the extension over the [IPC protocol](crates/protocol).

## Setup

Use the rustup-managed tools rather than a different system Cargo:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
rustup show
cargo pgrx --version
just --version
```

Install the matching CLI and task runner if absent or using a different version:

```sh
cargo install cargo-pgrx --version 0.20.1 --locked
cargo install just --locked
```

The [rust-spdk-io](./rust-spdk-io) submodule pins the Rust bindings for the
[experimental SPDK physical backend](docs/service/spdk.md#file-backed-blobstore-probe)
and [opt-in file-backed SPDK service](docs/service/spdk.md#spdk-file-backed-service).
Run `git submodule update --init rust-spdk-io` before resolving workspace
dependencies. Default builds, including the file service, do not compile
the bindings or require the native SPDK SDK.

All project crates share the [root workspace](Cargo.toml) and [lockfile](Cargo.lock).
Declare dependency versions and paths in `[workspace.dependencies]` and inherit
them with `workspace = true` in each crate. Use `-p pg_spd_service_spdk` to select the
SPDK crate, or `--workspace` to include it alongside the default members.

Both storage executables have an optional [OpenTelemetry exporter](docs/service/telemetry.md#opentelemetry).
It is compiled out by default and does not run in PostgreSQL.

The PostgreSQL source is a submodule pinned to the `pg-spd-smgr-pg19`
development branch's commit, based on `REL_19_STABLE`. It includes a small,
Neon-inspired callback-registration patch and a synchronous AIO completion
helper. API version 4 adds [worker-owned external reads](docs/service/README.md#worker-reads)
and retains the version 3 change avoiding storage existence probes during post-commit
buffer invalidation, so service loss can be reported safely by unlink.
The stable branch is unchanged. The fork also defaults to upstream behavior:
`just init` opts in with `--enable-pg-spd` (`-Dpg_spd=true` for Meson).
The extension requires the [enabled server and matching headers](docs/architecture/postgresql-smgr-api.md#build-switch).
Rebuild after changing the submodule or its headers:

```sh
git submodule update --init
just init
```

`just init` builds that source out of tree with assertions and debug information,
installs it under `.pgrx/pg19`, and registers its `pg_config` with pgrx. Unlike
`pg_transport`'s shared default, this project defaults to a repo-local
`PGRX_HOME` so its custom PG19 build does not replace another project's server.
An explicit `PGRX_HOME` overrides that location. Cargo uses its default build
parallelism. PostgreSQL builds use the available CPU count; run
`just pg_jobs=1 init` to limit the C build on a smaller machine.
Automatic C-header dependency tracking is enabled; older build directories
without it are cleaned once before rebuilding to avoid stale objects.

The initial PostgreSQL build disables ICU and readline to keep prerequisites
small. It still requires a C toolchain, make, bison, flex, Perl, and zlib
development files. Building pgrx also requires libclang.
The development build enables PostgreSQL injection points and installs its
`injection_points` test module for deterministic read-failure/waiter tests.

## Build and validate

[GitHub Actions CI](.github/workflows/ci.yml) runs on Ubuntu 24.04 for pull
requests, pushes to `main`, and manual runs. Two native builds run in parallel:

- **Build PostgreSQL 19** runs `just pg-build` and uploads the installed fork
  and injection points as the `pg19` artifact.
- **Package SPDK with OCF** builds the pinned SDK and uploads its `.deb` as
  the `spdk-deb` artifact.

Both builds use Mozilla's `sccache` action with the GitHub Actions cache
backend. Compiler inputs determine which objects can be reused across revisions.

Both artifacts are available for seven days. A third job installs the SDK,
checks the PostgreSQL revision and runs `just pgrx-init` to register the
prebuilt server. It runs `just check` and the remaining file-service E2E
cases, then lints and tests the native SPDK service and runs the
[same service E2E suite against SPDK](docs/service/spdk.md#postgresql-recovery-test).
Both backends exercise worker reads and [checkpoint crash recovery](docs/investigations/checkpoint-writes.md).
CI uses Rust's default test parallelism except for PostgreSQL E2E and native
SPDK tests, which run one test at a time in the same job. No physical NVMe
device or hugepages are required.

To run the default workspace checks locally after `just init`:

```sh
just check
```

`just check` runs formatting, Clippy, `just storage-test`, `just bench-test`,
`just test`, and `just smgr-test`:

- `just storage-test` validates the independent byte-object contract, file
  backend, shared page-store engine, protocol/client, and standalone service.
  It covers exact I/O, bounds, lifecycle metadata, model-based recovery, real
  service restart, concurrent clients, killed-client/loan cleanup, deadlines,
  caller signal-handler preservation, deterministic worker overlap/order,
  object-budget rejection/reopen, cleanup contention, failure draining, and transport failures. It needs no
  PostgreSQL or SPDK build. See the [storage contract](docs/architecture/storage-backend.md),
  [page-store engine](docs/architecture/page-store.md), and
  [service/transport](docs/service/README.md) for boundaries and limitations.
- `just test` uses pgrx's `#[pg_test]` framework inside PostgreSQL, with the
  extension preloaded. It checks that changing routing or completion mode within
  a session is rejected, and that redo truncation of an already-shorter fork
  performs no storage I/O. These tests run inside rolled-back transactions.
- `just bench-test` checks benchmark argument limits, transaction-log parsing,
  percentile calculation, and timeout/interruption handling. The opt-in
  `just bench-lifecycle-test` also starts real owned PostgreSQL/service fixtures
  and verifies successful runs, setup failure, and interrupted-run cleanup.
- `just smgr-test` installs the extension and runs the Rust integration harness
  in `crates/e2e`. It owns a disposable cluster and verifies opt-in table/index
  routing, ordinary/temp bypass, checkpoint writes, cold reads with sync and
  worker AIO, rollback, truncate/drop, clean restart, and WAL crash recovery.
  In non-FD mode it checks cold heap/index reads, a real short read, injected
  read errors with another backend waiting on BufferIo, checksum rejection,
  recovery after repairing the fixture, and AIO-handle cleanup. It also checks
  rejection of late loading, built-in tablespaces, and worker AIO in non-FD mode.
  A separate disposable cluster/service scenario verifies IPC notifications,
  repeated query cancellation and loan cleanup, statement/completion deadlines,
  service death, and backend exit after postmaster death.
  The restricted service-backed scenario verifies heap/index/TOAST and
  main/FSM/VM storage with no md data file, clean restart and WAL replay,
  aborted create/truncate, callback cancellation draining, admission/startup
  fences, service-incarnation changes, and failed post-commit deletion recovery.
  An injected native unlink ERROR also verifies Rust resource unwinding,
  `PgTryBuilder` warning conversion, and subsequent WAL cleanup. Repeated
  cancellation also checks that Rust-owned wait sets leak no epoll descriptors.
  Physical-VACUUM cases verify decreasing external EOF, repeated-truncation WAL
  replay with recovery prefetch enabled, prepared waits inside critical
  sections, and clear PANIC/recovery after service loss during truncation.
  These lifecycle scenarios cannot run inside a `#[pg_test]` backend.

The lifecycle harness uses private Unix sockets with TCP disabled, stops only
its own server, and removes its temporary cluster and tablespace. Cleanup runs
on normal completion and Rust panic unwinding; it cannot run after SIGKILL or
process abort. If shutdown fails, the harness reports the error and retains the
directory instead of deleting a live cluster. Test failures include PostgreSQL
logs for diagnosis.

To run the lifecycle test directly after `just install`:

```sh
PG_SPD_TEST_PG_CONFIG="$PWD/.pgrx/pg19/bin/pg_config" \
    cargo test --package pg_spd_e2e --test smgr --locked -- --test-threads=1
```

`PG_SPD_TEST_PG_CONFIG` selects the patched server installation; otherwise the
harness uses `$PGRX_HOME/pg19/bin/pg_config`. Cargo's repo-local `PGRX_HOME`
default applies to the direct test command as well.

`just smoke` retains the smaller md-backed extension load/restart check.
The lifecycle harness additionally checks the restricted file-service path;
neither establishes SPDK or general production recovery correctness.
Fault tests modify only their disposable storage.

When an installable release-profile package is needed, run `just build`. It uses
a separate Cargo profile and is not required for the development checks.

## Try the adapter

For the independent file-backed service, see the
[disposable service workflow](docs/service/README.md). The PostgreSQL adapter
below still uses md; starting the service does not change that routing.
The service documentation also describes the
[PostgreSQL wait probe](docs/service/README.md#postgresql-wait-probe) and the
[restricted external-storage mode](docs/service/README.md#restricted-postgresql-storage-mode).

Install with `just install`. In a disposable cluster using this project's
patched PG19 build, configure:

```conf
shared_preload_libraries = 'pg_spd'
pg_spd.tablespace_oid = 0
```

After startup, create the extension and a dedicated tablespace. Its location
must be an existing empty directory owned by the PostgreSQL server user.

```sql
CREATE EXTENSION pg_spd;
CREATE TABLESPACE spd_target LOCATION '/absolute/path/to/empty/directory';
SELECT oid AS target_oid FROM pg_tablespace WHERE spcname = 'spd_target' \gset
ALTER SYSTEM SET pg_spd.tablespace_oid = :'target_oid';
```

Restart that server, then create objects explicitly in the tablespace:

```sql
CREATE TABLE routed(id integer, payload text) TABLESPACE spd_target;
CREATE INDEX routed_idx ON routed(id) TABLESPACE spd_target;
INSERT INTO routed SELECT g, repeat('x', 256) FROM generate_series(1, 4096) g;
CHECKPOINT;
SELECT * FROM pg_spd_smgr_stats() WHERE calls > 0;
```

`pg_spd.tablespace_oid` is a restart-only integer setting: 0 disables routing;
positive OIDs through `2147483647` select one non-built-in tablespace. Use its
actual OID, not its name. Temporary relations always bypass the adapter.
The ownership predicate uses no catalog lookup, so it also works during WAL
replay and in auxiliary processes. It does not validate tablespace existence
during startup.

### Non-FD synchronous read mode

The default `pg_spd.sync_reads = off` retains md's normal sync/worker AIO.
To exercise the bridge for the selected tablespace, set and restart:

```conf
pg_spd.sync_reads = on
io_method = sync
```

`pg_spd.sync_reads` is restart-only. Startup fails if it is enabled with another
I/O method. Selected buffer reads call `mdreadv()` synchronously, then complete
the existing AIO handle through `pgaio_io_complete_readv_sync()`. That helper
uses the normal staging, page validation, pin release, and waiter notification
callbacks without a file descriptor or an I/O-worker submission. If reading
raises an error before staging, existing resource-owner cleanup aborts buffer
I/O and releases the handed-out handle.

The `sync_readv` counter identifies this path; the existing `fd` callback counter
must remain zero for these reads. This is completion plumbing, not kernel-bypass
I/O: md still opens and reads normal files underneath, and writes remain
unchanged. The spike also retains md's byte-result/error-reporting callback,
which needs reevaluation before using non-filesystem storage.

Counters aggregate attempted callbacks across processes and reset on server
restart. `blocks` counts requested blocks for extend, zeroextend, readv,
startreadv, sync_readv, worker_readv, writev, and writeback, not successfully completed or
durable I/O.
`checkpointer_calls` and `startup_calls` identify those processes' contributions.
Snapshots are not transactionally consistent. The atomic counters add overhead;
this is an integration diagnostic, not a performance benchmark.

## Benchmarks

After `just install`, run `just bench-smoke` for short read-only comparisons
with JSON/CSV output. These debug runs check the harness, not performance.
For release measurements, see the [benchmark guide](docs/benchmarks/README.md)
and [investigations](docs/benchmarks/README.md#investigations).
