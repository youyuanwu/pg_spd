# pg_spd

Experimental PostgreSQL page I/O with Rust, pgrx, and SPDK. This is not a
production storage backend.

The workspace follows `pg_transport`'s `crates/core` layout, Rust 1.100.1
toolchain, exact pgrx 0.20.1 pin, and `just` workflow. It provides an md-backed
storage-manager adapter, opt-in tablespace routing, and shared diagnostic
counters. All data still uses PostgreSQL's normal filesystem storage; IPC and
the custom file/SPDK backends are not implemented yet.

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
cargo install cargo-pgrx --version 0.20.1 --locked --jobs 2
cargo install just --locked --jobs 2
```

The PostgreSQL source is a submodule pinned to the `pg-spd-smgr-pg19`
development branch's commit, based on `REL_19_STABLE`. It includes a small,
Neon-inspired callback-registration patch. The stable branch is unchanged.
Rebuild after changing the submodule or its headers:

```sh
git submodule update --init
just init
```

`just init` builds that source out of tree with assertions and debug information,
installs it under `.pgrx/pg19`, and registers its `pg_config` with pgrx. Unlike
`pg_transport`'s shared default, this project defaults to a repo-local
`PGRX_HOME` so its custom PG19 build does not replace another project's server.
An explicit `PGRX_HOME` overrides that location. Build concurrency defaults to
two jobs; set `CARGO_BUILD_JOBS=1` for a smaller machine.

The initial PostgreSQL build disables ICU and readline to keep prerequisites
small. It still requires a C toolchain, make, bison, flex, Perl, and zlib
development files. Building pgrx also requires libclang.

## Build and validate

```sh
just check
```

`just check` runs formatting, Clippy, and `just smgr-test`. The latter installs
the extension and uses a disposable cluster to verify opt-in table/index
routing, ordinary/temp bypass, checkpoint writes, cold reads with sync and
worker AIO, rollback, truncate/drop, clean restart, and WAL crash recovery. It
also checks that late loading, runtime routing changes, and built-in tablespace
selection are rejected. The test uses private Unix sockets with TCP disabled,
stops its own servers, and removes its temporary cluster and tablespace.

`just smoke` retains the smaller extension load/restart check. These tests prove
md-backed dispatch, not non-FD I/O completion or custom-storage durability.

When an installable release-profile package is needed, run `just build`. It uses
a separate Cargo profile and is not required for the development checks.

## Try the adapter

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

Counters aggregate attempted callbacks across processes and reset on server
restart. `blocks` counts requested blocks for extend, zeroextend, readv,
startreadv, writev, and writeback, not successfully completed or durable I/O.
`checkpointer_calls` and `startup_calls` identify those processes' contributions.
Snapshots are not transactionally consistent. The atomic counters add overhead;
this is an integration diagnostic, not a performance benchmark.

## Design

See [the page-I/O design](docs/spdk-page-io-design.md) for the architecture,
backend abstraction, IPC candidates, and correctness milestones.
