# pg_spd

Experimental PostgreSQL page I/O with Rust, pgrx, and SPDK. This is not a
production storage backend.

The initial workspace follows `pg_transport`'s `crates/core` layout, Rust
1.100.1 toolchain, exact pgrx 0.20.1 pin, and `just` workflow. It currently
provides only a loadable extension and the `pg_spd_version()` diagnostic SQL
function. Storage-manager hooks, IPC, and the file/SPDK backends are not
implemented yet.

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

The PostgreSQL source is a submodule pinned to a PG19 commit:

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

`just check` runs formatting, Clippy, and a SQL load/restart smoke test. The smoke
test installs the extension into the repo-local PG19 prefix, starts a temporary
cluster with the extension preloaded, executes its SQL function, restarts the
server, and executes the function again. It uses a private Unix-socket directory
with TCP disabled, stops its own server, and removes its temporary cluster.
This is extension-bootstrap validation, not evidence of custom page I/O.

When an installable release-profile package is needed, run `just build`. It uses
a separate Cargo profile and is not required for the development checks.

## Design

See [the page-I/O design](docs/spdk-page-io-design.md) for the architecture,
backend abstraction, IPC candidates, and correctness milestones.
