set shell := ["bash", "-cu"]

export PGRX_HOME := env_var_or_default("PGRX_HOME", justfile_directory() / ".pgrx")
export CARGO_BUILD_JOBS := env_var_or_default("CARGO_BUILD_JOBS", "2")

pg_config := PGRX_HOME / "pg19/bin/pg_config"

default:
    @just --list

init:
    #!/usr/bin/env bash
    set -euo pipefail
    source_dir="{{justfile_directory()}}/postgres"
    build_dir="$PGRX_HOME/build/pg19"
    prefix="$PGRX_HOME/pg19"
    if [[ ! -x "$source_dir/configure" ]]; then
        echo "PostgreSQL source is missing; run git submodule update --init first." >&2
        exit 1
    fi
    mkdir -p "$build_dir"
    if [[ -f "$build_dir/src/Makefile.global" ]] && \
        ! grep -Eq '^autodepend[[:space:]]*=[[:space:]]*yes$' "$build_dir/src/Makefile.global"; then
        make -C "$build_dir" clean
    fi
    cd "$build_dir"
    "$source_dir/configure" --prefix="$prefix" \
        --enable-cassert --enable-debug --enable-depend --enable-injection-points \
        --enable-pg-spd --without-icu --without-readline
    make -j "$CARGO_BUILD_JOBS"
    make install
    make -C src/test/modules/injection_points -j "$CARGO_BUILD_JOBS" install
    git -C "$source_dir" rev-parse HEAD > "$prefix/source-revision"
    cargo pgrx init --pg19 "$prefix/bin/pg_config"

build:
    cargo pgrx package --package pg_spd --pg-config "{{pg_config}}"

install:
    cargo pgrx install --package pg_spd --pg-config "{{pg_config}}"

install-release:
    cargo pgrx install --release --package pg_spd --pg-config "{{pg_config}}" --cargo=--locked

smoke: install
    #!/usr/bin/env bash
    set -euo pipefail
    bin_dir="$(dirname "{{pg_config}}")"
    work="$(mktemp -d "$PGRX_HOME/pg_spd-smoke.XXXXXX")"
    data="$work/data"
    log="$work/postgres.log"
    cleanup() {
        result=$?
        trap - EXIT
        if [[ -f "$data/postmaster.pid" ]]; then
            if ! "$bin_dir/pg_ctl" -D "$data" -m fast -w stop; then
                echo "Could not stop the smoke-test server; keeping $work" >&2
                exit 1
            fi
        fi
        if [[ "$result" -ne 0 && -f "$log" ]]; then
            tail -n 80 "$log" >&2
        fi
        rm -rf -- "$work"
        exit "$result"
    }
    trap cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    "$bin_dir/initdb" -D "$data" -U spd_test \
        --auth-local=trust --auth-host=reject --encoding=UTF8 --locale=C
    options="-c listen_addresses='' -c unix_socket_directories='$work' -p 54339 -c shared_preload_libraries=pg_spd"
    "$bin_dir/pg_ctl" -D "$data" -l "$log" -o "$options" -w start
    psql=("$bin_dir/psql" -X -v ON_ERROR_STOP=1 -h "$work" -p 54339 -U spd_test -d postgres)
    "${psql[@]}" -c "CREATE EXTENSION pg_spd" \
        -c "SELECT pg_spd_version(), current_setting('server_version')"
    "$bin_dir/pg_ctl" -D "$data" -l "$log" -o "$options" -m fast -w restart
    "${psql[@]}" -c "SELECT pg_spd_version(), current_setting('server_version')"
    echo "PG19 extension load and restart smoke test passed."

fmt:
    cargo fmt

fmt-check:
    cargo fmt --check

lint:
    cargo clippy --all-targets --locked -- -D warnings

test:
    cargo pgrx test pg19 --package pg_spd --cargo=--locked

storage-test:
    cargo test --package pg_spd_protocol --package pg_spd_storage --package pg_spd_service_file --locked

smgr-test: install
    PG_SPD_TEST_PG_CONFIG="{{pg_config}}" cargo test --package pg_spd_e2e --test smgr --locked

bench-build:
    cargo build --package pg_spd_bench --package pg_spd_service_file --locked

bench-release-build:
    cargo build --release --package pg_spd_bench --package pg_spd_service_file --locked

bench-test:
    cargo test --package pg_spd_bench --locked

bench-smoke: bench-build
    cargo run --package pg_spd_bench --locked -- --pg-config "{{pg_config}}" --modes md,md-preload,md-adapter,file-service --seconds 2 --warmup 1

bench-attribution queries="1": bench-build
    cargo run --package pg_spd_bench --locked -- --pg-config "{{pg_config}}" --modes md,file-service --seconds 10 --warmup 2 --repetitions 3 --attribution-samples 32 --queries-per-transaction "{{queries}}"

bench-lifecycle-test: bench-build
    PG_SPD_BENCH_TEST_PG_CONFIG="{{pg_config}}" cargo test --package pg_spd_bench --test smoke --locked -- --ignored

check: fmt-check lint storage-test bench-test test smgr-test
