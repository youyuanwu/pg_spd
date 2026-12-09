#!/usr/bin/env bash
set -euo pipefail

bin_dir="$(dirname "$1")"
work="$(mktemp -d "$PGRX_HOME/pg_spd-smgr.XXXXXX")"
data="$work/data"
log="$work/postgres.log"
mkdir "$work/tablespace"

cleanup() {
    result=$?
    trap - EXIT
    if [[ -f "$data/postmaster.pid" ]]; then
        if ! "$bin_dir/pg_ctl" -D "$data" -m fast -w stop; then
            echo "Could not stop the smgr-test server; keeping $work" >&2
            exit 1
        fi
    fi
    if [[ "$result" -ne 0 && -f "$log" ]]; then
        tail -n 100 "$log" >&2
    fi
    rm -rf -- "$work"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

psql=("$bin_dir/psql" -X -v ON_ERROR_STOP=1 -h "$work" -p 54339 -U spd_test -d postgres)
options="-c listen_addresses='' -c unix_socket_directories='$work' -p 54339 -c shared_preload_libraries=pg_spd -c shared_buffers=16MB -c max_connections=12 -c max_parallel_workers_per_gather=0 -c autovacuum=off"

assert_sql() {
    local actual
    actual="$("${psql[@]}" -Atc "$1")"
    if [[ "$actual" != "t" ]]; then
        printf 'Assertion failed: %s\nGot: %s\n' "$1" "$actual" >&2
        return 1
    fi
}

"$bin_dir/initdb" -D "$data" -U spd_test \
    --auth-local=trust --auth-host=reject --encoding=UTF8 --locale=C
"$bin_dir/pg_ctl" -D "$data" -l "$log" -o "$options -c io_method=sync" -w start
"${psql[@]}" -v tablespace_path="$work/tablespace" <<'SQL'
CREATE EXTENSION pg_spd;
CREATE TABLESPACE spd_target LOCATION :'tablespace_path';
CREATE TABLE disabled_route(id integer) TABLESPACE spd_target;
INSERT INTO disabled_route VALUES (1);
CHECKPOINT;
SQL
assert_sql "SELECT sum(calls) = 0 FROM pg_spd_smgr_stats()"

"${psql[@]}" <<'SQL'
SELECT oid AS target_oid FROM pg_tablespace WHERE spcname = 'spd_target' \gset
ALTER SYSTEM SET pg_spd.tablespace_oid = :'target_oid';
SQL
"$bin_dir/pg_ctl" -D "$data" -l "$log" -o "$options -c io_method=sync" -m fast -w restart
if "${psql[@]}" -c "SET pg_spd.tablespace_oid = 0" > "$work/guc.log" 2>&1; then
    echo "Routing configuration changed without a server restart" >&2
    exit 1
fi
grep -q "cannot be changed without restarting the server" "$work/guc.log"
"${psql[@]}" <<'SQL'
CREATE TABLE routed(id integer NOT NULL, payload text) TABLESPACE spd_target;
INSERT INTO routed SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 4096) g;
CREATE UNIQUE INDEX routed_idx ON routed(id) TABLESPACE spd_target;
UPDATE routed SET payload = 'updated' WHERE id <= 32;
BEGIN;
UPDATE routed SET payload = 'rolled back' WHERE id <= 32;
ROLLBACK;
CHECKPOINT;
SQL
assert_sql "SELECT count(*) = 4096 AND sum(id) = 4096::bigint * 4097 / 2 AND count(*) FILTER (WHERE payload = 'updated') = 32 FROM routed"
assert_sql "SELECT count(*) = 2 AND bool_and(reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'spd_target')) FROM pg_class WHERE oid IN ('routed'::regclass, 'routed_idx'::regclass)"
assert_sql "SELECT calls >= 2 FROM pg_spd_smgr_stats() WHERE operation = 'create'"
assert_sql "SELECT sum(blocks) > 0 FROM pg_spd_smgr_stats() WHERE operation IN ('extend', 'zeroextend')"
assert_sql "SELECT checkpointer_calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'writev'"

# With routed dirty pages flushed, default and backend-local storage must not
# increment any adapter counters, including temp relations in the target space.
# Flush hint-bit updates from the verification reads as well.
"${psql[@]}" -c "CHECKPOINT"
before="$("${psql[@]}" -Atc "SELECT sum(calls) FROM pg_spd_smgr_stats()")"
"${psql[@]}" <<'SQL'
CREATE TABLE ordinary(id integer PRIMARY KEY);
INSERT INTO ordinary SELECT generate_series(1, 128);
UPDATE ordinary SET id = id + 128;
SELECT sum(id) FROM ordinary;
SET temp_tablespaces = spd_target;
CREATE TEMP TABLE backend_local AS SELECT generate_series(1, 128) AS id;
SELECT sum(id) FROM backend_local;
CHECKPOINT;
SQL
after="$("${psql[@]}" -Atc "SELECT sum(calls) FROM pg_spd_smgr_stats()")"
if [[ "$before" != "$after" ]]; then
    echo "Ordinary or temporary I/O reached the adapter: $before -> $after" >&2
    exit 1
fi

# Read after a clean restart so shared buffers cannot satisfy every request.
"$bin_dir/pg_ctl" -D "$data" -l "$log" -o "$options -c io_method=sync" -m fast -w restart
assert_sql "SELECT count(*) = 4096 AND count(*) FILTER (WHERE payload = 'updated') = 32 FROM routed"
"${psql[@]}" <<'SQL'
SET enable_seqscan = off;
SELECT id FROM routed WHERE id = 2048;
SQL
assert_sql "SELECT blocks > 0 FROM pg_spd_smgr_stats() WHERE operation = 'startreadv'"

# Exercise the same md completion path with worker AIO and WAL recovery.
"${psql[@]}" -c "INSERT INTO routed VALUES (5000, 'recover me')"
"$bin_dir/pg_ctl" -D "$data" -m immediate -w stop
"$bin_dir/pg_ctl" -D "$data" -l "$log" -o "$options -c io_method=worker" -w start
assert_sql "SELECT count(*) = 4097 AND count(*) FILTER (WHERE id = 5000 AND payload = 'recover me') = 1 FROM routed"
assert_sql "SELECT sum(startup_calls) > 0 FROM pg_spd_smgr_stats()"
assert_sql "SELECT blocks > 0 FROM pg_spd_smgr_stats() WHERE operation = 'startreadv'"

"${psql[@]}" <<'SQL'
BEGIN;
CREATE TABLE aborted(id integer) TABLESPACE spd_target;
INSERT INTO aborted VALUES (1);
ROLLBACK;
TRUNCATE routed;
INSERT INTO routed VALUES (7, 'after truncate');
CHECKPOINT;
SQL
assert_sql "SELECT to_regclass('aborted') IS NULL"
assert_sql "SELECT count(*) = 1 AND min(id) = 7 FROM routed"
"${psql[@]}" -c "DROP TABLE routed"
assert_sql "SELECT calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'unlink'"

# Late loading must fail explicitly, rather than silently omit registration.
"$bin_dir/pg_ctl" -D "$data" -l "$log" \
    -o "$options -c io_method=sync -c shared_preload_libraries=''" -m fast -w restart
if "${psql[@]}" -c "SELECT pg_spd_smgr_stats()" > "$work/late-load.log" 2>&1; then
    echo "Late loading unexpectedly succeeded" >&2
    exit 1
fi
grep -q "must be loaded via shared_preload_libraries" "$work/late-load.log"
assert_sql "SELECT count(*) = 128 FROM ordinary"
assert_sql "SELECT count(*) = 1 FROM disabled_route"
"$bin_dir/pg_ctl" -D "$data" -m fast -w stop
for reserved_oid in 1663 1664; do
    if "$bin_dir/pg_ctl" -D "$data" -l "$work/reserved-$reserved_oid.log" \
        -o "$options -c pg_spd.tablespace_oid=$reserved_oid" -w start; then
        echo "Routing a built-in tablespace unexpectedly succeeded" >&2
        exit 1
    fi
    grep -q "pg_spd cannot route a built-in tablespace" "$work/reserved-$reserved_oid.log"
done
echo "smgr routing, checkpoint, sync/worker reads, restart, and recovery passed."
