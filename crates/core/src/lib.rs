use std::ffi::CString;

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;

mod admission;
mod ipc;
mod service;
mod smgr;

pgrx::pg_module_magic!(name, version);

static TABLESPACE_OID: GucSetting<i32> = GucSetting::<i32>::new(0);
static SYNC_READS: GucSetting<bool> = GucSetting::<bool>::new(false);
static SERVICE: GucSetting<bool> = GucSetting::<bool>::new(false);
static CHECKPOINT_WRITES: GucSetting<bool> = GucSetting::<bool>::new(false);
static CHECKPOINT_READ_OVERLAP: GucSetting<bool> = GucSetting::<bool>::new(false);
static IPC_DIRECTORY: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static SERVICE_TIMEOUT_MS: GucSetting<i32> = GucSetting::<i32>::new(5000);
static PROFILE_IO_EVERY: GucSetting<i32> = GucSetting::<i32>::new(0);
static LOG_SAMPLED_EXCHANGES: GucSetting<bool> = GucSetting::<bool>::new(false);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    if !unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        error!("pg_spd must be loaded via shared_preload_libraries");
    }

    GucRegistry::define_int_guc(
        c"pg_spd.tablespace_oid",
        c"Tablespace routed through pg_spd (0 disables routing).",
        c"Experimental routing; set before startup and restart after changes.",
        &TABLESPACE_OID,
        0,
        i32::MAX,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"pg_spd.sync_reads",
        c"Complete routed md reads through the experimental non-FD synchronous bridge.",
        c"Requires io_method=sync; disabled by default.",
        &SYNC_READS,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"pg_spd.service",
        c"Use the external file-storage service for the selected tablespace.",
        c"Restricted disposable-cluster mode; requires io_method=sync and max_wal_senders=0.",
        &SERVICE,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"pg_spd.ipc_directory",
        c"Private absolute directory of the external storage service.",
        c"Create the service with this cluster's system identifier before using routed relations.",
        &IPC_DIRECTORY,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"pg_spd.checkpoint_writes",
        c"Buffer existing-page overwrites until a storage durability barrier.",
        c"Experimental; requires service mode and the patched PostgreSQL checkpoint sync hook.",
        &CHECKPOINT_WRITES,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    if CHECKPOINT_WRITES.get() && (!SERVICE.get() || !cfg!(pg_spd_checkpoint_sync)) {
        error!(
            "pg_spd.checkpoint_writes requires service mode and a build with the checkpoint sync hook"
        );
    }
    GucRegistry::define_bool_guc(
        c"pg_spd.checkpoint_read_overlap",
        c"Allow reads of existing pages during the checkpoint's file-service sync.",
        c"Experimental; requires pg_spd.checkpoint_writes. Ordinary syncs remain exclusive.",
        &CHECKPOINT_READ_OVERLAP,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    if CHECKPOINT_READ_OVERLAP.get() && !CHECKPOINT_WRITES.get() {
        error!("pg_spd.checkpoint_read_overlap requires pg_spd.checkpoint_writes");
    }
    GucRegistry::define_int_guc(
        c"pg_spd.service_timeout_ms",
        c"Maximum time for each external storage exchange.",
        c"A failure fences external storage until controlled restart; no replay.",
        &SERVICE_TIMEOUT_MS,
        1,
        i32::MAX,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    if SERVICE.get()
        && IPC_DIRECTORY.get().is_none_or(|directory| {
            directory
                .to_str()
                .ok()
                .is_none_or(|path| !std::path::Path::new(path).is_absolute())
        })
    {
        error!("pg_spd service mode requires an absolute pg_spd.ipc_directory");
    }
    GucRegistry::define_int_guc(
        c"pg_spd.profile_io_every",
        c"Sample every Nth read/write exchange for benchmark diagnostics (0 disables).",
        c"Adds timing overhead; histogram percentiles are bucket upper bounds.",
        &PROFILE_IO_EVERY,
        0,
        1_000_000,
        GucContext::Postmaster,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"pg_spd.log_sampled_exchanges",
        c"Log completed sampled storage requests and client wait times for statement attribution.",
        c"Benchmark diagnostics only; no page data is logged.",
        &LOG_SAMPLED_EXCHANGES,
        GucContext::Suset,
        GucFlags::default(),
    );
    smgr::install();
}

#[pg_extern(immutable, parallel_safe)]
fn pg_spd_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[pg_extern]
fn pg_spd_smgr_stats() -> TableIterator<
    'static,
    (
        name!(operation, String),
        name!(calls, i64),
        name!(blocks, i64),
        name!(checkpointer_calls, i64),
        name!(startup_calls, i64),
    ),
> {
    let mut rows = Vec::new();
    for (operation, name) in smgr::OPERATION_NAMES.iter().enumerate() {
        let snapshot = smgr::snapshot(operation);
        let count = |value| i64::try_from(value).expect("pg_spd statistics exceeded SQL bigint");
        rows.push((
            (*name).to_owned(),
            count(snapshot.calls),
            count(snapshot.blocks),
            count(snapshot.checkpointer_calls),
            count(snapshot.startup_calls),
        ));
    }
    TableIterator::new(rows)
}

#[pg_extern]
#[allow(
    clippy::type_complexity,
    reason = "pgrx requires explicit SQL column names and types"
)]
fn pg_spd_io_profile() -> TableIterator<
    'static,
    (
        name!(operation, String),
        name!(stage, String),
        name!(attempted, i64),
        name!(failed, i64),
        name!(samples, i64),
        name!(total_ns, i64),
        name!(buckets, Vec<i64>),
        name!(check_calls, Option<i64>),
    ),
> {
    let profile = smgr::io_profile();
    let data = &profile.data;
    let count = |value| i64::try_from(value).expect("pg_spd profile exceeded SQL bigint");
    let mut rows = Vec::new();
    for (operation, name) in ["read", "write"].iter().enumerate() {
        use pg_spd_protocol::profile::{CLIENT_STAGES, READ_COPY_STAGES};
        let copy_stages = READ_COPY_STAGES
            .iter()
            .zip(&profile.read_copy)
            .filter(|_| operation == 0);
        for (label, histogram) in CLIENT_STAGES
            .iter()
            .zip(&data.stages[operation])
            .chain(copy_stages)
        {
            rows.push((
                (*name).to_owned(),
                (*label).to_owned(),
                count(data.attempted[operation]),
                count(data.failed[operation]),
                count(histogram.samples),
                count(histogram.total_ns),
                histogram.buckets.iter().copied().map(count).collect(),
                pg_spd_protocol::profile::OWNER_STAGES
                    .iter()
                    .position(|name| name == label)
                    .map(|index| count(profile.owner_calls[operation][index])),
            ));
        }
    }
    TableIterator::new(rows)
}

#[cfg(any(test, feature = "pg_test"))]
#[pg_schema]
mod tests {
    use pgrx::prelude::*;

    #[pg_test(
        error = "parameter \"pg_spd.tablespace_oid\" cannot be changed without restarting the server"
    )]
    fn routing_cannot_change_within_a_session() {
        Spi::run("SET pg_spd.tablespace_oid = 1").expect("SET failed");
    }

    #[pg_test(
        error = "parameter \"pg_spd.sync_reads\" cannot be changed without restarting the server"
    )]
    fn completion_mode_cannot_change_within_a_session() {
        Spi::run("SET pg_spd.sync_reads = on").expect("SET failed");
    }
}

#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}

    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![
            "shared_preload_libraries = 'pg_spd'",
            "pg_spd.tablespace_oid = 0",
            "shared_buffers = '16MB'",
            "max_connections = 12",
        ]
    }
}
