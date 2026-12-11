use std::ffi::{CStr, c_char, c_int};

use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;

mod ipc;

pgrx::pg_module_magic!(name, version);

static TABLESPACE_OID: GucSetting<i32> = GucSetting::<i32>::new(0);
static SYNC_READS: GucSetting<bool> = GucSetting::<bool>::new(false);

#[repr(C)]
#[derive(Default)]
struct CounterSnapshot {
    calls: u64,
    blocks: u64,
    checkpointer_calls: u64,
    startup_calls: u64,
}

unsafe extern "C-unwind" {
    fn pg_spd_smgr_install(tablespace_oid: *mut c_int, sync_reads: *mut bool);
    fn pg_spd_smgr_stats_count() -> c_int;
    fn pg_spd_smgr_stats_read(operation: c_int, snapshot: *mut CounterSnapshot) -> *const c_char;
}

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    if !unsafe { pg_sys::process_shared_preload_libraries_in_progress } {
        error!("pg_spd must be loaded via shared_preload_libraries");
    }

    GucRegistry::define_int_guc(
        c"pg_spd.tablespace_oid",
        c"Tablespace routed through the md-backed pg_spd adapter (0 disables routing).",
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
    // The GUC has static lifetime and is fixed before any relation is opened.
    unsafe {
        pg_sys::ffi::pg_guard_ffi_boundary(|| {
            pg_spd_smgr_install(TABLESPACE_OID.as_ptr(), SYNC_READS.as_ptr())
        });
    }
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
    for operation in 0..unsafe { pg_spd_smgr_stats_count() } {
        let mut snapshot = CounterSnapshot::default();
        // The shim fills the snapshot and returns a static operation name.
        let name = unsafe {
            let name = pg_sys::ffi::pg_guard_ffi_boundary(|| {
                pg_spd_smgr_stats_read(operation, &mut snapshot)
            });
            CStr::from_ptr(name)
                .to_str()
                .expect("invalid operation name in pg_spd C shim")
                .to_owned()
        };
        let count = |value| i64::try_from(value).expect("pg_spd statistics exceeded SQL bigint");
        rows.push((
            name,
            count(snapshot.calls),
            count(snapshot.blocks),
            count(snapshot.checkpointer_calls),
            count(snapshot.startup_calls),
        ));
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
