//! Native smgr callbacks, md delegation, and PostgreSQL-shared diagnostics/fences.

use pg_spd_protocol::profile::{
    CLIENT_STAGES, Histogram, OWNER_STAGES, ProfileData, READ_COPY_STAGES,
};
use std::ffi::{CStr, c_int, c_void};

use pgrx::{
    PgMemoryContexts,
    pg_sys::panic::{CaughtError, ErrorReport},
    prelude::*,
    spinlock::PgSpinLock,
};

use crate::{SERVICE, SYNC_READS, TABLESPACE_OID, admission, service};

use pg_sys::{BlockNumber, ForkNumber, PgAioHandle, RelFileLocatorBackend, SMgrRelation};

pub(super) const OPERATION_NAMES: [&str; 21] = [
    "open",
    "close",
    "create",
    "exists",
    "unlink",
    "extend",
    "zeroextend",
    "prefetch",
    "maxcombine",
    "readv",
    "startreadv",
    "writev",
    "writeback",
    "nblocks",
    "truncate",
    "immedsync",
    "registersync",
    "fd",
    "sync_readv",
    "checkpoint_sync",
    "worker_readv",
];

#[derive(Clone, Copy)]
enum Operation {
    Open,
    Close,
    Create,
    Exists,
    Unlink,
    Extend,
    ZeroExtend,
    Prefetch,
    Maxcombine,
    Readv,
    Startreadv,
    Writev,
    Writeback,
    Nblocks,
    Truncate,
    Immedsync,
    Registersync,
    Fd,
    SyncReadv,
    CheckpointSync,
    WorkerReadv,
}

const _: () = assert!(OPERATION_NAMES.len() == Operation::WorkerReadv as usize + 1);
const _: () = assert!(pg_sys::PG_SPD_SMGR_API_VERSION == 4);

#[derive(Default)]
struct Counter {
    calls: pg_sys::pg_atomic_uint64,
    blocks: pg_sys::pg_atomic_uint64,
    checkpointer_calls: pg_sys::pg_atomic_uint64,
    startup_calls: pg_sys::pg_atomic_uint64,
}

#[derive(Clone, Copy, Default)]
pub(super) struct SharedIoProfile {
    pub data: ProfileData<{ CLIENT_STAGES.len() }>,
    pub owner_calls: [[u64; OWNER_STAGES.len()]; 2],
    pub read_copy: [Histogram; READ_COPY_STAGES.len()],
}

// Fixed-size integer fields only, with no process-local pointers.
unsafe impl pgrx::shmem::PGRXSharedMemory for SharedIoProfile {}

struct SharedState {
    counters: [Counter; OPERATION_NAMES.len()],
    incarnation: PgSpinLock<(bool, u128)>,
    failed: pg_sys::pg_atomic_uint32,
    io_profile: PgSpinLock<SharedIoProfile>,
}

pub(super) struct CounterSnapshot {
    pub calls: u64,
    pub blocks: u64,
    pub checkpointer_calls: u64,
    pub startup_calls: u64,
}

// Initialized before fork; callbacks access these only on PostgreSQL's main thread.
static mut STATE: *mut SharedState = std::ptr::null_mut();
static mut DELEGATE: Option<pg_sys::f_smgr> = None;

// pgrx's generated bindings do not include utils/injection_point.h.
#[cfg(pg_spd_injection_points)]
unsafe extern "C-unwind" {
    fn InjectionPointRun(name: *const std::ffi::c_char, arg: *mut c_void);
    fn InjectionPointLoad(name: *const std::ffi::c_char);
    fn InjectionPointCached(name: *const std::ffi::c_char, arg: *mut c_void);
}

fn state() -> *mut SharedState {
    let state = unsafe { STATE };
    if state.is_null() {
        pgrx::ereport!(
            PANIC,
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "pg_spd shared state is not initialized"
        );
    }
    state
}

#[pg_guard]
unsafe extern "C-unwind" fn request_shared(_arg: *mut c_void) {
    let options = pg_sys::ShmemStructOpts {
        name: c"pg_spd smgr state".as_ptr(),
        size: size_of::<SharedState>()
            .try_into()
            .expect("shared state size overflow"),
        alignment: align_of::<SharedState>(),
        ptr: (&raw mut STATE).cast(),
    };
    unsafe { pg_sys::ShmemRequestStructWithOpts(&options) };
}

#[pg_guard]
unsafe extern "C-unwind" fn init_shared(_arg: *mut c_void) {
    let shared = state();
    unsafe {
        shared.write(SharedState {
            counters: std::array::from_fn(|_| Counter::default()),
            incarnation: PgSpinLock::new((false, 0)),
            failed: pg_sys::pg_atomic_uint32::default(),
            io_profile: PgSpinLock::new(SharedIoProfile::default()),
        });
        pg_sys::pg_atomic_init_u32(&raw mut (*shared).failed, 0);
        for counter in &mut (*shared).counters {
            pg_sys::pg_atomic_init_u64(&raw mut counter.calls, 0);
            pg_sys::pg_atomic_init_u64(&raw mut counter.blocks, 0);
            pg_sys::pg_atomic_init_u64(&raw mut counter.checkpointer_calls, 0);
            pg_sys::pg_atomic_init_u64(&raw mut counter.startup_calls, 0);
        }
    }
}

pub(super) fn begin_io_sample(operation: usize) {
    unsafe { &(*state()).io_profile }
        .lock()
        .data
        .begin(operation);
}

pub(super) fn record_io_sample(
    operation: usize,
    durations: [Option<std::time::Duration>; CLIENT_STAGES.len()],
    owner_calls: [u64; OWNER_STAGES.len()],
    failed: bool,
) {
    let mut profile = unsafe { &(*state()).io_profile }.lock();
    profile.data.finish(operation, durations, failed);
    for (count, increment) in profile.owner_calls[operation].iter_mut().zip(owner_calls) {
        *count = count
            .checked_add(increment)
            .expect("profile call count overflow");
    }
}

pub(super) fn io_profile() -> SharedIoProfile {
    *unsafe { &(*state()).io_profile }.lock()
}

pub(super) fn record_read_copy(durations: [std::time::Duration; READ_COPY_STAGES.len()]) {
    let mut profile = unsafe { &(*state()).io_profile }.lock();
    for (histogram, duration) in profile.read_copy.iter_mut().zip(durations) {
        histogram.observe(duration);
    }
}

fn count(operation: Operation, blocks: BlockNumber) {
    let counter = unsafe {
        (&raw mut (*state()).counters)
            .cast::<Counter>()
            .add(operation as usize)
    };
    unsafe {
        pg_sys::pg_atomic_fetch_add_u64(&raw mut (*counter).calls, 1);
        pg_sys::pg_atomic_fetch_add_u64(&raw mut (*counter).blocks, i64::from(blocks));
        if pg_sys::MyBackendType == pg_sys::BackendType::B_CHECKPOINTER {
            pg_sys::pg_atomic_fetch_add_u64(&raw mut (*counter).checkpointer_calls, 1);
        }
        if pg_sys::MyBackendType == pg_sys::BackendType::B_STARTUP {
            pg_sys::pg_atomic_fetch_add_u64(&raw mut (*counter).startup_calls, 1);
        }
    }
}

#[cfg(feature = "solo-poll")]
pub(super) fn sync_read_count() -> u64 {
    snapshot(Operation::SyncReadv as usize).calls
}

pub(super) fn snapshot(operation: usize) -> CounterSnapshot {
    assert!(
        operation < OPERATION_NAMES.len(),
        "invalid pg_spd counter index"
    );
    let counter = unsafe {
        (&raw mut (*state()).counters)
            .cast::<Counter>()
            .add(operation)
    };
    unsafe {
        CounterSnapshot {
            calls: pg_sys::pg_atomic_read_u64(&raw mut (*counter).calls),
            blocks: pg_sys::pg_atomic_read_u64(&raw mut (*counter).blocks),
            checkpointer_calls: pg_sys::pg_atomic_read_u64(&raw mut (*counter).checkpointer_calls),
            startup_calls: pg_sys::pg_atomic_read_u64(&raw mut (*counter).startup_calls),
        }
    }
}

#[cfg(pg_spd_checkpoint_sync)]
pub(super) fn checkpoint_synced() {
    count(Operation::CheckpointSync, 0);
}

pub(super) fn executing_read(blocks: BlockNumber, worker: bool) {
    count(
        if worker {
            Operation::WorkerReadv
        } else {
            Operation::SyncReadv
        },
        blocks,
    );
}

pub(super) fn is_fenced() -> bool {
    unsafe { pg_sys::pg_atomic_read_u32(&raw mut (*state()).failed) != 0 }
}

pub(super) fn fence() {
    unsafe { pg_sys::pg_atomic_write_u32(&raw mut (*state()).failed, 1) };
}

pub(super) fn fence_if_initialized() {
    if !unsafe { STATE }.is_null() {
        fence();
    }
}

pub(super) fn bind_service(server: u128) -> bool {
    let mut binding = unsafe { &(*state()).incarnation }.lock();
    if !binding.0 {
        *binding = (true, server);
    }
    let matches = binding.1 == server;
    if !matches {
        fence();
    }
    matches
}

pub(super) fn injection_point(name: &'static CStr) {
    #[cfg(pg_spd_injection_points)]
    unsafe {
        pg_sys::ffi::pg_guard_ffi_boundary(|| {
            InjectionPointRun(name.as_ptr(), std::ptr::null_mut())
        });
    }
    #[cfg(not(pg_spd_injection_points))]
    let _ = name;
}

pub(super) fn load_injection_point(name: &'static CStr) {
    #[cfg(pg_spd_injection_points)]
    unsafe {
        pg_sys::ffi::pg_guard_ffi_boundary(|| InjectionPointLoad(name.as_ptr()))
    };
    #[cfg(not(pg_spd_injection_points))]
    let _ = name;
}

pub(super) fn cached_injection_point(name: &'static CStr) {
    #[cfg(pg_spd_injection_points)]
    unsafe {
        pg_sys::ffi::pg_guard_ffi_boundary(|| {
            InjectionPointCached(name.as_ptr(), std::ptr::null_mut())
        })
    };
    #[cfg(not(pg_spd_injection_points))]
    let _ = name;
}

fn delegate() -> pg_sys::f_smgr {
    unsafe { DELEGATE.expect("pg_spd manager is not initialized") }
}

#[pg_guard]
unsafe extern "C-unwind" fn owns(locator: RelFileLocatorBackend) -> bool {
    TABLESPACE_OID.get() > 0
        && locator.locator.spcOid.to_u32() == TABLESPACE_OID.get() as u32
        && locator.backend == pg_sys::INVALID_PROC_NUMBER
}

// Function pointers need an FFI guard even when the delegate happens to be Rust.
macro_rules! counted {
    ($name:ident, $operation:ident, $blocks:expr, $($arg:ident),*) => {
        {
            count(Operation::$operation, $blocks);
            let callback = delegate().$name.expect("required smgr callback");
            unsafe { pg_sys::ffi::pg_guard_ffi_boundary(|| callback($($arg),*)) }
        }
    };
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_open(reln: SMgrRelation) {
    counted!(smgr_open, Open, 0, reln);
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_close(reln: SMgrRelation, forknum: ForkNumber::Type) {
    counted!(smgr_close, Close, 0, reln, forknum);
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_create(reln: SMgrRelation, forknum: ForkNumber::Type, redo: bool) {
    counted!(smgr_create, Create, 0, reln, forknum, redo);
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_exists(reln: SMgrRelation, forknum: ForkNumber::Type) -> bool {
    counted!(smgr_exists, Exists, 0, reln, forknum)
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_extend(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffer: *const c_void,
    skip_fsync: bool,
) {
    counted!(
        smgr_extend,
        Extend,
        1,
        reln,
        forknum,
        block,
        buffer,
        skip_fsync
    );
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_zeroextend(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    nblocks: c_int,
    skip_fsync: bool,
) {
    counted!(
        smgr_zeroextend,
        ZeroExtend,
        nblocks as u32,
        reln,
        forknum,
        block,
        nblocks,
        skip_fsync
    );
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_prefetch(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    nblocks: c_int,
) -> bool {
    counted!(smgr_prefetch, Prefetch, 0, reln, forknum, block, nblocks)
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_maxcombine(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
) -> u32 {
    counted!(smgr_maxcombine, Maxcombine, 0, reln, forknum, block)
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_readv(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    nblocks: BlockNumber,
) {
    counted!(
        smgr_readv, Readv, nblocks, reln, forknum, block, buffers, nblocks
    );
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_writev(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *const c_void,
    nblocks: BlockNumber,
    skip_fsync: bool,
) {
    counted!(
        smgr_writev,
        Writev,
        nblocks,
        reln,
        forknum,
        block,
        buffers,
        nblocks,
        skip_fsync
    );
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_writeback(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    nblocks: BlockNumber,
) {
    counted!(
        smgr_writeback,
        Writeback,
        nblocks,
        reln,
        forknum,
        block,
        nblocks
    );
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_nblocks(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
) -> BlockNumber {
    counted!(smgr_nblocks, Nblocks, 0, reln, forknum)
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_truncate(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    old_blocks: BlockNumber,
    nblocks: BlockNumber,
) {
    counted!(
        smgr_truncate,
        Truncate,
        0,
        reln,
        forknum,
        old_blocks,
        nblocks
    );
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_immedsync(reln: SMgrRelation, forknum: ForkNumber::Type) {
    counted!(smgr_immedsync, Immedsync, 0, reln, forknum);
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_registersync(reln: SMgrRelation, forknum: ForkNumber::Type) {
    counted!(smgr_registersync, Registersync, 0, reln, forknum);
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_fd(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    offset: *mut u32,
) -> c_int {
    counted!(smgr_fd, Fd, 0, reln, forknum, block, offset)
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_unlink(
    locator: RelFileLocatorBackend,
    forknum: ForkNumber::Type,
    redo: bool,
) {
    let old_context = unsafe { pg_sys::CurrentMemoryContext };
    let old_holdoff = unsafe { pg_sys::InterruptHoldoffCount };
    let old_cancel_holdoff = unsafe { pg_sys::QueryCancelHoldoffCount };
    let warning = PgTryBuilder::new(|| {
        count(Operation::Unlink, 0);
        let callback = delegate()
            .smgr_unlink
            .expect("required smgr unlink callback");
        unsafe { pg_sys::ffi::pg_guard_ffi_boundary(|| callback(locator, forknum, redo)) };
        None
    })
    .catch_others(|cause| {
        if !SERVICE.get() {
            cause.rethrow();
        }
        fence();
        let message = match &cause {
            CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => {
                report.message()
            }
            CaughtError::RustPanic { ereport, .. } => ereport.message(),
        };
        Some(message.to_owned())
    })
    .execute();
    if let Some(message) = warning {
        // PgTryBuilder has cleared handled PG errors; restore state before WARNING.
        unsafe {
            pg_sys::MemoryContextSwitchTo(old_context);
            pg_sys::InterruptHoldoffCount = old_holdoff;
            pg_sys::QueryCancelHoldoffCount = old_cancel_holdoff;
        }
        ErrorReport::new(
            PgSqlErrorCode::ERRCODE_IO_ERROR,
            format!("pg_spd external storage cleanup failed: {message}"),
            "pg_spd",
        )
        .set_hint(
            "Requests are not replayed. Stop PostgreSQL and the service for controlled recovery.",
        )
        .report(PgLogLevel::WARNING);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn smgr_startreadv(
    ioh: *mut PgAioHandle,
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    nblocks: BlockNumber,
) {
    count(Operation::Startreadv, nblocks);
    if SERVICE.get() || !SYNC_READS.get() {
        let callback = delegate()
            .smgr_startreadv
            .expect("required smgr read callback");
        unsafe {
            pg_sys::ffi::pg_guard_ffi_boundary(|| {
                callback(ioh, reln, forknum, block, buffers, nblocks)
            });
        }
        return;
    }
    unsafe {
        pg_sys::pgaio_io_set_target_smgr(ioh, reln, forknum, block, nblocks as c_int, false);
        pg_sys::pgaio_io_register_callbacks(
            ioh,
            pg_sys::PgAioHandleCallbackID::PGAIO_HCB_MD_READV,
            0,
        );
    }
    count(Operation::SyncReadv, nblocks);
    injection_point(c"pg-spd-sync-read-before");
    injection_point(c"pg-spd-sync-read-error");
    let callback = delegate().smgr_readv.expect("required md read callback");
    unsafe {
        pg_sys::ffi::pg_guard_ffi_boundary(|| callback(reln, forknum, block, buffers, nblocks));
        pg_sys::pgaio_io_complete_readv_sync(ioh, (nblocks * pg_sys::BLCKSZ) as c_int);
    }
}

pub(super) fn install() {
    let target = TABLESPACE_OID.get();
    if [pg_sys::DEFAULTTABLESPACE_OID, pg_sys::GLOBALTABLESPACE_OID]
        .contains(&pg_sys::Oid::from(target as u32))
    {
        pg_sys::panic::ErrorReport::new(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "pg_spd cannot route a built-in tablespace",
            "pg_spd",
        )
        .set_hint("Use the OID of a dedicated experimental tablespace.")
        .report(PgLogLevel::ERROR);
    }
    if SYNC_READS.get() && unsafe { pg_sys::io_method } != pg_sys::IoMethod::IOMETHOD_SYNC as c_int
    {
        error!("pg_spd.sync_reads requires io_method=sync");
    }
    if SERVICE.get() && target <= 0 {
        error!("pg_spd service mode requires a dedicated tablespace OID");
    }
    let manager = if SERVICE.get() {
        service::check_config(PgLogLevel::ERROR);
        #[cfg(pg_spd_checkpoint_sync)]
        if crate::CHECKPOINT_WRITES.get() {
            service::install_checkpoint_sync();
        }
        admission::install();
        service::manager()
    } else {
        unsafe { *pg_sys::smgrget(pg_sys::SMGR_MD as c_int) }
    };
    unsafe { DELEGATE = Some(manager) };
    let manager = pg_sys::f_smgr {
        smgr_name: if SERVICE.get() {
            c"pg_spd_service".as_ptr()
        } else {
            c"pg_spd_md".as_ptr()
        },
        smgr_init: None,
        smgr_shutdown: None,
        smgr_owns: Some(owns),
        smgr_open: Some(smgr_open),
        smgr_close: Some(smgr_close),
        smgr_create: Some(smgr_create),
        smgr_exists: Some(smgr_exists),
        smgr_unlink: Some(smgr_unlink),
        smgr_extend: Some(smgr_extend),
        smgr_zeroextend: Some(smgr_zeroextend),
        smgr_prefetch: Some(smgr_prefetch),
        smgr_maxcombine: Some(smgr_maxcombine),
        smgr_readv: Some(smgr_readv),
        smgr_startreadv: Some(smgr_startreadv),
        smgr_writev: Some(smgr_writev),
        smgr_writeback: Some(smgr_writeback),
        smgr_nblocks: Some(smgr_nblocks),
        smgr_truncate: Some(smgr_truncate),
        smgr_immedsync: Some(smgr_immedsync),
        smgr_registersync: Some(smgr_registersync),
        smgr_fd: Some(smgr_fd),
        smgr_worker_readv: manager.smgr_worker_readv,
    };
    unsafe {
        pg_sys::smgrregister(&manager);
        // PostgreSQL retains this pointer throughout postmaster/backend startup.
        let callbacks =
            PgMemoryContexts::TopMemoryContext.palloc_struct::<pg_sys::ShmemCallbacks>();
        callbacks.write(pg_sys::ShmemCallbacks {
            request_fn: Some(request_shared),
            init_fn: Some(init_shared),
            ..Default::default()
        });
        pg_sys::RegisterShmemCallbacks(callbacks);
    }
}
