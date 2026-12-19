//! Typed service callbacks with prepared waits and PostgreSQL interrupt protection.

use std::{
    cell::{Cell, RefCell},
    ffi::{CStr, c_int, c_void},
    io::{self, ErrorKind},
    panic::AssertUnwindSafe,
    time::{Duration, Instant},
};

use pg_spd_protocol::{
    Fork, MAX_PAYLOAD_BYTES, OperationMode, RelationId, StoreIdentity,
    client::{Client, ReadCopyTimings},
    profile::READ_COPY_BYTES,
};
use pgrx::{
    pg_sys::panic::{CaughtError, ErrorReport},
    prelude::*,
};

use crate::{
    CHECKPOINT_WRITES, IPC_DIRECTORY, SERVICE_TIMEOUT_MS, WORKER_READS,
    ipc::{PgWait, exit_if_postmaster_died},
    smgr,
};
use pg_sys::{
    BlockNumber, ForkNumber, PgAioHandle, RelFileLocator, RelFileLocatorBackend, SMgrRelation,
};

const MAX_PAGES: u32 = MAX_PAYLOAD_BYTES as u32 / pg_sys::BLCKSZ;
const RECOVERY_HINT: &str =
    "Requests are not replayed. Stop PostgreSQL and the service for controlled recovery.";

thread_local! {
    static CLIENT: RefCell<Option<Client<PgWait>>> = const { RefCell::new(None) };
    static EXIT_REGISTERED: Cell<bool> = const { Cell::new(false) };
}

fn release_client() {
    let client = CLIENT.with(|slot| slot.borrow_mut().take());
    drop(client);
}

#[pg_guard]
unsafe extern "C-unwind" fn end_session(_code: c_int, _arg: pg_sys::Datum) {
    release_client();
}

// Generated pg_sys calls unwind through Rust; fence even on unexpected PG errors.
struct FenceOnFailure(bool);

impl Drop for FenceOnFailure {
    fn drop(&mut self) {
        if self.0 {
            release_client();
            smgr::fence();
        }
    }
}

fn valid_config() -> bool {
    let method = if WORKER_READS.get() {
        pg_sys::IoMethod::IOMETHOD_WORKER
    } else {
        pg_sys::IoMethod::IOMETHOD_SYNC
    };
    unsafe {
        pg_sys::io_method == method as c_int
            && pg_sys::enableFsync
            && pg_sys::fullPageWrites
            && pg_sys::wal_level >= pg_sys::WalLevel::WAL_LEVEL_REPLICA as i32
            && pg_sys::max_wal_senders == 0
    }
}

pub(super) fn check_config(level: PgLogLevel) -> bool {
    let valid = valid_config();
    if !valid {
        smgr::fence_if_initialized();
        ErrorReport::new(
            PgSqlErrorCode::ERRCODE_INTERNAL_ERROR,
            "pg_spd service mode requires io_method=sync (worker with pg_spd.worker_reads=on), fsync=on, full_page_writes=on, wal_level>=replica, and max_wal_senders=0",
            "pg_spd",
        ).report(level);
    }
    valid
}

fn call<T>(
    operation: &str,
    locator: RelFileLocator,
    forknum: ForkNumber::Type,
    level: PgLogLevel,
    action: impl FnOnce(&mut Client<PgWait>, RelationId) -> io::Result<T>,
) -> Option<T> {
    call_client(operation, Some((locator, forknum)), level, |client| {
        action(client, relation_id(locator, forknum)?)
    })
}

fn call_client<T>(
    operation: &str,
    target: Option<(RelFileLocator, ForkNumber::Type)>,
    level: PgLogLevel,
    action: impl FnOnce(&mut Client<PgWait>) -> io::Result<T>,
) -> Option<T> {
    if unsafe { pg_sys::CritSectionCount } > 0 {
        // An error here always ends the process; no mutated Rust state is resumed.
        PgTryBuilder::new(AssertUnwindSafe(|| {
            call_inner(operation, target, PgLogLevel::ERROR, action)
        }))
        .catch_others(|cause| critical_failure(cause))
        .execute()
    } else {
        call_inner(operation, target, level, action)
    }
}

fn critical_failure(cause: CaughtError) -> ! {
    smgr::fence();
    let report = match cause {
        CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => report,
        CaughtError::RustPanic { ereport, .. } => ereport,
    };
    let error = ErrorReport::new(
        report.sql_error_code(),
        report.message().to_owned(),
        "pg_spd",
    )
    .set_hint(RECOVERY_HINT);
    // pgrx formats diagnostics with palloc; only ErrorContext permits that here.
    unsafe { pg_sys::MemoryContextSwitchTo(pg_sys::ErrorContext) };
    error.report(PgLogLevel::PANIC);
    unreachable!("PANIC returned")
}

fn call_inner<T>(
    operation: &str,
    target: Option<(RelFileLocator, ForkNumber::Type)>,
    level: PgLogLevel,
    action: impl FnOnce(&mut Client<PgWait>) -> io::Result<T>,
) -> Option<T> {
    assert!(
        unsafe { pg_sys::InterruptHoldoffCount > 0 || pg_sys::CritSectionCount > 0 },
        "smgr must suppress interrupts"
    );
    if smgr::is_fenced() {
        release_client();
        ErrorReport::new(
            PgSqlErrorCode::ERRCODE_IO_ERROR,
            "pg_spd external storage is fenced",
            "pg_spd",
        )
        .set_hint(
            "Stop PostgreSQL and the service, then reopen the same store for controlled recovery.",
        )
        .report(level);
        return None;
    }
    let mut guard = FenceOnFailure(true);
    if !check_config(level) {
        return None;
    }
    // execute releases failed clients and loans before reporting an error.
    let result = execute(action);
    let message = match result {
        Ok(value) if !smgr::is_fenced() => {
            guard.0 = false;
            return Some(value);
        }
        Ok(_) => "another process fenced storage".to_owned(),
        Err(error) => {
            exit_if_postmaster_died(&error);
            error.to_string()
        }
    };
    smgr::fence();
    release_client();
    guard.0 = false;
    let target = target
        .map(|(locator, forknum)| {
            format!(
                " for {}/{}/{} fork {forknum}",
                locator.spcOid, locator.dbOid, locator.relNumber,
            )
        })
        .unwrap_or_default();
    ErrorReport::new(
        PgSqlErrorCode::ERRCODE_IO_ERROR,
        format!("pg_spd external storage request {operation}{target} failed: {message}"),
        "pg_spd",
    )
    .set_hint(RECOVERY_HINT)
    .report(level);
    None
}

fn execute<T>(action: impl FnOnce(&mut Client<PgWait>) -> io::Result<T>) -> io::Result<T> {
    let cached = CLIENT.with(|slot| slot.borrow_mut().take());
    let mut client = match cached {
        Some(client) => client,
        None => {
            if unsafe { pg_sys::CritSectionCount } > 0 {
                return Err(io::Error::other(
                    "storage client was not prepared before the critical section",
                ));
            }
            if !EXIT_REGISTERED.with(Cell::get) {
                unsafe { pg_sys::before_shmem_exit(Some(end_session), 0.into()) };
                EXIT_REGISTERED.with(|registered| registered.set(true));
            }
            let directory = IPC_DIRECTORY
                .get()
                .ok_or_else(|| io::Error::other("pg_spd.ipc_directory is unset"))?;
            let directory = directory
                .to_str()
                .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
            let identity = StoreIdentity {
                cluster_id: unsafe { pg_sys::GetSystemIdentifier() },
                page_size: pg_sys::BLCKSZ,
            };
            let client_id = std::process::id().into();
            let timeout = Duration::from_millis(SERVICE_TIMEOUT_MS.get() as u64);
            Client::connect_with_wait(directory, identity, client_id, timeout, PgWait::default())?
        }
    };
    // A new connection cannot adopt a replacement storage owner.
    if !smgr::bind_service(client.server_incarnation()) {
        return Err(io::Error::new(
            ErrorKind::NotConnected,
            "storage service incarnation changed; controlled PostgreSQL restart is required",
        ));
    }
    let result = action(&mut client);
    if result.is_ok() && !smgr::is_fenced() {
        CLIENT.with(|slot| *slot.borrow_mut() = Some(client));
    }
    result
}

fn relation_id(locator: RelFileLocator, forknum: ForkNumber::Type) -> io::Result<RelationId> {
    Ok(RelationId {
        tablespace: locator.spcOid.to_u32(),
        database: locator.dbOid.to_u32(),
        relfilenumber: locator.relNumber.to_u32(),
        fork: match forknum {
            ForkNumber::MAIN_FORKNUM => Fork::Main,
            ForkNumber::FSM_FORKNUM => Fork::FreeSpaceMap,
            ForkNumber::VISIBILITYMAP_FORKNUM => Fork::VisibilityMap,
            _ => {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "unsupported relation fork",
                ));
            }
        },
    })
}

fn mode(redo: bool) -> OperationMode {
    if redo {
        OperationMode::Redo
    } else {
        OperationMode::Normal
    }
}

unsafe fn locator(reln: SMgrRelation) -> RelFileLocator {
    unsafe { (*reln).smgr_rlocator.locator }
}

#[pg_guard]
unsafe extern "C-unwind" fn open(reln: SMgrRelation) {
    let locator = unsafe { (*reln).smgr_rlocator };
    for forknum in ForkNumber::MAIN_FORKNUM..=ForkNumber::INIT_FORKNUM {
        let path = unsafe {
            pg_sys::GetRelationPath(
                locator.locator.dbOid,
                locator.locator.spcOid,
                locator.locator.relNumber,
                locator.backend,
                forknum,
            )
        };
        if unsafe { libc::access(path.str_.as_ptr(), libc::F_OK) } == 0 {
            error!(
                "pg_spd cannot migrate existing md relation \"{}\"",
                unsafe { CStr::from_ptr(path.str_.as_ptr()) }.to_string_lossy()
            );
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ENOENT) {
            let code = PgSqlErrorCode::from(unsafe { pg_sys::errcode_for_file_access() });
            ErrorReport::new(
                code,
                format!(
                    "could not inspect \"{}\": {error}",
                    unsafe { CStr::from_ptr(path.str_.as_ptr()) }.to_string_lossy()
                ),
                "pg_spd",
            )
            .report(PgLogLevel::ERROR);
        }
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn close(_reln: SMgrRelation, _forknum: ForkNumber::Type) {
    // The client is process-owned, not owned by an individual relation.
}

#[pg_guard]
unsafe extern "C-unwind" fn create(reln: SMgrRelation, forknum: ForkNumber::Type, redo: bool) {
    if forknum == ForkNumber::INIT_FORKNUM {
        error!("pg_spd service mode does not support unlogged relations");
    }
    call(
        "create",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| client.create(relation, mode(redo)),
    )
    .expect("ERROR-level create returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn exists(reln: SMgrRelation, forknum: ForkNumber::Type) -> bool {
    if forknum == ForkNumber::INIT_FORKNUM {
        return false;
    }
    call(
        "exists",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| client.exists(relation),
    )
    .expect("ERROR-level exists returned")
}

#[pg_guard]
unsafe extern "C-unwind" fn unlink(
    locator: RelFileLocatorBackend,
    forknum: ForkNumber::Type,
    redo: bool,
) {
    let forks = if forknum == ForkNumber::InvalidForkNumber {
        ForkNumber::MAIN_FORKNUM..=ForkNumber::VISIBILITYMAP_FORKNUM
    } else {
        forknum..=forknum
    };
    for fork in forks {
        if fork == ForkNumber::INIT_FORKNUM {
            continue;
        }
        call(
            "drop",
            locator.locator,
            fork,
            PgLogLevel::WARNING,
            |client, relation| {
                smgr::injection_point(c"pg-spd-service-unlink-before");
                // Unlink tolerates absent forks; redo still records their tombstones.
                if redo || client.exists(relation)? {
                    client.drop_relation(relation, mode(redo))?;
                }
                Ok(())
            },
        );
    }
}

fn validate_range(block: BlockNumber, count: u32) -> io::Result<()> {
    if count == 0 || block.checked_add(count).is_none() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid smgr page range",
        ));
    }
    Ok(())
}

fn fill_gap(
    client: &mut Client<PgWait>,
    relation: RelationId,
    block: BlockNumber,
) -> io::Result<()> {
    let mut eof = client.nblocks(relation)?;
    // Match md's zero-filled gaps without exceeding the growth-work bound.
    while eof < block {
        let count = (block - eof).min(MAX_PAGES);
        client.zero_extend(relation, eof, count)?;
        eof += count;
    }
    Ok(())
}

#[pg_guard]
unsafe extern "C-unwind" fn extend(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffer: *const c_void,
    _skip_fsync: bool,
) {
    call(
        "extend",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| {
            validate_range(block, 1)?;
            fill_gap(client, relation, block)?;
            // Service acknowledgements are durable even when skipFsync is true.
            let page =
                unsafe { std::slice::from_raw_parts(buffer.cast::<u8>(), pg_sys::BLCKSZ as usize) };
            client.extend(relation, block, page)
        },
    )
    .expect("ERROR-level extend returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn zeroextend(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    count: c_int,
    _skip_fsync: bool,
) {
    call(
        "zeroextend",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| {
            let count = u32::try_from(count)
                .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
            validate_range(block, count)?;
            fill_gap(client, relation, block)?;
            let mut offset = 0;
            while offset < count {
                let pages = (count - offset).min(MAX_PAGES);
                client.zero_extend(relation, block + offset, pages)?;
                offset += pages;
            }
            Ok(())
        },
    )
    .expect("ERROR-level zeroextend returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn prefetch(
    _reln: SMgrRelation,
    _forknum: ForkNumber::Type,
    _block: BlockNumber,
    _count: c_int,
) -> bool {
    // Like md without USE_PREFETCH, accept this advisory hint as a no-op.
    true
}

#[pg_guard]
unsafe extern "C-unwind" fn maxcombine(
    _reln: SMgrRelation,
    _forknum: ForkNumber::Type,
    block: BlockNumber,
) -> u32 {
    MAX_PAGES.min(pg_sys::InvalidBlockNumber - block)
}

unsafe fn read_pages(
    client: &mut Client<PgWait>,
    relation: RelationId,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    count: BlockNumber,
) -> io::Result<()> {
    validate_range(block, count)?;
    let buffers = unsafe { std::slice::from_raw_parts(buffers, count as usize) };
    for (index, pages) in buffers.chunks(MAX_PAGES as usize).enumerate() {
        let len = pages.len() * pg_sys::BLCKSZ as usize;
        let sampled = len == READ_COPY_BYTES
            && client.next_request_is_sampled(crate::PROFILE_IO_EVERY.get() as u64);
        let mut timings = sampled.then(ReadCopyTimings::default);
        let started = sampled.then(Instant::now);
        client.read_pages_scoped(
            relation,
            block + index as u32 * MAX_PAGES,
            len,
            timings.as_mut(),
            |bytes| {
                // The loan is validated for exactly this many pages. Only copy;
                // PostgreSQL callbacks and error reporting run after release.
                for (&page, src) in pages
                    .iter()
                    .zip(bytes.as_chunks::<{ pg_sys::BLCKSZ as usize }>().0)
                {
                    unsafe { std::ptr::copy_nonoverlapping(src.as_ptr(), page.cast(), src.len()) };
                }
            },
        )?;
        if let Some((t, started)) = timings.zip(started) {
            smgr::record_read_copy([started.elapsed(), t.typed_exchange, t.copy_out]);
        }
    }
    Ok(())
}

unsafe fn read_sync(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    count: BlockNumber,
) {
    call(
        "read",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| unsafe { read_pages(client, relation, block, buffers, count) },
    )
    .expect("ERROR-level read returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn readv(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    count: BlockNumber,
) {
    unsafe { read_sync(reln, forknum, block, buffers, count) };
}

#[pg_guard]
unsafe extern "C-unwind" fn worker_readv(
    locator: RelFileLocator,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    count: BlockNumber,
) -> bool {
    let worker = unsafe { pg_sys::MyBackendType == pg_sys::BackendType::B_IO_WORKER };
    smgr::executing_read(count, worker);
    let read = |client: &mut Client<PgWait>, relation| unsafe {
        read_pages(client, relation, block, buffers, count)
    };
    if worker {
        // Let the first page start readahead, then hold one page while later reads finish.
        if block == 1 {
            smgr::injection_point(c"pg-spd-worker-second-block");
        }
        return call("read", locator, forknum, PgLogLevel::WARNING, read).is_some();
    }

    // Already submitted in the issuer's critical section. Let the AIO result
    // callback report failure without allocating PostgreSQL diagnostics here.
    let mut guard = FenceOnFailure(true);
    if smgr::is_fenced() || !valid_config() {
        return false;
    }
    if let Err(error) = execute(|client| read(client, relation_id(locator, forknum)?)) {
        exit_if_postmaster_died(&error);
        return false;
    }
    guard.0 = smgr::is_fenced();
    !guard.0
}

#[pg_guard]
unsafe extern "C-unwind" fn startreadv(
    ioh: *mut PgAioHandle,
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *mut c_void,
    count: BlockNumber,
) {
    smgr::injection_point(c"pg-spd-service-read-before");
    if WORKER_READS.get() {
        // A saturated queue can execute this read in the submitting backend
        // inside a critical section. Prepare its client before staging pins.
        if CLIENT.with(|slot| slot.borrow().is_none()) || smgr::is_fenced() || !valid_config() {
            call_client("prepare read", None, PgLogLevel::ERROR, |_| Ok(()))
                .expect("ERROR-level preparation returned");
        }
        unsafe { pg_sys::pgaio_io_start_smgr_readv(ioh, reln, forknum, block, buffers, count) };
        return;
    }
    smgr::executing_read(count, false);
    unsafe {
        pg_sys::pgaio_io_set_target_smgr(ioh, reln, forknum, block, count as c_int, false);
        read_sync(reln, forknum, block, buffers, count);
        // Buffer callbacks consume successful blocks directly, without md's callback.
        pg_sys::pgaio_io_complete_readv_sync(ioh, count as c_int);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn writev(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    block: BlockNumber,
    buffers: *mut *const c_void,
    count: BlockNumber,
    _skip_fsync: bool,
) {
    call(
        "write",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| {
            validate_range(block, count)?;
            let buffers = unsafe { std::slice::from_raw_parts(buffers, count as usize) };
            for (index, pages) in buffers.chunks(MAX_PAGES as usize).enumerate() {
                let mut bytes = vec![0; pages.len() * pg_sys::BLCKSZ as usize];
                for (&page, bytes) in pages
                    .iter()
                    .zip(bytes.as_chunks_mut::<{ pg_sys::BLCKSZ as usize }>().0)
                {
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            page.cast::<u8>(),
                            bytes.as_mut_ptr(),
                            bytes.len(),
                        )
                    };
                }
                let first = block + index as u32 * MAX_PAGES;
                if CHECKPOINT_WRITES.get() {
                    client.write_pages_buffered(relation, first, &bytes)?;
                } else {
                    client.write_pages(relation, first, &bytes)?;
                }
            }
            Ok(())
        },
    )
    .expect("ERROR-level write returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn sync(reln: SMgrRelation, forknum: ForkNumber::Type) {
    let level = PgLogLevel::from(unsafe { pg_sys::data_sync_elevel(pg_sys::ERROR as c_int) });
    // Replace deferred md fsync registration with a real service-wide barrier.
    call(
        "sync",
        unsafe { locator(reln) },
        forknum,
        level,
        |client, _| client.sync(),
    )
    .expect("ERROR-level sync returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn writeback(
    _reln: SMgrRelation,
    _forknum: ForkNumber::Type,
    _block: BlockNumber,
    _count: BlockNumber,
) {
    // Advisory only: durable writes already flushed; buffered writes owe an explicit barrier.
}

#[cfg(pg_spd_checkpoint_sync)]
#[pg_guard]
unsafe extern "C-unwind" fn checkpoint_sync() {
    let level = PgLogLevel::from(unsafe { pg_sys::data_sync_elevel(pg_sys::ERROR as c_int) });
    smgr::injection_point(c"pg-spd-checkpoint-sync-before");
    call_client("checkpoint sync", None, level, |client| client.sync())
        .expect("checkpoint sync failure must not return");
    smgr::injection_point(c"pg-spd-checkpoint-sync-after");
    smgr::checkpoint_synced();
}

#[cfg(pg_spd_checkpoint_sync)]
pub(super) fn install_checkpoint_sync() {
    unsafe { pg_sys::RegisterCheckpointSyncCallback(Some(checkpoint_sync)) };
}

#[pg_guard]
unsafe extern "C-unwind" fn nblocks(reln: SMgrRelation, forknum: ForkNumber::Type) -> BlockNumber {
    let blocks = call(
        "nblocks",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| client.nblocks(relation),
    )
    .expect("ERROR-level nblocks returned");
    if unsafe { pg_sys::CritSectionCount } == 0 {
        smgr::load_injection_point(c"pg-spd-service-truncate-before");
    }
    blocks
}

#[pg_guard]
unsafe extern "C-unwind" fn truncate(
    reln: SMgrRelation,
    forknum: ForkNumber::Type,
    old_blocks: BlockNumber,
    blocks: BlockNumber,
) {
    if blocks == old_blocks || (blocks > old_blocks && unsafe { pg_sys::InRecovery }) {
        return;
    }
    call(
        "truncate",
        unsafe { locator(reln) },
        forknum,
        PgLogLevel::ERROR,
        |client, relation| {
            smgr::cached_injection_point(c"pg-spd-service-truncate-before");
            client.truncate(relation, blocks)
        },
    )
    .expect("ERROR-level truncate returned");
}

#[pg_guard]
unsafe extern "C-unwind" fn fd(
    _reln: SMgrRelation,
    _forknum: ForkNumber::Type,
    _block: BlockNumber,
    _offset: *mut u32,
) -> c_int {
    error!("pg_spd service relations have no PostgreSQL file descriptor")
}

pub(super) fn manager() -> pg_sys::f_smgr {
    pg_sys::f_smgr {
        smgr_name: c"pg_spd_service".as_ptr(),
        smgr_open: Some(open),
        smgr_close: Some(close),
        smgr_create: Some(create),
        smgr_exists: Some(exists),
        smgr_unlink: Some(unlink),
        smgr_extend: Some(extend),
        smgr_zeroextend: Some(zeroextend),
        smgr_prefetch: Some(prefetch),
        smgr_maxcombine: Some(maxcombine),
        smgr_readv: Some(readv),
        smgr_startreadv: Some(startreadv),
        smgr_worker_readv: Some(worker_readv),
        smgr_writev: Some(writev),
        smgr_writeback: Some(writeback),
        smgr_nblocks: Some(nblocks),
        smgr_truncate: Some(truncate),
        smgr_immedsync: Some(sync),
        smgr_registersync: Some(sync),
        smgr_fd: Some(fd),
        ..Default::default()
    }
}

#[cfg(any(test, feature = "pg_test"))]
mod truncate_tests {
    use pgrx::prelude::*;

    struct RestoreRecovery(bool);

    impl Drop for RestoreRecovery {
        fn drop(&mut self) {
            unsafe { pg_sys::InRecovery = self.0 };
        }
    }

    #[pg_test(schema = "tests")]
    fn redo_truncate_of_an_already_shorter_fork_never_issues_io() {
        let mut relation = pg_sys::SMgrRelationData {
            smgr_rlocator: pg_sys::RelFileLocatorBackend {
                locator: pg_sys::RelFileLocator {
                    spcOid: pg_sys::Oid::from(8000),
                    dbOid: pg_sys::Oid::from(100),
                    relNumber: pg_sys::Oid::from(200),
                },
                backend: pg_sys::INVALID_PROC_NUMBER,
            },
            ..Default::default()
        };
        for (recovery, old, target) in [(true, 8, 16), (false, 8, 8)] {
            let restore = RestoreRecovery(unsafe { pg_sys::InRecovery });
            unsafe {
                pg_sys::InRecovery = recovery;
                pg_sys::ffi::pg_guard_ffi_boundary(|| {
                    super::truncate(&mut relation, pg_sys::ForkNumber::MAIN_FORKNUM, old, target)
                });
            }
            drop(restore);
        }
    }
}
