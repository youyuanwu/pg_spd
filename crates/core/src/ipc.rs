//! Main-thread PostgreSQL waits shared by the SQL probe and smgr adapter.

use std::{
    ffi::{c_int, c_long},
    fmt,
    io::{self, ErrorKind},
    os::fd::AsRawFd,
    time::Duration,
};

use pg_spd_protocol::{
    Header, Operation, StoreIdentity,
    client::Client,
    shm::{ExchangeTimings, Notifications, Wait},
};
use pgrx::prelude::*;

// The wait event is registered lazily in each PostgreSQL process, after fork.
static mut WAIT_EVENT: u32 = 0;

struct WaitSet {
    set: *mut pg_sys::WaitEventSet,
    fd: c_int,
    wait_event: u32,
}

impl Drop for WaitSet {
    fn drop(&mut self) {
        unsafe { pg_sys::FreeWaitEventSet(self.set) };
    }
}

impl WaitSet {
    fn prepare(fd: c_int) -> io::Result<Self> {
        pg_sys::submodules::thread_check::check_active_thread();
        if unsafe { pg_sys::CritSectionCount } > 0 {
            return Err(io::Error::other(
                "storage wait was not prepared before the critical section",
            ));
        }
        let wait_event = unsafe {
            if WAIT_EVENT == 0 {
                WAIT_EVENT = pg_sys::WaitEventExtensionNew(c"PgSpdIpc".as_ptr());
            }
            WAIT_EVENT
        };
        // Commit/abort cleanup cannot attach resources to a releasing owner.
        let set = Self {
            set: unsafe { pg_sys::CreateWaitEventSet(std::ptr::null_mut(), 3) },
            fd,
            wait_event,
        };
        unsafe {
            pg_sys::AddWaitEventToSet(
                set.set,
                pg_sys::WL_LATCH_SET,
                pg_sys::PGINVALID_SOCKET,
                pg_sys::MyLatch,
                std::ptr::null_mut(),
            );
            if pg_sys::IsUnderPostmaster {
                pg_sys::AddWaitEventToSet(
                    set.set,
                    pg_sys::WL_POSTMASTER_DEATH,
                    pg_sys::PGINVALID_SOCKET,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                );
            }
            pg_sys::AddWaitEventToSet(
                set.set,
                pg_sys::WL_SOCKET_READABLE,
                fd,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            );
        }
        Ok(set)
    }

    fn wait(&self, timeout_ms: c_long) -> bool {
        unsafe { pg_sys::ResetLatch(pg_sys::MyLatch) };
        pgrx::check_for_interrupts();
        let mut event = pg_sys::WaitEvent::default();
        let count = unsafe {
            pg_sys::WaitEventSetWait(self.set, timeout_ms, &mut event, 1, self.wait_event)
        };
        count == 0 || event.events & pg_sys::WL_POSTMASTER_DEATH == 0
    }
}

#[derive(Debug)]
struct PostmasterDied;

impl fmt::Display for PostmasterDied {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("postmaster died while waiting for storage")
    }
}

impl std::error::Error for PostmasterDied {}

#[derive(Default)]
pub(crate) struct PgWait {
    set: Option<WaitSet>,
}

impl Wait for PgWait {
    fn sample_exchange(&mut self, header: Header) -> bool {
        let every = crate::PROFILE_IO_EVERY.get() as u64;
        if every == 0 || !header.request_id.is_multiple_of(every) {
            return false;
        }
        let operation = match header.operation {
            Operation::Read => 0,
            Operation::Write | Operation::BufferedWrite => 1,
            _ => return crate::LOG_SAMPLED_EXCHANGES.get(),
        };
        crate::smgr::begin_io_sample(operation);
        true
    }

    fn record_exchange(
        &mut self,
        header: Header,
        timings: &ExchangeTimings,
        elapsed: Duration,
        failed: bool,
    ) {
        if !failed && crate::LOG_SAMPLED_EXCHANGES.get() && unsafe { pg_sys::CritSectionCount == 0 }
        {
            pgrx::log!(
                "spd_rpc_return {:?} {} {} {}",
                header.operation,
                header.request_id,
                elapsed.as_nanos(),
                timings.response_wait.as_nanos()
            );
        }
        let operation = match header.operation {
            Operation::Read => 0,
            Operation::Write | Operation::BufferedWrite => 1,
            _ => return,
        };
        crate::smgr::record_io_sample(
            operation,
            [
                Some(elapsed),
                Some(timings.wait_preparation),
                Some(timings.encoding),
                Some(timings.pre_send.token.elapsed),
                Some(timings.pre_send.server_id.elapsed),
                Some(timings.pending.token.elapsed),
                Some(timings.pending.server_id.elapsed),
                Some(timings.request_loan),
                Some(timings.request_send),
                Some(timings.notification),
                Some(timings.response_poll),
                Some(timings.response_wait),
            ],
            [
                timings.pre_send.token.calls,
                timings.pre_send.server_id.calls,
                timings.pending.token.calls,
                timings.pending.server_id.calls,
            ],
            failed,
        );
    }

    fn check_interrupts(&mut self) -> io::Result<()> {
        // Holdoffs and critical sections defer cancellation until the callback drains.
        pgrx::check_for_interrupts();
        Ok(())
    }

    fn prepare(&mut self, notifications: Notifications<'_>) -> io::Result<()> {
        let fd = notifications.descriptor().as_raw_fd();
        if let Some(set) = &self.set {
            if set.fd != fd {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "storage notification descriptor changed",
                ));
            }
        } else {
            self.set = Some(WaitSet::prepare(fd)?);
        }
        Ok(())
    }

    fn wait(&mut self, notifications: Notifications<'_>, timeout: Duration) -> io::Result<()> {
        let timeout_ms = timeout.as_millis().clamp(1, i32::MAX as u128) as c_long;
        self.prepare(notifications)?;
        let alive = self
            .set
            .as_ref()
            .expect("prepared storage wait")
            .wait(timeout_ms);
        if !alive {
            return Err(io::Error::new(ErrorKind::ConnectionAborted, PostmasterDied));
        }
        self.check_interrupts()
    }
}

fn ping(directory: &str, timeout: Duration) -> io::Result<()> {
    let identity = StoreIdentity {
        cluster_id: unsafe { pg_sys::GetSystemIdentifier() },
        page_size: pg_sys::BLCKSZ,
    };
    // This client is created after fork and dropped before reporting an I/O error.
    let mut client = Client::connect_with_wait(
        directory,
        identity,
        std::process::id().into(),
        timeout,
        PgWait::default(),
    )?;
    client.ping()
}

#[pg_extern]
fn pg_spd_service_ping(ipc_directory: &str, timeout_ms: default!(i32, 5000)) -> bool {
    if !unsafe { pg_sys::superuser() } {
        error!("pg_spd_service_ping requires superuser privileges");
    }
    if timeout_ms <= 0 {
        error!("pg_spd service timeout must be positive");
    }
    if let Err(error) = ping(ipc_directory, Duration::from_millis(timeout_ms as u64)) {
        exit_if_postmaster_died(&error);
        error!("pg_spd service request failed: {error}");
    }

    true
}

pub(crate) fn exit_if_postmaster_died(error: &io::Error) {
    if error
        .get_ref()
        .is_some_and(|source| source.is::<PostmasterDied>())
    {
        // The pending loan and client are gone before PostgreSQL exits.
        unsafe { pg_sys::proc_exit(1) };
    }
}
