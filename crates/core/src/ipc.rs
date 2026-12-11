use std::{
    fmt,
    io::{self, ErrorKind},
    os::fd::AsRawFd,
    time::Duration,
};

use pg_spd_protocol::{
    StoreIdentity,
    client::Client,
    shm::{Notifications, Wait},
};
use pgrx::prelude::*;

unsafe extern "C-unwind" {
    fn pg_spd_ipc_wait(fd: std::ffi::c_int, timeout_ms: std::ffi::c_long) -> bool;
}

#[derive(Debug)]
struct PostmasterDied;

impl fmt::Display for PostmasterDied {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("postmaster died while waiting for storage")
    }
}

impl std::error::Error for PostmasterDied {}

struct PgWait;

impl Wait for PgWait {
    fn check_interrupts(&mut self) -> io::Result<()> {
        pgrx::check_for_interrupts();
        Ok(())
    }

    fn wait(&mut self, notifications: Notifications<'_>, timeout: Duration) -> io::Result<()> {
        let timeout_ms = timeout.as_millis().clamp(1, i32::MAX as u128) as std::ffi::c_long;
        let fd = notifications.descriptor().as_raw_fd();
        let alive =
            unsafe { pg_sys::ffi::pg_guard_ffi_boundary(|| pg_spd_ipc_wait(fd, timeout_ms)) };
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
        PgWait,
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
        if error
            .get_ref()
            .is_some_and(|source| source.is::<PostmasterDied>())
        {
            // The pending loan and client are gone before PostgreSQL exits.
            unsafe { pg_sys::proc_exit(1) };
        }
        error!("pg_spd service request failed: {error}");
    }
    true
}
