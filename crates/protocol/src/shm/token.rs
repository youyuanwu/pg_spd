use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, ErrorKind},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{FileExt, MetadataExt, OpenOptionsExt},
        },
    },
    path::PathBuf,
    sync::{Mutex, MutexGuard},
};

use super::{CalMonitor, UniqueNodeId, cal_alive, ipc};

// Closing *any* descriptor for a POSIX lock file releases this process's locks
// on it. Don't close a retained cleaner descriptor during local dead-node cleanup.
pub(super) fn cleanup_guard() -> MutexGuard<'static, ()> {
    static CLEANUP: Mutex<()> = Mutex::new(());
    CLEANUP.lock().expect("IPC cleanup lock poisoned")
}

struct BoundFile {
    path: PathBuf,
    file: File,
    original: fs::Metadata,
}

impl BoundFile {
    fn open(path: PathBuf, write: bool) -> io::Result<Self> {
        let file = File::options()
            .read(!write)
            .write(write)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)?;
        let original = file.metadata()?;
        if !original.is_file() {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "invalid IPC token file",
            ));
        }
        Ok(Self {
            path,
            file,
            original,
        })
    }

    fn unchanged(&self) -> io::Result<bool> {
        let now = fs::symlink_metadata(&self.path)?;
        Ok(now.dev() == self.original.dev()
            && now.ino() == self.original.ino()
            && now.mode() == self.original.mode()
            && now.uid() == self.original.uid()
            && now.len() == self.original.len())
    }

    fn lock(&self) -> io::Result<libc::flock> {
        // F_GETLK only inspects conflicts; it must never acquire a lock.
        let mut lock = libc::flock {
            l_type: libc::F_WRLCK as _,
            l_whence: libc::SEEK_SET as _,
            l_start: 0,
            l_len: 0,
            l_pid: 0,
        };
        if unsafe { libc::fcntl(self.file.as_raw_fd(), libc::F_GETLK, &mut lock) } == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(lock)
    }
}

// iceoryx2 0.10.1 FileLockMonitoring / ProcessGuard. Only descriptors and
// identity are retained, never the result of an owner or cleaner lock query.
pub(super) struct RemoteToken {
    state: BoundFile,
    cleaner: Option<BoundFile>,
    context: BoundFile,
    identity: [u8; 16],
    pid: libc::pid_t,
}

impl RemoteToken {
    pub(super) fn bind(
        local: &UniqueNodeId,
        owner: &UniqueNodeId,
        path: &[u8],
        cal: &CalMonitor,
    ) -> io::Result<Option<Self>> {
        // Compare iceoryx2 host PIDs, not getpid() in a possible PID namespace.
        // Never open our own guard: even closing it would unlock the live node.
        let (Ok(local), Ok(owner)) = (local.pid::<ipc::Service>(), owner.pid::<ipc::Service>())
        else {
            return Ok(None);
        };
        if local == owner {
            return Ok(None);
        }
        if !cal_alive(cal)? {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "original IPC storage owner stopped",
            ));
        }
        let path = OsStr::from_bytes(path);
        let sidecar = |suffix: &str| {
            let mut name = path.to_owned();
            name.push(suffix);
            PathBuf::from(name)
        };
        let state = BoundFile::open(path.into(), true)?;
        let pid = owner.value();
        if state.lock()?.l_pid != pid {
            // F_GETLK can report a namespace-local PID. Use CAL in that case.
            return Ok(None);
        }
        let context = BoundFile::open(sidecar("_context"), false)?;
        let mut identity = [0; 16];
        context.file.read_exact_at(&mut identity, 0)?;
        let _guard = cleanup_guard();
        let cleaner = BoundFile::open(sidecar("_owner_lock"), true)?;
        Ok(Some(Self {
            state,
            cleaner: Some(cleaner),
            context,
            identity,
            pid,
        }))
    }

    pub(super) fn alive(&self) -> io::Result<bool> {
        match self.probe() {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            result => result,
        }
    }

    fn probe(&self) -> io::Result<bool> {
        let cleaner = self.cleaner.as_ref().expect("bound cleaner");
        if !self.context.unchanged()? || !cleaner.unchanged()? || !self.state.unchanged()? {
            return Ok(false);
        }
        let mut identity = [0; 16];
        self.context.file.read_exact_at(&mut identity, 0)?;
        if identity != self.identity || i32::from(cleaner.lock()?.l_type) != libc::F_UNLCK {
            return Ok(false);
        }
        let lock = self.state.lock()?;
        Ok(i32::from(lock.l_type) == libc::F_WRLCK && lock.l_pid == self.pid)
    }
}

impl Drop for RemoteToken {
    fn drop(&mut self) {
        let _guard = cleanup_guard();
        drop(self.cleaner.take());
    }
}
