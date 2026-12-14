use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, ErrorKind},
    os::{
        fd::AsRawFd,
        unix::fs::{FileExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use pg_spd_protocol::profile::timed;

use crate::{ObjectId, PageIo, PreparedStorageBackend, StorageBackendOps, zero_bytes};
use std::ops::Range;
pub mod growth_profile;

const FORMAT: &[u8] = b"pg_spd file backend v1\n";
const FORMAT_NAME: &str = "format";
const LOCK_NAME: &str = "owner.lock";

#[derive(Clone, Copy, Debug)]
pub struct FileBackendOptions {
    pub allocation_unit: u64,
    pub max_bytes: u64,
    pub max_objects: u32,
}

struct Object {
    capacity: u64,
    file: Option<Arc<File>>,
    dirty: Arc<AtomicBool>,
    busy: Arc<AtomicBool>,
    durable_zeros: Range<u64>,
}

impl Object {
    fn invalidate_zeros(&mut self, offset: u64, bytes: usize) {
        if offset < self.durable_zeros.end && self.durable_zeros.start < offset + bytes as u64 {
            self.durable_zeros = 0..0;
        }
    }
}

pub struct FileBackend {
    root: PathBuf,
    directory: File,
    _lock: Arc<File>,
    objects: BTreeMap<ObjectId, Object>,
    options: FileBackendOptions,
    allocated: u64,
    failed: Arc<AtomicBool>,
    namespace_dirty: bool,
    scoped_growth_sync: bool,
    prezero_growth: bool,
    pub(crate) growth_probe: Option<Box<growth_profile::Probe>>,
}

impl FileBackend {
    pub fn with_scoped_growth_sync(mut self) -> Self {
        self.scoped_growth_sync = true;
        self
    }

    pub fn with_prezero_growth(mut self) -> Self {
        self.prezero_growth = true;
        self
    }

    pub(crate) fn dirty_objects(&self) -> usize {
        self.objects
            .values()
            .filter(|o| o.dirty.load(Ordering::Acquire))
            .count()
    }

    pub(crate) fn barrier_read_handles(&self) -> (Arc<File>, Arc<AtomicBool>) {
        (self._lock.clone(), self.failed.clone())
    }

    pub(crate) fn cached_file(&self, id: ObjectId) -> Option<Arc<File>> {
        self.objects.get(&id)?.file.clone()
    }

    #[cfg(test)]
    pub(crate) fn inject_unsyncable_file(&mut self, id: ObjectId) -> io::Result<()> {
        self.object(id)?.file = Some(Arc::new(OpenOptions::new().write(true).open("/dev/null")?));
        Ok(())
    }

    /// Open or initialize an existing private directory, taking a nonblocking
    /// exclusive lock. The directory must not be modified by other software.
    pub fn open(root: impl AsRef<Path>, options: FileBackendOptions) -> io::Result<Self> {
        if options.allocation_unit == 0
            || options.max_bytes == 0
            || options.max_bytes > i64::MAX as u64
            || options.max_objects == 0
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "allocation unit, byte limit, and object limit must be positive; byte limit must fit off_t",
            ));
        }
        let root = root.as_ref().to_path_buf();
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&root)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .mode(0o600)
            .open(root.join(LOCK_NAME))?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::Error::new(
                ErrorKind::WouldBlock,
                "file store already has an active owner",
            ),
            TryLockError::Error(error) => error,
        })?;

        let mut objects = BTreeMap::new();
        let mut allocated = 0u64;
        let mut has_format = false;
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "file store contains a non-regular entry",
                ));
            }
            let name = entry.file_name();
            if name == LOCK_NAME {
                continue;
            }
            if name == FORMAT_NAME {
                has_format = true;
                continue;
            }
            let id = name
                .to_str()
                .and_then(|name| name.strip_suffix(".object"))
                .filter(|name| {
                    name.len() == 16
                        && name
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                })
                .and_then(|name| u64::from_str_radix(name, 16).ok())
                .map(ObjectId)
                .ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidData, "unrecognized file-store entry")
                })?;
            if objects.len() >= options.max_objects as usize {
                return Err(io::Error::new(
                    ErrorKind::StorageFull,
                    "file-store object limit exceeded",
                ));
            }
            let capacity = entry.metadata()?.len();
            allocated = allocated
                .checked_add(capacity)
                .filter(|bytes| *bytes <= options.max_bytes)
                .ok_or_else(|| {
                    io::Error::new(ErrorKind::StorageFull, "file-store byte limit exceeded")
                })?;
            objects.insert(
                id,
                Object {
                    capacity,
                    file: None,
                    dirty: Arc::new(AtomicBool::new(true)),
                    busy: Arc::new(AtomicBool::new(false)),
                    durable_zeros: 0..0,
                },
            );
        }

        let mut format = FORMAT.to_vec();
        format.extend_from_slice(&options.allocation_unit.to_le_bytes());
        if has_format {
            let file = open_file(&root.join(FORMAT_NAME))?;
            if file.metadata()?.len() != format.len() as u64 {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "invalid file-store format",
                ));
            }
            let mut stored = vec![0; format.len()];
            file.read_exact_at(&mut stored, 0)?;
            if stored != format {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "incompatible file-store format or allocation unit",
                ));
            }
        } else {
            if !objects.is_empty() {
                return Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "objects exist without a file-store format",
                ));
            }
            let file = new_file(&root.join(FORMAT_NAME))?;
            file.write_all_at(&format, 0)?;
        }
        // Also establish durability after reopening an interrupted initialization.
        open_file(&root.join(FORMAT_NAME))?.sync_all()?;
        directory.sync_all()?;

        Ok(Self {
            root,
            directory,
            _lock: Arc::new(lock),
            objects,
            options,
            allocated,
            failed: Arc::new(AtomicBool::new(false)),
            namespace_dirty: false,
            scoped_growth_sync: false,
            prezero_growth: false,
            growth_probe: None,
        })
    }

    fn check_healthy(&self) -> io::Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(io::Error::other(
                "file store is fenced after an uncertain I/O failure; reopen and recover it",
            ));
        }
        Ok(())
    }

    fn object(&mut self, id: ObjectId) -> io::Result<&mut Object> {
        self.check_healthy()?;
        let object = self.objects.get_mut(&id).ok_or_else(|| {
            io::Error::new(ErrorKind::NotFound, format!("object {} is absent", id.0))
        })?;
        if object.busy.load(Ordering::Acquire) {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "object has outstanding I/O",
            ));
        }
        Ok(object)
    }

    fn file(&mut self, id: ObjectId) -> io::Result<&Arc<File>> {
        let path = self.root.join(object_name(id));
        let object = self.object(id)?;
        if object.file.is_none() {
            object.file = Some(Arc::new(open_file(&path)?));
        }
        Ok(object.file.as_ref().expect("opened object"))
    }

    fn check_range(&mut self, id: ObjectId, offset: u64, bytes: usize) -> io::Result<()> {
        let capacity = self.object(id)?.capacity;
        if offset
            .checked_add(bytes as u64)
            .is_none_or(|end| end > capacity)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "object range exceeds allocated capacity",
            ));
        }
        Ok(())
    }

    fn mutation_result<T>(&mut self, result: io::Result<T>) -> io::Result<T> {
        if result.is_err() {
            self.failed.store(true, Ordering::Release);
        }
        result
    }
}

impl StorageBackendOps for FileBackend {
    fn is_fenced(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn check_create_object(&self, id: ObjectId) -> io::Result<()> {
        self.check_healthy()?;
        if self.objects.contains_key(&id) {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                format!("object {} already exists", id.0),
            ));
        }
        if self.objects.len() >= self.options.max_objects as usize {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "file-store object limit exceeded",
            ));
        }
        Ok(())
    }

    async fn create_object(&mut self, id: ObjectId) -> io::Result<()> {
        self.check_create_object(id)?;
        let result = new_file(&self.root.join(object_name(id)));
        let file = self.mutation_result(result)?;
        self.objects.insert(
            id,
            Object {
                capacity: 0,
                file: Some(Arc::new(file)),
                dirty: Arc::new(AtomicBool::new(true)),
                busy: Arc::new(AtomicBool::new(false)),
                durable_zeros: 0..0,
            },
        );
        self.namespace_dirty = true;
        Ok(())
    }

    async fn open_object(&mut self, id: ObjectId) -> io::Result<()> {
        self.file(id)?;
        Ok(())
    }

    async fn capacity(&mut self, id: ObjectId) -> io::Result<u64> {
        Ok(self.object(id)?.capacity)
    }

    async fn ensure_capacity(&mut self, id: ObjectId, bytes: u64) -> io::Result<()> {
        if let Some(p) = &mut self.growth_probe {
            p.target = Some(id);
        }
        let old_capacity = self.object(id)?.capacity;
        if bytes <= old_capacity {
            return Ok(());
        }
        let unit = self.options.allocation_unit;
        let capacity = bytes
            .checked_add(unit - 1)
            .and_then(|bytes| (bytes / unit).checked_mul(unit))
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "capacity overflow"))?;
        let allocated = self
            .allocated
            .checked_add(capacity - old_capacity)
            .filter(|bytes| *bytes <= self.options.max_bytes)
            .ok_or_else(|| {
                io::Error::new(ErrorKind::StorageFull, "file-store byte limit exceeded")
            })?;
        let trace = self.growth_probe.is_some();
        let file = self.file(id)?;
        let start = trace.then(Instant::now);
        let result = allocate(file, capacity);
        self.mutation_result(result)?;
        if let Some((p, start)) = self.growth_probe.as_mut().zip(start) {
            p.timings.allocate.record(start);
            p.timings.allocated_bytes += capacity - old_capacity;
        }
        self.object(id)?.capacity = capacity;
        self.object(id)?.dirty.store(true, Ordering::Release);
        self.allocated = allocated;
        Ok(())
    }

    async fn read_at(&mut self, id: ObjectId, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        self.check_range(id, offset, buffer.len())?;
        self.file(id)?.read_exact_at(buffer, offset)
    }

    async fn write_at(&mut self, id: ObjectId, offset: u64, buffer: &[u8]) -> io::Result<()> {
        self.check_range(id, offset, buffer.len())?;
        if self.prezero_growth {
            self.object(id)?.invalidate_zeros(offset, buffer.len());
        }
        let trace = self.growth_probe.is_some();
        let file = self.file(id)?;
        let start = trace.then(Instant::now);
        let result = file.write_all_at(buffer, offset);
        self.object(id)?.dirty.store(true, Ordering::Release);
        self.mutation_result(result)?;
        if let Some((p, start)) = self.growth_probe.as_mut().zip(start) {
            p.write(id, offset, buffer.len(), start);
        }
        Ok(())
    }

    async fn barrier(&mut self) -> io::Result<()> {
        let start = self.growth_probe.as_ref().map(|_| Instant::now());
        self.check_healthy()?;
        if self
            .objects
            .values()
            .any(|object| object.busy.load(Ordering::Acquire))
        {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "barrier must drain outstanding I/O",
            ));
        }
        let result = (|| {
            for (id, object) in &self.objects {
                if !object.dirty.load(Ordering::Acquire) {
                    continue;
                }
                if let Some(file) = &object.file {
                    growth_profile::sync(file, Some(*id), self.growth_probe.as_deref_mut())?;
                } else {
                    let file = open_file(&self.root.join(object_name(*id)))?;
                    growth_profile::sync(&file, Some(*id), self.growth_probe.as_deref_mut())?;
                }
            }
            if self.namespace_dirty {
                growth_profile::sync(&self.directory, None, self.growth_probe.as_deref_mut())?;
            }
            Ok(())
        })();
        self.mutation_result(result)?;
        for object in self.objects.values() {
            object.dirty.store(false, Ordering::Release);
        }
        self.namespace_dirty = false;
        if let Some((p, start)) = self.growth_probe.as_mut().zip(start) {
            p.barrier().total.record(start);
        }
        Ok(())
    }

    async fn growth_barrier(&mut self, id: ObjectId) -> io::Result<()> {
        if !self.scoped_growth_sync || self.namespace_dirty {
            return self.barrier().await;
        }
        let start = self.growth_probe.as_ref().map(|_| Instant::now());
        let file = self.file(id)?.clone();
        let result = growth_profile::sync(&file, Some(id), self.growth_probe.as_deref_mut());
        self.mutation_result(result)?;
        self.object(id)?.dirty.store(false, Ordering::Release);
        if let Some((p, start)) = self.growth_probe.as_mut().zip(start) {
            p.barrier().total.record(start);
        }
        Ok(())
    }

    async fn persist_zero_growth(&mut self, id: ObjectId, range: Range<u64>) -> io::Result<()> {
        if !self.prezero_growth {
            return crate::persist_zero_range(self, id, range).await;
        }
        let obj = self.object(id)?;
        if range.is_empty() || range.end > obj.capacity {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid zero-growth range",
            ));
        }
        let capacity = obj.capacity;
        let hit = obj.durable_zeros.start <= range.start && range.end <= obj.durable_zeros.end;
        let dirty = obj.dirty.load(Ordering::Acquire);
        let zero_end = if hit {
            obj.durable_zeros.end
        } else {
            // Only initialize slack in the last allocated unit. Never reserve
            // more space or exceed the service's per-request work budget.
            let unit = self.options.allocation_unit;
            let budget =
                (pg_spd_protocol::MAX_PAYLOAD_BYTES as u64).saturating_sub(range.end - range.start);
            let extra = ((unit - range.end % unit) % unit)
                .min(capacity - range.end)
                .min(budget);
            let end = range.end + extra;
            zero_bytes(self, id, range.start, end).await?;
            end
        };
        if !hit || dirty || self.namespace_dirty || !self.scoped_growth_sync {
            self.growth_barrier(id).await?;
        }
        self.object(id)?.durable_zeros = range.end..zero_end;
        if let Some(p) = &mut self.growth_probe {
            if hit {
                p.timings.reused_zero_bytes = range.end - range.start;
            } else {
                p.timings.spare_zero_bytes = zero_end - range.end;
            }
        }
        Ok(())
    }

    async fn close_object(&mut self, id: ObjectId) -> io::Result<()> {
        let object = self.objects.get_mut(&id).ok_or_else(|| {
            io::Error::new(ErrorKind::NotFound, format!("object {} is absent", id.0))
        })?;
        if !self.failed.load(Ordering::Acquire) {
            if object.busy.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    ErrorKind::WouldBlock,
                    "object has outstanding I/O",
                ));
            }
            // A newly opened fd need not report a previous fd's writeback error.
            if object.dirty.load(Ordering::Acquire)
                && let Some(file) = &object.file
            {
                if let Err(error) = file.sync_all() {
                    self.failed.store(true, Ordering::Release);
                    return Err(error);
                }
                object.dirty.store(false, Ordering::Release);
            }
        }
        object.file = None;
        Ok(())
    }
}

pub struct FileIo {
    file: Arc<File>,
    _lock: Arc<File>,
    dirty: Arc<AtomicBool>,
    busy: Arc<AtomicBool>,
    failed: Arc<AtomicBool>,
    offset: u64,
    pages: Vec<u8>,
    write: bool,
    sync_on_write: bool,
    completed: bool,
}

#[derive(Default)]
pub struct WriteTimings {
    pub write_all_at: Duration,
    pub sync_all: Option<Duration>,
}

impl FileIo {
    /// Execute on a blocking worker, retaining the object and store lock.
    pub fn execute(self) -> io::Result<Vec<u8>> {
        self.execute_with_write_timings(None)
    }

    pub fn execute_with_write_timings(
        mut self,
        mut timings: Option<&mut WriteTimings>,
    ) -> io::Result<Vec<u8>> {
        let result = (|| {
            if self.failed.load(Ordering::Acquire) {
                return Err(io::Error::other("file store is fenced"));
            }
            if self.write {
                timed(timings.as_deref_mut().map(|t| &mut t.write_all_at), || {
                    self.file.write_all_at(&self.pages, self.offset)
                })?;
                if self.sync_on_write {
                    timed(
                        timings.map(|t| t.sync_all.get_or_insert(Duration::ZERO)),
                        || self.file.sync_all(),
                    )?;
                    self.dirty.store(false, Ordering::Release);
                }
                Ok(Vec::new())
            } else {
                self.file.read_exact_at(&mut self.pages, self.offset)?;
                Ok(std::mem::take(&mut self.pages))
            }
        })();
        if self.write && result.is_err() {
            self.failed.store(true, Ordering::Release);
        }
        self.completed = true;
        result
    }
}

impl Drop for FileIo {
    fn drop(&mut self) {
        if self.write && !self.completed {
            self.failed.store(true, Ordering::Release);
        }
        self.busy.store(false, Ordering::Release);
    }
}

impl PreparedStorageBackend for FileBackend {
    type Io = FileIo;

    fn prepare_io(&mut self, id: ObjectId, offset: u64, operation: PageIo) -> io::Result<FileIo> {
        self.check_range(id, offset, operation.bytes())?;
        // Clone the cached Arc, not a descriptor; positional operations share no seek state.
        let file = self.file(id)?.clone();
        let object = self.object(id)?;
        let write = operation.is_write();
        let sync_on_write = matches!(operation, PageIo::Write { .. });
        let pages = match operation {
            PageIo::Read { bytes } => vec![0; bytes],
            PageIo::Write { pages } | PageIo::BufferedWrite { pages } => pages,
        };
        object.busy.store(true, Ordering::Release);
        if write {
            object.invalidate_zeros(offset, pages.len());
            object.dirty.store(true, Ordering::Release);
        }
        Ok(FileIo {
            file,
            dirty: object.dirty.clone(),
            busy: object.busy.clone(),
            _lock: self._lock.clone(),
            failed: self.failed.clone(),
            offset,
            pages,
            write,
            sync_on_write,
            completed: false,
        })
    }
}

fn object_name(id: ObjectId) -> String {
    format!("{:016x}.object", id.0)
}

fn open_file(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "object is not a regular file",
        ));
    }
    Ok(file)
}

fn new_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW)
        .mode(0o600)
        .open(path)
}

fn allocate(file: &File, capacity: u64) -> io::Result<()> {
    loop {
        // posix_fallocate returns an errno directly and extends the file's size.
        let error = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, capacity as libc::off_t) };
        if error == 0 {
            return Ok(());
        }
        if error != libc::EINTR {
            return Err(io::Error::from_raw_os_error(error));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_executor::block_on;
    use tempfile::tempdir;

    #[test]
    fn prepared_overwrite_invalidates_an_overlapping_prezero_reservation() -> io::Result<()> {
        block_on(async {
            let directory = tempdir()?;
            let id = ObjectId(1);
            let mut backend = FileBackend::open(
                directory.path(),
                FileBackendOptions {
                    allocation_unit: 32768,
                    max_bytes: 32768,
                    max_objects: 1,
                },
            )?
            .with_scoped_growth_sync()
            .with_prezero_growth();
            backend.create_object(id).await?;
            backend.ensure_capacity(id, 8192).await?;
            backend.persist_zero_growth(id, 0..8192).await?;
            backend
                .prepare_io(
                    id,
                    8192,
                    PageIo::BufferedWrite {
                        pages: vec![63; 8192],
                    },
                )?
                .execute()?;
            backend.persist_zero_growth(id, 8192..16384).await?;
            let mut page = [255; 8192];
            backend.read_at(id, 8192, &mut page).await?;
            assert_eq!(page, [0; 8192]);
            Ok(())
        })
    }

    #[test]
    fn failed_write_fences_further_operations() -> io::Result<()> {
        block_on(async {
            let directory = tempdir()?;
            let options = FileBackendOptions {
                allocation_unit: 4096,
                max_bytes: 4096,
                max_objects: 1,
            };
            let mut backend = FileBackend::open(directory.path(), options)?;
            let id = ObjectId(1);
            backend.create_object(id).await?;
            backend.ensure_capacity(id, 4096).await?;
            backend.write_at(id, 0, &[19]).await?;
            backend.barrier().await?;

            let read_only = File::open(directory.path().join(object_name(id)))?;
            backend.object(id)?.file = Some(Arc::new(read_only));
            assert_eq!(
                backend
                    .write_at(id, 0, &[23])
                    .await
                    .unwrap_err()
                    .raw_os_error(),
                Some(libc::EBADF)
            );
            assert_eq!(
                backend.ensure_capacity(id, 4096).await.unwrap_err().kind(),
                ErrorKind::Other
            );
            assert_eq!(
                backend.barrier().await.unwrap_err().kind(),
                ErrorKind::Other
            );
            drop(backend);

            let mut backend = FileBackend::open(directory.path(), options)?;
            let mut actual = [0];
            backend.read_at(id, 0, &mut actual).await?;
            assert_eq!(actual, [19]);
            Ok(())
        })
    }

    #[test]
    fn barriers_sync_dirty_objects_and_namespace_only() -> io::Result<()> {
        block_on(async {
            let directory = tempdir()?;
            let options = FileBackendOptions {
                allocation_unit: 4096,
                max_bytes: 8192,
                max_objects: 2,
            };
            let mut backend = FileBackend::open(directory.path(), options)?;
            let first = ObjectId(1);
            let second = ObjectId(2);
            for id in [first, second] {
                backend.create_object(id).await?;
                backend.ensure_capacity(id, 4096).await?;
            }
            backend.barrier().await?;
            backend.close_object(second).await?;
            fs::remove_file(directory.path().join(object_name(second)))?;
            // sync_all on /dev/null would fail: an unchanged namespace must not be synced.
            backend.directory = File::open("/dev/null")?;
            backend.write_at(first, 0, &[29]).await?;
            backend.barrier().await?;
            backend.barrier().await?;
            drop(backend);

            let mut backend = FileBackend::open(directory.path(), options)?;
            assert!(
                backend.object(first)?.dirty.load(Ordering::Acquire),
                "reopen must cover visible but previously unacknowledged writes"
            );
            backend.barrier().await?;
            backend.directory = File::open("/dev/null")?;
            backend.create_object(second).await?;
            assert!(
                backend.barrier().await.is_err(),
                "new object names require a namespace barrier"
            );
            assert!(backend.is_fenced());
            Ok(())
        })
    }

    #[test]
    fn scoped_growth_fences_target_sync_errors_and_defers_unrelated_ones() -> io::Result<()> {
        block_on(async {
            let target = ObjectId(1);
            let other = ObjectId(2);
            for bad in [target, other] {
                let directory = tempdir()?;
                let mut backend = FileBackend::open(
                    directory.path(),
                    FileBackendOptions {
                        allocation_unit: 4096,
                        max_bytes: 8192,
                        max_objects: 2,
                    },
                )?
                .with_scoped_growth_sync();
                for id in [target, other] {
                    backend.create_object(id).await?;
                    backend.ensure_capacity(id, 4096).await?;
                }
                backend.barrier().await?;
                backend.inject_unsyncable_file(bad)?;
                for id in [target, other] {
                    backend.write_at(id, 0, &[73]).await?;
                }
                let result = backend.growth_barrier(target).await;
                if bad == target {
                    assert!(result.is_err());
                } else {
                    result?;
                    assert!(!backend.is_fenced());
                    assert!(
                        backend.barrier().await.is_err(),
                        "checkpoint must sync the original dirty descriptor"
                    );
                }
                assert!(backend.is_fenced());
            }
            Ok(())
        })
    }

    #[test]
    fn buffered_write_is_visible_but_still_owes_a_fallible_barrier() -> io::Result<()> {
        block_on(async {
            let directory = tempdir()?;
            let options = FileBackendOptions {
                allocation_unit: 4096,
                max_bytes: 4096,
                max_objects: 1,
            };
            let mut backend = FileBackend::open(directory.path(), options)?;
            let id = ObjectId(1);
            backend.create_object(id).await?;
            backend.ensure_capacity(id, 4096).await?;
            backend.barrier().await?;
            let write = |v| PageIo::BufferedWrite { pages: vec![v] };
            let mut timing = WriteTimings::default();
            backend
                .prepare_io(id, 0, write(23))?
                .execute_with_write_timings(Some(&mut timing))?;
            assert!(timing.sync_all.is_none());
            assert_eq!(
                backend
                    .prepare_io(id, 0, PageIo::Read { bytes: 1 })?
                    .execute()?,
                [23]
            );
            assert!(backend.object(id)?.dirty.load(Ordering::Acquire));
            backend.barrier().await?;
            assert!(!backend.object(id)?.dirty.load(Ordering::Acquire));
            drop(backend);
            for close in [false, true] {
                let mut backend = FileBackend::open(directory.path(), options)?;
                backend.barrier().await?;
                backend.inject_unsyncable_file(id)?;
                backend.prepare_io(id, 0, write(37))?.execute()?;
                let result = if close {
                    backend.close_object(id).await
                } else {
                    backend.barrier().await
                };
                assert!(result.is_err(), "deferred fsync failure was hidden");
                assert!(backend.is_fenced());
                assert!(backend.barrier().await.is_err());
            }
            Ok(())
        })
    }

    #[test]
    fn prepared_write_failure_fences_other_jobs_and_retains_store_ownership() -> io::Result<()> {
        block_on(async {
            let directory = tempdir()?;
            let options = FileBackendOptions {
                allocation_unit: 4096,
                max_bytes: 8192,
                max_objects: 2,
            };
            let mut backend = FileBackend::open(directory.path(), options)?;
            let id = ObjectId(1);
            backend.create_object(id).await?;
            backend.ensure_capacity(id, 4096).await?;
            let other = ObjectId(2);
            backend.create_object(other).await?;
            backend.ensure_capacity(other, 4096).await?;
            backend.barrier().await?;
            let read_only = File::open(directory.path().join(object_name(id)))?;
            backend.object(id)?.file = Some(Arc::new(read_only));
            let other_job = backend.prepare_io(other, 0, PageIo::Read { bytes: 1 })?;
            let failed = backend.prepare_io(id, 0, PageIo::Write { pages: vec![31] })?;
            assert_eq!(
                failed.execute().unwrap_err().raw_os_error(),
                Some(libc::EBADF)
            );
            assert!(backend.is_fenced());
            assert!(
                other_job.execute().is_err(),
                "pending work must not serve a fenced backend"
            );
            drop(backend);

            let mut backend = FileBackend::open(directory.path(), options)?;
            let job = backend.prepare_io(id, 0, PageIo::Read { bytes: 1 })?;
            drop(backend);
            assert_eq!(
                FileBackend::open(directory.path(), options)
                    .err()
                    .expect("lock retained")
                    .kind(),
                ErrorKind::WouldBlock
            );
            job.execute()?;
            let mut backend = FileBackend::open(directory.path(), options)?;
            // A positional write to /dev/null succeeds, but syncing it does not.
            backend.inject_unsyncable_file(id)?;
            let job = backend.prepare_io(id, 0, PageIo::Write { pages: vec![37] })?;
            let mut timings = WriteTimings::default();
            assert!(job.execute_with_write_timings(Some(&mut timings)).is_err());
            assert!(
                timings.sync_all.is_some_and(|t| t > Duration::ZERO),
                "the write reached the sync"
            );
            assert!(backend.is_fenced());
            Ok(())
        })
    }
}
