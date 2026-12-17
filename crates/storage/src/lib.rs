//! Page storage independent of PostgreSQL, transport, and SPDK.
//!
//! The shared engine owns relation mapping, logical EOF, initialization, and
//! lifecycle metadata. Physical backends own capacity and durability barriers.

use std::{future::Future, io, time::Duration};

pub mod file;
pub mod store;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ObjectId(pub u64);

pub enum PageIo {
    Read { bytes: usize },
    Write { pages: Vec<u8> },
    BufferedWrite { pages: Vec<u8> },
}

impl PageIo {
    pub fn bytes(&self) -> usize {
        match self {
            Self::Read { bytes } => *bytes,
            Self::Write { pages } | Self::BufferedWrite { pages } => pages.len(),
        }
    }

    pub fn is_write(&self) -> bool {
        matches!(self, Self::Write { .. } | Self::BufferedWrite { .. })
    }
}

/// Prepare owned I/O without lending the store to its execution driver.
pub trait PreparedStorageBackend: StorageBackendOps {
    type Io;

    fn prepare_io(&mut self, id: ObjectId, offset: u64, operation: PageIo) -> io::Result<Self::Io>;
}

#[derive(Default)]
pub struct ReadTimings {
    pub transfer: Duration,
    pub copy: Duration,
}

/// Concurrent I/O on open objects. The caller checks that each whole request
/// fits the existing object and orders overlapping ranges involving a write.
/// Lifecycle changes and barriers require exclusive access.
pub trait SharedIoBackend: StorageBackendOps {
    fn read_open_at(
        &self,
        id: ObjectId,
        offset: u64,
        buffer: &mut [u8],
    ) -> impl Future<Output = io::Result<()>> {
        self.read_open_at_with_timings(id, offset, buffer, None)
    }

    fn read_open_at_with_timings(
        &self,
        id: ObjectId,
        offset: u64,
        buffer: &mut [u8],
        timings: Option<&mut ReadTimings>,
    ) -> impl Future<Output = io::Result<()>>;

    /// Alignment required to overwrite without a read-modify-write.
    fn shared_write_unit(&self) -> usize;

    /// An uncertain or cancelled overwrite must permanently fence the backend,
    /// even if another concurrently submitted operation subsequently succeeds.
    fn write_open_at(
        &self,
        id: ObjectId,
        offset: u64,
        buffer: &[u8],
    ) -> impl Future<Output = io::Result<()>>;
}

/// One exclusively owned physical store.
///
/// Operations retain their borrowed buffers until their futures complete. A
/// backend may complete inline or arrange completion on its owning reactor;
/// callers must drive that reactor while awaiting asynchronous implementations.
///
/// Mutations are not durable until a successful barrier. An uncertain mutation
/// or barrier failure fences the store until it is reopened and recovered by
/// the caller. Dropping a pending mutation future is also an uncertain outcome;
/// the caller must not resume service without recovery.
pub trait StorageBackendOps {
    fn is_fenced(&self) -> bool {
        false
    }

    /// Reject known object-ID collisions and configured object-budget exhaustion
    /// without mutation. Success cannot guarantee that physical creation will succeed.
    fn check_create_object(&self, id: ObjectId) -> io::Result<()>;

    /// Create an empty object, rejecting an existing ID without overwriting it.
    fn create_object(&mut self, id: ObjectId) -> impl Future<Output = io::Result<()>>;

    /// Open an existing object. Absence is `ErrorKind::NotFound`, not success.
    fn open_object(&mut self, id: ObjectId) -> impl Future<Output = io::Result<()>>;

    fn capacity(&mut self, id: ObjectId) -> impl Future<Output = io::Result<u64>>;

    /// Grow physical capacity without shrinking it or publishing logical pages.
    fn ensure_capacity(&mut self, id: ObjectId, bytes: u64)
    -> impl Future<Output = io::Result<()>>;

    /// Read exactly the supplied range, rejecting overflow and short I/O.
    fn read_at(
        &mut self,
        id: ObjectId,
        offset: u64,
        buffer: &mut [u8],
    ) -> impl Future<Output = io::Result<()>>;

    /// Write exactly the supplied range within previously allocated capacity.
    fn write_at(
        &mut self,
        id: ObjectId,
        offset: u64,
        buffer: &[u8],
    ) -> impl Future<Output = io::Result<()>>;

    /// Persist prior mutations, object metadata, and namespace changes.
    fn barrier(&mut self) -> impl Future<Output = io::Result<()>>;

    /// Persist the contents and capacity of an already durably named object
    /// during growth. Other dirty objects still owe a store-wide barrier.
    fn growth_barrier(&mut self, _id: ObjectId) -> impl Future<Output = io::Result<()>> {
        self.barrier()
    }

    /// Release a handle, retaining the object. This is not a durability barrier.
    fn close_object(&mut self, id: ObjectId) -> impl Future<Output = io::Result<()>>;
}
