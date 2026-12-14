//! Page storage independent of PostgreSQL, transport, and SPDK.
//!
//! The shared engine owns relation mapping, logical EOF, initialization, and
//! lifecycle metadata. Physical backends own capacity and durability barriers.

use std::{future::Future, io, ops::Range};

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

    /// Make a newly exposed range durable zeros before the store journals its
    /// EOF. The range starts at logical EOF; allocated bytes beyond it are not live.
    fn persist_zero_growth(
        &mut self,
        id: ObjectId,
        range: Range<u64>,
    ) -> impl Future<Output = io::Result<()>> {
        persist_zero_range(self, id, range)
    }

    /// Release a handle, retaining the object. This is not a durability barrier.
    fn close_object(&mut self, id: ObjectId) -> impl Future<Output = io::Result<()>>;
}

async fn persist_zero_range(
    backend: &mut (impl StorageBackendOps + ?Sized),
    id: ObjectId,
    range: Range<u64>,
) -> io::Result<()> {
    if range.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty zero-growth range",
        ));
    }
    zero_bytes(backend, id, range.start, range.end).await?;
    backend.growth_barrier(id).await
}

async fn zero_bytes(
    backend: &mut (impl StorageBackendOps + ?Sized),
    object: ObjectId,
    mut offset: u64,
    end: u64,
) -> io::Result<()> {
    let zeroes = [0; 8192];
    while offset < end {
        let count = (end - offset).min(zeroes.len() as u64) as usize;
        backend.write_at(object, offset, &zeroes[..count]).await?;
        offset += count as u64;
    }
    Ok(())
}
