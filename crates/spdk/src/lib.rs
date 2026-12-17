#![forbid(unsafe_code)]

//! Single-reactor physical storage. Logical EOF and recovery belong to `PageStore`.

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::CString,
    io::{self, ErrorKind},
};

use pg_spd_storage::{ObjectId, StorageBackendOps};
use spdk_io::{Bdev, BdevDesc, Blob, Blobstore, BufResult, DmaBuf, SpdkThread};

const BOUNCE: usize = 128 * 1024;
const COUNT: &std::ffi::CStr = c"pg_spd.slots";

// OCF initializes its request pools even if this process opens the plain AIO device.
pub const APP_MEM_MIB: i32 = if cfg!(feature = "ocf") { 1024 } else { 512 };

/// Optionally put a fresh 64 MiB RAM write-through cache in front of the core bdev.
pub fn cache_device<'a>(
    commands: &mut Vec<serde_json::Value>,
    core: &'a str,
    cached: bool,
) -> io::Result<&'a str> {
    if !cached {
        return Ok(core);
    }
    if !cfg!(feature = "ocf") {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "--ocf-wt requires the ocf Cargo feature and an OCF-enabled SPDK SDK",
        ));
    }
    commands.push(serde_json::json!({"method":"bdev_malloc_create","params":{
        "name":"CacheRam","block_size":4096,"num_blocks":16384}}));
    commands.push(serde_json::json!({"method":"bdev_ocf_create","params":{
        "name":"Wt","mode":"wt","cache_bdev_name":"CacheRam","core_bdev_name":core,"cache_line_size":4}}));
    Ok("Wt")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mount {
    FormatNew,
    Open,
}

/// Run on the current SPDK reactor. The backend cannot outlive the mount.
/// A teardown error requires ending the owner process before reopening.
///
/// The caller must exclusively own the bdev (including across processes) until
/// teardown. `FormatNew` is destructive: pass only a newly created disposable
/// device. Never use it as an open fallback.
pub async fn with_bdev<T>(
    name: &str,
    mode: Mount,
    slots: u32,
    run: impl AsyncFnOnce(SpdkBackend<'_>) -> io::Result<T>,
) -> io::Result<T> {
    if slots == 0 {
        return Err(invalid("at least one object slot is required"));
    }
    SpdkThread::get_current().ok_or(spdk_io::Error::NotInitialized)?;
    let bdev = Bdev::get_by_name(name)
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "SPDK bdev not found"))?;
    if !bdev.supports_flush() {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "bdev must support flush",
        ));
    }
    let desc = bdev.open(true)?;
    let tag = *b"pg_spd.objects.1";
    let mut blobs = match mode {
        Mount::FormatNew => Blobstore::format(name, tag, &device_event).await?,
        Mount::Open => Blobstore::load(name, tag, &device_event).await?,
    };
    let result = match SpdkBackend::mount(&mut blobs, desc, mode, slots).await {
        Ok(backend) => run(backend).await,
        Err(e) => Err(e),
    };
    match (result, blobs.unload().await) {
        (Err(op), Err(close)) => Err(io::Error::other(format!(
            "{op}; unloading SPDK also failed: {close}"
        ))),
        (_, Err(e)) => Err(e.into()),
        (result, Ok(())) => result,
    }
}

fn device_event() {
    eprintln!("unexpected bdev event; stopping exclusive SPDK storage owner");
    std::process::abort();
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}
fn corrupt(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}
fn key(slot: u32) -> CString {
    CString::new(format!("slot.{slot}")).expect("decimal slot key")
}

pub struct SpdkBackend<'a> {
    blobs: &'a mut Blobstore,
    desc: BdevDesc,
    catalog: u64,
    objects: BTreeMap<ObjectId, u64>,
    unused: Vec<(u32, u64)>,
    bounce: Option<DmaBuf>,
    fenced: bool,
}

enum Buffer<'a> {
    Read(&'a mut [u8]),
    Write(&'a [u8]),
}

impl<'a> SpdkBackend<'a> {
    async fn mount(
        blobs: &'a mut Blobstore,
        desc: BdevDesc,
        mode: Mount,
        slots: u32,
    ) -> io::Result<Self> {
        let unit = blobs.io_unit_size();
        if !unit.is_power_of_two()
            || !(BOUNCE as u64).is_multiple_of(unit)
            || blobs.cluster_size() == 0
            || !blobs.cluster_size().is_multiple_of(unit)
        {
            return Err(io::Error::new(
                ErrorKind::Unsupported,
                "unsupported Blobstore geometry",
            ));
        }
        let bounce = Some(DmaBuf::alloc_zeroed(BOUNCE, unit as usize)?);
        let mut unused = Vec::new();
        let mut objects = BTreeMap::new();
        let catalog = if mode == Mount::FormatNew {
            let catalog = blobs.create_blob().await?;
            blobs
                .open_blob(catalog)
                .await?
                .set_xattr(COUNT, &slots.to_le_bytes())?;
            // Pre-create empty, named slots at format time. Application create then
            // needs one metadata update, with no crash window for an orphan blob.
            for slot in 0..slots {
                let native = blobs.create_blob().await?;
                blobs
                    .open_blob(catalog)
                    .await?
                    .set_xattr(&key(slot), &native.to_le_bytes())?;
                unused.push((slot, native));
            }
            blobs.open_blob(catalog).await?.sync_metadata().await?;
            desc.flush().await?;
            blobs.set_super(catalog).await?;
            desc.flush().await?;
            catalog
        } else {
            let catalog = blobs.super_blob().await?;
            let blob = blobs.open_blob(catalog).await?;
            let attr = |name: &std::ffi::CStr| {
                blob.xattr(name)
                    .map_err(|e| io::Error::new(ErrorKind::InvalidData, e))
            };
            if attr(COUNT)? != slots.to_le_bytes() {
                return Err(corrupt("SPDK slot budget differs from formatted store"));
            }
            let mut seen = BTreeSet::from([catalog]);
            for slot in 0..slots {
                let record = attr(&key(slot))?;
                if record.len() != 8 && record.len() != 16 {
                    return Err(corrupt("invalid SPDK catalog record"));
                }
                let native = u64::from_le_bytes(record[..8].try_into().unwrap());
                if !seen.insert(native) {
                    return Err(corrupt("duplicate native blob ID"));
                }
                if record.len() == 8 {
                    unused.push((slot, native));
                } else {
                    let id = ObjectId(u64::from_le_bytes(record[8..].try_into().unwrap()));
                    if objects.insert(id, native).is_some() {
                        return Err(corrupt("duplicate physical object ID"));
                    }
                }
            }
            catalog
        };
        Ok(Self {
            blobs,
            desc,
            catalog,
            objects,
            unused,
            bounce,
            fenced: false,
        })
    }

    fn healthy(&self) -> io::Result<()> {
        if self.fenced {
            Err(io::Error::other(
                "SPDK backend is fenced; reopen and recover",
            ))
        } else {
            Ok(())
        }
    }
    fn lookup(&self, id: ObjectId) -> io::Result<u64> {
        self.healthy()?;
        self.objects
            .get(&id)
            .copied()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "unknown object ID"))
    }

    async fn blob(&mut self, native: u64) -> io::Result<Blob<'_>> {
        self.blobs.open_blob(native).await.map_err(|err| {
            let err = io::Error::from(err);
            if err.kind() == ErrorKind::NotFound {
                corrupt("catalog names a missing blob")
            } else {
                err
            }
        })
    }

    async fn capacity_of(&mut self, native: u64) -> io::Result<u64> {
        self.blob(native)
            .await?
            .num_clusters()?
            .checked_mul(self.blobs.cluster_size())
            .ok_or_else(|| corrupt("blob capacity overflow"))
    }

    async fn transfer(&mut self, id: ObjectId, offset: u64, mut buf: Buffer<'_>) -> io::Result<()> {
        let native = self.lookup(id)?;
        let len = match &buf {
            Buffer::Read(b) => b.len(),
            Buffer::Write(b) => b.len(),
        };
        let capacity = self.capacity_of(native).await?;
        if offset
            .checked_add(len as u64)
            .is_none_or(|end| end > capacity)
        {
            return Err(invalid("byte range exceeds blob capacity"));
        }
        let unit = self.blobs.io_unit_size() as usize;
        let mut bounce = match self.bounce.take() {
            Some(buf) => buf,
            None => DmaBuf::alloc_zeroed(BOUNCE, unit)?,
        };
        let mut copied = 0;
        while copied < len {
            let pos = offset + copied as u64;
            let start = (pos % unit as u64) as usize;
            let bytes = (BOUNCE - start).min(len - copied);
            let transfer_len = (start + bytes).next_multiple_of(unit);
            let aligned = pos - start as u64;
            if matches!(buf, Buffer::Read(_)) || transfer_len != bytes {
                let BufResult(result, range) = self
                    .blob(native)
                    .await?
                    .read_at(bounce.slice(..transfer_len), aligned)
                    .await;
                bounce = range.into_inner();
                if let Err(e) = result {
                    self.bounce = Some(bounce);
                    return Err(e.into());
                }
            }
            let slice = &mut bounce.as_mut_slice()[start..start + bytes];
            match &mut buf {
                Buffer::Read(out) => out[copied..copied + bytes].copy_from_slice(slice),
                Buffer::Write(input) => {
                    slice.copy_from_slice(&input[copied..copied + bytes]);
                    // Keep the fence set across later chunks, including a failed tail read.
                    self.fenced = true;
                    let BufResult(result, range) = self
                        .blob(native)
                        .await?
                        .write_at(bounce.slice(..transfer_len), aligned)
                        .await;
                    result?;
                    bounce = range.into_inner();
                }
            }
            copied += bytes;
        }
        self.bounce = Some(bounce);
        self.fenced = false;
        Ok(())
    }
}

impl StorageBackendOps for SpdkBackend<'_> {
    fn is_fenced(&self) -> bool {
        self.fenced
    }

    fn check_create_object(&self, id: ObjectId) -> io::Result<()> {
        self.healthy()?;
        if self.objects.contains_key(&id) {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "object already exists",
            ));
        }
        if self.unused.is_empty() {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "no unused object slots",
            ));
        }
        Ok(())
    }
    async fn create_object(&mut self, id: ObjectId) -> io::Result<()> {
        self.check_create_object(id)?;
        let &(slot, native) = self.unused.last().expect("checked slot budget");
        self.fenced = true;
        if self.capacity_of(native).await? != 0 {
            return Err(corrupt("unused slot has allocated data"));
        }
        let mut record = [0; 16];
        record[..8].copy_from_slice(&native.to_le_bytes());
        record[8..].copy_from_slice(&id.0.to_le_bytes());
        let mut catalog = self.blobs.open_blob(self.catalog).await?;
        catalog.set_xattr(&key(slot), &record)?;
        catalog.sync_metadata().await?;
        self.desc.flush().await?;
        self.unused.pop();
        self.objects.insert(id, native);
        self.fenced = false;
        Ok(())
    }
    async fn open_object(&mut self, id: ObjectId) -> io::Result<()> {
        self.capacity(id).await.map(|_| ())
    }
    async fn capacity(&mut self, id: ObjectId) -> io::Result<u64> {
        self.capacity_of(self.lookup(id)?).await
    }
    async fn ensure_capacity(&mut self, id: ObjectId, bytes: u64) -> io::Result<()> {
        let native = self.lookup(id)?;
        let cluster = self.blobs.cluster_size();
        let old = self.capacity_of(native).await?;
        if bytes <= old {
            return Ok(());
        }
        let count = bytes.div_ceil(cluster);
        count
            .checked_mul(cluster)
            .ok_or_else(|| invalid("rounded blob capacity overflows"))?;
        if count - old / cluster > self.blobs.free_clusters()? {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "insufficient free clusters",
            ));
        }
        self.fenced = true;
        let mut blob = self.blob(native).await?;
        blob.resize(count).await?;
        blob.sync_metadata().await?;
        self.fenced = false;
        Ok(())
    }
    async fn read_at(&mut self, id: ObjectId, offset: u64, data: &mut [u8]) -> io::Result<()> {
        self.transfer(id, offset, Buffer::Read(data)).await
    }
    async fn write_at(&mut self, id: ObjectId, offset: u64, data: &[u8]) -> io::Result<()> {
        self.transfer(id, offset, Buffer::Write(data)).await
    }
    async fn barrier(&mut self) -> io::Result<()> {
        self.healthy()?;
        self.fenced = true;
        self.desc.flush().await?;
        self.fenced = false;
        Ok(())
    }
    async fn close_object(&mut self, id: ObjectId) -> io::Result<()> {
        let native = self
            .objects
            .get(&id)
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "unknown object ID"))?;
        self.blobs
            .close_blob(*native)
            .await
            .map_err(io::Error::from)
            .inspect_err(|_| self.fenced = true)
    }
}
