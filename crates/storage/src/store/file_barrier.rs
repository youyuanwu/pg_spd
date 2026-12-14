//! A bounded view of stable pages while the file store grows a fork or syncs a checkpoint.

use super::*;
use crate::file::{
    FileBackend,
    growth_profile::{GrowthTimings, Probe},
};
use std::{fs::File, os::unix::fs::FileExt};

struct Scope {
    _lock: Arc<File>,
    physical_fence: Arc<AtomicBool>,
    failed: AtomicBool,
}

impl Scope {
    fn fenced(&self) -> bool {
        self.failed.load(Ordering::Acquire) || self.physical_fence.load(Ordering::Acquire)
    }
}

struct Owner {
    scope: Arc<Scope>,
    armed: bool,
}

impl Drop for Owner {
    fn drop(&mut self) {
        if self.armed {
            self.scope.failed.store(true, Ordering::Release);
        }
    }
}

pub struct BarrierReads {
    files: BTreeMap<RelationId, (Arc<File>, u32)>,
    page_size: u32,
    scope: Arc<Scope>,
}

pub struct BarrierRead {
    file: Arc<File>,
    scope: Arc<Scope>,
    offset: u64,
    bytes: usize,
}

pub enum BarrierOp {
    Grow {
        relation: RelationId,
        block: u32,
        count: u32,
        pages: Option<Vec<u8>>,
    },
    CheckpointSync,
}

pub struct FileBarrier {
    store: PageStore<FileBackend>,
    operation: BarrierOp,
    owner: Owner,
}

pub struct FinishedBarrier {
    store: PageStore<FileBackend>,
    owner: Owner,
}

impl PageStore<FileBackend> {
    /// Dirty file objects a successful store-wide Sync must cover (not the directory).
    pub fn dirty_objects(&self) -> usize {
        self.backend.dirty_objects()
    }

    /// Bracket one exclusively owned growth dispatch, including both durability barriers.
    pub fn start_growth_profile(&mut self, payload_block: Option<u32>) -> io::Result<()> {
        if self.backend.growth_probe.is_some() {
            return Err(io::Error::other("a growth profile is already active"));
        }
        self.backend.growth_probe = Some(Box::new(Probe {
            timings: GrowthTimings::default(),
            target: None,
            metadata: METADATA,
            payload_offset: payload_block.map(|block| self.byte_offset(block)),
        }));
        Ok(())
    }

    pub fn take_growth_profile(&mut self) -> Option<GrowthTimings> {
        self.backend.growth_probe.take().map(|p| p.timings)
    }

    pub fn into_readable_barrier(
        self,
        operation: BarrierOp,
    ) -> io::Result<(FileBarrier, BarrierReads)> {
        self.require_idle()?;
        let excluded = match &operation {
            BarrierOp::Grow { relation, .. } => Some(*relation),
            BarrierOp::CheckpointSync => None,
        };
        let (lock, physical_fence) = self.backend.barrier_read_handles();
        let scope = Arc::new(Scope {
            _lock: lock,
            physical_fence,
            failed: AtomicBool::new(false),
        });
        let files = self
            .relations
            .iter()
            .filter_map(|(&key, state)| match *state {
                RelationState::Live { object, blocks } if Some(key) != excluded => {
                    Some((key, (self.backend.cached_file(object)?, blocks)))
                }
                _ => None,
            })
            .collect();
        let reads = BarrierReads {
            files,
            page_size: self.config.page_size,
            scope: scope.clone(),
        };
        Ok((
            FileBarrier {
                store: self,
                operation,
                owner: Owner { scope, armed: true },
            },
            reads,
        ))
    }
}

impl FileBarrier {
    pub async fn run(mut self) -> (FinishedBarrier, io::Result<()>) {
        let result = if self.owner.scope.fenced() {
            Err(io::Error::other("barrier read scope fenced"))
        } else {
            match self.operation {
                BarrierOp::CheckpointSync => self.store.sync().await,
                BarrierOp::Grow {
                    relation,
                    block,
                    count,
                    pages: None,
                } => self.store.zero_extend(relation, block, count).await,
                BarrierOp::Grow {
                    count,
                    pages: Some(ref pages),
                    ..
                } if u64::from(count) * u64::from(self.store.config.page_size)
                    != pages.len() as u64 =>
                {
                    Err(io::Error::new(
                        ErrorKind::InvalidInput,
                        "growth count does not match payload",
                    ))
                }
                BarrierOp::Grow {
                    relation,
                    block,
                    pages: Some(pages),
                    ..
                } => self.store.extend(relation, block, &pages).await,
            }
        };
        if self.store.is_fenced() {
            self.owner.scope.failed.store(true, Ordering::Release);
        }
        (
            FinishedBarrier {
                store: self.store,
                owner: self.owner,
            },
            result,
        )
    }
}

impl BarrierReads {
    pub fn is_fenced(&self) -> bool {
        self.scope.fenced()
    }
    pub fn fence(&self) {
        self.scope.failed.store(true, Ordering::Release);
    }

    /// A miss is deferred to the authoritative store, including invalid ranges.
    pub fn prepare(&self, relation: RelationId, block: u32, count: u32) -> Option<BarrierRead> {
        let (file, blocks) = self.files.get(&relation)?;
        if count == 0 || block.checked_add(count)? > *blocks || self.is_fenced() {
            return None;
        }
        let bytes = u64::from(count) * u64::from(self.page_size);
        Some(BarrierRead {
            file: file.clone(),
            scope: self.scope.clone(),
            offset: u64::from(block) * u64::from(self.page_size),
            bytes: usize::try_from(bytes).ok()?,
        })
    }
}

impl BarrierRead {
    pub fn execute(self) -> io::Result<Vec<u8>> {
        if self.scope.fenced() {
            return Err(io::Error::other("barrier read scope fenced"));
        }
        let mut pages = vec![0; self.bytes];
        self.file.read_exact_at(&mut pages, self.offset)?;
        if self.scope.fenced() {
            return Err(io::Error::other("barrier read scope fenced"));
        }
        Ok(pages)
    }
}

impl FinishedBarrier {
    pub fn is_fenced(&self) -> bool {
        self.owner.scope.fenced()
    }

    pub fn resume(mut self, reads: BarrierReads) -> io::Result<PageStore<FileBackend>> {
        if !Arc::ptr_eq(&self.owner.scope, &reads.scope) || Arc::strong_count(&reads.scope) != 2 {
            return Err(io::Error::other(
                "cannot resume store with mismatched or outstanding barrier reads",
            ));
        }
        if self.is_fenced() {
            self.store.fence();
        }
        self.owner.armed = false;
        Ok(self.store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file::FileBackendOptions;

    #[test]
    fn prezero_hit_still_fences_on_journal_sync_error() -> io::Result<()> {
        futures_executor::block_on(async {
            let dir = tempfile::tempdir()?;
            let opts = FileBackendOptions {
                allocation_unit: 32768,
                max_bytes: 65536,
                max_objects: 2,
            };
            let config = StoreConfig {
                cluster_id: 1,
                page_size: 8192,
                max_relations: 1,
                journal_records: 8,
            };
            let backend = || {
                FileBackend::open(dir.path(), opts)
                    .map(|b| b.with_scoped_growth_sync().with_prezero_growth())
            };
            let rel = RelationId {
                tablespace: 8000,
                database: 1,
                relfilenumber: 2,
                fork: Fork::Main,
            };
            let mut store = PageStore::initialize(backend()?, config).await?;
            store.create(rel, OperationMode::Normal).await?;
            store.zero_extend(rel, 0, 1).await?;
            store.backend.inject_unsyncable_file(METADATA)?;
            assert!(store.zero_extend(rel, 1, 1).await.is_err());
            assert!(store.is_fenced());
            drop(store);
            let mut reopened = PageStore::open(backend()?, config).await?;
            assert_eq!(reopened.nblocks(rel)?, 1);
            reopened.zero_extend(rel, 1, 1).await?;
            let mut page = [255; 8192];
            reopened.read_pages(rel, 1, &mut page).await?;
            assert_eq!(page, [0; 8192]);
            Ok(())
        })
    }

    #[test]
    fn failed_checkpoint_fsync_fences_a_read_holding_a_valid_descriptor() -> io::Result<()> {
        futures_executor::block_on(async {
            let directory = tempfile::tempdir()?;
            let backend = FileBackend::open(
                directory.path(),
                FileBackendOptions {
                    allocation_unit: 8192,
                    max_bytes: 32768,
                    max_objects: 2,
                },
            )?;
            let mut store = PageStore::initialize(
                backend,
                StoreConfig {
                    cluster_id: 1,
                    page_size: 8192,
                    max_relations: 1,
                    journal_records: 8,
                },
            )
            .await?;
            let rel = RelationId {
                tablespace: 8000,
                database: 1,
                relfilenumber: 2,
                fork: Fork::Main,
            };
            store.create(rel, OperationMode::Normal).await?;
            store.zero_extend(rel, 0, 1).await?;
            let (ticket, write) = store.prepare_io(
                rel,
                0,
                PageIo::BufferedWrite {
                    pages: vec![37; 8192],
                },
            )?;
            store.complete_io(ticket, write.execute())?;
            let object = store.live(rel)?.0;
            let (mut barrier, reads) = store.into_readable_barrier(BarrierOp::CheckpointSync)?;
            let read = reads.prepare(rel, 0, 1).unwrap();
            barrier.store.backend.inject_unsyncable_file(object)?;
            let (done, result) = barrier.run().await;
            assert!(result.is_err());
            assert!(reads.is_fenced());
            assert!(read.execute().is_err());
            assert!(done.resume(reads)?.is_fenced());
            Ok(())
        })
    }
}
