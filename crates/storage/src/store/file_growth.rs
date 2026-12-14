//! A bounded view of other live forks while the authoritative file store grows one fork.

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

pub struct GrowthReads {
    files: BTreeMap<RelationId, (Arc<File>, u32)>,
    page_size: u32,
    scope: Arc<Scope>,
}

pub struct GrowthRead {
    file: Arc<File>,
    scope: Arc<Scope>,
    offset: u64,
    bytes: usize,
}

pub struct FileGrowth {
    store: PageStore<FileBackend>,
    relation: RelationId,
    owner: Owner,
}

pub struct FinishedGrowth {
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

    pub fn into_file_growth(self, relation: RelationId) -> io::Result<(FileGrowth, GrowthReads)> {
        self.require_idle()?;
        let (lock, physical_fence) = self.backend.growth_read_handles();
        let scope = Arc::new(Scope {
            _lock: lock,
            physical_fence,
            failed: AtomicBool::new(false),
        });
        let files = self
            .relations
            .iter()
            .filter_map(|(&key, state)| match *state {
                RelationState::Live { object, blocks } if key != relation => {
                    Some((key, (self.backend.cached_file(object)?, blocks)))
                }
                _ => None,
            })
            .collect();
        let reads = GrowthReads {
            files,
            page_size: self.config.page_size,
            scope: scope.clone(),
        };
        Ok((
            FileGrowth {
                store: self,
                relation,
                owner: Owner { scope, armed: true },
            },
            reads,
        ))
    }
}

impl FileGrowth {
    pub async fn run(
        mut self,
        block: u32,
        count: u32,
        pages: Option<&[u8]>,
    ) -> (FinishedGrowth, io::Result<()>) {
        let result = if self.owner.scope.fenced() {
            Err(io::Error::other("growth scope fenced"))
        } else if let Some(pages) = pages {
            if u64::from(count) * u64::from(self.store.config.page_size) != pages.len() as u64 {
                Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "growth count does not match payload",
                ))
            } else {
                self.store.extend(self.relation, block, pages).await
            }
        } else {
            self.store.zero_extend(self.relation, block, count).await
        };
        if self.store.is_fenced() {
            self.owner.scope.failed.store(true, Ordering::Release);
        }
        (
            FinishedGrowth {
                store: self.store,
                owner: self.owner,
            },
            result,
        )
    }
}

impl GrowthReads {
    pub fn is_fenced(&self) -> bool {
        self.scope.fenced()
    }
    pub fn fence(&self) {
        self.scope.failed.store(true, Ordering::Release);
    }

    /// A miss is deferred to the authoritative store, including invalid ranges.
    pub fn prepare(&self, relation: RelationId, block: u32, count: u32) -> Option<GrowthRead> {
        let (file, blocks) = self.files.get(&relation)?;
        if count == 0 || block.checked_add(count)? > *blocks || self.is_fenced() {
            return None;
        }
        let bytes = u64::from(count) * u64::from(self.page_size);
        Some(GrowthRead {
            file: file.clone(),
            scope: self.scope.clone(),
            offset: u64::from(block) * u64::from(self.page_size),
            bytes: usize::try_from(bytes).ok()?,
        })
    }
}

impl GrowthRead {
    pub fn execute(self) -> io::Result<Vec<u8>> {
        if self.scope.fenced() {
            return Err(io::Error::other("growth read scope fenced"));
        }
        let mut pages = vec![0; self.bytes];
        self.file.read_exact_at(&mut pages, self.offset)?;
        if self.scope.fenced() {
            return Err(io::Error::other("growth read scope fenced"));
        }
        Ok(pages)
    }
}

impl FinishedGrowth {
    pub fn is_fenced(&self) -> bool {
        self.owner.scope.fenced()
    }

    pub fn resume(mut self, reads: GrowthReads) -> io::Result<PageStore<FileBackend>> {
        if !Arc::ptr_eq(&self.owner.scope, &reads.scope) || Arc::strong_count(&reads.scope) != 2 {
            return Err(io::Error::other(
                "cannot resume store with mismatched or outstanding growth reads",
            ));
        }
        if self.is_fenced() {
            self.store.fence();
        }
        self.owner.armed = false;
        Ok(self.store)
    }
}
