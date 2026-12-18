use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use crate::{ObjectId, PageIo, PreparedStorageBackend, SharedIoBackend, StorageBackendOps};
use pg_spd_protocol::StoreIdentity;
pub use pg_spd_protocol::{Fork, OperationMode, RelationId};
pub mod file_growth;

const METADATA: ObjectId = ObjectId(0);
const RECORD_BYTES: usize = 128;
const CHECKSUM_OFFSET: usize = RECORD_BYTES - 4;
const HEADER_MAGIC: &[u8; 8] = b"SPDSTR01";
const RECORD_MAGIC: &[u8; 8] = b"SPDJRN01";
const RESERVE: u8 = 1;
const ACTIVATE: u8 = 2;
const LENGTH: u8 = 3;
const DROP: u8 = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreConfig {
    pub cluster_id: u64,
    pub page_size: u32,
    pub max_relations: u32,
    pub journal_records: u32,
}

impl StoreConfig {
    fn validate(self) -> io::Result<()> {
        StoreIdentity {
            cluster_id: self.cluster_id,
            page_size: self.page_size,
        }
        .validate()?;
        if self.max_relations == 0 || self.journal_records < 2 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "store requires a cluster ID, a power-of-two 1-32 KiB page size, relations, and at least two journal records",
            ));
        }
        Ok(())
    }

    fn journal_bytes(self) -> u64 {
        (u64::from(self.journal_records) + 1) * RECORD_BYTES as u64
    }
}

#[derive(Clone, Copy)]
enum RelationState {
    Reserved(ObjectId),
    Live { object: ObjectId, blocks: u32 },
    Tombstone,
}

#[derive(Clone, Copy)]
struct Record {
    operation: u8,
    relation: RelationId,
    object: ObjectId,
    blocks: u32,
}

#[derive(Clone, Copy)]
enum JournalBarrier {
    Store,
    Growth,
}

pub struct PageStore<B> {
    backend: B,
    config: StoreConfig,
    relations: BTreeMap<RelationId, RelationState>,
    records: u32,
    next_object: u64,
    pending: Option<RelationId>,
    failed: bool,
    in_flight: BTreeMap<RelationId, InFlight>,
    next_io: u64,
}

struct InFlight {
    sequence: u64,
    abandoned: Arc<AtomicBool>,
}

pub struct IoTicket {
    relation: RelationId,
    sequence: u64,
    write: bool,
    result_bytes: usize,
    abandoned: Arc<AtomicBool>,
    accounted: bool,
}

impl Drop for IoTicket {
    fn drop(&mut self) {
        if !self.accounted {
            self.abandoned.store(true, Ordering::Release);
        }
    }
}

impl<B: StorageBackendOps> PageStore<B> {
    pub fn identity(&self) -> StoreIdentity {
        StoreIdentity {
            cluster_id: self.config.cluster_id,
            page_size: self.config.page_size,
        }
    }

    pub fn is_fenced(&self) -> bool {
        self.failed
            || self.backend.is_fenced()
            || self
                .in_flight
                .values()
                .any(|io| io.abandoned.load(Ordering::Acquire))
    }

    pub fn fence(&mut self) {
        self.failed = true;
    }

    pub fn has_pending_io(&self, relation: RelationId) -> bool {
        self.in_flight.contains_key(&relation)
    }

    fn require_idle(&self) -> io::Result<()> {
        self.check_healthy()?;
        if !self.in_flight.is_empty() {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "operation must drain outstanding page I/O",
            ));
        }
        Ok(())
    }

    /// Initialize a fresh backend. Never use initialization as an open fallback.
    pub async fn initialize(mut backend: B, config: StoreConfig) -> io::Result<Self> {
        config.validate()?;
        backend.create_object(METADATA).await?;
        backend
            .ensure_capacity(METADATA, config.journal_bytes())
            .await?;
        zero_bytes(&mut backend, METADATA, 0, config.journal_bytes()).await?;
        backend.barrier().await?;
        backend.write_at(METADATA, 0, &header(config)).await?;
        backend.barrier().await?;
        Ok(Self::empty(backend, config))
    }

    /// Replay authoritative metadata and finish an interrupted create before
    /// accepting requests. Invalid/torn metadata is an error, not a reset.
    pub async fn open(mut backend: B, config: StoreConfig) -> io::Result<Self> {
        config.validate()?;
        backend.open_object(METADATA).await?;
        if backend.capacity(METADATA).await? < config.journal_bytes() {
            return Err(corruption("metadata object is shorter than its journal"));
        }
        let mut bytes = [0; RECORD_BYTES];
        backend.read_at(METADATA, 0, &mut bytes).await?;
        if bytes != header(config) {
            return Err(corruption(
                "store header is corrupt or configuration differs",
            ));
        }
        let mut store = Self::empty(backend, config);
        let mut at_end = false;
        for index in 0..config.journal_records {
            let sequence = u64::from(index) + 1;
            store
                .backend
                .read_at(METADATA, sequence * RECORD_BYTES as u64, &mut bytes)
                .await?;
            if bytes == [0; RECORD_BYTES] {
                at_end = true;
                continue;
            }
            if at_end {
                return Err(corruption("journal contains a record after an empty slot"));
            }
            let record = decode_record(&bytes, sequence)?;
            store.apply(record)?;
            store.records += 1;
        }
        for state in store.relations.values() {
            if let RelationState::Live { object, blocks } = *state {
                match store.backend.open_object(object).await {
                    Err(error) if error.kind() == ErrorKind::NotFound => {
                        return Err(corruption("live relation's physical object is missing"));
                    }
                    result => result?,
                }
                if store.backend.capacity(object).await? < store.byte_offset(blocks) {
                    return Err(corruption("live relation exceeds its physical capacity"));
                }
            }
        }
        if let Some(relation) = store.pending {
            store.failed = true;
            store.finish_create(relation).await?;
        }
        // A fully written but unacknowledged record can be visible on reopen.
        // Make its replayed state durable before an idempotent retry can succeed.
        store.backend.barrier().await?;
        store.failed = false;
        Ok(store)
    }

    fn empty(backend: B, config: StoreConfig) -> Self {
        Self {
            backend,
            config,
            relations: BTreeMap::new(),
            records: 0,
            next_object: 1,
            pending: None,
            failed: false,
            in_flight: BTreeMap::new(),
            next_io: 1,
        }
    }

    fn check_healthy(&self) -> io::Result<()> {
        if self.is_fenced() {
            return Err(io::Error::other(
                "page store is fenced after an uncertain or cancelled mutation; reopen for recovery",
            ));
        }
        Ok(())
    }

    fn check_relation(&self, relation: RelationId) -> io::Result<()> {
        self.check_healthy()?;
        relation.validate()
    }

    fn live(&self, relation: RelationId) -> io::Result<(ObjectId, u32)> {
        self.check_relation(relation)?;
        match self.relations.get(&relation) {
            Some(RelationState::Live { object, blocks }) => Ok((*object, *blocks)),
            _ => Err(io::Error::new(ErrorKind::NotFound, "relation is not live")),
        }
    }

    fn reserve_slots(&self, count: u32) -> io::Result<()> {
        if self
            .records
            .checked_add(count)
            .is_none_or(|records| records > self.config.journal_records)
        {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "metadata journal is full; reclamation is not implemented",
            ));
        }
        Ok(())
    }

    fn admit_identity(&self, relation: RelationId) -> io::Result<()> {
        if !self.relations.contains_key(&relation)
            && self.relations.len() >= self.config.max_relations as usize
        {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "relation limit includes retained tombstones",
            ));
        }
        Ok(())
    }

    pub fn exists(&self, relation: RelationId) -> io::Result<bool> {
        self.check_relation(relation)?;
        Ok(matches!(
            self.relations.get(&relation),
            Some(RelationState::Live { .. })
        ))
    }

    pub fn nblocks(&self, relation: RelationId) -> io::Result<u32> {
        Ok(self.live(relation)?.1)
    }

    pub async fn create(&mut self, relation: RelationId, mode: OperationMode) -> io::Result<()> {
        self.require_idle()?;
        self.check_relation(relation)?;
        if let Some(state) = self.relations.get(&relation) {
            if mode == OperationMode::Normal {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    "relation identity is occupied, including retained tombstones",
                ));
            }
            if matches!(state, RelationState::Live { .. }) {
                return Ok(());
            }
        }
        self.admit_identity(relation)?;
        self.reserve_slots(2)?;
        self.backend
            .check_create_object(ObjectId(self.next_object))?;
        self.failed = true;
        self.append(
            Record {
                operation: RESERVE,
                relation,
                object: ObjectId(self.next_object),
                blocks: 0,
            },
            JournalBarrier::Store,
        )
        .await?;
        self.finish_create(relation).await?;
        self.failed = false;
        Ok(())
    }

    async fn finish_create(&mut self, relation: RelationId) -> io::Result<()> {
        self.reserve_slots(1)?;
        let Some(RelationState::Reserved(object)) = self.relations.get(&relation).copied() else {
            return Err(corruption("create lacks a reserved object"));
        };
        match self.backend.open_object(object).await {
            Ok(()) => {
                if self.backend.capacity(object).await? != 0 {
                    return Err(corruption("reserved object unexpectedly contains capacity"));
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.backend.create_object(object).await?;
            }
            Err(error) => return Err(error),
        }
        self.backend.barrier().await?;
        self.append(
            Record {
                operation: ACTIVATE,
                relation,
                object,
                blocks: 0,
            },
            JournalBarrier::Store,
        )
        .await
    }

    pub async fn drop_relation(
        &mut self,
        relation: RelationId,
        mode: OperationMode,
    ) -> io::Result<()> {
        self.require_idle()?;
        self.check_relation(relation)?;
        match self.relations.get(&relation) {
            Some(RelationState::Tombstone) => return Ok(()),
            None if mode == OperationMode::Normal => {
                return Err(io::Error::new(ErrorKind::NotFound, "relation is absent"));
            }
            _ => {}
        }
        self.admit_identity(relation)?;
        self.reserve_slots(1)?;
        self.failed = true;
        self.append(
            Record {
                operation: DROP,
                relation,
                object: METADATA,
                blocks: 0,
            },
            JournalBarrier::Store,
        )
        .await?;
        self.failed = false;
        Ok(())
    }

    pub async fn read_pages(
        &mut self,
        relation: RelationId,
        block: u32,
        buffer: &mut [u8],
    ) -> io::Result<()> {
        self.require_idle()?;
        let object = self.existing_range(relation, block, buffer.len())?;
        self.backend
            .read_at(object, self.byte_offset(block), buffer)
            .await
    }

    pub async fn write_pages(
        &mut self,
        relation: RelationId,
        block: u32,
        buffer: &[u8],
    ) -> io::Result<()> {
        self.write_pages_buffered(relation, block, buffer).await?;
        self.sync().await
    }

    /// Overwrite existing pages without a durability barrier. The caller owes a successful sync.
    pub async fn write_pages_buffered(
        &mut self,
        relation: RelationId,
        block: u32,
        buffer: &[u8],
    ) -> io::Result<()> {
        self.require_idle()?;
        let object = self.existing_range(relation, block, buffer.len())?;
        self.failed = true;
        self.backend
            .write_at(object, self.byte_offset(block), buffer)
            .await?;
        self.failed = false;
        Ok(())
    }

    pub async fn extend(
        &mut self,
        relation: RelationId,
        block: u32,
        pages: &[u8],
    ) -> io::Result<()> {
        let count = self.page_count(pages.len())?;
        self.grow(relation, block, count, Some(pages)).await
    }

    pub async fn zero_extend(
        &mut self,
        relation: RelationId,
        block: u32,
        count: u32,
    ) -> io::Result<()> {
        self.grow(relation, block, count, None).await
    }

    async fn grow(
        &mut self,
        relation: RelationId,
        block: u32,
        count: u32,
        pages: Option<&[u8]>,
    ) -> io::Result<()> {
        self.require_idle()?;
        let (object, old_blocks) = self.live(relation)?;
        let end = block
            .checked_add(count)
            .filter(|_| count > 0 && block >= old_blocks)
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidInput,
                    "growth must start at or beyond EOF with a nonempty, nonoverflowing range",
                )
            })?;
        self.reserve_slots(1)?;
        self.failed = true;
        self.backend
            .ensure_capacity(object, self.byte_offset(end))
            .await?;
        let zero_end = if pages.is_some() { block } else { end };
        zero_bytes(
            &mut self.backend,
            object,
            u64::from(old_blocks) * u64::from(self.config.page_size),
            u64::from(zero_end) * u64::from(self.config.page_size),
        )
        .await?;
        if let Some(pages) = pages {
            self.backend
                .write_at(object, self.byte_offset(block), pages)
                .await?;
        }
        self.backend.growth_barrier(object).await?;
        self.append(
            Record {
                operation: LENGTH,
                relation,
                object,
                blocks: end,
            },
            JournalBarrier::Growth,
        )
        .await?;
        self.failed = false;
        Ok(())
    }

    pub async fn truncate(&mut self, relation: RelationId, blocks: u32) -> io::Result<()> {
        self.require_idle()?;
        let (object, old_blocks) = self.live(relation)?;
        if blocks > old_blocks {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "truncate cannot grow EOF",
            ));
        }
        if blocks == old_blocks {
            return Ok(());
        }
        self.reserve_slots(1)?;
        self.failed = true;
        self.append(
            Record {
                operation: LENGTH,
                relation,
                object,
                blocks,
            },
            JournalBarrier::Store,
        )
        .await?;
        self.failed = false;
        Ok(())
    }

    pub async fn sync(&mut self) -> io::Result<()> {
        self.require_idle()?;
        self.failed = true;
        self.backend.barrier().await?;
        self.failed = false;
        Ok(())
    }
}

impl<B: SharedIoBackend> PageStore<B> {
    pub fn supports_shared_writes(&self) -> bool {
        (self.config.page_size as usize).is_multiple_of(self.backend.shared_write_unit())
    }

    /// The scheduler must exclude overlapping writes for the whole request.
    pub async fn read_pages_shared(
        &self,
        relation: RelationId,
        block: u32,
        buffer: &mut [u8],
    ) -> io::Result<()> {
        self.require_idle()?;
        let object = self.existing_range(relation, block, buffer.len())?;
        self.backend
            .read_open_at(object, self.byte_offset(block), buffer)
            .await
    }

    /// The scheduler must exclude overlapping reads and writes for the whole
    /// request. Completion promises visibility, not durability.
    pub async fn write_pages_buffered_shared(
        &self,
        relation: RelationId,
        block: u32,
        buffer: &[u8],
    ) -> io::Result<()> {
        self.require_idle()?;
        let object = self.existing_range(relation, block, buffer.len())?;
        self.backend
            .write_open_at(object, self.byte_offset(block), buffer)
            .await
    }

    /// Submission is not completion. Exclude conflicting access until the
    /// returned future finishes, and drain all submissions before a barrier.
    pub fn submit_buffered_page(
        &self,
        relation: RelationId,
        block: u32,
        page: &[u8],
    ) -> io::Result<impl Future<Output = io::Result<()>>> {
        self.require_idle()?;
        if page.len() != self.config.page_size as usize {
            return Err(io::Error::new(ErrorKind::InvalidInput, "expected one page"));
        }
        let object = self.existing_range(relation, block, page.len())?;
        self.backend
            .submit_page_write(object, self.byte_offset(block), page)
    }
}

impl<B: PreparedStorageBackend> PageStore<B> {
    pub fn prepare_io(
        &mut self,
        relation: RelationId,
        block: u32,
        operation: PageIo,
    ) -> io::Result<(IoTicket, B::Io)> {
        let object = self.existing_range(relation, block, operation.bytes())?;
        if self.has_pending_io(relation) {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "relation fork already has outstanding I/O",
            ));
        }
        let sequence = self.next_io;
        let next = sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("I/O sequence exhausted"))?;
        let write = operation.is_write();
        let result_bytes = if write { 0 } else { operation.bytes() };
        let io = self
            .backend
            .prepare_io(object, self.byte_offset(block), operation)?;
        let abandoned = Arc::new(AtomicBool::new(false));
        self.next_io = next;
        self.in_flight.insert(
            relation,
            InFlight {
                sequence,
                abandoned: abandoned.clone(),
            },
        );
        Ok((
            IoTicket {
                relation,
                sequence,
                write,
                result_bytes,
                abandoned,
                accounted: false,
            },
            io,
        ))
    }

    pub fn complete_io(
        &mut self,
        mut ticket: IoTicket,
        result: io::Result<Vec<u8>>,
    ) -> io::Result<Vec<u8>> {
        if self.in_flight.get(&ticket.relation).is_none_or(|io| {
            io.sequence != ticket.sequence || !Arc::ptr_eq(&io.abandoned, &ticket.abandoned)
        }) {
            self.fence();
            return Err(io::Error::other(
                "I/O completion does not match this store's pending operation",
            ));
        }
        ticket.accounted = true;
        self.in_flight.remove(&ticket.relation);
        if ticket.write && result.is_err() {
            self.fence();
        }
        if result
            .as_ref()
            .is_ok_and(|bytes| bytes.len() != ticket.result_bytes)
        {
            self.fence();
            return Err(io::Error::other("I/O completion has an invalid byte count"));
        }
        let bytes = result?;
        if self.is_fenced() {
            return Err(io::Error::other(
                "page store is fenced; completion outcome requires recovery",
            ));
        }
        Ok(bytes)
    }
}

impl<B: StorageBackendOps> PageStore<B> {
    fn byte_offset(&self, blocks: u32) -> u64 {
        u64::from(blocks) * u64::from(self.config.page_size)
    }

    fn page_count(&self, bytes: usize) -> io::Result<u32> {
        let page_size = self.config.page_size as usize;
        if bytes == 0 || !bytes.is_multiple_of(page_size) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "I/O must contain a nonempty number of whole pages",
            ));
        }
        u32::try_from(bytes / page_size)
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "page count overflow"))
    }

    fn existing_range(
        &self,
        relation: RelationId,
        block: u32,
        bytes: usize,
    ) -> io::Result<ObjectId> {
        let (object, blocks) = self.live(relation)?;
        let count = self.page_count(bytes)?;
        if block.checked_add(count).is_none_or(|end| end > blocks) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "I/O exceeds logical EOF",
            ));
        }
        Ok(object)
    }

    async fn append(&mut self, record: Record, barrier: JournalBarrier) -> io::Result<()> {
        self.reserve_slots(1)?;
        let sequence = u64::from(self.records) + 1;
        self.backend
            .write_at(
                METADATA,
                sequence * RECORD_BYTES as u64,
                &encode_record(record, sequence),
            )
            .await?;
        match barrier {
            JournalBarrier::Store => self.backend.barrier().await?,
            JournalBarrier::Growth => self.backend.growth_barrier(METADATA).await?,
        }
        self.apply(record)?;
        self.records += 1;
        Ok(())
    }

    fn apply(&mut self, record: Record) -> io::Result<()> {
        if self
            .pending
            .is_some_and(|relation| record.operation != ACTIVATE || record.relation != relation)
        {
            return Err(corruption(
                "journal operation precedes pending create activation",
            ));
        }
        self.admit_identity(record.relation)
            .map_err(|_| corruption("journal exceeds relation limit"))?;
        let prior = self.relations.get(&record.relation).copied();
        let state = match (record.operation, prior) {
            (RESERVE, None | Some(RelationState::Tombstone))
                if record.object.0 == self.next_object && record.blocks == 0 =>
            {
                self.next_object = self
                    .next_object
                    .checked_add(1)
                    .ok_or_else(|| corruption("object identity overflow"))?;
                self.pending = Some(record.relation);
                RelationState::Reserved(record.object)
            }
            (ACTIVATE, Some(RelationState::Reserved(object)))
                if record.object == object && record.blocks == 0 =>
            {
                self.pending = None;
                RelationState::Live { object, blocks: 0 }
            }
            (LENGTH, Some(RelationState::Live { object, .. })) if record.object == object => {
                RelationState::Live {
                    object,
                    blocks: record.blocks,
                }
            }
            (DROP, None | Some(RelationState::Live { .. }))
                if record.object == METADATA && record.blocks == 0 =>
            {
                RelationState::Tombstone
            }
            _ => return Err(corruption("invalid journal lifecycle transition")),
        };
        self.relations.insert(record.relation, state);
        Ok(())
    }
}

async fn zero_bytes(
    backend: &mut impl StorageBackendOps,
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

fn header(config: StoreConfig) -> [u8; RECORD_BYTES] {
    let mut bytes = [0; RECORD_BYTES];
    bytes[..8].copy_from_slice(HEADER_MAGIC);
    bytes[8..16].copy_from_slice(&config.cluster_id.to_le_bytes());
    bytes[16..20].copy_from_slice(&config.page_size.to_le_bytes());
    bytes[20..24].copy_from_slice(&config.max_relations.to_le_bytes());
    bytes[24..28].copy_from_slice(&config.journal_records.to_le_bytes());
    checksum(&mut bytes);
    bytes
}

fn encode_record(record: Record, sequence: u64) -> [u8; RECORD_BYTES] {
    let mut bytes = [0; RECORD_BYTES];
    bytes[..8].copy_from_slice(RECORD_MAGIC);
    bytes[8..16].copy_from_slice(&sequence.to_le_bytes());
    bytes[16] = record.operation;
    bytes[17] = record.relation.fork as u8;
    bytes[20..24].copy_from_slice(&record.relation.tablespace.to_le_bytes());
    bytes[24..28].copy_from_slice(&record.relation.database.to_le_bytes());
    bytes[28..32].copy_from_slice(&record.relation.relfilenumber.to_le_bytes());
    bytes[32..40].copy_from_slice(&record.object.0.to_le_bytes());
    bytes[40..44].copy_from_slice(&record.blocks.to_le_bytes());
    checksum(&mut bytes);
    bytes
}

fn decode_record(bytes: &[u8; RECORD_BYTES], sequence: u64) -> io::Result<Record> {
    if &bytes[..8] != RECORD_MAGIC
        || get_u64(bytes, 8) != sequence
        || crc32fast::hash(&bytes[..CHECKSUM_OFFSET]) != get_u32(bytes, CHECKSUM_OFFSET)
        || bytes[18..20] != [0; 2]
        || bytes[44..CHECKSUM_OFFSET].iter().any(|byte| *byte != 0)
    {
        return Err(corruption(
            "journal record is torn, corrupt, or out of sequence",
        ));
    }
    let relation = RelationId {
        tablespace: get_u32(bytes, 20),
        database: get_u32(bytes, 24),
        relfilenumber: get_u32(bytes, 28),
        fork: match bytes[17] {
            0 => Fork::Main,
            1 => Fork::FreeSpaceMap,
            2 => Fork::VisibilityMap,
            _ => return Err(corruption("unsupported relation fork in journal")),
        },
    };
    relation
        .validate()
        .map_err(|_| corruption("invalid relation identity in journal"))?;
    Ok(Record {
        operation: bytes[16],
        relation,
        object: ObjectId(get_u64(bytes, 32)),
        blocks: get_u32(bytes, 40),
    })
}

fn checksum(bytes: &mut [u8; RECORD_BYTES]) {
    let checksum = crc32fast::hash(&bytes[..CHECKSUM_OFFSET]);
    bytes[CHECKSUM_OFFSET..].copy_from_slice(&checksum.to_le_bytes());
}

fn get_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("fixed record layout"),
    )
}

fn get_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("fixed record layout"),
    )
}

fn corruption(message: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}
