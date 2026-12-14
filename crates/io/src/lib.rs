use std::{
    io::{self, ErrorKind},
    path::Path,
    sync::{Arc, atomic::AtomicBool},
};

use pg_spd_protocol::{Frame, Header, MAX_PAYLOAD_BYTES, Operation, Status, shm};
use pg_spd_storage::{
    file::{FileBackend, FileBackendOptions},
    store::{PageStore, StoreConfig},
};

mod coordinator;
pub mod profile;

const FILE_WORKERS: usize = 2;

pub fn file_runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        // File submission is capped separately; one extra slot is reserved for housekeeping.
        .max_blocking_threads(FILE_WORKERS + 1)
        .enable_all()
        .build()
}

#[derive(Clone, Copy)]
pub struct ServerOptions {
    pub max_clients: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            max_clients: shm::DEFAULT_MAX_CLIENTS,
        }
    }
}

pub const DEFAULT_STORE_MIB: u32 = 64;
const RECORDS_PER_MIB: u32 = 64;

pub fn store_config(cluster_id: u64) -> StoreConfig {
    StoreConfig {
        cluster_id,
        page_size: 8192,
        max_relations: 128,
        journal_records: DEFAULT_STORE_MIB * RECORDS_PER_MIB,
    }
}

pub fn file_options() -> FileBackendOptions {
    FileBackendOptions {
        allocation_unit: 32768,
        max_bytes: u64::from(DEFAULT_STORE_MIB) << 20,
        max_objects: 256,
    }
}

pub fn store_options(cluster_id: u64, mib: u32) -> io::Result<(StoreConfig, FileBackendOptions)> {
    if !(1..=512).contains(&mib) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "store capacity must be 1..512 MiB",
        ));
    }
    // The journal size is checked against the persistent header on every open.
    Ok((
        StoreConfig {
            journal_records: mib * RECORDS_PER_MIB,
            ..store_config(cluster_id)
        },
        FileBackendOptions {
            max_bytes: u64::from(mib) << 20,
            ..file_options()
        },
    ))
}

pub struct Server {
    store: PageStore<FileBackend>,
    transport: shm::Server,
    limit: usize,
    profile: Option<Arc<profile::Profile>>,
    growth_reads: bool,
}

impl Server {
    pub fn bind(
        store: PageStore<FileBackend>,
        ipc_directory: impl AsRef<Path>,
        options: ServerOptions,
    ) -> io::Result<Self> {
        Ok(Self {
            store,
            transport: shm::Server::create(ipc_directory, options.max_clients)?,
            limit: options.max_clients,
            profile: None,
            growth_reads: false,
        })
    }

    pub fn with_profile(mut self, profile: Arc<profile::Profile>) -> Self {
        self.profile = Some(profile);
        self
    }

    pub fn with_growth_reads(mut self) -> Self {
        self.growth_reads = true;
        self
    }

    pub fn run(self, stop: Arc<AtomicBool>) -> io::Result<()> {
        file_runtime()?.block_on(self.run_async(stop))
    }

    pub async fn run_async(self, stop: Arc<AtomicBool>) -> io::Result<()> {
        let mut coordinator = coordinator::Coordinator::new(self.store, self.transport, self.limit);
        coordinator.profile = self.profile;
        coordinator.growth_reads = self.growth_reads;
        coordinator.run(stop).await
    }
}

async fn dispatch(store: &mut PageStore<FileBackend>, frame: Frame) -> Frame {
    let request = frame.header;
    if store.is_fenced() {
        return Frame::error(
            request,
            Status::Fenced,
            "store requires controlled shutdown and recovery",
        );
    }
    match execute(store, frame).await {
        Ok((value, payload)) => Frame {
            header: request.response(Status::Ok, value, payload.len()),
            payload,
        },
        Err(error) => failure(request, &error, store.is_fenced()),
    }
}

fn failure(request: Header, error: &io::Error, fenced: bool) -> Frame {
    let status = if fenced {
        Status::Fenced
    } else {
        Status::from_error(error)
    };
    eprintln!(
        "pg_spd_io: {:?} request {}: {error}",
        request.operation, request.request_id
    );
    Frame::error(request, status, &error.to_string())
}

fn dispatch_control(store: &PageStore<FileBackend>, request: Header) -> Option<Frame> {
    let result = match request.operation {
        Operation::Hello | Operation::Ping => Ok(0),
        Operation::Exists => store
            .exists(request.relation.expect("validated relation operation"))
            .map(u32::from),
        Operation::Nblocks => {
            store.nblocks(request.relation.expect("validated relation operation"))
        }
        _ => return None,
    };
    Some(match result {
        Ok(value) => Frame {
            header: request.response(Status::Ok, value, 0),
            payload: vec![],
        },
        Err(error) => failure(request, &error, store.is_fenced()),
    })
}

fn validate_growth(store: &PageStore<FileBackend>, request: Header) -> io::Result<()> {
    let old_blocks = store.nblocks(request.relation.expect("validated growth"))?;
    let end = request
        .block
        .checked_add(request.count)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "growth overflow"))?;
    if u64::from(end.saturating_sub(old_blocks)) * u64::from(request.identity.page_size)
        > MAX_PAYLOAD_BYTES as u64
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "growth including its gap exceeds request limit",
        ));
    }
    Ok(())
}

async fn execute(store: &mut PageStore<FileBackend>, frame: Frame) -> io::Result<(u32, Vec<u8>)> {
    let request = frame.header;
    match request.operation {
        Operation::Sync | Operation::CheckpointSyncWithReads => {
            store.sync().await?;
            return Ok((0, vec![]));
        }
        Operation::Read | Operation::Write | Operation::BufferedWrite => {
            return Err(io::Error::other(
                "page I/O requires prepared submission and completion",
            ));
        }
        _ => {}
    }
    let relation = request.relation.expect("validated relation operation");
    if matches!(request.operation, Operation::Extend | Operation::ZeroExtend) {
        validate_growth(store, request)?;
    }
    let value = match request.operation {
        Operation::Create => {
            store.create(relation, request.mode).await?;
            0
        }
        Operation::Extend => {
            store
                .extend(relation, request.block, &frame.payload)
                .await?;
            0
        }
        Operation::ZeroExtend => {
            store
                .zero_extend(relation, request.block, request.count)
                .await?;
            0
        }
        Operation::Truncate => {
            store.truncate(relation, request.block).await?;
            0
        }
        Operation::Drop => {
            store.drop_relation(relation, request.mode).await?;
            0
        }
        Operation::Hello
        | Operation::Ping
        | Operation::Exists
        | Operation::Nblocks
        | Operation::Sync
        | Operation::CheckpointSyncWithReads
        | Operation::Read
        | Operation::Write
        | Operation::BufferedWrite => {
            unreachable!("inline control or handled operation")
        }
    };
    Ok((value, vec![]))
}
