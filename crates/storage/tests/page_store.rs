use std::{
    cell::RefCell,
    collections::BTreeMap,
    fs::{self, OpenOptions},
    future::Future,
    io::{self, ErrorKind},
    pin::pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use futures_executor::block_on;
use pg_spd_storage::store::file_barrier::BarrierOp;
use pg_spd_storage::{
    ObjectId, PageIo, StorageBackendOps,
    file::{FileBackend, FileBackendOptions},
    store::{Fork, OperationMode, PageStore, RelationId, StoreConfig},
};
use tempfile::tempdir;

const PAGE: usize = 8192;
const MAIN: RelationId = RelationId {
    tablespace: 8000,
    database: 100,
    relfilenumber: 200,
    fork: Fork::Main,
};
const OTHER: RelationId = RelationId {
    relfilenumber: 201,
    ..MAIN
};
const THIRD: RelationId = RelationId {
    relfilenumber: 202,
    ..MAIN
};

fn config() -> StoreConfig {
    StoreConfig {
        cluster_id: 12345,
        page_size: PAGE as u32,
        max_relations: 8,
        journal_records: 64,
    }
}

fn options() -> FileBackendOptions {
    FileBackendOptions {
        allocation_unit: 4 * PAGE as u64,
        max_bytes: 256 * PAGE as u64,
        max_objects: 32,
    }
}

fn assert_error<T>(result: io::Result<T>, expected: ErrorKind) {
    assert_eq!(result.err().expect("operation must fail").kind(), expected);
}

#[test]
fn prezero_publishes_only_requested_pages_and_never_reuses_stale_data() -> io::Result<()> {
    async fn grow(
        store: &mut PageStore<FileBackend>,
        at: u32,
    ) -> io::Result<pg_spd_storage::file::growth_profile::GrowthTimings> {
        store.start_growth_profile(None)?;
        store.zero_extend(MAIN, at, 1).await?;
        assert_eq!(store.nblocks(MAIN)?, at + 1);
        assert_error(
            store.read_pages(MAIN, at + 1, &mut [0; PAGE]).await,
            ErrorKind::InvalidInput,
        );
        let t = store.take_growth_profile().unwrap();
        assert_eq!(t.journal_barrier.journal.calls, 1);
        Ok(t)
    }
    block_on(async {
        let dir = tempdir()?;
        let backend = || {
            FileBackend::open(dir.path(), options())
                .map(|b| b.with_scoped_growth_sync().with_prezero_growth())
        };
        let mut store = PageStore::initialize(backend()?, config()).await?;
        store.create(MAIN, OperationMode::Normal).await?;
        let first = grow(&mut store, 0).await?;
        assert_eq!(
            (first.spare_zero_bytes, first.data_barrier.target.calls),
            (3 * PAGE as u64, 1)
        );
        let clean = grow(&mut store, 1).await?;
        assert_eq!(
            (
                clean.reused_zero_bytes,
                clean.zero_bytes,
                clean.data_barrier.total.calls
            ),
            (PAGE as u64, 0, 0)
        );
        let (ticket, job) = store.prepare_io(
            MAIN,
            0,
            PageIo::BufferedWrite {
                pages: vec![37; PAGE],
            },
        )?;
        store.complete_io(ticket, job.execute())?;
        let dirty = grow(&mut store, 2).await?;
        assert_eq!(
            (dirty.reused_zero_bytes, dirty.data_barrier.target.calls),
            (PAGE as u64, 1)
        );
        store.extend(MAIN, 3, &[91; PAGE]).await?;
        store.truncate(MAIN, 3).await?;
        assert_eq!(grow(&mut store, 3).await?.reused_zero_bytes, 0);
        let mut page = [255; PAGE];
        store.read_pages(MAIN, 3, &mut page).await?;
        assert_eq!(page, [0; PAGE]);
        grow(&mut store, 4).await?;
        drop(store);
        let mut store = PageStore::open(backend()?, config()).await?;
        assert_eq!(store.nblocks(MAIN)?, 5);
        assert_eq!(grow(&mut store, 5).await?.reused_zero_bytes, 0);
        store.read_pages(MAIN, 0, &mut page).await?;
        assert_eq!(page, [37; PAGE]);
        Ok(())
    })
}

#[test]
fn growth_profile_separates_allocation_hits_gap_writes_and_both_sync_sets() -> io::Result<()> {
    block_on(async {
        for scoped in [false, true] {
            let directory = tempdir()?;
            let backend = FileBackend::open(directory.path(), options())?;
            let mut store = PageStore::initialize(
                if scoped {
                    backend.with_scoped_growth_sync()
                } else {
                    backend
                },
                config(),
            )
            .await?;
            for relation in [MAIN, OTHER] {
                store.create(relation, OperationMode::Normal).await?;
                store.extend(relation, 0, &[11; PAGE]).await?;
            }
            let (ticket, job) = store.prepare_io(
                OTHER,
                0,
                PageIo::BufferedWrite {
                    pages: vec![37; PAGE],
                },
            )?;
            store.complete_io(ticket, job.execute())?;

            store.start_growth_profile(Some(4))?;
            let (growth, reads) = store.into_readable_barrier(BarrierOp::Grow {
                relation: MAIN,
                block: 4,
                count: 1,
                pages: Some(vec![29; PAGE]),
            })?;
            let (done, result) = growth.run().await;
            result?;
            let mut store = done.resume(reads)?;
            let t = store.take_growth_profile().expect("traced payload growth");
            assert_eq!((t.allocate.calls, t.allocated_bytes), (1, 4 * PAGE as u64));
            assert_eq!((t.zero_write.calls, t.zero_bytes), (3, 3 * PAGE as u64));
            assert_eq!((t.payload_write.calls, t.payload_bytes), (1, PAGE as u64));
            assert_eq!((t.journal_write.calls, t.journal_bytes), (1, 128));
            assert_eq!(
                (
                    t.data_barrier.target.calls,
                    t.data_barrier.other_objects.calls,
                    t.data_barrier.journal.calls
                ),
                (1, u64::from(!scoped), 0)
            );
            assert_eq!(
                (
                    t.journal_barrier.target.calls,
                    t.journal_barrier.other_objects.calls,
                    t.journal_barrier.journal.calls
                ),
                (0, 0, 1)
            );

            store.start_growth_profile(None)?;
            store.zero_extend(MAIN, 5, 1).await?;
            let t = store.take_growth_profile().expect("traced zero growth");
            assert_eq!((t.allocate.calls, t.allocated_bytes), (0, 0));
            assert_eq!((t.zero_bytes, t.payload_bytes), (PAGE as u64, 0));
            assert_eq!(
                (
                    t.data_barrier.other_objects.calls,
                    t.journal_barrier.journal.calls
                ),
                (0, 1)
            );
            assert_eq!(store.dirty_objects(), usize::from(scoped));
            store.sync().await?;
            assert_eq!(store.dirty_objects(), 0);
            drop(store);
            let mut store =
                PageStore::open(FileBackend::open(directory.path(), options())?, config()).await?;
            let mut page = [0; PAGE];
            for (relation, block, value) in
                [(MAIN, 3, 0), (MAIN, 4, 29), (MAIN, 5, 0), (OTHER, 0, 37)]
            {
                store.read_pages(relation, block, &mut page).await?;
                assert_eq!(page, [value; PAGE]);
            }
        }
        Ok(())
    })
}

#[test]
fn growth_read_leases_check_eof_and_fence_on_uncertain_growth_or_lost_owner() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config()).await?;
        for relation in [MAIN, OTHER] {
            store.create(relation, OperationMode::Normal).await?;
            store.extend(relation, 0, &[73; PAGE]).await?;
        }
        let grow = |count| BarrierOp::Grow {
            relation: MAIN,
            block: 1,
            count,
            pages: None,
        };
        let (growth, reads) = store.into_readable_barrier(grow(300))?;
        assert!(reads.prepare(MAIN, 0, 1).is_none());
        assert!(reads.prepare(OTHER, 1, 1).is_none());
        assert!(reads.prepare(OTHER, u32::MAX, 2).is_none());
        let outstanding = reads.prepare(OTHER, 0, 1).expect("committed page");
        let (done, result) = growth.run().await;
        assert_error(result, ErrorKind::StorageFull);
        assert!(reads.is_fenced());
        assert!(outstanding.execute().is_err());
        assert!(done.resume(reads)?.is_fenced());

        let store =
            PageStore::open(FileBackend::open(directory.path(), options())?, config()).await?;
        assert_eq!(store.nblocks(MAIN)?, 1);
        let (growth, reads) = store.into_readable_barrier(grow(1))?;
        let job = reads.prepare(OTHER, 0, 1).expect("live unrelated fork");
        drop(growth);
        assert!(job.execute().is_err());
        assert!(reads.is_fenced());
        drop(reads);

        let store =
            PageStore::open(FileBackend::open(directory.path(), options())?, config()).await?;
        let (growth, reads) = store.into_readable_barrier(grow(1))?;
        let job = reads.prepare(OTHER, 0, 1).unwrap();
        let (done, result) = growth.run().await;
        result?;
        assert!(
            done.resume(reads).is_err(),
            "must not reclaim with a live read lease"
        );
        assert!(job.execute().is_err());
        Ok(())
    })
}

async fn page_contract(store: &mut PageStore<impl StorageBackendOps>) -> io::Result<()> {
    for fork in [Fork::Main, Fork::FreeSpaceMap, Fork::VisibilityMap] {
        store
            .create(RelationId { fork, ..MAIN }, OperationMode::Normal)
            .await?;
    }
    assert_eq!(store.nblocks(MAIN)?, 0);
    store.extend(MAIN, 2, &[17; PAGE]).await?;
    assert_eq!(store.nblocks(MAIN)?, 3);
    let mut pages = vec![255; 3 * PAGE];
    store.read_pages(MAIN, 0, &mut pages).await?;
    assert_eq!(&pages[..2 * PAGE], vec![0; 2 * PAGE]);
    assert_eq!(&pages[2 * PAGE..], [17; PAGE]);

    store.write_pages(MAIN, 0, &[29; PAGE]).await?;
    assert_error(
        store.read_pages(MAIN, 3, &mut [0; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.write_pages(MAIN, 3, &[1; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.extend(MAIN, 0, &[1; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.write_pages(MAIN, 0, &[1]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        store.zero_extend(MAIN, u32::MAX, 1).await,
        ErrorKind::InvalidInput,
    );
    assert_error(store.zero_extend(MAIN, 3, 0).await, ErrorKind::InvalidInput);
    assert_error(store.truncate(MAIN, 4).await, ErrorKind::InvalidInput);

    store.zero_extend(MAIN, 3, 2).await?;
    store.write_pages(MAIN, 3, &[31; 2 * PAGE]).await?;
    store.truncate(MAIN, 1).await?;
    assert_error(
        store.read_pages(MAIN, 1, &mut [0; PAGE]).await,
        ErrorKind::InvalidInput,
    );
    store.zero_extend(MAIN, 1, 4).await?;
    let mut pages = vec![255; 5 * PAGE];
    store.read_pages(MAIN, 0, &mut pages).await?;
    assert_eq!(&pages[..PAGE], [29; PAGE]);
    assert_eq!(&pages[PAGE..], vec![0; 4 * PAGE]);
    assert_eq!(
        store.nblocks(RelationId {
            fork: Fork::FreeSpaceMap,
            ..MAIN
        })?,
        0
    );
    store
        .extend(
            RelationId {
                fork: Fork::VisibilityMap,
                ..MAIN
            },
            0,
            &[41; PAGE],
        )
        .await?;
    store.sync().await
}

#[test]
fn logical_eof_zeroing_and_fork_contents_survive_file_reopen() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config()).await?;
        page_contract(&mut store).await?;
        drop(store);

        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::open(backend, config()).await?;
        assert_eq!(store.nblocks(MAIN)?, 5);
        let mut pages = vec![255; 5 * PAGE];
        store.read_pages(MAIN, 0, &mut pages).await?;
        assert_eq!(&pages[..PAGE], [29; PAGE]);
        assert_eq!(&pages[PAGE..], vec![0; 4 * PAGE]);
        let mut page = [0; PAGE];
        store
            .read_pages(
                RelationId {
                    fork: Fork::VisibilityMap,
                    ..MAIN
                },
                0,
                &mut page,
            )
            .await?;
        assert_eq!(page, [41; PAGE]);
        Ok(())
    })
}

#[test]
fn prepared_io_separates_in_flight_work_from_failure_and_excludes_lifecycle() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config()).await?;
        for relation in [MAIN, OTHER] {
            store.create(relation, OperationMode::Normal).await?;
            store.zero_extend(relation, 0, 1).await?;
        }
        let (first, first_job) = store.prepare_io(
            MAIN,
            0,
            PageIo::Write {
                pages: vec![73; PAGE],
            },
        )?;
        let (second, second_job) = store.prepare_io(
            OTHER,
            0,
            PageIo::Write {
                pages: vec![79; PAGE],
            },
        )?;
        assert!(!store.is_fenced());
        assert_eq!(store.nblocks(MAIN)?, 1);
        assert_error(
            store.prepare_io(MAIN, 0, PageIo::Read { bytes: PAGE }),
            ErrorKind::WouldBlock,
        );
        assert_error(store.truncate(MAIN, 0).await, ErrorKind::WouldBlock);
        assert_error(
            store.drop_relation(MAIN, OperationMode::Normal).await,
            ErrorKind::WouldBlock,
        );
        assert_error(
            store.create(THIRD, OperationMode::Normal).await,
            ErrorKind::WouldBlock,
        );
        assert_error(store.zero_extend(OTHER, 1, 1).await, ErrorKind::WouldBlock);
        assert_error(store.sync().await, ErrorKind::WouldBlock);
        let (first_result, second_result) = std::thread::scope(|scope| {
            let first = scope.spawn(|| first_job.execute());
            let second = scope.spawn(|| second_job.execute());
            (
                first.join().expect("first worker"),
                second.join().expect("second worker"),
            )
        });
        store.complete_io(first, first_result)?;
        assert_error(store.sync().await, ErrorKind::WouldBlock);
        store.complete_io(second, second_result)?;
        store.truncate(MAIN, 0).await?;
        store.zero_extend(MAIN, 0, 1).await?;
        drop(store);

        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::open(backend, config()).await?;
        let mut page = [255; PAGE];
        store.read_pages(MAIN, 0, &mut page).await?;
        assert_eq!(page, [0; PAGE]);
        let (ticket, job) = store.prepare_io(OTHER, 0, PageIo::Read { bytes: PAGE })?;
        assert_eq!(store.complete_io(ticket, job.execute())?, [79; PAGE]);
        Ok(())
    })
}

#[test]
fn abandoned_or_failed_prepared_io_never_returns_the_store_to_service() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config()).await?;
        store.create(MAIN, OperationMode::Normal).await?;
        store.zero_extend(MAIN, 0, 1).await?;
        let (ticket, job) = store.prepare_io(
            MAIN,
            0,
            PageIo::Write {
                pages: vec![83; PAGE],
            },
        )?;
        drop(job);
        assert!(store.is_fenced());
        assert_error(
            store.complete_io(ticket, Err(io::Error::other("abandoned worker"))),
            ErrorKind::Other,
        );
        assert_error(store.nblocks(MAIN), ErrorKind::Other);
        drop(store);

        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::open(backend, config()).await?;
        let (ticket, job) = store.prepare_io(MAIN, 0, PageIo::Read { bytes: PAGE })?;
        drop(ticket);
        drop(job);
        assert!(
            store.is_fenced(),
            "unaccounted completion requires recovery even for a read"
        );
        assert_error(store.sync().await, ErrorKind::Other);
        drop(store);

        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::open(backend, config()).await?;
        let (ticket, job) = store.prepare_io(MAIN, 0, PageIo::Read { bytes: PAGE })?;
        fs::OpenOptions::new()
            .write(true)
            .open(directory.path().join("0000000000000001.object"))?
            .set_len(0)?;
        assert_error(
            store.complete_io(ticket, job.execute()),
            ErrorKind::UnexpectedEof,
        );
        assert!(
            !store.is_fenced(),
            "a completed read error is not an uncertain mutation"
        );
        store.drop_relation(MAIN, OperationMode::Normal).await?;
        Ok(())
    })
}

#[test]
fn tombstones_block_normal_reuse_but_redo_can_recreate_empty_relations() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let config = StoreConfig {
            max_relations: 2,
            ..config()
        };
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config).await?;
        store.create(MAIN, OperationMode::Normal).await?;
        store.extend(MAIN, 0, &[43; PAGE]).await?;
        assert_error(
            store.create(MAIN, OperationMode::Normal).await,
            ErrorKind::AlreadyExists,
        );
        store.create(MAIN, OperationMode::Redo).await?;
        assert_eq!(store.nblocks(MAIN)?, 1);
        store.drop_relation(MAIN, OperationMode::Normal).await?;
        store.drop_relation(MAIN, OperationMode::Normal).await?;
        assert!(!store.exists(MAIN)?);
        drop(store);

        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::open(backend, config).await?;
        assert_error(
            store.create(MAIN, OperationMode::Normal).await,
            ErrorKind::AlreadyExists,
        );
        store.create(MAIN, OperationMode::Redo).await?;
        assert_eq!(store.nblocks(MAIN)?, 0);
        store.zero_extend(MAIN, 0, 1).await?;
        let mut page = [255; PAGE];
        store.read_pages(MAIN, 0, &mut page).await?;
        assert_eq!(page, [0; PAGE]);
        assert_error(
            store.drop_relation(OTHER, OperationMode::Normal).await,
            ErrorKind::NotFound,
        );
        store.drop_relation(OTHER, OperationMode::Redo).await?;
        assert_error(
            store.create(OTHER, OperationMode::Normal).await,
            ErrorKind::AlreadyExists,
        );
        assert_error(
            store.create(THIRD, OperationMode::Normal).await,
            ErrorKind::StorageFull,
        );
        assert_eq!(store.nblocks(MAIN)?, 1);
        Ok(())
    })
}

#[test]
fn journal_exhaustion_does_not_change_logical_state() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let config = StoreConfig {
            journal_records: 3,
            ..config()
        };
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config).await?;
        store.create(MAIN, OperationMode::Normal).await?;
        store.extend(MAIN, 0, &[47; PAGE]).await?;
        assert_error(store.truncate(MAIN, 0).await, ErrorKind::StorageFull);
        assert_error(
            store.create(OTHER, OperationMode::Normal).await,
            ErrorKind::StorageFull,
        );
        assert_error(
            store.drop_relation(MAIN, OperationMode::Normal).await,
            ErrorKind::StorageFull,
        );
        assert_eq!(store.nblocks(MAIN)?, 1);
        store.write_pages(MAIN, 0, &[53; PAGE]).await?;
        drop(store);

        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::open(backend, config).await?;
        let mut page = [0; PAGE];
        store.read_pages(MAIN, 0, &mut page).await?;
        assert_eq!(page, [53; PAGE]);
        Ok(())
    })
}

#[test]
fn object_budget_rejection_does_not_reserve_or_prevent_reopen() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let options = FileBackendOptions {
            max_objects: 2,
            ..options()
        };
        let backend = FileBackend::open(directory.path(), options)?;
        let mut store = PageStore::initialize(backend, config()).await?;
        store.create(MAIN, OperationMode::Normal).await?;
        store.extend(MAIN, 0, &[89; PAGE]).await?;
        for _ in 0..config().journal_records {
            assert_error(
                store.create(OTHER, OperationMode::Normal).await,
                ErrorKind::StorageFull,
            );
            assert!(
                !store.is_fenced(),
                "predictable admission failure must not mutate metadata"
            );
        }
        drop(store);

        for _ in 0..2 {
            let backend = FileBackend::open(directory.path(), options)?;
            let mut store = PageStore::open(backend, config()).await?;
            let mut page = [0; PAGE];
            store.read_pages(MAIN, 0, &mut page).await?;
            assert_eq!(page, [89; PAGE]);
            assert!(!store.exists(OTHER)?);
        }
        let backend = FileBackend::open(directory.path(), options)?;
        let mut store = PageStore::open(backend, config()).await?;
        store.drop_relation(MAIN, OperationMode::Normal).await?;
        assert_error(
            store.create(MAIN, OperationMode::Redo).await,
            ErrorKind::StorageFull,
        );
        assert!(!store.is_fenced());
        drop(store);

        let backend = FileBackend::open(directory.path(), options)?;
        let store = PageStore::open(backend, config()).await?;
        assert!(!store.exists(MAIN)?);
        drop(store);
        let backend = FileBackend::open(
            directory.path(),
            FileBackendOptions {
                max_objects: 3,
                ..options
            },
        )?;
        let mut store = PageStore::open(backend, config()).await?;
        store.create(MAIN, OperationMode::Redo).await?;
        store.zero_extend(MAIN, 0, 1).await?;
        let mut page = [255; PAGE];
        store.read_pages(MAIN, 0, &mut page).await?;
        assert_eq!(page, [0; PAGE]);
        Ok(())
    })
}

#[test]
fn bad_metadata_configuration_and_missing_or_short_live_objects_fail_closed() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let backend = FileBackend::open(directory.path(), options())?;
        let mut store = PageStore::initialize(backend, config()).await?;
        store.create(MAIN, OperationMode::Normal).await?;
        store.extend(MAIN, 0, &[59; PAGE]).await?;
        drop(store);

        for config in [
            StoreConfig {
                cluster_id: 999,
                ..config()
            },
            StoreConfig {
                page_size: 4096,
                ..config()
            },
            StoreConfig {
                max_relations: 9,
                ..config()
            },
        ] {
            let backend = FileBackend::open(directory.path(), options())?;
            assert_error(
                PageStore::open(backend, config).await,
                ErrorKind::InvalidData,
            );
        }
        let path = directory.path().join("0000000000000000.object");
        let original = fs::read(&path)?;
        for offset in [0, 128 + 16, 3 * 128 + 80, 4 * 128 + 8] {
            let mut damaged = original.clone();
            damaged[offset] ^= 0x80;
            fs::write(&path, &damaged)?;
            let backend = FileBackend::open(directory.path(), options())?;
            assert_error(
                PageStore::open(backend, config()).await,
                ErrorKind::InvalidData,
            );
        }
        let mut gap = original.clone();
        gap[128..256].fill(0);
        fs::write(&path, gap)?;
        let backend = FileBackend::open(directory.path(), options())?;
        assert_error(
            PageStore::open(backend, config()).await,
            ErrorKind::InvalidData,
        );
        fs::write(&path, original)?;

        let data = directory.path().join("0000000000000001.object");
        let original = fs::read(&data)?;
        fs::remove_file(&data)?;
        let backend = FileBackend::open(directory.path(), options())?;
        assert_error(
            PageStore::open(backend, config()).await,
            ErrorKind::InvalidData,
        );
        fs::write(&data, original)?;
        OpenOptions::new()
            .write(true)
            .open(data)?
            .set_len(PAGE as u64 - 1)?;
        let backend = FileBackend::open(directory.path(), options())?;
        assert_error(
            PageStore::open(backend, config()).await,
            ErrorKind::InvalidData,
        );
        Ok(())
    })
}

#[derive(Default)]
struct ModelDisk {
    working: BTreeMap<ObjectId, Vec<u8>>,
    durable: BTreeMap<ObjectId, Vec<u8>>,
    steps: usize,
    fail_at: Option<usize>,
    pause_at: Option<usize>,
}

#[derive(Clone, Default)]
struct ModelControl(Rc<RefCell<ModelDisk>>);

impl ModelControl {
    fn crash(&self) -> ModelBackend {
        let mut disk = self.0.borrow_mut();
        disk.working = disk.durable.clone();
        disk.steps = 0;
        disk.fail_at = None;
        disk.pause_at = None;
        ModelBackend(self.clone())
    }

    fn arm(&self, fail_at: Option<usize>, pause_at: Option<usize>) {
        let mut disk = self.0.borrow_mut();
        disk.steps = 0;
        disk.fail_at = fail_at;
        disk.pause_at = pause_at;
    }
}

struct ModelBackend(ModelControl);

impl ModelBackend {
    async fn step(&mut self) -> io::Result<()> {
        let (fail, pause) = {
            let mut disk = self.0.0.borrow_mut();
            disk.steps += 1;
            (
                disk.fail_at == Some(disk.steps),
                disk.pause_at == Some(disk.steps),
            )
        };
        if pause {
            std::future::pending::<()>().await;
        }
        if fail {
            return Err(io::Error::other("injected crash boundary"));
        }
        Ok(())
    }
}

impl StorageBackendOps for ModelBackend {
    fn check_create_object(&self, id: ObjectId) -> io::Result<()> {
        if self.0.0.borrow().working.contains_key(&id) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        Ok(())
    }

    async fn create_object(&mut self, id: ObjectId) -> io::Result<()> {
        self.check_create_object(id)?;
        {
            let mut disk = self.0.0.borrow_mut();
            disk.working.insert(id, vec![]);
        }
        self.step().await
    }

    async fn open_object(&mut self, id: ObjectId) -> io::Result<()> {
        if self.0.0.borrow().working.contains_key(&id) {
            Ok(())
        } else {
            Err(ErrorKind::NotFound.into())
        }
    }

    async fn capacity(&mut self, id: ObjectId) -> io::Result<u64> {
        self.0
            .0
            .borrow()
            .working
            .get(&id)
            .map(|data| data.len() as u64)
            .ok_or_else(|| ErrorKind::NotFound.into())
    }

    async fn ensure_capacity(&mut self, id: ObjectId, bytes: u64) -> io::Result<()> {
        {
            let mut disk = self.0.0.borrow_mut();
            let data = disk.working.get_mut(&id).ok_or(ErrorKind::NotFound)?;
            let capacity = usize::try_from(bytes).unwrap().div_ceil(PAGE) * PAGE;
            if capacity > data.len() {
                // Deliberately unlike POSIX allocation: exposed capacity is dirty.
                data.resize(capacity, 0xa7);
            }
        }
        self.step().await
    }

    async fn read_at(&mut self, id: ObjectId, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        let disk = self.0.0.borrow();
        let data = disk.working.get(&id).ok_or(ErrorKind::NotFound)?;
        let offset = usize::try_from(offset).unwrap();
        let source = data
            .get(offset..offset + buffer.len())
            .ok_or(ErrorKind::UnexpectedEof)?;
        buffer.copy_from_slice(source);
        Ok(())
    }

    async fn write_at(&mut self, id: ObjectId, offset: u64, buffer: &[u8]) -> io::Result<()> {
        {
            let mut disk = self.0.0.borrow_mut();
            let data = disk.working.get_mut(&id).ok_or(ErrorKind::NotFound)?;
            let offset = usize::try_from(offset).unwrap();
            let target = data
                .get_mut(offset..offset + buffer.len())
                .ok_or(ErrorKind::InvalidInput)?;
            target.copy_from_slice(buffer);
        }
        self.step().await
    }

    async fn barrier(&mut self) -> io::Result<()> {
        {
            let mut disk = self.0.0.borrow_mut();
            disk.durable = disk.working.clone();
        }
        self.step().await
    }

    async fn growth_barrier(&mut self, id: ObjectId) -> io::Result<()> {
        {
            let mut disk = self.0.0.borrow_mut();
            let data = disk.working.get(&id).ok_or(ErrorKind::NotFound)?.clone();
            *disk.durable.get_mut(&id).ok_or(ErrorKind::NotFound)? = data;
        }
        self.step().await
    }

    async fn close_object(&mut self, id: ObjectId) -> io::Result<()> {
        self.open_object(id).await
    }
}

#[derive(Clone, Copy, Debug)]
enum Mutation {
    Create,
    Grow,
    Truncate,
    Drop,
    RedoCreate,
    Write,
}

async fn model_store(mutation: Mutation) -> io::Result<(ModelControl, PageStore<ModelBackend>)> {
    let control = ModelControl::default();
    let mut store = PageStore::initialize(ModelBackend(control.clone()), config()).await?;
    store.create(MAIN, OperationMode::Normal).await?;
    store.extend(MAIN, 0, &[61; 2 * PAGE]).await?;
    if matches!(mutation, Mutation::RedoCreate) {
        store.drop_relation(MAIN, OperationMode::Normal).await?;
    }
    control.arm(None, None);
    Ok((control, store))
}

async fn mutate(store: &mut PageStore<ModelBackend>, mutation: Mutation) -> io::Result<()> {
    match mutation {
        Mutation::Create => store.create(OTHER, OperationMode::Normal).await,
        Mutation::Grow => store.extend(MAIN, 3, &[67; PAGE]).await,
        Mutation::Truncate => store.truncate(MAIN, 1).await,
        Mutation::Drop => store.drop_relation(MAIN, OperationMode::Normal).await,
        Mutation::RedoCreate => store.create(MAIN, OperationMode::Redo).await,
        Mutation::Write => store.write_pages(MAIN, 0, &[71; PAGE]).await,
    }
}

async fn assert_recovered(
    store: &mut PageStore<ModelBackend>,
    mutation: Mutation,
) -> io::Result<()> {
    match mutation {
        Mutation::Create => {
            if store.exists(OTHER)? {
                assert_eq!(store.nblocks(OTHER)?, 0);
            } else {
                store.create(OTHER, OperationMode::Normal).await?;
            }
            let mut pages = [0; 2 * PAGE];
            store.read_pages(MAIN, 0, &mut pages).await?;
            assert_eq!(pages, [61; 2 * PAGE]);
        }
        Mutation::Grow => {
            let blocks = store.nblocks(MAIN)?;
            assert!([2, 4].contains(&blocks));
            let mut pages = vec![255; blocks as usize * PAGE];
            store.read_pages(MAIN, 0, &mut pages).await?;
            assert_eq!(&pages[..2 * PAGE], [61; 2 * PAGE]);
            if blocks == 4 {
                assert_eq!(&pages[2 * PAGE..3 * PAGE], [0; PAGE]);
                assert_eq!(&pages[3 * PAGE..], [67; PAGE]);
            }
        }
        Mutation::Truncate => {
            assert!([1, 2].contains(&store.nblocks(MAIN)?));
            let mut page = [0; PAGE];
            store.read_pages(MAIN, 0, &mut page).await?;
            assert_eq!(page, [61; PAGE]);
        }
        Mutation::Drop => {
            if store.exists(MAIN)? {
                let mut pages = [0; 2 * PAGE];
                store.read_pages(MAIN, 0, &mut pages).await?;
                assert_eq!(pages, [61; 2 * PAGE]);
            }
        }
        Mutation::RedoCreate => {
            store.create(MAIN, OperationMode::Redo).await?;
            assert_eq!(store.nblocks(MAIN)?, 0);
            store.zero_extend(MAIN, 0, 2).await?;
            let mut pages = [255; 2 * PAGE];
            store.read_pages(MAIN, 0, &mut pages).await?;
            assert_eq!(pages, [0; 2 * PAGE]);
        }
        Mutation::Write => {
            let mut pages = [0; 2 * PAGE];
            store.read_pages(MAIN, 0, &mut pages).await?;
            assert!(pages[..PAGE] == [61; PAGE] || pages[..PAGE] == [71; PAGE]);
            assert_eq!(&pages[PAGE..], [61; PAGE]);
        }
    }
    store.create(THIRD, OperationMode::Normal).await?;
    Ok(())
}

#[test]
fn crash_boundaries_preserve_durable_data_and_recover_pending_creates() -> io::Result<()> {
    block_on(async {
        for mutation in [
            Mutation::Create,
            Mutation::Grow,
            Mutation::Truncate,
            Mutation::Drop,
            Mutation::RedoCreate,
            Mutation::Write,
        ] {
            let (control, mut store) = model_store(mutation).await?;
            mutate(&mut store, mutation).await?;
            let steps = control.0.borrow().steps;
            for step in 1..=steps {
                let (control, mut store) = model_store(mutation).await?;
                control.arm(Some(step), None);
                assert_error(mutate(&mut store, mutation).await, ErrorKind::Other);
                assert_error(store.nblocks(MAIN), ErrorKind::Other);
                drop(store);
                let mut store = PageStore::open(control.crash(), config()).await?;
                assert_recovered(&mut store, mutation).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn scoped_growth_crashes_publish_only_initialized_length_and_not_unrelated_writes() -> io::Result<()>
{
    block_on(async {
        let (control, mut store) = model_store(Mutation::Grow).await?;
        mutate(&mut store, Mutation::Grow).await?;
        let last = control.0.borrow().steps;
        // Fail after data sync, journal write, or journal sync; None discards a successful reply.
        for (fail, expected_eof) in [
            (Some(last - 2), 2),
            (Some(last - 1), 2),
            (Some(last), 4),
            (None, 4),
        ] {
            let (control, mut store) = model_store(Mutation::Grow).await?;
            store.create(OTHER, OperationMode::Normal).await?;
            store.extend(OTHER, 0, &[17; PAGE]).await?;
            // Buffered overwrite: visible but absent from the model's durable image.
            ModelBackend(control.clone())
                .write_at(ObjectId(2), 0, &[23; PAGE])
                .await?;
            control.arm(fail, None);
            let result = mutate(&mut store, Mutation::Grow).await;
            if fail.is_some() {
                assert_error(result, ErrorKind::Other);
                assert_error(store.sync().await, ErrorKind::Other);
            } else {
                result?;
            }
            drop(store);
            let mut recovered = PageStore::open(control.crash(), config()).await?;
            assert_eq!(recovered.nblocks(MAIN)?, expected_eof);
            let mut page = [0; PAGE];
            recovered.read_pages(OTHER, 0, &mut page).await?;
            assert_eq!(page, [17; PAGE]);
            assert_recovered(&mut recovered, Mutation::Grow).await?;
        }
        Ok(())
    })
}

#[test]
fn cancelling_pending_mutations_requires_reopen_and_recovery() -> io::Result<()> {
    block_on(async {
        for mutation in [
            Mutation::Create,
            Mutation::Grow,
            Mutation::Truncate,
            Mutation::Drop,
            Mutation::RedoCreate,
            Mutation::Write,
        ] {
            let (control, mut store) = model_store(mutation).await?;
            mutate(&mut store, mutation).await?;
            let steps = control.0.borrow().steps;
            for step in 1..=steps {
                let (control, mut store) = model_store(mutation).await?;
                control.arm(None, Some(step));
                {
                    let mut request = pin!(mutate(&mut store, mutation));
                    assert!(
                        matches!(
                            request
                                .as_mut()
                                .poll(&mut Context::from_waker(Waker::noop())),
                            Poll::Pending
                        ),
                        "{mutation:?} step {step} must remain pending"
                    );
                }
                assert_error(store.exists(MAIN), ErrorKind::Other);
                assert_error(store.sync().await, ErrorKind::Other);
                drop(store);
                let mut store = PageStore::open(control.crash(), config()).await?;
                assert_recovered(&mut store, mutation).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn reopen_persists_visible_unacknowledged_records_before_serving_retries() -> io::Result<()> {
    block_on(async {
        let (control, mut store) = model_store(Mutation::Grow).await?;
        mutate(&mut store, Mutation::Grow).await?;
        let steps = control.0.borrow().steps;

        let (control, mut store) = model_store(Mutation::Grow).await?;
        control.arm(Some(steps - 1), None);
        assert_error(mutate(&mut store, Mutation::Grow).await, ErrorKind::Other);
        drop(store);
        control.arm(None, None);
        let store = PageStore::open(ModelBackend(control.clone()), config()).await?;
        assert_eq!(store.nblocks(MAIN)?, 4);
        drop(store);

        let mut store = PageStore::open(control.crash(), config()).await?;
        assert_eq!(store.nblocks(MAIN)?, 4);
        let mut page = [0; PAGE];
        store.read_pages(MAIN, 3, &mut page).await?;
        assert_eq!(page, [67; PAGE]);
        Ok(())
    })
}
