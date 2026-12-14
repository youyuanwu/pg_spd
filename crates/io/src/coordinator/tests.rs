use std::sync::{Condvar, Mutex, mpsc};

use pg_spd_protocol::{Fork, MAX_HEADER_BYTES, RelationId, StoreIdentity, encode_message};
use pg_spd_storage::store::OperationMode;

use super::*;
use crate::{file_options, file_runtime, store_config};

#[path = "../../../protocol/tests/support/mod.rs"]
pub(super) mod support;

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
const IDENTITY: StoreIdentity = StoreIdentity {
    cluster_id: 12345,
    page_size: PAGE as u32,
};
const TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct Gate {
    released: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        let (_guard, timeout) = self
            .changed
            .wait_timeout_while(self.released.lock().expect("gate"), TIMEOUT, |released| {
                !*released
            })
            .expect("gate wait");
        assert!(!timeout.timed_out(), "file-worker gate was not released");
    }

    fn release(&self) {
        *self.released.lock().expect("gate") = true;
        self.changed.notify_all();
    }
}

struct ReleaseOnDrop(Vec<Arc<Gate>>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        for gate in &self.0 {
            gate.release();
        }
    }
}

async fn fixture(directory: &support::TestDirectory) -> io::Result<Coordinator> {
    let path = support::private_dir(directory.path(), "store")?;
    let backend = FileBackend::open(path, file_options())?;
    let mut store = PageStore::initialize(backend, store_config(IDENTITY.cluster_id)).await?;
    for relation in [MAIN, OTHER, THIRD] {
        store.create(relation, OperationMode::Normal).await?;
        store.zero_extend(relation, 0, 1).await?;
    }
    let transport = shm::Server::create(directory.ipc(), 4)?;
    Ok(Coordinator::new(store, transport, 4))
}

fn enqueue(
    owner: &mut Coordinator,
    client: &shm::Client,
    id: u64,
    operation: Operation,
    relation: RelationId,
    payload: &[u8],
) -> io::Result<shm::Pending> {
    let mut header = Header::request(operation, IDENTITY, id);
    header.request_id = 1;
    if !matches!(
        operation,
        Operation::Hello | Operation::Ping | Operation::Sync | Operation::CheckpointSyncWithReads
    ) {
        header.relation = Some(relation);
    }
    if matches!(
        operation,
        Operation::Read | Operation::Write | Operation::BufferedWrite
    ) {
        header.count = 1;
    }
    enqueue_header(owner, client, header, payload)
}

fn enqueue_header(
    owner: &mut Coordinator,
    client: &shm::Client,
    mut header: Header,
    payload: &[u8],
) -> io::Result<shm::Pending> {
    header.payload_len = payload.len() as u32;
    header.validate_request()?;
    let mut buffer = vec![0; MAX_HEADER_BYTES + payload.len()];
    let pending = client.send_raw(encode_message(header, payload, &mut buffer)?)?;
    let deadline = Instant::now() + TIMEOUT;
    let request = loop {
        if let Some(request) = owner.transport.receive()? {
            break request;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(1));
    };
    let frame = decode_message(request.payload())?;
    owner.enqueue_validated(request, frame)?;
    Ok(pending)
}

async fn finish_one(owner: &mut Coordinator) -> io::Result<()> {
    let result = tokio::time::timeout(TIMEOUT, owner.jobs.join_next_with_id())
        .await
        .map_err(io::Error::other)?
        .expect("pending I/O");
    owner.finish_io(result)
}

#[test]
fn unrelated_read_finishes_during_growth_but_same_fork_and_post_sync_reads_wait() -> io::Result<()>
{
    file_runtime()?.block_on(async {
        for op in [Operation::Extend, Operation::ZeroExtend] {
            let directory = support::TestDirectory::new()?;
            let mut owner = fixture(&directory).await?;
            owner.growth_reads = true;
            owner
                .store
                .as_mut()
                .unwrap()
                .write_pages(OTHER, 0, &[37; PAGE])
                .await?;
            let pause = Arc::new(Gate::default());
            let release = ReleaseOnDrop(vec![pause.clone()]);
            let (started, starts) = mpsc::channel();
            owner.io_hook = Some(Arc::new(move |h| {
                if h.operation == op {
                    started.send(()).unwrap();
                    pause.wait();
                }
            }));
            let clients = (0..4)
                .map(|_| shm::Client::open(directory.ipc()))
                .collect::<io::Result<Vec<_>>>()?;
            let request = |op, rel, id, block| {
                let mut h = Header::request(op, IDENTITY, id);
                h.request_id = 1;
                h.block = block;
                h.count = 1;
                h.relation = Some(rel);
                h
            };
            let payload = vec![52; PAGE];
            let grow = enqueue_header(
                &mut owner,
                &clients[0],
                request(op, MAIN, 1, 1),
                if op == Operation::Extend {
                    &payload
                } else {
                    &[]
                },
            )?;
            owner.schedule()?;
            starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            let same = enqueue_header(
                &mut owner,
                &clients[1],
                request(Operation::Read, MAIN, 2, 1),
                &[],
            )?;
            let independent = enqueue(&mut owner, &clients[2], 3, Operation::Read, OTHER, &[])?;
            let sync = enqueue(&mut owner, &clients[3], 4, Operation::Sync, MAIN, &[])?;
            owner.schedule()?;
            assert_eq!(owner.active.len(), 1);
            finish_one(&mut owner).await?;
            let response = independent.receive().map_err(io::Error::other)?.unwrap();
            assert_eq!(decode_message(response.payload())?.payload, vec![37; PAGE]);
            drop(response);
            drop(independent);
            let later = enqueue(&mut owner, &clients[2], 3, Operation::Read, THIRD, &[])?;
            owner.schedule()?;
            assert!(owner.active.is_empty());
            for pending in [&grow, &same, &sync, &later] {
                assert!(pending.receive().map_err(io::Error::other)?.is_none());
            }
            release.0[0].release();
            let lifecycle = owner.lifecycle.take().unwrap();
            let (returned, response, _) = lifecycle.task.await.map_err(io::Error::other)?;
            owner.store = Some(returned.restore(lifecycle.reads)?);
            owner.respond(&lifecycle.request, &response);
            owner.run(Arc::new(AtomicBool::new(true))).await?;
            for pending in [&grow, &sync, &later] {
                assert_eq!(status(pending)?, Status::Ok);
            }
            let response = same.receive().map_err(io::Error::other)?.unwrap();
            let frame = decode_message(response.payload())?;
            assert_eq!(frame.header.status, Status::Ok);
            assert_eq!(
                frame.payload,
                if op == Operation::Extend {
                    payload
                } else {
                    vec![0; PAGE]
                }
            );
            let store = PageStore::open(
                FileBackend::open(directory.path().join("store"), file_options())?,
                store_config(IDENTITY.cluster_id),
            )
            .await?;
            assert_eq!(store.nblocks(MAIN)?, 2);
        }
        Ok(())
    })
}

fn completion(pending: &shm::Pending) -> io::Result<Header> {
    let response = pending
        .receive()
        .map_err(io::Error::other)?
        .expect("queued completion");
    let frame = decode_message(response.payload())?;
    assert_eq!(frame.payload.len(), frame.header.payload_len as usize);
    Ok(frame.header)
}

fn status(pending: &shm::Pending) -> io::Result<Status> {
    Ok(completion(pending)?.status)
}

#[test]
fn checkpoint_drains_earlier_writes_allows_stable_reads_and_orders_later_writes() -> io::Result<()>
{
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let clients = (0..4)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let first = Arc::new(Gate::default());
        let checkpoint = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![first.clone(), checkpoint.clone()]);
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |h| match h.operation {
            Operation::BufferedWrite => first.wait(),
            Operation::CheckpointSyncWithReads => {
                started.send(()).unwrap();
                checkpoint.wait();
            }
            _ => {}
        }));
        let before = enqueue(
            &mut owner,
            &clients[0],
            1,
            Operation::BufferedWrite,
            MAIN,
            &[37; PAGE],
        )?;
        let sync = enqueue(
            &mut owner,
            &clients[1],
            2,
            Operation::CheckpointSyncWithReads,
            MAIN,
            &[],
        )?;
        let early = enqueue(&mut owner, &clients[2], 3, Operation::Read, MAIN, &[])?;
        let after = enqueue(
            &mut owner,
            &clients[3],
            4,
            Operation::Write,
            MAIN,
            &[49; PAGE],
        )?;
        owner.schedule()?;
        assert!(owner.lifecycle.is_none());
        release.0[0].release();
        finish_one(&mut owner).await?;
        assert_eq!(status(&before)?, Status::Ok);
        drop(before);
        owner.schedule()?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        finish_one(&mut owner).await?;
        let response = early.receive().map_err(io::Error::other)?.unwrap();
        assert_eq!(decode_message(response.payload())?.payload, vec![37; PAGE]);
        let later = enqueue(&mut owner, &clients[0], 1, Operation::Read, MAIN, &[])?;
        owner.schedule()?;
        assert!(owner.active.is_empty());
        for pending in [&sync, &after, &later] {
            assert!(pending.receive().map_err(io::Error::other)?.is_none());
        }
        release.0[1].release();
        let result = (&mut owner.lifecycle.as_mut().unwrap().task).await;
        owner.finish_lifecycle(result)?;
        owner.run(Arc::new(AtomicBool::new(true))).await?;
        assert_eq!(status(&sync)?, Status::Ok);
        assert_eq!(status(&after)?, Status::Ok);
        let response = later.receive().map_err(io::Error::other)?.unwrap();
        assert_eq!(decode_message(response.payload())?.payload, vec![49; PAGE]);
        Ok(())
    })
}

#[test]
fn lost_checkpoint_worker_fences_an_outstanding_read() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let clients = (0..2)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let read_started = Arc::new(Gate::default());
        let finish_read = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![read_started.clone(), finish_read.clone()]);
        owner.io_hook = Some(Arc::new(move |h| match h.operation {
            Operation::CheckpointSyncWithReads => {
                read_started.wait();
                panic!("injected checkpoint worker failure");
            }
            Operation::Read => {
                read_started.release();
                finish_read.wait();
            }
            _ => {}
        }));
        let sync = enqueue(
            &mut owner,
            &clients[0],
            1,
            Operation::CheckpointSyncWithReads,
            MAIN,
            &[],
        )?;
        let read = enqueue(&mut owner, &clients[1], 2, Operation::Read, MAIN, &[])?;
        owner.schedule()?;
        tokio::time::timeout(TIMEOUT, async {
            while !owner.lifecycle.as_ref().unwrap().task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(io::Error::other)?;
        release.0[1].release();
        finish_one(&mut owner).await?;
        let result = (&mut owner.lifecycle.as_mut().unwrap().task).await;
        assert!(owner.finish_lifecycle(result).is_err());
        assert_eq!(status(&sync)?, Status::Fenced);
        assert_eq!(status(&read)?, Status::Fenced);
        Ok(())
    })
}

#[test]
fn sampled_jobs_keep_window_membership_and_nonoverlapping_stage_totals() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let profile = Arc::new(crate::profile::Profile::new(1)?);
        owner.profile = Some(profile.clone());
        let gate = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![gate.clone()]);
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |header| {
            if header.client_id == 2 {
                started.send(()).expect("sampled worker started");
                gate.wait();
            }
        }));
        let clients = (0..3)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let first = enqueue(&mut owner, &clients[0], 1, Operation::Read, MAIN, &[])?;
        profile.started.store(true, Ordering::Relaxed);
        let second = enqueue(&mut owner, &clients[1], 2, Operation::Read, OTHER, &[])?;
        profile.stopped.store(true, Ordering::Relaxed);
        let third = enqueue(&mut owner, &clients[2], 3, Operation::Read, THIRD, &[])?;
        owner.schedule()?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        std::thread::sleep(Duration::from_millis(20));
        release.0[0].release();
        while !owner.jobs.is_empty() || !owner.queue.is_empty() {
            finish_one(&mut owner).await?;
            owner.schedule()?;
        }
        for pending in [&first, &second, &third] {
            assert_eq!(status(pending)?, Status::Ok);
        }
        let report = profile.report()?;
        assert_eq!(report["reads"]["requests"], 1);
        assert_eq!(report["reads"]["peak_outstanding"], 2);
        let read = &report["operations"]["read"];
        assert_eq!(read["attempted"], 1);
        assert_eq!(read["unfinished"], 0);
        assert_eq!(read["failed"], 0);
        let stages = read["stages"].as_object().expect("profile stages");
        for stage in stages.values() {
            assert_eq!(stage["samples"], 1);
        }
        let sum: u64 = stages
            .iter()
            .filter(|(name, _)| name.as_str() != "total")
            .map(|(_, stage)| stage["total_ns"].as_u64().expect("stage time"))
            .sum();
        assert_eq!(sum, stages["total"]["total_ns"]);
        assert!(stages["file_job"]["total_ns"].as_u64().expect("file time") >= 20_000_000);
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn disjoint_same_fork_reads_queue_but_only_one_is_submitted() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        owner
            .store
            .as_mut()
            .expect("store")
            .zero_extend(MAIN, 1, 2)
            .await?;
        let profile = Arc::new(Profile::new(2)?);
        profile.started.store(true, Ordering::Relaxed);
        owner.profile = Some(profile.clone());
        let a = shm::Client::open(directory.ipc())?;
        let b = shm::Client::open(directory.ipc())?;
        let first = enqueue(&mut owner, &a, 1, Operation::Read, MAIN, &[])?;
        owner.schedule()?;
        let mut header = Header::request(Operation::Read, IDENTITY, 2);
        header.request_id = 2;
        header.relation = Some(MAIN);
        header.block = 1;
        header.count = 2;
        let second = enqueue_header(&mut owner, &b, header, &[])?;
        owner.schedule()?;
        assert_eq!(owner.active.len(), 1);
        assert_eq!(owner.queue.len(), 1);
        finish_one(&mut owner).await?;
        assert_eq!(completion(&first)?.count, 1);
        owner.schedule()?;
        finish_one(&mut owner).await?;
        assert_eq!(completion(&second)?.count, 2);
        let report = profile.report()?;
        assert_eq!(
            report["reads"]["requests_by_page_count"],
            serde_json::json!({"1":1,"2":1})
        );
        assert_eq!(report["reads"]["pages_per_request"], 1.5);
        assert_eq!(report["reads"]["peak_outstanding"], 2);
        assert_eq!(report["reads"]["peak_submitted"], 1);
        assert_eq!(report["operations"]["read"]["attempted"], 1);
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn read_reply_timings_select_successful_deliveries_by_payload_size() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        owner
            .store
            .as_mut()
            .expect("store")
            .zero_extend(MAIN, 1, 15)
            .await?;
        let profile = Arc::new(Profile::new(1)?.with_read_trace());
        profile.started.store(true, Ordering::Relaxed);
        owner.profile = Some(profile.clone());
        let client = shm::Client::open(directory.ipc())?;
        for (block, count, expected) in [
            (0, 1, Status::Ok),
            (0, 16, Status::Ok),
            (16, 16, Status::InvalidInput),
        ] {
            let mut header = Header::request(Operation::Read, IDENTITY, 1);
            header.request_id = 1;
            header.relation = Some(MAIN);
            header.block = block;
            header.count = count;
            let pending = enqueue_header(&mut owner, &client, header, &[])?;
            owner.schedule()?;
            if !owner.jobs.is_empty() {
                finish_one(&mut owner).await?;
            }
            assert_eq!(status(&pending)?, expected);
        }
        let abandoned = enqueue(&mut owner, &client, 1, Operation::Read, MAIN, &[])?;
        drop(abandoned);
        drop(client);
        owner.schedule()?;
        finish_one(&mut owner).await?;
        let report = profile.report()?;
        assert_eq!(report["operations"]["read"]["attempted"], 4);
        let traced = report["read_trace"]["reads"]
            .as_array()
            .expect("traced deliveries");
        assert_eq!(traced.len(), 2);
        assert_eq!(traced[0]["pages"], 1);
        assert_eq!(traced[1]["pages"], 16);
        let replies = &report["successful_read_replies"];
        for (group, samples) in [("all", 2), ("exact_128k", 1)] {
            let stages = &replies[group];
            let mut parts = 0;
            for name in [
                "worker_to_coordinator",
                "loan",
                "payload_copy",
                "send",
                "notification",
            ] {
                assert_eq!(stages[name]["samples"], samples);
                let ns = stages[name]["total_ns"].as_u64().expect("stage time");
                assert!(ns > 0);
                parts += ns;
            }
            assert_eq!(stages["completion_and_reply"]["samples"], samples);
            assert!(
                parts
                    <= stages["completion_and_reply"]["total_ns"]
                        .as_u64()
                        .expect("enclosing time")
            );
        }
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn write_stage_profile_excludes_an_undelivered_completion() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let profile = Arc::new(Profile::new(1)?);
        profile.started.store(true, Ordering::Relaxed);
        owner.profile = Some(profile.clone());
        let client = shm::Client::open(directory.ipc())?;
        let submit = |owner: &mut Coordinator| {
            enqueue(owner, &client, 1, Operation::Write, MAIN, &[11; PAGE])
        };
        let first = submit(&mut owner)?;
        owner.schedule()?;
        finish_one(&mut owner).await?;
        assert_eq!(status(&first)?, Status::Ok);
        drop(first);
        drop(submit(&mut owner)?);
        drop(client);
        owner.schedule()?;
        finish_one(&mut owner).await?;
        let report = profile.report()?;
        assert_eq!(report["operations"]["write"]["attempted"], 2);
        for stage in ["write_all_at", "sync_all"] {
            assert_eq!(report["successful_write_jobs"][stage]["samples"], 1);
        }
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn inline_controls_complete_without_workers_and_preserve_errors_and_fencing() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let client = shm::Client::open(directory.ipc())?;
        let missing = RelationId {
            relfilenumber: 999,
            ..MAIN
        };
        for (operation, relation, expected_status, count) in [
            (Operation::Hello, MAIN, Status::Ok, 0),
            (Operation::Ping, MAIN, Status::Ok, 0),
            (Operation::Exists, MAIN, Status::Ok, 1),
            (Operation::Nblocks, MAIN, Status::Ok, 1),
            (Operation::Exists, missing, Status::Ok, 0),
            (Operation::Nblocks, missing, Status::NotFound, 0),
        ] {
            let pending = enqueue(&mut owner, &client, 1, operation, relation, &[])?;
            owner.schedule()?;
            assert!(owner.lifecycle.is_none(), "control request used a worker");
            assert!(owner.jobs.is_empty());
            assert!(owner.queue.is_empty());
            let response = completion(&pending)?;
            assert_eq!(response.operation, operation);
            assert_eq!(response.status, expected_status);
            assert_eq!(response.count, count);
        }
        owner.store.as_mut().expect("store").fence();
        let pending = enqueue(&mut owner, &client, 1, Operation::Ping, MAIN, &[])?;
        owner.schedule()?;
        assert_eq!(status(&pending)?, Status::Fenced);
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn inline_metadata_waits_for_prior_page_io_and_lifecycle_mutations() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let pause = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![pause.clone()]);
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |_| {
            started.send(()).expect("worker started");
            pause.wait();
        }));
        let clients = (0..4)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let write = enqueue(
            &mut owner,
            &clients[0],
            1,
            Operation::Write,
            MAIN,
            &[59; PAGE],
        )?;
        let before = enqueue(&mut owner, &clients[1], 2, Operation::Nblocks, MAIN, &[])?;
        let truncate = enqueue(&mut owner, &clients[2], 3, Operation::Truncate, MAIN, &[])?;
        let after = enqueue(&mut owner, &clients[3], 4, Operation::Nblocks, MAIN, &[])?;
        owner.schedule()?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        assert_eq!(owner.queue.len(), 3);
        assert!(owner.lifecycle.is_none());
        assert!(before.receive().map_err(io::Error::other)?.is_none());
        assert!(after.receive().map_err(io::Error::other)?.is_none());
        release.0[0].release();
        finish_one(&mut owner).await?;
        owner.schedule()?;
        assert_eq!(completion(&before)?.count, 1);
        assert_eq!(owner.queue.len(), 1);
        assert!(after.receive().map_err(io::Error::other)?.is_none());
        let lifecycle = owner.lifecycle.take().expect("exclusive truncate job");
        assert_eq!(lifecycle.header.operation, Operation::Truncate);
        let (store, response, _) = lifecycle.task.await.map_err(io::Error::other)?;
        owner.store = Some(store.restore(lifecycle.reads)?);
        owner.respond(&lifecycle.request, &response);
        owner.schedule()?;
        let response = completion(&after)?;
        assert_eq!(response.status, Status::Ok);
        assert_eq!(response.count, 0);
        assert_eq!(status(&write)?, Status::Ok);
        assert_eq!(status(&truncate)?, Status::Ok);
        assert!(owner.jobs.is_empty());
        assert!(owner.lifecycle.is_none());
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn independent_forks_overlap_but_never_exceed_two_file_workers() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let profile = Arc::new(Profile::new(64)?);
        profile.started.store(true, Ordering::Relaxed);
        owner.profile = Some(profile.clone());
        let first = Arc::new(Gate::default());
        let second = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![first.clone(), second.clone()]);
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |header| {
            started.send(header.client_id).expect("worker started");
            match header.client_id {
                1 => first.wait(),
                2 => second.wait(),
                _ => {}
            }
        }));
        let clients = (0..3)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let first = enqueue(
            &mut owner,
            &clients[0],
            1,
            Operation::Write,
            MAIN,
            &[17; PAGE],
        )?;
        let second = enqueue(
            &mut owner,
            &clients[1],
            2,
            Operation::Write,
            OTHER,
            &[19; PAGE],
        )?;
        let third = enqueue(
            &mut owner,
            &clients[2],
            3,
            Operation::Write,
            THIRD,
            &[23; PAGE],
        )?;
        owner.schedule()?;
        let mut running = [
            starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?,
            starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?,
        ];
        running.sort();
        assert_eq!(
            running,
            [1, 2],
            "both workers must enter before either is released"
        );
        assert_eq!(owner.active.len(), FILE_WORKERS);
        assert_eq!(owner.queue.len(), 1);
        let report = profile.report()?;
        assert_eq!(report["writes"]["peak_outstanding"], 3);
        assert_eq!(report["writes"]["peak_submitted"], 2);
        assert_eq!(
            report["writes"]["requests_by_page_count"],
            serde_json::json!({"1": 3})
        );
        assert_eq!(report["reads"]["requests"], 0);
        assert_eq!(report["operations"]["write"]["attempted"], 0);
        assert!(starts.try_recv().is_err(), "third job must stay queued");
        release.0[0].release();
        finish_one(&mut owner).await?;
        owner.schedule()?;
        assert_eq!(starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?, 3);
        finish_one(&mut owner).await?;
        let last_client = shm::Client::open(directory.ipc())?;
        let last = enqueue(
            &mut owner,
            &last_client,
            4,
            Operation::Write,
            MAIN,
            &[43; PAGE],
        )?;
        let gate = release.0[1].clone();
        let release_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            gate.release();
        });
        let stopped = Arc::new(AtomicBool::new(true));
        tokio::time::timeout(TIMEOUT, owner.run(stopped))
            .await
            .map_err(io::Error::other)??;
        release_task.await.map_err(io::Error::other)?;
        for pending in [&first, &second, &third, &last] {
            assert_eq!(
                status(pending)?,
                Status::Ok,
                "shutdown must finish accepted queued writes"
            );
        }
        let backend = FileBackend::open(directory.path().join("store"), file_options())?;
        let mut store = PageStore::open(backend, store_config(IDENTITY.cluster_id)).await?;
        for (relation, expected) in [(MAIN, 43), (OTHER, 19), (THIRD, 23)] {
            let mut page = [0; PAGE];
            store.read_pages(relation, 0, &mut page).await?;
            assert_eq!(page, [expected; PAGE]);
        }
        Ok(())
    })
}

#[test]
fn same_fork_writes_and_global_lifecycle_barriers_preserve_order() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let pause = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![pause.clone()]);
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |header| {
            started.send(header.client_id).expect("worker started");
            if header.client_id == 1 {
                pause.wait();
            }
        }));
        let clients = (0..4)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let first = enqueue(
            &mut owner,
            &clients[0],
            1,
            Operation::Write,
            MAIN,
            &[29; PAGE],
        )?;
        let second = enqueue(
            &mut owner,
            &clients[1],
            2,
            Operation::Write,
            MAIN,
            &[31; PAGE],
        )?;
        let truncate = enqueue(&mut owner, &clients[2], 3, Operation::Truncate, MAIN, &[])?;
        let read = enqueue(&mut owner, &clients[3], 4, Operation::Read, OTHER, &[])?;
        owner.schedule()?;
        assert_eq!(starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?, 1);
        assert_eq!(owner.active.len(), 1);
        assert_eq!(owner.queue.len(), 3);
        assert!(
            starts.try_recv().is_err(),
            "same-fork write and post-barrier read must not start"
        );
        release.0[0].release();
        finish_one(&mut owner).await?;
        owner.schedule()?;
        assert_eq!(starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?, 2);
        assert!(
            owner.lifecycle.is_none(),
            "truncate must drain the second write too"
        );
        finish_one(&mut owner).await?;
        owner.schedule()?;
        let lifecycle = owner.lifecycle.take().expect("exclusive truncate job");
        assert_eq!(lifecycle.header.operation, Operation::Truncate);
        assert!(owner.jobs.is_empty());
        assert_eq!(owner.queue.len(), 1);
        assert!(
            starts.try_recv().is_err(),
            "later read cannot cross the lifecycle barrier"
        );
        let (store, response, _) = lifecycle.task.await.map_err(io::Error::other)?;
        owner.store = Some(store.restore(lifecycle.reads)?);
        owner.respond(&lifecycle.request, &response);
        assert_eq!(owner.store.as_ref().expect("store").nblocks(MAIN)?, 0);
        owner.schedule()?;
        assert_eq!(starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?, 4);
        finish_one(&mut owner).await?;
        for pending in [&first, &second, &truncate, &read] {
            assert_eq!(status(pending)?, Status::Ok);
        }
        owner.run(Arc::new(AtomicBool::new(true))).await
    })
}

#[test]
fn growth_read_worker_panic_fences_both_completions_and_later_sync() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        owner.growth_reads = true;
        let pause = Arc::new(Gate::default());
        let _release = ReleaseOnDrop(vec![pause.clone()]);
        owner.io_hook = Some(Arc::new(move |h| match h.operation {
            Operation::ZeroExtend => pause.wait(),
            Operation::Read => {
                pause.release();
                panic!("injected overlapping read failure");
            }
            _ => {}
        }));
        let clients = (0..3)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let mut header = Header::request(Operation::ZeroExtend, IDENTITY, 1);
        header.request_id = 1;
        header.relation = Some(MAIN);
        header.block = 1;
        header.count = 1;
        let grow = enqueue_header(&mut owner, &clients[0], header, &[])?;
        let read = enqueue(&mut owner, &clients[1], 2, Operation::Read, OTHER, &[])?;
        let sync = enqueue(&mut owner, &clients[2], 3, Operation::Sync, MAIN, &[])?;
        owner.run(Arc::new(AtomicBool::new(true))).await?;
        for pending in [&grow, &read, &sync] {
            assert_eq!(status(pending)?, Status::Fenced);
        }
        Ok(())
    })
}

#[test]
fn worker_panics_fence_the_store_and_shutdown_drains_other_jobs() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let fail = Arc::new(Gate::default());
        let pause = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![fail.clone(), pause.clone()]);
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |header| {
            started.send(header.client_id).expect("worker started");
            if header.client_id == 1 {
                fail.wait();
                panic!("injected file worker panic");
            }

            pause.wait();
        }));
        let clients = (0..3)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let first = enqueue(
            &mut owner,
            &clients[0],
            1,
            Operation::Write,
            MAIN,
            &[37; PAGE],
        )?;
        let second = enqueue(
            &mut owner,
            &clients[1],
            2,
            Operation::Write,
            OTHER,
            &[41; PAGE],
        )?;
        let queued = enqueue(&mut owner, &clients[2], 3, Operation::Read, MAIN, &[])?;
        owner.schedule()?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        release.0[0].release();
        finish_one(&mut owner).await?;
        assert!(owner.store.as_ref().expect("store").is_fenced());
        owner.schedule()?;
        assert!(owner.queue.is_empty());
        assert_eq!(owner.active.len(), 1);
        assert_eq!(status(&first)?, Status::Fenced);
        assert_eq!(status(&queued)?, Status::Fenced);
        let gate = release.0[1].clone();
        let release_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            gate.release();
        });
        tokio::time::timeout(TIMEOUT, owner.run(Arc::new(AtomicBool::new(true))))
            .await
            .map_err(io::Error::other)??;
        release_task.await.map_err(io::Error::other)?;
        assert_eq!(status(&second)?, Status::Fenced);
        Ok(())
    })
}

#[test]
fn housekeeping_does_not_block_completion_delivery_or_consume_file_capacity() -> io::Result<()> {
    file_runtime()?.block_on(async {
        let directory = support::TestDirectory::new()?;
        let mut owner = fixture(&directory).await?;
        let cleanup = Arc::new(Gate::default());
        let files = Arc::new(Gate::default());
        let release = ReleaseOnDrop(vec![cleanup.clone(), files.clone()]);
        let (cleaning, cleanup_started) = mpsc::channel();
        owner.cleanup_hook = Some(Arc::new(move || {
            cleaning.send(()).expect("cleanup started");
            cleanup.wait();
        }));
        let (started, starts) = mpsc::channel();
        owner.io_hook = Some(Arc::new(move |header| {
            started.send(header.client_id).expect("file job started");
            files.wait();
        }));
        owner.start_cleanup();
        let id = owner.housekeeping.as_ref().expect("cleanup job").id();
        owner.start_cleanup();
        assert_eq!(
            owner.housekeeping.as_ref().expect("one cleanup job").id(),
            id
        );
        cleanup_started
            .recv_timeout(TIMEOUT)
            .map_err(io::Error::other)?;
        let first_client = shm::Client::open(directory.ipc())?;
        let second_client = shm::Client::open(directory.ipc())?;
        let first = enqueue(
            &mut owner,
            &first_client,
            1,
            Operation::Write,
            MAIN,
            &[47; PAGE],
        )?;
        let second = enqueue(
            &mut owner,
            &second_client,
            2,
            Operation::Write,
            OTHER,
            &[53; PAGE],
        )?;
        owner.schedule()?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        starts.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        assert_eq!(
            owner.active.len(),
            FILE_WORKERS,
            "housekeeping must leave both file workers available"
        );
        release.0[1].release();
        finish_one(&mut owner).await?;
        finish_one(&mut owner).await?;
        assert_eq!(status(&first)?, Status::Ok);
        assert_eq!(status(&second)?, Status::Ok);
        assert!(
            !owner
                .housekeeping
                .as_ref()
                .expect("held cleanup")
                .is_finished()
        );
        let gate = release.0[0].clone();
        let unpause = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            gate.release();
        });
        tokio::time::timeout(TIMEOUT, owner.run(Arc::new(AtomicBool::new(true))))
            .await
            .map_err(io::Error::other)??;
        unpause.await.map_err(io::Error::other)?;
        Ok(())
    })
}
