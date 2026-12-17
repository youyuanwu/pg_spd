use std::{
    io,
    path::PathBuf,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use futures_util::stream::{FuturesUnordered, StreamExt};
use pg_spd_protocol::{Frame, Header, Operation, Status, StoreIdentity, decode_message, shm};
use pg_spd_storage::{SharedReadBackend, store::PageStore};
use tokio::{io::unix::AsyncFd, sync::mpsc as queue};

use crate::{ServerOptions, dispatch, failure, request_error};

// The slot identifies an IPC loan, not a client-supplied request ID.
type Message = (usize, Frame);

/// Start the IPC thread before the storage runtime pins its calling thread.
/// The endpoint is not published until the store owner has finished recovery.
pub fn with_reactor_service(
    ipc: PathBuf,
    options: ServerOptions,
    read_depth: usize,
    stop: impl Fn() -> bool + Send + 'static,
    start_owner: impl FnOnce(ReactorOwner) -> io::Result<()>,
) -> io::Result<()> {
    if !matches!(read_depth, 1 | 2 | 4) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid read depth",
        ));
    }
    let (ready, mounted) = mpsc::sync_channel(1);
    let (submit, requests) = queue::channel(read_depth);
    let (complete, replies) = queue::channel(read_depth);
    let ipc_thread =
        thread::Builder::new()
            .name("pg-spd-ipc".into())
            .spawn(move || -> io::Result<()> {
                let Some(identity) = mounted.recv().map_err(io::Error::other)? else {
                    return Err(io::Error::other("storage owner exited before IPC startup"));
                };
                drop(mounted);
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
                let server = shm::Server::create(&ipc, options.max_clients)?;
                println!(
                    "pg_spd_spdk_io: shared-memory service ready {} (max_clients={}, read_depth={read_depth})",
                    ipc.display(),
                    options.max_clients
                );
                let outcome = runtime.block_on(receive(&server, identity, submit, replies, stop));
                let cleanup = server.cleanup_dead_nodes();
                if let Err(e) = &cleanup {
                    eprintln!("pg_spd_spdk_io: final IPC cleanup: {e}");
                }
                outcome.and(cleanup)
            })?;
    let outcome = start_owner(ReactorOwner {
        ready: ready.clone(),
        requests,
        complete,
    });
    // Wake a listener still waiting because startup failed before entering the owner callback.
    let _ = ready.send(None);
    let frontend = ipc_thread
        .join()
        .map_err(|_| io::Error::other("reactor IPC thread panicked"))?;
    if let Err(e) = &frontend {
        eprintln!("pg_spd_spdk_io: IPC thread: {e}");
    }
    outcome.and(frontend)
}

pub struct ReactorOwner {
    ready: mpsc::SyncSender<Option<StoreIdentity>>,
    requests: queue::Receiver<Message>,
    complete: queue::Sender<Message>,
}

impl ReactorOwner {
    /// Only owned frames cross threads. Execute accepted mutations even when
    /// their client has disconnected, and drain every read before a non-read.
    pub async fn run(mut self, store: &mut PageStore<impl SharedReadBackend>) -> io::Result<()> {
        self.ready
            .try_send(Some(store.identity()))
            .map_err(io::Error::other)?;
        while let Some((slot, frame)) = self.requests.recv().await {
            let (slot, frame) =
                if self.requests.max_capacity() > 1 && frame.header.operation == Operation::Read {
                    match self
                        .read_group((slot, frame), |header| read(store, header))
                        .await
                    {
                        Ok(Some(boundary)) => boundary,
                        Ok(None) => continue,
                        Err(error) => {
                            store.fence();
                            return Err(error);
                        }
                    }
                } else {
                    (slot, frame)
                };
            self.reply(slot, dispatch(store, frame).await)
                .inspect_err(|_| store.fence())?;
        }
        store.sync().await
    }

    fn reply(&self, slot: usize, reply: Frame) -> io::Result<()> {
        self.complete
            .try_send((slot, reply))
            .map_err(|e| io::Error::other(format!("delivering reactor completion: {e}")))
    }

    async fn read_group<F: Future<Output = Frame>>(
        &mut self,
        first: Message,
        read: impl Fn(Header) -> F,
    ) -> io::Result<Option<Message>> {
        let start = |(slot, frame): Message| {
            let future = read(frame.header);
            async move { (slot, future.await) }
        };
        let mut reads = FuturesUnordered::new();
        reads.push(start(first));
        while !reads.is_empty() {
            tokio::select! {
                biased;
                Some((slot, reply)) = reads.next() => self.reply(slot, reply)?,
                Some(next) = self.requests.recv(), if reads.len() < self.requests.max_capacity() => {
                    if next.1.header.operation != Operation::Read {
                        while let Some((slot, reply)) = reads.next().await {
                            self.reply(slot, reply)?;
                        }
                        return Ok(Some(next));
                    }
                    reads.push(start(next));
                }
            }
        }
        Ok(None)
    }
}

async fn read(store: &PageStore<impl SharedReadBackend>, request: Header) -> Frame {
    let result = async {
        let mut pages = vec![0; request.identity.page_bytes(request.count)?];
        store
            .read_pages_shared(
                request.relation.expect("validated read"),
                request.block,
                &mut pages,
            )
            .await?;
        Ok(pages)
    }
    .await;
    match result {
        Ok(payload) => Frame {
            header: request.response(Status::Ok, request.count, payload.len()),
            payload,
        },
        Err(error) => failure(request, &error, store.is_fenced()),
    }
}

async fn receive(
    server: &shm::Server,
    identity: StoreIdentity,
    submit: queue::Sender<Message>,
    mut replies: queue::Receiver<Message>,
    stop: impl Fn() -> bool,
) -> io::Result<()> {
    // The duplicated listener descriptor is owned until reactor deregistration.
    let events = unsafe {
        AsyncFd::register_with_interest(server.notification_fd()?, tokio::io::Interest::READABLE)
    }?;
    let mut slots: Vec<Option<shm::Request>> = (0..submit.max_capacity()).map(|_| None).collect();
    let mut cleanup = Instant::now();
    loop {
        if Instant::now() >= cleanup {
            server.cleanup_dead_nodes()?;
            cleanup = Instant::now() + Duration::from_secs(1);
        }
        for (slot, loan) in slots.iter_mut().enumerate() {
            if stop() {
                break;
            }
            if loan.is_some() {
                continue;
            }
            let Some(request) = server.receive()? else {
                break;
            };
            let frame = match decode_message(request.payload()) {
                Ok(frame) => frame,
                Err(error) => {
                    eprintln!("pg_spd_spdk_io: invalid shared-memory request: {error}");
                    continue;
                }
            };
            if let Some(error) =
                request_error(frame.header, server.targets_this_server(&request), identity)
            {
                respond(server, &request, &error);
                continue;
            }
            submit
                .try_send((slot, frame))
                .map_err(|e| io::Error::other(format!("submitting reactor request: {e}")))?;
            *loan = Some(request);
        }
        let stopping = stop();
        if stopping && slots.iter().all(Option::is_none) {
            return Ok(());
        }
        tokio::select! {
            biased;
            reply = replies.recv() => {
                let (slot, frame) = reply.ok_or_else(|| io::Error::other("storage owner stopped"))?;
                let request = slots.get_mut(slot).and_then(Option::take)
                    .ok_or_else(|| io::Error::other("completion for inactive IPC slot"))?;
                respond(server, &request, &frame);
            }
            readiness = events.readable(), if !stopping && slots.iter().any(Option::is_none) => {
                let mut readiness = readiness?;
                server.drain_notifications()?;
                readiness.clear_ready();
            }
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
    }
}

fn respond(server: &shm::Server, request: &shm::Request, reply: &Frame) {
    if let Err(e) = server.respond(request, reply) {
        eprintln!("pg_spd_spdk_io: completion not delivered: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::support;
    use futures_util::FutureExt;
    use pg_spd_protocol::{Fork, MAX_HEADER_BYTES, RelationId, encode_message};
    use pg_spd_storage::{file::FileBackend, store::OperationMode};

    fn request(op: Operation, block: u32) -> Frame {
        let mut header = Header::request(
            op,
            StoreIdentity {
                cluster_id: 12345,
                page_size: 8192,
            },
            1,
        );
        header.request_id = 1;
        if op == Operation::Read {
            header.relation = Some(RelationId {
                tablespace: 8000,
                database: 100,
                relfilenumber: 200,
                fork: Fork::Main,
            });
            header.block = block;
            header.count = 1;
        }
        header.validate_request().unwrap();
        Frame {
            header,
            payload: vec![],
        }
    }

    #[test]
    fn same_fork_reads_finish_out_of_order_but_cannot_cross_sync() -> io::Result<()> {
        futures_executor::block_on(async {
            let (ready, _) = mpsc::sync_channel(1);
            let (tx, requests) = queue::channel(4);
            let (complete, mut rx) = queue::channel(4);
            let mut owner = ReactorOwner {
                ready,
                requests,
                complete,
            };
            tx.try_send((1, request(Operation::Read, 1))).unwrap();
            tx.try_send((2, request(Operation::Sync, 0))).unwrap();
            tx.try_send((3, request(Operation::Read, 2))).unwrap();
            let gate = tokio::sync::Notify::new();
            let mut group = Box::pin(owner.read_group((0, request(Operation::Read, 0)), |h| {
                let gate = &gate;
                async move {
                    assert!(h.block < 2, "a later read passed sync");
                    if h.block == 0 {
                        gate.notified().await;
                    }
                    request(Operation::Read, h.block)
                }
            }));
            assert!(group.as_mut().now_or_never().is_none());
            assert_eq!(rx.try_recv().unwrap().0, 1);
            assert!(rx.is_empty());
            gate.notify_one();
            let (slot, boundary) = group.await?.expect("sync boundary");
            assert_eq!((slot, boundary.header.operation), (2, Operation::Sync));
            assert_eq!(rx.try_recv().unwrap().0, 0);
            assert_eq!(owner.requests.try_recv().unwrap().0, 3);
            Ok(())
        })
    }

    #[test]
    fn ipc_slots_bound_admission_and_route_reordered_replies_during_shutdown() -> io::Result<()> {
        let directory = support::TestDirectory::new()?;
        let server = shm::Server::create(directory.ipc(), 3)?;
        let clients = (0..3)
            .map(|_| shm::Client::open(directory.ipc()))
            .collect::<io::Result<Vec<_>>>()?;
        let header = request(Operation::Read, 0).header;
        let send = |i: usize| {
            clients[i].send_raw(encode_message(header, &[], &mut [0; MAX_HEADER_BYTES])?)
        };
        let (submit, mut requests) = queue::channel(2);
        let (complete, replies) = queue::channel(2);
        let stop = std::cell::Cell::new(false);
        crate::file_runtime()?.block_on(async {
            let ipc = receive(&server, header.identity, submit, replies, || stop.get());
            let owner = async {
                let first = send(0)?;
                let a = requests.recv().await.unwrap().0;
                let second = send(1)?;
                let b = requests.recv().await.unwrap().0;
                let third = send(2)?;
                assert_ne!(a, b);
                let reply = |slot, text: &str| {
                    complete
                        .try_send((slot, Frame::error(header, Status::Io, text)))
                        .unwrap();
                };
                reply(b, "second");
                let c = requests.recv().await.unwrap().0;
                assert_eq!(c, b);
                stop.set(true);
                reply(c, "third");
                reply(a, "first");
                Ok::<_, io::Error>([first, second, third])
            };
            let ((), pending) = tokio::time::timeout(Duration::from_secs(3), async {
                tokio::try_join!(ipc, owner)
            })
            .await
            .map_err(io::Error::other)??;
            for (pending, text) in pending.iter().zip(["first", "second", "third"]) {
                let response = pending
                    .receive()
                    .map_err(io::Error::other)?
                    .expect("delivered");
                assert_eq!(decode_message(response.payload())?.payload, text.as_bytes());
            }
            Ok(())
        })
    }

    #[test]
    fn only_buffered_overwrites_defer_the_barrier() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let backend = FileBackend::open(root.path(), crate::file_options())?;
        futures_executor::block_on(async {
            let mut store = PageStore::initialize(backend, crate::store_config(12345)).await?;
            let relation = RelationId {
                tablespace: 8000,
                database: 100,
                relfilenumber: 200,
                fork: Fork::Main,
            };
            store.create(relation, OperationMode::Normal).await?;
            store.zero_extend(relation, 0, 1).await?;
            let mut page = [0; 8192];
            for (operation, value, dirty) in [
                (Operation::BufferedWrite, 17, 1),
                (Operation::Sync, 17, 0),
                (Operation::Write, 29, 0),
            ] {
                let mut header = Header::request(operation, store.identity(), 1);
                header.request_id = 1;
                let mut payload = vec![];
                if operation != Operation::Sync {
                    header.relation = Some(relation);
                    header.count = 1;
                    header.payload_len = page.len() as u32;
                    payload = vec![value; page.len()];
                }
                header.validate_request()?;
                let reply = dispatch(&mut store, Frame { header, payload }).await;
                assert_eq!(reply.header.status, Status::Ok);
                assert_eq!(store.dirty_objects(), dirty);
                store.read_pages(relation, 0, &mut page).await?;
                assert_eq!(page, [value; 8192]);
            }
            Ok(())
        })
    }

    #[test]
    fn no_ready_endpoint_without_recovered_store() -> io::Result<()> {
        let ipc = tempfile::tempdir()?;
        let error = with_reactor_service(
            ipc.path().into(),
            ServerOptions::default(),
            1,
            || false,
            |_| Ok(()),
        )
        .expect_err("owner did not open a store");
        assert!(error.to_string().contains("before IPC startup"));
        assert!(ipc.path().read_dir()?.next().is_none());
        Ok(())
    }
}
