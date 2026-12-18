use std::{
    io,
    path::PathBuf,
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use futures_util::stream::{FuturesUnordered, StreamExt};
use pg_spd_protocol::{Frame, Header, Operation, Status, StoreIdentity, decode_message, shm};
use pg_spd_storage::{SharedIoBackend, store::PageStore};
use tokio::{io::unix::AsyncFd, sync::mpsc as queue};

use crate::{
    ServerOptions, dispatch, failure,
    profile::reactor::{ReactorProfile, Sample},
    request_error,
};

// The slot identifies an IPC loan, not a client-supplied request ID.
struct Message {
    slot: usize,
    frame: Frame,
    sample: Option<Box<Sample>>,
    #[cfg(feature = "telemetry")]
    span: tracing::Span,
}

#[derive(Clone, Copy)]
pub enum ReactorDepth {
    Reads(usize),
    Pages(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReactorIpc {
    Threaded,
    Poll,
    PollYield,
}

/// Start the optional IPC thread before the storage runtime pins its calling thread.
/// The endpoint is not published until the store owner has finished recovery.
pub fn with_reactor_service(
    ipc: PathBuf,
    options: ServerOptions,
    mode: ReactorDepth,
    ipc_mode: ReactorIpc,
    profile: Option<Arc<ReactorProfile>>,
    stop: impl Fn() -> bool + Send + 'static,
    start_owner: impl FnOnce(ReactorOwner) -> io::Result<()>,
) -> io::Result<()> {
    let (name, depth) = match mode {
        ReactorDepth::Reads(depth) => ("read_depth", depth),
        ReactorDepth::Pages(depth) => ("io_depth", depth),
    };
    if !matches!(depth, 1 | 2 | 4) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "I/O depth must be 1, 2 or 4",
        ));
    }
    let (submit, requests) = queue::channel(depth);
    let (complete, replies) = queue::channel(depth);
    let scheduler = Scheduler {
        requests,
        complete,
        buffered: matches!(mode, ReactorDepth::Pages(2 | 4)),
    };
    let frontend = Frontend {
        ipc,
        ipc_mode,
        max_clients: options.max_clients,
        name,
        submit,
        replies,
        profile,
        stop: Box::new(stop),
    };
    if ipc_mode != ReactorIpc::Threaded {
        return start_owner(ReactorOwner {
            scheduler,
            startup: Startup::Polled(frontend),
        });
    }
    let (ready, mounted) = mpsc::sync_channel(1);
    let ipc_thread =
        thread::Builder::new()
            .name("pg-spd-ipc".into())
            .spawn(move || -> io::Result<()> {
                let Some(identity) = mounted.recv().map_err(io::Error::other)? else {
                    return Err(io::Error::other("storage owner exited before IPC startup"));
                };
                drop(mounted);
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                runtime.block_on(frontend.run(identity))
            })?;
    let outcome = start_owner(ReactorOwner {
        startup: Startup::Thread(ready.clone()),
        scheduler,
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
    startup: Startup,
    scheduler: Scheduler,
}

enum Startup {
    Thread(mpsc::SyncSender<Option<StoreIdentity>>),
    Polled(Frontend),
}

struct Frontend {
    ipc: PathBuf,
    ipc_mode: ReactorIpc,
    max_clients: usize,
    name: &'static str,
    submit: queue::Sender<Message>,
    replies: queue::Receiver<Message>,
    profile: Option<Arc<ReactorProfile>>,
    stop: Box<dyn Fn() -> bool + Send>,
}

impl Frontend {
    async fn run(self, identity: StoreIdentity) -> io::Result<()> {
        let server = shm::Server::create(&self.ipc, self.max_clients)?;
        println!(
            "pg_spd_spdk_io: shared-memory service ready {} (max_clients={}, poll_ipc={}, yield_idle={}, {}={})",
            self.ipc.display(),
            self.max_clients,
            self.ipc_mode != ReactorIpc::Threaded,
            self.ipc_mode == ReactorIpc::PollYield,
            self.name,
            self.submit.max_capacity()
        );
        let outcome = receive(
            &server,
            identity,
            self.submit,
            self.replies,
            self.profile.as_deref(),
            self.ipc_mode,
            self.stop,
        )
        .await;
        let cleanup = server.cleanup_dead_nodes();
        if let Err(e) = &cleanup {
            eprintln!("pg_spd_spdk_io: final IPC cleanup: {e}");
        }
        outcome.and(cleanup)
    }
}

struct Scheduler {
    requests: queue::Receiver<Message>,
    complete: queue::Sender<Message>,
    buffered: bool,
}

fn conflicts(a: Header, b: Header) -> bool {
    a.relation == b.relation
        && (a.operation == Operation::BufferedWrite || b.operation == Operation::BufferedWrite)
        && a.block < b.block + b.count
        && b.block < a.block + a.count
}

impl ReactorOwner {
    pub async fn run(self, store: &mut PageStore<impl SharedIoBackend>) -> io::Result<()> {
        if self.scheduler.buffered && !store.supports_shared_writes() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "concurrent writes require page size aligned to the storage I/O unit",
            ));
        }
        let identity = store.identity();
        match self.startup {
            Startup::Thread(ready) => {
                ready.try_send(Some(identity)).map_err(io::Error::other)?;
                self.scheduler.run(store).await
            }
            Startup::Polled(frontend) => {
                // Do not cancel the other half while a mutation is in flight.
                let (ipc, storage) =
                    futures_util::future::join(frontend.run(identity), self.scheduler.run(store))
                        .await;
                ipc.and(storage)
            }
        }
    }
}

impl Scheduler {
    fn concurrent(&self, op: Operation) -> bool {
        op == Operation::Read || (self.buffered && op == Operation::BufferedWrite)
    }

    /// Execute accepted mutations even when their client has disconnected,
    /// and drain every group before a boundary.
    async fn run(mut self, store: &mut PageStore<impl SharedIoBackend>) -> io::Result<()> {
        while let Some(mut message) = self.requests.recv().await {
            if self.concurrent(message.frame.header.operation) {
                if self.requests.max_capacity() == 1 {
                    let reply = page_io(store, message).await;
                    self.reply(reply).inspect_err(|_| store.fence())?;
                    continue;
                }
                match self.io_group(message, |job| page_io(store, job)).await {
                    Ok(Some(boundary)) => message = boundary,
                    Ok(None) => continue,
                    Err(error) => {
                        store.fence();
                        return Err(error);
                    }
                }
            }
            message.frame = dispatch(store, message.frame).await;
            self.reply(message).inspect_err(|_| store.fence())?;
        }
        store.sync().await
    }

    fn reply(&self, reply: Message) -> io::Result<()> {
        self.complete
            .try_send(reply)
            .map_err(|e| io::Error::other(format!("delivering reactor completion: {e}")))
    }

    async fn io_group<F: Future<Output = Message>>(
        &mut self,
        first: Message,
        execute: impl Fn(Message) -> F,
    ) -> io::Result<Option<Message>> {
        let mut jobs = FuturesUnordered::new();
        let mut active = [None; 4];
        let mut waiting: Vec<Message> = Vec::new();
        let mut boundary = None;
        active[first.slot] = Some(first.frame.header);
        jobs.push(execute(first));
        while !jobs.is_empty() {
            tokio::select! {
                biased;
                Some(reply) = jobs.next() => {
                    active[reply.slot] = None;
                    self.reply(reply)?;
                }
                Some(next) = self.requests.recv(), if boundary.is_none() && jobs.len() + waiting.len() < self.requests.max_capacity() => {
                    if !self.concurrent(next.frame.header.operation) {
                        boundary = Some(next);
                        continue;
                    }
                    if waiting.is_empty() && (!self.buffered || !active.iter().flatten().any(|&h| conflicts(h, next.frame.header))) {
                        active[next.slot] = Some(next.frame.header);
                        jobs.push(execute(next));
                        continue;
                    }
                    waiting.push(next);
                }
            }
            // Keep whole requests reserved across DMA chunks. An independent
            // range can pass a waiter, but never an earlier conflicting waiter.
            let mut i = 0;
            while i < waiting.len() {
                let header = waiting[i].frame.header;
                if active.iter().flatten().any(|&h| conflicts(h, header))
                    || waiting[..i]
                        .iter()
                        .any(|job| conflicts(job.frame.header, header))
                {
                    i += 1;
                    continue;
                }
                active[waiting[i].slot] = Some(header);
                jobs.push(execute(waiting.remove(i)));
            }
        }
        Ok(boundary)
    }
}

async fn page_io(store: &PageStore<impl SharedIoBackend>, mut job: Message) -> Message {
    if let Some(sample) = &mut job.sample {
        sample.started = Instant::now();
    }
    let request = job.frame.header;
    let relation = request.relation.expect("validated page operation");
    let operation = async {
        if request.operation == Operation::BufferedWrite {
            store
                .write_pages_buffered_shared(relation, request.block, &job.frame.payload)
                .await?;
            return Ok((0, vec![]));
        }
        let mut pages = vec![0; request.identity.page_bytes(request.count)?];
        store
            .read_pages_shared(relation, request.block, &mut pages)
            .await?;
        Ok((request.count, pages))
    };
    #[cfg(feature = "telemetry")]
    let operation = tracing::Instrument::instrument(operation, job.span.clone());
    let result = operation.await;
    job.frame = match result {
        Ok((count, payload)) => Frame {
            header: request.response(Status::Ok, count, payload.len()),
            payload,
        },
        Err(error) => failure(request, &error, store.is_fenced()),
    };
    if let Some(sample) = &mut job.sample {
        sample.finished = Instant::now();
    }
    job
}

async fn receive(
    server: &shm::Server,
    identity: StoreIdentity,
    submit: queue::Sender<Message>,
    mut replies: queue::Receiver<Message>,
    profile: Option<&ReactorProfile>,
    ipc_mode: ReactorIpc,
    stop: impl Fn() -> bool,
) -> io::Result<()> {
    // The duplicated listener descriptor is owned until reactor deregistration.
    let events = if ipc_mode != ReactorIpc::Threaded {
        None
    } else {
        Some(unsafe {
            AsyncFd::register_with_interest(
                server.notification_fd()?,
                tokio::io::Interest::READABLE,
            )
        }?)
    };
    let mut slots: Vec<Option<crate::Admitted<shm::Request>>> =
        (0..submit.max_capacity()).map(|_| None).collect();
    let mut cleanup = Instant::now();
    loop {
        if Instant::now() >= cleanup {
            server.cleanup_dead_nodes()?;
            cleanup = Instant::now() + Duration::from_secs(1);
        }
        let mut received = false;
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
            received = true;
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
                let request = crate::Admitted::new(request, frame.header);
                respond(server, &request, &error, None);
                continue;
            }
            let request = crate::Admitted::new(request, frame.header);
            let sample = profile
                .map(|p| p.admit(frame.header))
                .transpose()?
                .flatten();
            submit
                .try_send(Message {
                    slot,
                    frame,
                    sample,
                    #[cfg(feature = "telemetry")]
                    span: request.span(),
                })
                .map_err(|e| io::Error::other(format!("submitting reactor request: {e}")))?;
            *loan = Some(request);
        }
        let stopping = stop();
        if stopping && slots.iter().all(Option::is_none) {
            return Ok(());
        }
        let reply = if let Some(events) = &events {
            tokio::select! {
                biased;
                reply = replies.recv() => reply,
                readiness = events.readable(), if !stopping && slots.iter().any(Option::is_none) => {
                    let mut readiness = readiness?;
                    server.drain_notifications()?;
                    readiness.clear_ready();
                    continue;
                }
                _ = tokio::time::sleep(Duration::from_millis(100)) => continue,
            }
        } else {
            if received {
                server.drain_notifications()?;
            }
            match replies.try_recv() {
                Ok(reply) => Some(reply),
                Err(queue::error::TryRecvError::Disconnected) => None,
                Err(queue::error::TryRecvError::Empty) => {
                    // The executor's yield alone never gives up the Linux CPU.
                    // A retained loan may need the very next SPDK poll to finish.
                    if ipc_mode == ReactorIpc::PollYield && slots.iter().all(Option::is_none) {
                        thread::yield_now();
                    }
                    // Return control to the storage future and spdk_thread_poll.
                    tokio::task::yield_now().await;
                    continue;
                }
            }
        };
        let Message {
            slot,
            frame,
            sample,
            ..
        } = reply.ok_or_else(|| io::Error::other("storage owner stopped"))?;
        let request = slots
            .get_mut(slot)
            .and_then(Option::take)
            .ok_or_else(|| io::Error::other("completion for inactive IPC slot"))?;
        if let Some(sample) = sample {
            let received = Instant::now();
            let mut timings = shm::ReplyTimings::default();
            let delivered = respond(server, &request, &frame, Some(&mut timings));
            profile.expect("sampled request").finish(
                *sample,
                received,
                timings,
                delivered && frame.header.status == Status::Ok,
            )?;
        } else {
            respond(server, &request, &frame, None);
        }
    }
}

fn respond(
    server: &shm::Server,
    request: &crate::Admitted<shm::Request>,
    reply: &Frame,
    timings: Option<&mut shm::ReplyTimings>,
) -> bool {
    let result = server.respond_with_timings(&request.loan, reply, timings);
    #[cfg(feature = "telemetry")]
    request.finish(reply.header.status, result.is_ok());
    if let Err(e) = result {
        eprintln!("pg_spd_spdk_io: completion not delivered: {e}");
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::support;
    use futures_util::FutureExt;
    use pg_spd_protocol::{Fork, MAX_HEADER_BYTES, RelationId, encode_message};
    use pg_spd_storage::{file::FileBackend, store::OperationMode};

    fn job(slot: usize, frame: Frame) -> Message {
        Message {
            slot,
            frame,
            sample: None,
            #[cfg(feature = "telemetry")]
            span: tracing::Span::none(),
        }
    }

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
        if matches!(
            op,
            Operation::Read | Operation::BufferedWrite | Operation::Write
        ) {
            header.relation = Some(RelationId {
                tablespace: 8000,
                database: 100,
                relfilenumber: 200,
                fork: Fork::Main,
            });
            header.block = block;
            header.count = 1;
            if op != Operation::Read {
                header.payload_len = header.identity.page_size;
            }
        }
        header.validate_request().unwrap();
        Frame {
            header,
            payload: vec![0; header.payload_len as usize],
        }
    }

    #[test]
    fn same_fork_reads_finish_out_of_order_but_cannot_cross_sync() -> io::Result<()> {
        futures_executor::block_on(async {
            let (tx, requests) = queue::channel(4);
            let (complete, mut rx) = queue::channel(4);
            let mut owner = Scheduler {
                requests,
                complete,
                buffered: false,
            };
            tx.try_send(job(1, request(Operation::Read, 1))).unwrap();
            tx.try_send(job(2, request(Operation::Sync, 0))).unwrap();
            tx.try_send(job(3, request(Operation::Read, 2))).unwrap();
            let gate = tokio::sync::Notify::new();
            let mut group = Box::pin(owner.io_group(
                job(0, request(Operation::Read, 0)),
                |message| {
                    let gate = &gate;
                    async move {
                        let h = message.frame.header;
                        assert!(h.block < 2, "a later read passed sync");
                        if h.block == 0 {
                            gate.notified().await;
                        }
                        message
                    }
                },
            ));
            assert!(group.as_mut().now_or_never().is_none());
            assert_eq!(rx.try_recv().unwrap().slot, 1);
            assert!(rx.is_empty());
            gate.notify_one();
            let boundary = group.await?.expect("sync boundary");
            assert_eq!(
                (boundary.slot, boundary.frame.header.operation),
                (2, Operation::Sync)
            );
            assert_eq!(rx.try_recv().unwrap().slot, 0);
            assert_eq!(owner.requests.try_recv().unwrap().slot, 3);
            Ok(())
        })
    }

    #[test]
    fn queued_overwrite_orders_its_entire_range_but_not_adjacent_pages() -> io::Result<()> {
        futures_executor::block_on(async {
            let (tx, requests) = queue::channel(4);
            let (complete, mut rx) = queue::channel(4);
            let mut owner = Scheduler {
                requests,
                complete,
                buffered: true,
            };
            let write = |block, count| {
                let mut f = request(Operation::BufferedWrite, block);
                f.header.count = count;
                f.header.payload_len = count * f.header.identity.page_size;
                f.payload.resize(f.header.payload_len as usize, 0);
                f.header.validate_request().unwrap();
                f
            };
            // [31,33) waits for the tail of [0,32). The read at 32 conflicts
            // only with the queued write. The adjacent write may pass both.
            tx.try_send(job(1, write(31, 2))).unwrap();
            tx.try_send(job(2, request(Operation::Read, 32))).unwrap();
            tx.try_send(job(3, write(33, 1))).unwrap();
            let first = tokio::sync::Notify::new();
            let second = tokio::sync::Notify::new();
            let mut group = Box::pin(owner.io_group(job(0, write(0, 32)), |message| {
                let gates = (&first, &second);
                async move {
                    match message.frame.header.block {
                        0 => gates.0.notified().await,
                        31 => gates.1.notified().await,
                        32 | 33 => (),
                        _ => panic!("page passed a durable write"),
                    }
                    message
                }
            }));
            assert!(group.as_mut().now_or_never().is_none());
            assert_eq!(rx.try_recv().unwrap().slot, 3);
            assert!(rx.is_empty());
            tx.try_send(job(3, request(Operation::Write, 40))).unwrap();
            first.notify_one();
            assert!(group.as_mut().now_or_never().is_none());
            assert_eq!(rx.try_recv().unwrap().slot, 0);
            assert!(rx.is_empty());
            tx.try_send(job(0, request(Operation::Read, 41))).unwrap();
            second.notify_one();
            let boundary = group.await?.expect("durable write boundary");
            assert_eq!(
                (boundary.slot, boundary.frame.header.operation),
                (3, Operation::Write)
            );
            assert_eq!(rx.try_recv().unwrap().slot, 1);
            assert_eq!(rx.try_recv().unwrap().slot, 2);
            assert_eq!(owner.requests.try_recv().unwrap().slot, 0);
            Ok(())
        })
    }

    #[test]
    fn ipc_slots_bound_admission_and_route_reordered_replies_during_shutdown() -> io::Result<()> {
        for mode in [
            ReactorIpc::Threaded,
            ReactorIpc::Poll,
            ReactorIpc::PollYield,
        ] {
            reordered_replies(mode)?;
        }
        Ok(())
    }

    fn reordered_replies(mode: ReactorIpc) -> io::Result<()> {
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
            let profile = ReactorProfile::new(1)?;
            let ipc = receive(
                &server,
                header.identity,
                submit,
                replies,
                Some(&profile),
                mode,
                || stop.get(),
            );
            let owner = async {
                let first = send(0)?;
                let a = requests.recv().await.unwrap();
                assert!(a.sample.is_none());
                profile
                    .started
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                let second = send(1)?;
                let b = requests.recv().await.unwrap();
                let second_slot = b.slot;
                let third = send(2)?;
                assert_ne!(a.slot, b.slot);
                let reply = |mut job: Message, text: &str| {
                    job.frame = Frame::error(header, Status::Io, text);
                    complete.try_send(job).unwrap();
                };
                reply(b, "second");
                let c = requests.recv().await.unwrap();
                assert_eq!(c.slot, second_slot);
                profile
                    .stopped
                    .store(true, std::sync::atomic::Ordering::Relaxed);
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
            let report = profile.report()?;
            assert_eq!(report["reads"]["failed"], 2);
            assert_eq!(report["reads"]["unfinished"], 0);
            assert_eq!(report["reads"]["stages"]["total"]["samples"], 0);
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
            ReactorDepth::Reads(1),
            ReactorIpc::Threaded,
            None,
            || false,
            |_| Ok(()),
        )
        .expect_err("owner did not open a store");
        assert!(error.to_string().contains("before IPC startup"));
        assert!(ipc.path().read_dir()?.next().is_none());
        Ok(())
    }
}
