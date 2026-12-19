#![cfg(feature = "shm")]

mod support;

use std::{
    fs,
    io::{self, ErrorKind},
    os::{fd::AsRawFd, unix::fs::PermissionsExt},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use pg_spd_protocol::{
    Fork, Frame, Header, MAX_MESSAGE_BYTES, Operation, OperationMode, RelationId, Status,
    StoreIdentity,
    client::{Client, ReadCopyTimings, ReadPipeline},
    decode_message,
    profile::READ_COPY_BYTES,
    shm,
};
use support::TestDirectory;

const IDENTITY: StoreIdentity = StoreIdentity {
    cluster_id: 12345,
    page_size: 8192,
};
const RELATION: RelationId = RelationId {
    tablespace: 8000,
    database: 100,
    relfilenumber: 200,
    fork: Fork::Main,
};
const TIMEOUT: Duration = Duration::from_secs(3);

fn receive(server: &shm::Server) -> io::Result<shm::Request> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(request) = server.receive()? {
            return Ok(request);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(ErrorKind::TimedOut, "test peer request"));
        }
        server.wait()?;
    }
}

fn hello(server: &shm::Server) -> io::Result<()> {
    let request = receive(server)?;
    let frame = decode_message(request.payload())?;
    assert_eq!(frame.header.operation, Operation::Hello);
    server.respond(
        &request,
        &Frame {
            header: frame.header.response(Status::Ok, 0, 0),
            payload: vec![],
        },
    )
}

fn with_peer(
    peer: impl FnOnce(&shm::Server) -> io::Result<()> + Send,
    client: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    with_depth(1, peer, client)
}

fn with_depth(
    depth: usize,
    peer: impl FnOnce(&shm::Server) -> io::Result<()> + Send,
    client: impl FnOnce(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let root = directory.ipc();
    thread::scope(|scope| {
        let (ready, readiness) = mpsc::sync_channel(1);
        let (finished, client_done) = mpsc::sync_channel(1);
        let task = scope.spawn(move || {
            let server = shm::Server::create_with_depth(root, 1, depth, false);
            ready
                .send(
                    server
                        .as_ref()
                        .map(|_| ())
                        .map_err(|error| io::Error::new(error.kind(), error.to_string())),
                )
                .map_err(io::Error::other)?;
            let server = server?;
            let result = peer(&server);
            let completion = client_done.recv_timeout(TIMEOUT).map_err(io::Error::other);
            result.and(completion)
        });
        let result = readiness
            .recv_timeout(TIMEOUT)
            .map_err(io::Error::other)
            .and_then(|ready| ready)
            .and_then(|()| client(root));
        finished.send(()).map_err(io::Error::other)?;
        let peer_result = task.join().expect("peer must not panic");
        result.and(peer_result)
    })
}

#[test]
fn pipeline_reaps_out_of_order_and_refills_one_port_without_losing_events() -> io::Result<()> {
    let (go, start) = mpsc::sync_channel(1);
    let (sent, ready) = mpsc::sync_channel(1);
    with_depth(
        4,
        move |server| {
            hello(server)?;
            let mut reads = Vec::new();
            for block in 0..4 {
                let request = receive(server)?;
                let header = decode_message(request.payload())?.header;
                assert_eq!(header.block, block);
                assert_eq!(header.operation, Operation::Read);
                reads.push((request, header));
            }
            start.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            let (request, header) = reads.remove(2);
            server.respond(&request, &Frame::error(header, Status::NotFound, "missing"))?;
            drop(request);
            let request = receive(server)?;
            let header = decode_message(request.payload())?.header;
            assert_eq!(header.block, 4);
            reads.push((request, header));
            for (request, header) in reads.iter().rev() {
                server.respond(
                    request,
                    &Frame {
                        header: header.response(Status::Ok, 1, 8192),
                        payload: vec![header.block as u8; 8192],
                    },
                )?;
            }
            sent.send(()).map_err(io::Error::other)
        },
        |root| {
            let mut pipeline = ReadPipeline::connect(root, IDENTITY, 7, TIMEOUT, 4)?;
            assert_eq!(
                pipeline.submit(RELATION, u32::MAX, 1).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            let mut ids = Vec::new();
            for block in 0..4 {
                ids.push(pipeline.submit(RELATION, block, 1)?);
            }
            assert_eq!(
                pipeline.submit(RELATION, 4, 1).unwrap_err().kind(),
                ErrorKind::WouldBlock
            );
            assert!(pipeline.try_next(|_, _| ())?.is_none());
            go.send(()).map_err(io::Error::other)?;
            pipeline.wait_next(|request, result| {
                assert_eq!(request.request_id, ids[2]);
                assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
            })?;
            ids.push(pipeline.submit(RELATION, 4, 1)?);
            assert_eq!(ids[4], ids[3] + 1);
            ready.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            let mut seen = Vec::new();
            for _ in 0..4 {
                let block = pipeline
                    .try_next(|request, result| {
                        assert_eq!(request.request_id, ids[request.block as usize]);
                        assert_eq!(result.unwrap(), vec![request.block as u8; 8192]);
                        request.block
                    })?
                    .expect("all replies queued");
                seen.push(block);
            }
            seen.sort();
            assert_eq!(seen, [0, 1, 3, 4]);
            assert!(pipeline.try_next(|_, _| ())?.is_none());
            Ok(())
        },
    )
}

#[test]
fn pipeline_mismatch_releases_all_pending_loans_and_disables_submission() -> io::Result<()> {
    let (done, check) = mpsc::sync_channel(1);
    with_depth(
        2,
        move |server| {
            hello(server)?;
            let first = receive(server)?;
            let second = receive(server)?;
            let header = decode_message(first.payload())?.header;
            server.respond(
                &second,
                &Frame {
                    header: header.response(Status::Ok, 1, 8192),
                    payload: vec![0; 8192],
                },
            )?;
            check.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            assert!(!first.is_connected() && !second.is_connected());
            assert!(server.receive()?.is_none());
            Ok(())
        },
        |root| {
            let mut pipeline = ReadPipeline::connect(root, IDENTITY, 7, TIMEOUT, 2)?;
            pipeline.submit(RELATION, 0, 1)?;
            pipeline.submit(RELATION, 1, 1)?;
            assert_eq!(
                pipeline
                    .wait_next(|_, _| panic!("invalid response exposed"))
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData
            );
            assert_eq!(
                pipeline.submit(RELATION, 2, 1).unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            done.send(()).map_err(io::Error::other)
        },
    )
}

#[test]
fn pipeline_requires_negotiated_capacity_and_enforces_submission_deadlines() -> io::Result<()> {
    with_depth(
        2,
        |server| {
            hello(server)?;
            let first = receive(server)?;
            let second = receive(server)?;
            let deadline = Instant::now() + TIMEOUT;
            while first.is_connected() || second.is_connected() {
                assert!(Instant::now() < deadline);
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        },
        |root| {
            assert!(ReadPipeline::connect(root, IDENTITY, 7, TIMEOUT, 4).is_err());
            let mut pipeline =
                ReadPipeline::connect(root, IDENTITY, 7, Duration::from_millis(300), 2)?;
            pipeline.submit(RELATION, 0, 1)?;
            pipeline.submit(RELATION, 1, 1)?;
            assert_eq!(
                pipeline.wait_next(|_, _| ()).unwrap_err().kind(),
                ErrorKind::TimedOut
            );
            assert_eq!(
                pipeline.try_next(|_, _| ()).unwrap_err().kind(),
                ErrorKind::NotConnected
            );
            Ok(())
        },
    )
}

#[test]
fn sampled_host_observer_runs_after_pending_release_without_changing_response() -> io::Result<()> {
    struct SampleWait {
        observed: mpsc::SyncSender<()>,
        checked: mpsc::Receiver<()>,
        release: mpsc::SyncSender<()>,
        replied: mpsc::Receiver<()>,
        reading: bool,
        waits: usize,
        copied: Arc<AtomicBool>,
    }
    impl shm::Wait for SampleWait {
        fn sample_exchange(&mut self, header: Header) -> bool {
            self.reading = header.operation == Operation::Read;
            self.reading
        }
        fn record_exchange(
            &mut self,
            header: Header,
            timings: &shm::ExchangeTimings,
            elapsed: Duration,
            failed: bool,
        ) {
            assert_eq!(header.operation, Operation::Read);
            assert!(!failed);
            assert!(self.copied.load(Ordering::Relaxed));
            assert_eq!(self.waits, 2);
            assert_eq!(timings.pre_send.token.calls, 1);
            assert_eq!(timings.pre_send.server_id.calls, 1);
            assert_eq!(timings.pending.server_id.calls, 2);
            assert_eq!(timings.pending.token.calls, 1);
            assert!(timings.response_payload_copy <= timings.response_poll);
            assert!(
                timings.wait_preparation
                    + timings.encoding
                    + timings.owner_check_time()
                    + timings.request_loan
                    + timings.request_send
                    + timings.notification
                    + timings.response_poll
                    + timings.response_wait
                    <= elapsed
            );
            self.observed.send(()).expect("observer signal");
            self.checked
                .recv_timeout(TIMEOUT)
                .expect("pending-release check");
        }
        fn wait(
            &mut self,
            notifications: shm::Notifications<'_>,
            timeout: Duration,
        ) -> io::Result<()> {
            if !self.reading {
                return notifications.wait(timeout);
            }
            assert!(timeout <= Duration::from_millis(100));
            self.waits += 1;
            if self.waits == 2 {
                self.release.send(()).map_err(io::Error::other)?;
                self.replied
                    .recv_timeout(TIMEOUT)
                    .map_err(io::Error::other)?;
            }
            Ok(())
        }
    }
    let (observed, observation) = mpsc::sync_channel(1);
    let (checked, check) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let (reply, replied) = mpsc::sync_channel(1);
    with_peer(
        move |server| {
            hello(server)?;
            let request = receive(server)?;
            let frame = decode_message(request.payload())?;
            released.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            server.respond(
                &request,
                &Frame {
                    header: frame.header.response(Status::Ok, 16, READ_COPY_BYTES),
                    payload: (0..READ_COPY_BYTES).map(|i| (i / 8192) as u8).collect(),
                },
            )?;
            reply.send(()).map_err(io::Error::other)?;
            observation
                .recv_timeout(TIMEOUT)
                .map_err(io::Error::other)?;
            assert!(
                !request.is_connected(),
                "observer held the pending response"
            );
            checked.send(()).map_err(io::Error::other)?;
            Ok(())
        },
        move |root| {
            let copied = Arc::new(AtomicBool::new(false));
            let mut client = Client::connect_with_wait(
                root,
                IDENTITY,
                1,
                TIMEOUT,
                SampleWait {
                    observed,
                    checked: check,
                    release,
                    replied,
                    reading: false,
                    waits: 0,
                    copied: copied.clone(),
                },
            )?;
            let mut pages = (0..16).map(|_| vec![255; 8192]).collect::<Vec<_>>();
            let mut t = ReadCopyTimings::default();
            t.transport.pre_send.token.calls = 11;
            assert!(client.next_request_is_sampled(2));
            client.read_pages_scoped(RELATION, 0, READ_COPY_BYTES, Some(&mut t), |bytes| {
                for (src, dst) in bytes.as_chunks::<8192>().0.iter().zip(&mut pages) {
                    dst.copy_from_slice(src);
                }
                copied.store(true, Ordering::Relaxed);
            })?;
            assert!(!client.next_request_is_sampled(2));
            for (i, dst) in pages.iter().enumerate() {
                assert!(dst.iter().all(|&b| b == i as u8));
            }
            assert_eq!(t.transport.pre_send.token.calls, 1);
            assert!(t.transport.response_payload_copy <= t.transport.response_poll);
            assert!(t.transport.response_poll <= t.typed_exchange);
            Ok(())
        },
    )
}

#[test]
fn rejected_read_skips_consumer_but_allows_next_request() -> io::Result<()> {
    with_peer(
        |server| {
            hello(server)?;
            let request = receive(server)?;
            let frame = decode_message(request.payload())?;
            server.respond(
                &request,
                &Frame::error(frame.header, Status::NotFound, "missing relation"),
            )?;
            drop(request);
            let ping = receive(server)?;
            let frame = decode_message(ping.payload())?;
            assert_eq!(frame.header.operation, Operation::Ping);
            server.respond(
                &ping,
                &Frame {
                    header: frame.header.response(Status::Ok, 0, 0),
                    payload: vec![],
                },
            )
        },
        |root| {
            let mut client = Client::connect(root, IDENTITY, 1, TIMEOUT)?;
            let error = client
                .read_pages_scoped(RELATION, 0, 8192, None, |_| {
                    panic!("rejected data reached consumer")
                })
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::NotFound);
            client.ping()
        },
    )
}

#[test]
fn copy_profiling_never_exposes_a_mismatched_read() -> io::Result<()> {
    for wrong_id in [false, true] {
        with_peer(
            move |server| {
                hello(server)?;
                let request = receive(server)?;
                let frame = decode_message(request.payload())?;
                let mut reply =
                    frame
                        .header
                        .response(Status::Ok, frame.header.count, READ_COPY_BYTES);
                if wrong_id {
                    reply.request_id += 1;
                } else {
                    reply.count -= 1;
                }
                server.respond(
                    &request,
                    &Frame {
                        header: reply,
                        payload: vec![3; READ_COPY_BYTES],
                    },
                )
            },
            |root| {
                let mut client = Client::connect(root, IDENTITY, 1, TIMEOUT)?;
                let mut pages = vec![17; READ_COPY_BYTES];
                let mut timings = ReadCopyTimings::default();
                assert_eq!(
                    client
                        .read_pages_with_timings(RELATION, 0, &mut pages, Some(&mut timings))
                        .unwrap_err()
                        .kind(),
                    ErrorKind::InvalidData
                );
                assert!(pages.iter().all(|&b| b == 17));
                assert_eq!(timings.copy_out, Duration::ZERO);
                assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[test]
fn unwinding_a_scoped_copy_releases_the_loan_and_poisoned_client_never_replays() -> io::Result<()> {
    let (done, unwound) = mpsc::sync_channel(1);
    with_peer(
        move |server| {
            hello(server)?;
            let request = receive(server)?;
            let header = decode_message(request.payload())?.header;
            server.respond(
                &request,
                &Frame {
                    header: header.response(Status::Ok, 1, 8192),
                    payload: vec![3; 8192],
                },
            )?;
            unwound.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            assert!(!request.is_connected());
            assert!(server.receive()?.is_none());
            Ok(())
        },
        |root| {
            let mut client = Client::connect(root, IDENTITY, 1, TIMEOUT)?;
            let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                client
                    .read_pages_scoped(RELATION, 0, 8192, None, |_| panic!("injected copy unwind"))
            }));
            assert!(panic.is_err());
            assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);
            done.send(()).map_err(io::Error::other)
        },
    )
}

#[test]
fn short_deadline_keeps_both_checks_before_the_first_wait() -> io::Result<()> {
    struct FirstWait {
        counts: Option<(u64, u64)>,
    }
    impl shm::Wait for FirstWait {
        fn sample_exchange(&mut self, _: Header) -> bool {
            true
        }
        fn wait(&mut self, _: shm::Notifications<'_>, _: Duration) -> io::Result<()> {
            Err(io::Error::other("reached first wait"))
        }
        fn record_exchange(
            &mut self,
            _: Header,
            timings: &shm::ExchangeTimings,
            _: Duration,
            failed: bool,
        ) {
            assert!(failed);
            assert_eq!(timings.pre_send.token.calls, 1);
            assert_eq!(timings.pre_send.server_id.calls, 1);
            self.counts = Some((timings.pending.token.calls, timings.pending.server_id.calls));
        }
    }
    let directory = TestDirectory::new()?;
    for (polled, operation, notified) in [
        (false, Operation::Read, true),
        (true, Operation::Read, !cfg!(feature = "adaptive-poll")),
        (true, Operation::Sync, true),
    ] {
        let server = if polled {
            shm::Server::create_polled(directory.ipc(), 1)?
        } else {
            shm::Server::create(directory.ipc(), 1)?
        };
        let fd = server.notification_fd()?;
        let client = shm::Client::open(directory.ipc())?;
        let mut header = Header::request(operation, IDENTITY, 17);
        header.request_id = 1;
        if operation == Operation::Read {
            header.relation = Some(RELATION);
            header.count = 1;
        }
        let mut wait = FirstWait { counts: None };
        let error = client
            .exchange_with_wait(
                header,
                &[],
                Instant::now() + Duration::from_millis(100),
                &mut wait,
            )
            .err()
            .expect("injected first wait failure");
        assert_eq!(error.to_string(), "reached first wait");
        assert_eq!(wait.counts, Some((1, 1)));
        let mut event = libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // The server has not consumed any events and the send has returned.
        assert_eq!(unsafe { libc::poll(&mut event, 1, 0) }, i32::from(notified));
    }
    Ok(())
}

#[test]
fn mismatched_completions_fence_the_client() -> io::Result<()> {
    with_peer(
        |server| {
            hello(server)?;
            let request = receive(server)?;
            let frame = decode_message(request.payload())?;
            let mut response = frame.header.response(Status::Ok, 0, 0);
            response.request_id += 1;
            server.respond(
                &request,
                &Frame {
                    header: response,
                    payload: vec![],
                },
            )
        },
        |root| {
            let mut client = Client::connect(root, IDENTITY, 1, TIMEOUT)?;
            assert_eq!(
                client
                    .create(RELATION, OperationMode::Normal)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData
            );
            assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);
            Ok(())
        },
    )
}

#[test]
fn lost_completions_do_not_replay_mutations() -> io::Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let peer_calls = calls.clone();
    with_peer(
        move |server| {
            hello(server)?;
            let request = receive(server)?;
            let frame = decode_message(request.payload())?;
            assert_eq!(frame.header.operation, Operation::Create);
            peer_calls.fetch_add(1, Ordering::Relaxed);
            drop(request);
            Ok(())
        },
        |root| {
            let mut client = Client::connect(root, IDENTITY, 2, TIMEOUT)?;
            assert!(client.create(RELATION, OperationMode::Normal).is_err());
            assert_eq!(
                client
                    .create(RELATION, OperationMode::Normal)
                    .unwrap_err()
                    .kind(),
                ErrorKind::NotConnected
            );
            Ok(())
        },
    )?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    Ok(())
}

#[test]
fn completion_deadlines_are_bounded_and_do_not_cancel_accepted_work() -> io::Result<()> {
    with_peer(
        |server| {
            hello(server)?;
            let request = receive(server)?;
            let frame = decode_message(request.payload())?;
            assert_eq!(frame.header.operation, Operation::Create);
            thread::sleep(Duration::from_millis(250));
            assert!(
                !request.is_connected(),
                "client deadline must release its pending loan"
            );
            Ok(())
        },
        |root| {
            let mut client = Client::connect(root, IDENTITY, 3, Duration::from_millis(150))?;
            let start = Instant::now();
            assert_eq!(
                client
                    .create(RELATION, OperationMode::Normal)
                    .unwrap_err()
                    .kind(),
                ErrorKind::TimedOut
            );
            assert!(start.elapsed() < Duration::from_secs(1));
            assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);
            Ok(())
        },
    )
}

#[test]
fn host_preparation_failure_never_submits_or_replays_a_mutation() -> io::Result<()> {
    struct PrepareWait(Arc<AtomicBool>);

    impl shm::Wait for PrepareWait {
        fn prepare(&mut self, _notifications: shm::Notifications<'_>) -> io::Result<()> {
            if self.0.load(Ordering::Relaxed) {
                return Err(io::Error::other("host wait preparation failed"));
            }
            Ok(())
        }

        fn wait(
            &mut self,
            notifications: shm::Notifications<'_>,
            timeout: Duration,
        ) -> io::Result<()> {
            notifications.wait(timeout)
        }
    }

    let armed = Arc::new(AtomicBool::new(false));
    let (attempted, attempt) = mpsc::sync_channel(1);
    with_peer(
        move |server| {
            hello(server)?;
            attempt.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
            assert!(
                server.receive()?.is_none(),
                "unprepared mutation was submitted"
            );
            Ok(())
        },
        |root| {
            let mut client =
                Client::connect_with_wait(root, IDENTITY, 6, TIMEOUT, PrepareWait(armed.clone()))?;
            armed.store(true, Ordering::Relaxed);
            assert!(
                client
                    .create(RELATION, OperationMode::Normal)
                    .unwrap_err()
                    .to_string()
                    .contains("preparation failed")
            );
            assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);
            attempted.send(()).map_err(io::Error::other)?;
            Ok(())
        },
    )
}

#[test]
fn host_wait_errors_and_unwinding_release_loans_without_replay() -> io::Result<()> {
    struct HostWait {
        armed: Arc<AtomicBool>,
        accepted: mpsc::Receiver<()>,
        unwind: bool,
    }

    impl shm::Wait for HostWait {
        fn wait(
            &mut self,
            notifications: shm::Notifications<'_>,
            timeout: Duration,
        ) -> io::Result<()> {
            if !self.armed.load(Ordering::Relaxed) {
                return notifications.wait(timeout);
            }
            self.accepted
                .recv_timeout(TIMEOUT)
                .map_err(io::Error::other)?;
            assert!(!self.unwind, "host interrupt unwinding");
            Err(io::Error::new(ErrorKind::Interrupted, "host cancelled"))
        }
    }

    for unwind in [false, true] {
        let armed = Arc::new(AtomicBool::new(false));
        let (accepted, acceptance) = mpsc::sync_channel(1);
        let (abandoned, abandonment) = mpsc::sync_channel(1);
        with_peer(
            move |server| {
                hello(server)?;
                let request = receive(server)?;
                assert_eq!(
                    decode_message(request.payload())?.header.operation,
                    Operation::Create
                );
                accepted.send(()).map_err(io::Error::other)?;
                abandonment
                    .recv_timeout(TIMEOUT)
                    .map_err(io::Error::other)?;
                assert!(!request.is_connected(), "pending loan leaked");
                assert!(server.receive()?.is_none(), "mutation replayed");
                Ok(())
            },
            |root| {
                let mut client = Client::connect_with_wait(
                    root,
                    IDENTITY,
                    5,
                    TIMEOUT,
                    HostWait {
                        armed: armed.clone(),
                        accepted: acceptance,
                        unwind,
                    },
                )?;
                armed.store(true, Ordering::Relaxed);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    client.create(RELATION, OperationMode::Normal)
                }));
                if unwind {
                    assert!(result.is_err());
                } else {
                    assert_eq!(
                        result.expect("host error, not panic").unwrap_err().kind(),
                        ErrorKind::Interrupted
                    );
                }
                assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);
                abandoned.send(()).map_err(io::Error::other)?;
                Ok(())
            },
        )?;
    }
    Ok(())
}

#[test]
fn profiled_connections_measure_hello_and_release_their_admission_slot() -> io::Result<()> {
    const HELLO_DELAY: Duration = Duration::from_millis(20);
    with_peer(
        |server| {
            for _ in 0..2 {
                let request = receive(server)?;
                let frame = decode_message(request.payload())?;
                assert_eq!(frame.header.operation, Operation::Hello);
                thread::sleep(HELLO_DELAY);
                server.respond(
                    &request,
                    &Frame {
                        header: frame.header.response(Status::Ok, 0, 0),
                        payload: vec![],
                    },
                )?;
            }
            Ok(())
        },
        |root| {
            let node = shm::ClientNode::new(root)?;
            for _ in 0..2 {
                let started = Instant::now();
                let (client, timings) =
                    Client::connect_with_node_profiled(&node, IDENTITY, 1, TIMEOUT)?;
                assert!(timings.hello >= HELLO_DELAY);
                let transport = timings.transport;
                let measured = transport.namespace_validation
                    + transport.request_service_open
                    + transport.owner_binding
                    + transport.client_port_creation
                    + transport.notification_setup
                    + transport.admission_cleanup
                    + timings.hello;
                assert!(measured <= started.elapsed(), "stage measurements overlap");
                let notifications = transport.notifications;
                assert!(
                    notifications.service_open
                        + notifications.listener_creation
                        + notifications.notifier_creation
                        <= transport.notification_setup,
                    "notification details overlap"
                );
                let hello = timings.exchange;
                assert!(
                    hello.wait_preparation
                        + hello.encoding
                        + hello.owner_check_time()
                        + hello.request_loan
                        + hello.request_send
                        + hello.notification
                        + hello.response_poll
                        + hello.response_wait
                        <= timings.hello,
                    "Hello details overlap"
                );
                drop(client);
            }
            Ok(())
        },
    )
}

#[test]
fn service_reopen_rejects_a_different_admission_capacity() -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let server = shm::Server::create_with_depth(directory.ipc(), 12, 2, false)?;
    let client = shm::Client::open(directory.ipc())?;
    drop(server);
    assert_eq!(
        shm::Server::create_with_depth(directory.ipc(), 8, 2, false)
            .err()
            .expect("capacity mismatch")
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        shm::Server::create(directory.ipc(), 12)
            .err()
            .expect("depth mismatch")
            .kind(),
        ErrorKind::InvalidInput
    );
    drop(shm::Server::create_with_depth(
        directory.ipc(),
        12,
        2,
        false,
    )?);
    drop(client);
    Ok(())
}

#[test]
fn idle_nodes_release_all_service_and_client_admission_slots() -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let _server = shm::Server::create(directory.ipc(), 1)?;
    let mut idle = Vec::new();
    for _ in 0..shm::DEFAULT_MAX_CLIENTS * 2 {
        let node = shm::ClientNode::new(directory.ipc())?;
        drop(shm::Client::open_with_node(&node)?);
        idle.push(node);
    }
    let active = shm::Client::open_with_node(&idle[0])?;
    assert_eq!(
        shm::Client::open_with_node(&idle[1])
            .map(drop)
            .expect_err("live limit")
            .kind(),
        ErrorKind::WouldBlock
    );
    drop(active);
    drop(shm::Client::open_with_node(&idle[1])?);
    Ok(())
}

#[test]
fn reused_nodes_recheck_namespace_privacy_and_directory_identity() -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let _server = shm::Server::create(directory.ipc(), 1)?;
    let node = shm::ClientNode::new(directory.ipc())?;
    fs::set_permissions(directory.ipc(), fs::Permissions::from_mode(0o755))?;
    let permissions = shm::Client::open_with_node(&node).map(drop);
    fs::set_permissions(directory.ipc(), fs::Permissions::from_mode(0o700))?;
    assert_eq!(
        permissions.expect_err("private IPC directory").kind(),
        ErrorKind::PermissionDenied
    );

    let saved = directory.path().join("saved-ipc");
    fs::rename(directory.ipc(), &saved)?;
    let replacement = (|| {
        fs::create_dir(directory.ipc())?;
        fs::set_permissions(directory.ipc(), fs::Permissions::from_mode(0o700))?;
        shm::Client::open_with_node(&node).map(drop)
    })();
    fs::rename(&saved, directory.ipc())?;
    assert_eq!(
        replacement.expect_err("directory identity").kind(),
        ErrorKind::NotConnected
    );
    drop(shm::Client::open_with_node(&node)?);
    Ok(())
}

#[test]
fn replacement_owner_in_the_same_process_never_receives_an_old_clients_mutation() -> io::Result<()>
{
    let directory = TestDirectory::new()?;
    let server = shm::Server::create_polled(directory.ipc(), 1)?;
    let node = shm::ClientNode::new(directory.ipc())?;
    let client = shm::Client::open_with_node(&node)?;
    drop(server);
    let replacement = shm::Server::create(directory.ipc(), 1)?;
    let mut header = Header::request(Operation::Create, IDENTITY, 9);
    header.request_id = 1;
    header.relation = Some(RELATION);
    let mut bytes = [0; pg_spd_protocol::MAX_HEADER_BYTES];
    let encoded = header.encode(&mut bytes)?;
    assert_eq!(
        client
            .send_raw(encoded)
            .expect_err("old owner must be rejected")
            .kind(),
        ErrorKind::NotConnected
    );
    assert!(
        replacement.receive()?.is_none(),
        "old mutation reached the replacement"
    );
    Ok(())
}

#[test]
fn client_and_pending_request_limits_release_without_lossy_overwrite() -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let server = shm::Server::create_with_depth(directory.ipc(), 1, 4, false)?;
    let client = shm::Client::open(directory.ipc())?;
    assert_eq!(
        shm::Client::open(directory.ipc())
            .err()
            .expect("client limit")
            .kind(),
        ErrorKind::WouldBlock
    );
    assert!(client.send_raw(&vec![0; MAX_MESSAGE_BYTES + 1]).is_err());
    let mut header = Header::request(Operation::Ping, IDENTITY, 4);
    header.request_id = 1;
    let mut encoded = [0; pg_spd_protocol::MAX_HEADER_BYTES];
    let bytes = header.encode(&mut encoded)?;
    let pending = client.send_raw(bytes)?;
    assert!(
        client.send_raw(bytes).is_err(),
        "only one pending request may be held"
    );
    let request = receive(&server)?;
    assert_eq!(decode_message(request.payload())?.header, header);
    server.respond(
        &request,
        &Frame {
            header: header.response(Status::Ok, 0, 0),
            payload: vec![],
        },
    )?;
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(response) = pending.receive().map_err(io::Error::other)? {
            assert_eq!(decode_message(response.payload())?.header.request_id, 1);
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    drop(request);
    drop(pending);
    drop(client);
    shm::Client::open(directory.ipc())?;
    Ok(())
}
