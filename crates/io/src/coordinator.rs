use std::{
    collections::{HashMap, VecDeque},
    io,
    os::fd::OwnedFd,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use pg_spd_protocol::{Frame, Header, Operation, Status, decode_message, shm};
use pg_spd_storage::{
    PageIo,
    file::{FileBackend, FileIo, WriteTimings},
    store::file_barrier::{BarrierOp, BarrierRead, BarrierReads, FinishedBarrier},
    store::{IoTicket, PageStore},
};
use tokio::{
    io::unix::AsyncFd,
    task::{Id, JoinError, JoinHandle, JoinSet},
    time::MissedTickBehavior,
};

use crate::{FILE_WORKERS, dispatch, dispatch_control, failure, profile::Profile};

#[cfg(all(test, target_os = "linux"))]
mod replay;
#[cfg(test)]
mod tests;
#[cfg(all(test, target_os = "linux"))]
use replay::transport::{Request, Transport};
#[cfg(not(all(test, target_os = "linux")))]
use shm::{Request, Server as Transport};

struct Queued {
    request: Request,
    frame: Frame,
    admitted: Option<Instant>,
}

struct JobResult {
    result: io::Result<Vec<u8>>,
    started: Option<Instant>,
    finished: Option<Instant>,
    write: Option<WriteTimings>,
}

struct JobTiming {
    admitted: Instant,
    selected: Instant,
    submitted: Instant,
}

struct Active {
    request: Request,
    header: Header,
    ticket: Option<IoTicket>,
    timing: Option<JobTiming>,
}

enum PageJob {
    Normal(FileIo),
    BarrierRead(BarrierRead),
}

enum Returned {
    Whole(PageStore<FileBackend>),
    Barrier(FinishedBarrier),
}

impl Returned {
    fn restore(self, reads: Option<BarrierReads>) -> io::Result<PageStore<FileBackend>> {
        match (self, reads) {
            (Self::Whole(store), None) => Ok(store),
            (Self::Barrier(barrier), Some(reads)) => barrier.resume(reads),
            _ => Err(io::Error::other("lifecycle ownership mismatch")),
        }
    }
}

type LifecycleResult = (Returned, Frame, Option<(Instant, Instant)>);

struct Lifecycle {
    request: Request,
    header: Header,
    trace_start: Option<Instant>,
    sync_dirty_objects: Option<usize>,
    reads: Option<BarrierReads>,
    task: JoinHandle<LifecycleResult>,
}

pub(super) struct Coordinator {
    store: Option<PageStore<FileBackend>>,
    transport: Transport,
    queue: VecDeque<Queued>,
    active: HashMap<Id, Active>,
    jobs: JoinSet<JobResult>,
    lifecycle: Option<Lifecycle>,
    housekeeping: Option<JoinHandle<io::Result<shm::CleanupReport>>>,
    limit: usize,
    pub(super) profile: Option<Arc<Profile>>,
    pub(super) growth_reads: bool,
    #[cfg(test)]
    pub io_hook: Option<Arc<dyn Fn(Header) + Send + Sync>>,
    #[cfg(test)]
    pub cleanup_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Coordinator {
    pub fn new(store: PageStore<FileBackend>, transport: shm::Server, limit: usize) -> Self {
        #[cfg(all(test, target_os = "linux"))]
        let transport = Transport::new(transport);
        Self {
            store: Some(store),
            transport,
            limit,
            queue: VecDeque::new(),
            active: HashMap::new(),
            jobs: JoinSet::new(),
            lifecycle: None,
            housekeeping: None,
            profile: None,
            growth_reads: false,
            #[cfg(test)]
            io_hook: None,
            #[cfg(test)]
            cleanup_hook: None,
        }
    }

    pub async fn run(mut self, stop: Arc<AtomicBool>) -> io::Result<()> {
        // OwnedFd keeps this duplicated listener descriptor valid until reactor deregistration.
        let events = unsafe {
            AsyncFd::register_with_interest(
                self.transport.notification_fd()?,
                tokio::io::Interest::READABLE,
            )
        }?;
        let outcome = self.drive(&events, &stop).await;
        #[cfg(all(test, target_os = "linux"))]
        let outcome = outcome.and_then(|()| self.transport.verify_end());
        if outcome.is_err() {
            if let Some(store) = &mut self.store {
                store.fence();
            }
            if let Some(reads) = self.lifecycle.as_ref().and_then(|job| job.reads.as_ref()) {
                reads.fence();
            }
            self.queue.clear();
            // Blocking work cannot be cancelled by dropping its future. Account for all jobs.
            while let Some(result) = self.jobs.join_next_with_id().await {
                if let Err(error) = self.finish_io(result) {
                    eprintln!("pg_spd_io: draining failed I/O: {error}");
                }
            }
            if let Some(lifecycle) = self.lifecycle.take() {
                match lifecycle.task.await {
                    Ok((returned, _, _)) => match returned.restore(lifecycle.reads) {
                        Ok(mut store) => {
                            store.fence();
                            self.store = Some(store);
                        }
                        Err(error) => {
                            eprintln!("pg_spd_io: reclaiming failed lifecycle work: {error}")
                        }
                    },
                    Err(error) => eprintln!("pg_spd_io: draining lifecycle work: {error}"),
                }
            }
        }
        let mut cleanup = Ok(());
        if let Some(task) = self.housekeeping.take() {
            cleanup = Self::cleanup_completion(task.await);
            if let Err(error) = &cleanup {
                eprintln!("pg_spd_io: outstanding IPC cleanup: {error}");
            }
        }
        self.start_cleanup();
        let final_cleanup =
            Self::cleanup_completion(self.housekeeping.take().expect("final cleanup task").await);
        if let Err(error) = &final_cleanup {
            eprintln!("pg_spd_io: final IPC cleanup: {error}");
        }
        outcome.and(cleanup).and(final_cleanup)
    }

    async fn drive(&mut self, events: &AsyncFd<OwnedFd>, stop: &AtomicBool) -> io::Result<()> {
        let identity = self.store.as_ref().expect("store owner").identity();
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut next_cleanup = Instant::now();
        loop {
            if self
                .housekeeping
                .as_ref()
                .is_some_and(|task| task.is_finished())
            {
                let task = self.housekeeping.take().expect("finished cleanup task");
                Self::cleanup_completion(task.await)?;
            }
            while let Some(result) = self.jobs.try_join_next_with_id() {
                self.finish_io(result)?;
            }
            let stopping = stop.load(Ordering::Relaxed);
            if !stopping && Instant::now() >= next_cleanup {
                self.start_cleanup();
                next_cleanup = Instant::now() + Duration::from_secs(1);
            }
            if !stopping {
                for _ in 0..self.limit {
                    if self.accepted() >= self.limit {
                        break;
                    }
                    let Some(request) = self.transport.receive()? else {
                        break;
                    };
                    let frame = match decode_message(request.payload()) {
                        Ok(frame) => frame,
                        Err(error) => {
                            eprintln!("pg_spd_io: invalid shared-memory request: {error}");
                            continue;
                        }
                    };
                    let error = if !self.transport.targets_this_server(&request) {
                        Some(Frame::error(
                            frame.header,
                            Status::Io,
                            "request targets a previous storage owner",
                        ))
                    } else if let Err(error) = frame.header.validate_request() {
                        Some(Frame::error(
                            frame.header,
                            Status::InvalidInput,
                            &error.to_string(),
                        ))
                    } else if frame.header.identity != identity {
                        Some(Frame::error(
                            frame.header,
                            Status::InvalidInput,
                            "store identity/page size mismatch",
                        ))
                    } else {
                        None
                    };
                    if let Some(error) = error {
                        self.respond(&request, &error);
                    } else {
                        self.enqueue_validated(request, frame)?;
                    }
                }
            }
            self.schedule()?;
            if stopping && self.accepted() == 0 {
                return Ok(());
            }
            tokio::select! {
                biased;
                Some(result) = self.jobs.join_next_with_id(), if !self.jobs.is_empty() => {
                    self.finish_io(result)?;
                }
                result = async { (&mut self.lifecycle.as_mut().expect("lifecycle job").task).await },
                    if self.lifecycle.is_some() && self.active.is_empty() => {
                    self.finish_lifecycle(result)?;
                }
                result = async { self.housekeeping.as_mut().expect("cleanup job").await },
                    if self.housekeeping.is_some() => {
                    self.housekeeping = None;
                    Self::cleanup_completion(result)?;
                }
                readiness = events.readable(), if !stopping && self.accepted() < self.limit => {
                    let mut readiness = readiness?;
                    self.transport.drain_notifications()?;
                    readiness.clear_ready();
                }
                _ = tick.tick() => {}
            }
        }
    }

    fn finish_lifecycle(&mut self, result: Result<LifecycleResult, JoinError>) -> io::Result<()> {
        let lifecycle = self.lifecycle.take().expect("lifecycle job");
        let (returned, mut response, worker) = result.map_err(|error| {
            self.respond(
                &lifecycle.request,
                &Frame::error(
                    lifecycle.header,
                    Status::Fenced,
                    "lifecycle worker failed; reopen for recovery",
                ),
            );
            io::Error::other(format!("lifecycle worker failed: {error}"))
        })?;
        let store = self.store.insert(returned.restore(lifecycle.reads)?);
        if store.is_fenced() && response.header.status == Status::Ok {
            response = Frame::error(
                lifecycle.header,
                Status::Fenced,
                "store fenced during lifecycle barrier",
            );
        }
        if let Some(start) = lifecycle.trace_start
            && let Some(profile) = &self.profile
            && profile.started.load(Ordering::Relaxed)
            && let Some(trace) = &profile.read_trace
        {
            let end = Instant::now();
            let growth = store
                .take_growth_profile()
                .filter(|_| response.header.status == Status::Ok);
            trace.lifecycle(
                response.header,
                start,
                worker.expect("traced lifecycle"),
                end,
                growth,
                lifecycle.sync_dirty_objects,
            )?;
        }
        self.respond(&lifecycle.request, &response);
        Ok(())
    }

    fn start_cleanup(&mut self) {
        if self.housekeeping.is_some() {
            return;
        }
        let config = self.transport.cleanup_config();
        #[cfg(test)]
        let hook = self.cleanup_hook.clone();
        self.housekeeping = Some(tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(hook) = hook {
                hook();
            }
            shm::cleanup_config(&config)
        }));
    }

    fn cleanup_completion(
        result: Result<io::Result<shm::CleanupReport>, JoinError>,
    ) -> io::Result<()> {
        result.map_err(|error| {
            io::Error::other(format!("IPC housekeeping worker failed: {error}"))
        })??;
        Ok(())
    }

    fn accepted(&self) -> usize {
        self.queue.len() + self.active.len() + usize::from(self.lifecycle.is_some())
    }

    fn submitted(&self, operation: Operation) -> usize {
        self.active
            .values()
            .filter(|job| job.header.operation.page_operation() == Some(operation))
            .count()
    }

    fn enqueue_validated(&mut self, request: Request, frame: Frame) -> io::Result<()> {
        let profile = if let Some(profile) = &self.profile {
            let started = profile.started.load(Ordering::Relaxed);
            let stopped = profile.stopped.load(Ordering::Relaxed);
            if !stopped && let Some(capture) = &profile.capture {
                capture.admit(frame.header, started, self.accepted())?;
            }
            (started && !stopped).then_some(profile)
        } else {
            None
        };
        if let Some(operation) = frame.header.operation.page_operation()
            && let Some(profile) = profile
        {
            let queued = self
                .queue
                .iter()
                .filter(|q| q.frame.header.operation.page_operation() == Some(operation))
                .count();
            profile.admit_pages(frame.header, self.submitted(operation) + queued + 1)?;
        }
        let admitted =
            if let Some(profile) = profile.filter(|profile| profile.samples(frame.header)) {
                profile.begin(frame.header)?;
                Some(Instant::now())
            } else {
                None
            };
        self.queue.push_back(Queued {
            request,
            frame,
            admitted,
        });
        Ok(())
    }

    fn schedule(&mut self) -> io::Result<()> {
        if let Some(lifecycle) = &self.lifecycle {
            if lifecycle.reads.is_some() && !lifecycle.task.is_finished() && self.active.is_empty()
            {
                self.schedule_barrier_read()?;
            }
            return Ok(());
        }
        let store = self.store.as_ref().expect("coordinator store");
        if store.is_fenced() {
            while let Some(queued) = self.queue.pop_front() {
                self.respond(
                    &queued.request,
                    &Frame::error(
                        queued.frame.header,
                        Status::Fenced,
                        "store requires controlled shutdown and recovery",
                    ),
                );
                if let Some(admitted) = queued.admitted {
                    self.profile.as_ref().expect("enabled profile").finish(
                        queued.frame.header,
                        [None, None, None, None, None, Some(admitted.elapsed())],
                        true,
                    )?;
                }
            }
            return Ok(());
        }
        while self.jobs.len() < FILE_WORKERS {
            let store = self.store.as_ref().expect("coordinator store");
            let mut ready = None;
            for (index, queued) in self.queue.iter().enumerate() {
                let header = queued.frame.header;
                if header.operation.page_operation().is_none() {
                    if index == 0 && self.active.is_empty() {
                        ready = Some(index);
                    }
                    break;
                }
                if !store.has_pending_io(header.relation.expect("validated relation")) {
                    ready = Some(index);
                    break;
                }
            }
            let Some(index) = ready else {
                return Ok(());
            };
            let queued = self.queue.remove(index).expect("queued request");
            let header = queued.frame.header;
            let selected = queued.admitted.map(|_| Instant::now());
            if header.operation.page_operation().is_none() {
                if let Some(response) = dispatch_control(store, header) {
                    self.respond(&queued.request, &response);
                    continue;
                }
                // Include holds spanning window start, or blocking an earlier sampled read after stop.
                let trace_start = self
                    .profile
                    .as_ref()
                    .filter(|p| {
                        p.read_trace.is_some()
                            && (!p.stopped.load(Ordering::Relaxed)
                                || self.queue.iter().any(|q| {
                                    q.admitted.is_some()
                                        && q.frame.header.operation == Operation::Read
                                }))
                    })
                    .map(|_| Instant::now());
                let parallel_growth = self.growth_reads
                    && matches!(header.operation, Operation::Extend | Operation::ZeroExtend);
                let parallel =
                    parallel_growth || header.operation == Operation::CheckpointSyncWithReads;
                if parallel_growth && let Err(error) = crate::validate_growth(store, header) {
                    self.respond(&queued.request, &failure(header, &error, store.is_fenced()));
                    continue;
                }
                let mut store = self.store.take().expect("exclusive lifecycle store");
                let sync_dirty_objects = (trace_start.is_some()
                    && matches!(
                        header.operation,
                        Operation::Sync | Operation::CheckpointSyncWithReads
                    ))
                .then(|| store.dirty_objects());
                if trace_start.is_some()
                    && self.profile.as_ref().is_some_and(|p| p.window_open())
                    && matches!(header.operation, Operation::Extend | Operation::ZeroExtend)
                {
                    store.start_growth_profile(
                        (header.operation == Operation::Extend).then_some(header.block),
                    )?;
                }
                let runtime = tokio::runtime::Handle::current();
                let (task, reads) = if parallel {
                    let op = if parallel_growth {
                        BarrierOp::Grow {
                            relation: header.relation.expect("validated growth"),
                            block: header.block,
                            count: header.count,
                            pages: (header.operation == Operation::Extend)
                                .then_some(queued.frame.payload),
                        }
                    } else {
                        BarrierOp::CheckpointSync
                    };
                    let (barrier, reads) = store.into_readable_barrier(op)?;
                    #[cfg(test)]
                    let hook = self.io_hook.clone();
                    (
                        tokio::task::spawn_blocking(move || {
                            let start = trace_start.map(|_| Instant::now());
                            #[cfg(test)]
                            if let Some(hook) = hook {
                                hook(header);
                            }
                            let (finished, result) = runtime.block_on(barrier.run());
                            let worker = start.map(|s| (s, Instant::now()));
                            let response = match result {
                                Ok(()) => Frame {
                                    header: header.response(Status::Ok, 0, 0),
                                    payload: vec![],
                                },
                                Err(error) => failure(header, &error, finished.is_fenced()),
                            };
                            (Returned::Barrier(finished), response, worker)
                        }),
                        Some(reads),
                    )
                } else {
                    (
                        tokio::task::spawn_blocking(move || {
                            let start = trace_start.map(|_| Instant::now());
                            let response = runtime.block_on(dispatch(&mut store, queued.frame));
                            (
                                Returned::Whole(store),
                                response,
                                start.map(|s| (s, Instant::now())),
                            )
                        }),
                        None,
                    )
                };
                self.lifecycle = Some(Lifecycle {
                    request: queued.request,
                    header,
                    trace_start,
                    sync_dirty_objects,
                    reads,
                    task,
                });
                if parallel {
                    self.schedule_barrier_read()?;
                }
                return Ok(());
            }
            let store = self.store.as_mut().expect("coordinator store");
            let operation = if header.operation == Operation::Read {
                PageIo::Read {
                    bytes: header.identity.page_bytes(header.count)?,
                }
            } else if header.operation == Operation::BufferedWrite {
                PageIo::BufferedWrite {
                    pages: queued.frame.payload,
                }
            } else {
                PageIo::Write {
                    pages: queued.frame.payload,
                }
            };
            match store.prepare_io(
                header.relation.expect("validated relation"),
                header.block,
                operation,
            ) {
                Ok((ticket, io)) => {
                    self.submit_page(
                        queued.request,
                        header,
                        queued.admitted,
                        selected,
                        Some(ticket),
                        PageJob::Normal(io),
                    )?;
                }
                Err(error) => {
                    let response = failure(header, &error, store.is_fenced());
                    self.respond(&queued.request, &response);
                    if let Some(admitted) = queued.admitted {
                        let end = Instant::now();
                        self.profile.as_ref().expect("enabled profile").finish(
                            header,
                            [
                                Some(selected.expect("sampled selection") - admitted),
                                Some(end - selected.expect("sampled selection")),
                                None,
                                None,
                                None,
                                Some(end - admitted),
                            ],
                            true,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    fn schedule_barrier_read(&mut self) -> io::Result<()> {
        let lifecycle = self.lifecycle.as_ref().expect("barrier");
        let reads = lifecycle.reads.as_ref().expect("barrier read view");
        // Never pass a write, control, or another lifecycle request. Deferred reads
        // on the same fork retain their original queue order.
        let mut deferred = Vec::new();
        for (i, q) in self.queue.iter().enumerate() {
            let h = q.frame.header;
            if h.operation != Operation::Read {
                break;
            }
            let relation = h.relation.expect("validated read");
            if deferred.contains(&relation) {
                continue;
            }
            let selected = q.admitted.map(|_| Instant::now());
            if let Some(job) = reads.prepare(relation, h.block, h.count) {
                let q = self.queue.remove(i).expect("selected read");
                return self.submit_page(
                    q.request,
                    h,
                    q.admitted,
                    selected,
                    None,
                    PageJob::BarrierRead(job),
                );
            }
            deferred.push(relation);
        }
        Ok(())
    }

    fn submit_page(
        &mut self,
        request: Request,
        header: Header,
        admitted: Option<Instant>,
        selected: Option<Instant>,
        ticket: Option<IoTicket>,
        io: PageJob,
    ) -> io::Result<()> {
        let submitted = admitted.map(|_| Instant::now());
        let sampled = admitted.is_some();
        #[cfg(test)]
        let hook = self.io_hook.clone();
        let task = self.jobs.spawn_blocking(move || {
            let started = sampled.then(Instant::now);
            #[cfg(test)]
            if let Some(hook) = hook {
                hook(header);
            }
            let mut write =
                (sampled && header.operation != Operation::Read).then(WriteTimings::default);
            let result = match io {
                PageJob::Normal(io) => io.execute_with_write_timings(write.as_mut()),
                PageJob::BarrierRead(read) => read.execute(),
            };
            JobResult {
                result,
                started,
                finished: sampled.then(Instant::now),
                write,
            }
        });
        self.active.insert(
            task.id(),
            Active {
                ticket,
                header,
                request,
                timing: admitted.map(|admitted| JobTiming {
                    admitted,
                    selected: selected.expect("sampled selection"),
                    submitted: submitted.expect("sampled submission"),
                }),
            },
        );
        if let Some(profile) = self.profile.as_ref().filter(|p| p.window_open()) {
            profile.submit_pages(
                header,
                self.submitted(header.operation.page_operation().expect("page job")),
            )?;
        }
        Ok(())
    }

    fn finish_io(&mut self, result: Result<(Id, JobResult), JoinError>) -> io::Result<()> {
        let (id, job) = match result {
            Ok(result) => result,
            Err(error) => {
                if let Some(store) = &mut self.store {
                    store.fence();
                } else {
                    self.lifecycle
                        .as_ref()
                        .and_then(|l| l.reads.as_ref())
                        .expect("barrier read scope")
                        .fence();
                }
                (
                    error.id(),
                    JobResult {
                        result: Err(io::Error::other(format!("file worker failed: {error}"))),
                        started: None,
                        finished: None,
                        write: None,
                    },
                )
            }
        };
        let active = self
            .active
            .remove(&id)
            .ok_or_else(|| io::Error::other("untracked file completion"))?;
        let handoff = job
            .finished
            .filter(|_| active.header.operation == Operation::Read)
            .map(|finished| finished.elapsed());
        let (result, fenced) = if let Some(ticket) = active.ticket {
            let store = self.store.as_mut().expect("I/O store");
            (store.complete_io(ticket, job.result), store.is_fenced())
        } else {
            let reads = self
                .lifecycle
                .as_ref()
                .and_then(|l| l.reads.as_ref())
                .expect("barrier read scope");
            if reads.is_fenced() {
                (Err(io::Error::other("barrier read scope fenced")), true)
            } else {
                (job.result, false)
            }
        };
        let response = match result {
            Ok(payload) => {
                let count = if active.header.operation == Operation::Read {
                    active.header.count
                } else {
                    0
                };
                Frame {
                    header: active.header.response(Status::Ok, count, payload.len()),
                    payload,
                }
            }
            Err(error) => failure(active.header, &error, fenced),
        };
        let mut reply = handoff
            .filter(|_| response.header.status == Status::Ok)
            .map(|_| shm::ReplyTimings::default());
        let delivered = self.send_reply(&active.request, &response, reply.as_mut());
        if let Some(timing) = active.timing {
            let end = Instant::now();
            let profile = self.profile.as_ref().expect("enabled profile");
            let completion = job.finished.map(|finished| end - finished);
            if delivered
                && response.header.status == Status::Ok
                && let Some(write) = job.write
            {
                profile.write_job(write)?;
            }
            if delivered
                && let Some(((reply, handoff), completion)) = reply.zip(handoff).zip(completion)
            {
                profile.read_reply(response.payload.len(), handoff, reply, completion)?;
                if let Some(trace) = &profile.read_trace {
                    let finished = job.finished.expect("sampled successful worker");
                    trace.read(
                        active.header,
                        [
                            timing.admitted,
                            timing.selected,
                            timing.submitted,
                            job.started.expect("sampled successful worker"),
                            finished,
                            finished + handoff,
                            end,
                        ],
                    )?;
                }
            }
            profile.finish(
                active.header,
                [
                    Some(timing.selected - timing.admitted),
                    Some(timing.submitted - timing.selected),
                    job.started.map(|started| started - timing.submitted),
                    job.started
                        .zip(job.finished)
                        .map(|(started, finished)| finished - started),
                    completion,
                    Some(end - timing.admitted),
                ],
                response.header.status != Status::Ok,
            )?;
        }
        Ok(())
    }

    fn respond(&self, request: &Request, response: &Frame) {
        self.send_reply(request, response, None);
    }

    fn send_reply(
        &self,
        request: &Request,
        response: &Frame,
        timings: Option<&mut shm::ReplyTimings>,
    ) -> bool {
        let result = self
            .transport
            .respond_with_timings(request, response, timings);
        if let Some(capture) = self.profile.as_ref().and_then(|p| p.capture.as_ref()) {
            capture.reply(response.header, result.is_ok());
        }
        if let Err(error) = result {
            eprintln!("pg_spd_io: completion not delivered: {error}");
            return false;
        }
        true
    }
}
