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
    file::{FileBackend, WriteTimings},
    store::{IoTicket, PageStore},
};
use tokio::{
    io::unix::AsyncFd,
    task::{Id, JoinError, JoinHandle, JoinSet},
    time::MissedTickBehavior,
};

use crate::{FILE_WORKERS, dispatch, dispatch_control, failure, profile::Profile};

#[cfg(test)]
mod tests;

struct Queued {
    request: shm::Request,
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
    request: shm::Request,
    header: Header,
    ticket: IoTicket,
    timing: Option<JobTiming>,
}

struct Lifecycle {
    request: shm::Request,
    header: Header,
    task: JoinHandle<(PageStore<FileBackend>, Frame)>,
}

pub(super) struct Coordinator {
    store: Option<PageStore<FileBackend>>,
    transport: shm::Server,
    queue: VecDeque<Queued>,
    active: HashMap<Id, Active>,
    jobs: JoinSet<JobResult>,
    lifecycle: Option<Lifecycle>,
    housekeeping: Option<JoinHandle<io::Result<shm::CleanupReport>>>,
    limit: usize,
    pub(super) profile: Option<Arc<Profile>>,
    #[cfg(test)]
    pub io_hook: Option<Arc<dyn Fn(Header) + Send + Sync>>,
    #[cfg(test)]
    pub cleanup_hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Coordinator {
    pub fn new(store: PageStore<FileBackend>, transport: shm::Server, limit: usize) -> Self {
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
        if outcome.is_err() {
            if let Some(store) = &mut self.store {
                store.fence();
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
                    Ok((mut store, _)) => {
                        store.fence();
                        self.store = Some(store);
                    }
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
                    if self.lifecycle.is_some() => {
                    let lifecycle = self.lifecycle.take().expect("lifecycle job");
                    match result {
                        Ok((store, response)) => {
                            self.store = Some(store);
                            self.respond(&lifecycle.request, &response);
                        }
                        Err(error) => {
                            self.respond(&lifecycle.request, &Frame::error(
                                lifecycle.header, Status::Fenced, "lifecycle worker failed; reopen for recovery",
                            ));
                            return Err(io::Error::other(format!("lifecycle worker failed: {error}")));
                        }
                    }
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

    fn enqueue_validated(&mut self, request: shm::Request, frame: Frame) -> io::Result<()> {
        let profile = self
            .profile
            .as_ref()
            .filter(|profile| profile.window_open());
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
        if self.lifecycle.is_some() {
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
                let mut store = self.store.take().expect("exclusive lifecycle store");
                let runtime = tokio::runtime::Handle::current();
                let task = tokio::task::spawn_blocking(move || {
                    let response = runtime.block_on(dispatch(&mut store, queued.frame));
                    (store, response)
                });
                self.lifecycle = Some(Lifecycle {
                    request: queued.request,
                    header,
                    task,
                });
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
                    let submitted = queued.admitted.map(|_| Instant::now());
                    let sampled = queued.admitted.is_some();
                    #[cfg(test)]
                    let hook = self.io_hook.clone();
                    let task = self.jobs.spawn_blocking(move || {
                        let started = sampled.then(Instant::now);
                        #[cfg(test)]
                        if let Some(hook) = hook {
                            hook(header);
                        }
                        let mut write = (sampled && header.operation != Operation::Read)
                            .then(WriteTimings::default);
                        let result = io.execute_with_write_timings(write.as_mut());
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
                            request: queued.request,
                            timing: queued.admitted.map(|admitted| JobTiming {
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

    fn finish_io(&mut self, result: Result<(Id, JobResult), JoinError>) -> io::Result<()> {
        let (id, job) = match result {
            Ok(result) => result,
            Err(error) => {
                self.store.as_mut().expect("I/O store").fence();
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
        let store = self.store.as_mut().expect("I/O store");
        let result = store.complete_io(active.ticket, job.result);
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
            Err(error) => failure(active.header, &error, store.is_fenced()),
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

    fn respond(&self, request: &shm::Request, response: &Frame) {
        self.send_reply(request, response, None);
    }

    fn send_reply(
        &self,
        request: &shm::Request,
        response: &Frame,
        timings: Option<&mut shm::ReplyTimings>,
    ) -> bool {
        if let Err(error) = self
            .transport
            .respond_with_timings(request, response, timings)
        {
            eprintln!("pg_spd_io: completion not delivered: {error}");
            return false;
        }
        true
    }
}
