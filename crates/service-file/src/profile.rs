use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use pg_spd_protocol::{
    Header, Operation,
    profile::{Histogram, ProfileData, READ_COPY_BYTES, SERVER_STAGES},
};
use pg_spd_storage::file::WriteTimings;
use serde_json::{Value, json};

pub mod capture;
pub mod reactor;
pub mod trace;

pub struct Profile {
    every: u64,
    pub started: Arc<AtomicBool>,
    pub stopped: Arc<AtomicBool>,
    data: Mutex<ProfileData<{ SERVER_STAGES.len() }>>,
    shapes: Mutex<[PageShape; 2]>,
    read_timings: Mutex<ReadTimings>,
    writes: Mutex<[Histogram; 2]>,
    pub(crate) read_trace: Option<trace::Recorder>,
    pub capture: Option<capture::Capture>,
}

#[derive(Default)]
struct PageShape {
    by_page_count: BTreeMap<u32, u64>,
    peak_outstanding: usize,
    peak_submitted: usize,
}

impl PageShape {
    fn report(&self) -> Value {
        let requests: u64 = self.by_page_count.values().sum();
        let pages: u64 = self
            .by_page_count
            .iter()
            .map(|(pages, n)| u64::from(*pages) * n)
            .sum();
        json!({ "requests": requests, "pages": pages, "requests_by_page_count": self.by_page_count,
            "pages_per_request": (requests > 0).then_some(pages as f64 / requests as f64),
            "peak_outstanding": self.peak_outstanding, "peak_submitted": self.peak_submitted })
    }
}

#[derive(Default)]
struct ReadTimings {
    replies: [Histogram; REPLY_STAGES.len()],
    replies_128k: [Histogram; REPLY_STAGES.len()],
}

const REPLY_STAGES: [&str; 6] = [
    "worker_to_coordinator",
    "loan",
    "payload_copy",
    "send",
    "notification",
    "completion_and_reply",
];

fn stage_report<const N: usize>(names: [&str; N], histograms: &[Histogram; N]) -> Value {
    Value::Object(names.into_iter().zip(histograms).map(|(name, h)| {
        (name.to_owned(), json!({
            "samples": h.samples, "total_ns": h.total_ns,
            "mean_us": (h.samples > 0).then_some(h.total_ns as f64 / h.samples as f64 / 1000.0),
            "p50_upper_us": h.percentile_upper_us(50),
            "p95_upper_us": h.percentile_upper_us(95),
            "p99_upper_us": h.percentile_upper_us(99),
            "buckets": h.buckets.to_vec(),
        }))
    }).collect())
}

impl Profile {
    pub fn new(every: u32) -> io::Result<Self> {
        if !(1..=1_000_000).contains(&every) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid profiling sample interval",
            ));
        }
        Ok(Self {
            every: every.into(),
            started: Arc::new(AtomicBool::new(false)),
            stopped: Arc::new(AtomicBool::new(false)),
            data: Mutex::new(ProfileData::default()),
            shapes: Mutex::default(),
            read_timings: Mutex::default(),
            writes: Mutex::default(),
            read_trace: None,
            capture: None,
        })
    }

    pub fn with_read_trace(mut self) -> Self {
        self.read_trace = Some(trace::Recorder::new());
        self
    }

    pub(crate) fn window_open(&self) -> bool {
        self.started.load(Ordering::Relaxed) && !self.stopped.load(Ordering::Relaxed)
    }

    pub(crate) fn samples(&self, header: Header) -> bool {
        header.operation.page_operation().is_some() && header.request_id.is_multiple_of(self.every)
    }

    pub(crate) fn admit_pages(&self, header: Header, outstanding: usize) -> io::Result<()> {
        let mut shapes = self
            .shapes
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let shape = &mut shapes[Self::operation(header)];
        *shape.by_page_count.entry(header.count).or_default() += 1;
        shape.peak_outstanding = shape.peak_outstanding.max(outstanding);
        Ok(())
    }

    pub(crate) fn submit_pages(&self, header: Header, submitted: usize) -> io::Result<()> {
        let mut shapes = self
            .shapes
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let shape = &mut shapes[Self::operation(header)];
        shape.peak_submitted = shape.peak_submitted.max(submitted);
        Ok(())
    }

    pub(crate) fn read_reply(
        &self,
        bytes: usize,
        worker_to_coordinator: Duration,
        transport: pg_spd_protocol::shm::ReplyTimings,
        completion_and_reply: Duration,
    ) -> io::Result<()> {
        let mut reads = self
            .read_timings
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let durations = [
            worker_to_coordinator,
            transport.loan,
            transport.payload_copy,
            transport.send,
            transport.notification,
            completion_and_reply,
        ];
        for (i, elapsed) in durations.into_iter().enumerate() {
            reads.replies[i].observe(elapsed);
            if bytes == READ_COPY_BYTES {
                reads.replies_128k[i].observe(elapsed);
            }
        }
        Ok(())
    }

    fn operation(header: Header) -> usize {
        match header.operation {
            Operation::Read => 0,
            Operation::Write | Operation::BufferedWrite => 1,
            _ => unreachable!("profiled page operation"),
        }
    }

    pub(crate) fn write_job(&self, timings: WriteTimings) -> io::Result<()> {
        let mut writes = self
            .writes
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        writes[0].observe(timings.write_all_at);
        if let Some(elapsed) = timings.sync_all {
            writes[1].observe(elapsed);
        }
        Ok(())
    }

    pub(crate) fn begin(&self, header: Header) -> io::Result<()> {
        self.data
            .lock()
            .map_err(|error| io::Error::other(error.to_string()))?
            .begin(Self::operation(header));
        Ok(())
    }

    pub(crate) fn finish(
        &self,
        header: Header,
        durations: [Option<Duration>; SERVER_STAGES.len()],
        failed: bool,
    ) -> io::Result<()> {
        self.data
            .lock()
            .map_err(|error| io::Error::other(error.to_string()))?
            .finish(Self::operation(header), durations, failed);
        Ok(())
    }

    pub fn report(&self) -> io::Result<Value> {
        let data = *self
            .data
            .lock()
            .map_err(|error| io::Error::other(error.to_string()))?;
        let mut operations = serde_json::Map::new();
        for (operation, name) in ["read", "write"].iter().enumerate() {
            operations.insert((*name).to_owned(), json!({
                "attempted": data.attempted[operation], "failed": data.failed[operation],
                "unfinished": data.attempted[operation] - data.stages[operation][SERVER_STAGES.len()-1].samples,
                "stages": stage_report(SERVER_STAGES, &data.stages[operation]),
            }));
        }
        let reads = self
            .read_timings
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let shapes = self
            .shapes
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let writes = self
            .writes
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(json!({
            "schema_version": 9, "sample_every": self.every,
            "read_trace": self.read_trace.as_ref().map(trace::Recorder::report).transpose()?,
            "successful_write_jobs": stage_report(["write_all_at", "sync_all"], &writes),
            "successful_read_replies": {
                "all": stage_report(REPLY_STAGES, &reads.replies),
                "exact_128k": stage_report(REPLY_STAGES, &reads.replies_128k),
            },
            "reads": shapes[0].report(),
            "writes": shapes[1].report(),
            "started": self.started.load(Ordering::Relaxed),
            "stopped": self.stopped.load(Ordering::Relaxed),
            "scope": "validated page requests admitted between one SIGUSR1/SIGUSR2 window; accepted jobs may complete after the stop signal",
            "timing": "queue admission to completion/reply attempt; excludes transport receive/validation before admission",
            "percentiles": "power-of-two microsecond histogram upper bounds; do not subtract percentile values",
            "operations": operations,
        }))
    }
}
