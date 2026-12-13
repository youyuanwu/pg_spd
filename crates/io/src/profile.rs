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
    profile::{ProfileData, SERVER_STAGES},
};
use serde_json::{Value, json};

pub struct Profile {
    every: u64,
    pub started: Arc<AtomicBool>,
    pub stopped: Arc<AtomicBool>,
    data: Mutex<ProfileData<{ SERVER_STAGES.len() }>>,
    reads: Mutex<ReadShape>,
}

#[derive(Default)]
struct ReadShape {
    by_page_count: BTreeMap<u32, u64>,
    peak_outstanding: usize,
    peak_submitted: usize,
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
            reads: Mutex::default(),
        })
    }

    pub(crate) fn window_open(&self) -> bool {
        self.started.load(Ordering::Relaxed) && !self.stopped.load(Ordering::Relaxed)
    }

    pub(crate) fn samples(&self, header: Header) -> bool {
        matches!(header.operation, Operation::Read | Operation::Write)
            && header.request_id.is_multiple_of(self.every)
    }

    pub(crate) fn admit_read(&self, pages: u32, outstanding: usize) -> io::Result<()> {
        let mut reads = self
            .reads
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        *reads.by_page_count.entry(pages).or_default() += 1;
        reads.peak_outstanding = reads.peak_outstanding.max(outstanding);
        Ok(())
    }

    pub(crate) fn submit_read(&self, submitted: usize) -> io::Result<()> {
        let mut reads = self
            .reads
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        reads.peak_submitted = reads.peak_submitted.max(submitted);
        Ok(())
    }

    fn operation(header: Header) -> usize {
        match header.operation {
            Operation::Read => 0,
            Operation::Write => 1,
            _ => unreachable!("profiled page operation"),
        }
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
            let mut stages = serde_json::Map::new();
            for (stage, label) in SERVER_STAGES.iter().enumerate() {
                let histogram = &data.stages[operation][stage];
                stages.insert((*label).to_owned(), json!({
                    "samples": histogram.samples, "total_ns": histogram.total_ns,
                    "mean_us": (histogram.samples > 0).then(|| histogram.total_ns as f64 / histogram.samples as f64 / 1000.0),
                    "p50_upper_us": histogram.percentile_upper_us(50),
                    "p95_upper_us": histogram.percentile_upper_us(95),
                    "p99_upper_us": histogram.percentile_upper_us(99),
                    "buckets": histogram.buckets.to_vec(),
                }));
            }
            operations.insert((*name).to_owned(), json!({
                "attempted": data.attempted[operation], "failed": data.failed[operation],
                "unfinished": data.attempted[operation] - data.stages[operation][SERVER_STAGES.len()-1].samples,
                "stages": stages,
            }));
        }
        let reads = self
            .reads
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        let requests: u64 = reads.by_page_count.values().sum();
        let pages: u64 = reads
            .by_page_count
            .iter()
            .map(|(pages, n)| u64::from(*pages) * n)
            .sum();
        Ok(json!({
            "schema_version": 2, "sample_every": self.every,
            "reads": { "requests": requests, "pages": pages, "requests_by_page_count": reads.by_page_count,
                "pages_per_request": (requests > 0).then(|| pages as f64 / requests as f64),
                "peak_outstanding": reads.peak_outstanding, "peak_submitted": reads.peak_submitted },
            "started": self.started.load(Ordering::Relaxed),
            "stopped": self.stopped.load(Ordering::Relaxed),
            "scope": "validated page requests admitted between one SIGUSR1/SIGUSR2 window; accepted jobs may complete after the stop signal",
            "timing": "queue admission to completion/reply attempt; excludes transport receive/validation before admission",
            "percentiles": "power-of-two microsecond histogram upper bounds; do not subtract percentile values",
            "operations": operations,
        }))
    }
}
