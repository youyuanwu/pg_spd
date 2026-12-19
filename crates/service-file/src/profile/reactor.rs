use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use pg_spd_protocol::{Header, Operation, profile::Histogram, shm::ReplyTimings};
use serde_json::{Value, json};

use super::stage_report;

const STAGES: [&str; 8] = [
    "admission_to_reactor",
    "reactor",
    "reactor_to_ipc",
    "loan",
    "payload_copy",
    "send",
    "notification",
    "total",
];

pub(crate) struct Sample {
    admitted: Instant,
    pub started: Instant,
    pub finished: Instant,
}

#[derive(Default)]
struct Stats {
    requests: u64,
    pages: u64,
    sampled: u64,
    failed: u64,
    stages: [Histogram; STAGES.len()],
}

pub struct ReactorProfile {
    every: u64,
    pub started: Arc<AtomicBool>,
    pub stopped: Arc<AtomicBool>,
    stats: Mutex<Stats>,
}

impl ReactorProfile {
    pub fn new(every: u32) -> io::Result<Self> {
        if !(1..=1_000_000).contains(&every) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid profiling sample interval",
            ));
        }

        Ok(Self {
            every: every.into(),
            started: Arc::default(),
            stopped: Arc::default(),
            stats: Mutex::default(),
        })
    }

    pub(crate) fn admit(&self, header: Header) -> io::Result<Option<Box<Sample>>> {
        if header.operation != Operation::Read
            || !self.started.load(Ordering::Relaxed)
            || self.stopped.load(Ordering::Relaxed)
        {
            return Ok(None);
        }
        let mut stats = self
            .stats
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        stats.requests += 1;
        stats.pages += u64::from(header.count);
        if !header.request_id.is_multiple_of(self.every) {
            return Ok(None);
        }
        stats.sampled += 1;
        let now = Instant::now();
        Ok(Some(Box::new(Sample {
            admitted: now,
            started: now,
            finished: now,
        })))
    }

    pub(crate) fn finish(
        &self,
        sample: Sample,
        received: Instant,
        reply: ReplyTimings,
        ok: bool,
    ) -> io::Result<()> {
        let total = sample.admitted.elapsed();
        let mut stats = self
            .stats
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        if !ok {
            stats.failed += 1;
            return Ok(());
        }
        let durations = [
            sample.started - sample.admitted,
            sample.finished - sample.started,
            received - sample.finished,
            reply.loan,
            reply.payload_copy,
            reply.send,
            reply.notification,
            total,
        ];
        for (stage, elapsed) in stats.stages.iter_mut().zip(durations) {
            stage.observe(elapsed);
        }
        Ok(())
    }

    pub fn report(&self) -> io::Result<Value> {
        let stats = self
            .stats
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(json!({
            "schema_version": 2, "backend":"spdk", "sample_every": self.every,
            "started": self.started.load(Ordering::Relaxed),
            "stopped": self.stopped.load(Ordering::Relaxed),
            "scope":"successful sampled reads from validated IPC admission through reply notification",
            "reads": {
                "requests": stats.requests, "pages": stats.pages,
                "sampled": stats.sampled, "failed": stats.failed,
                "unfinished": stats.sampled - stats.failed - stats.stages[0].samples,
                "stages": stage_report(STAGES, &stats.stages),
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg_spd_protocol::StoreIdentity;

    #[test]
    fn only_sampled_reads_finish_timing_after_window_closes() -> io::Result<()> {
        let profile = ReactorProfile::new(2)?;
        let identity = StoreIdentity {
            cluster_id: 1,
            page_size: 8192,
        };
        let mut header = Header::request(Operation::Read, identity, 1);
        header.count = 2;
        header.request_id = 1;
        profile.started.store(true, Ordering::Relaxed);
        assert!(profile.admit(header)?.is_none());
        header.request_id = 2;
        let sample = profile.admit(header)?.expect("even read sampled");
        assert!(
            profile
                .admit(Header {
                    operation: Operation::Write,
                    ..header
                })?
                .is_none()
        );
        profile.stopped.store(true, Ordering::Relaxed);
        assert!(profile.admit(header)?.is_none());
        assert_eq!(profile.report()?["reads"]["unfinished"], 1);
        profile.finish(*sample, Instant::now(), ReplyTimings::default(), true)?;
        let report = profile.report()?;
        let reads = &report["reads"];
        assert_eq!(reads["requests"], 2);
        assert_eq!(reads["pages"], 4);
        assert_eq!(reads["unfinished"], 0);
        assert_eq!(reads["stages"]["total"]["samples"], 1);
        Ok(())
    }
}
