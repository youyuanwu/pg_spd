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

use super::{capture::Capture, stage_report};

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
    pub capture: Option<Capture>,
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
            capture: None,
            stats: Mutex::default(),
        })
    }

    pub(crate) fn admit(
        &self,
        header: Header,
        outstanding: impl FnOnce() -> usize,
    ) -> io::Result<Option<Box<Sample>>> {
        let started = self.started.load(Ordering::Relaxed);
        if self.stopped.load(Ordering::Relaxed) {
            return Ok(None);
        }
        if let Some(capture) = &self.capture {
            capture.admit(header, started, outstanding())?;
        }
        if !started || header.operation != Operation::Read {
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
    fn capture_includes_unsampled_reads_and_tracks_loans_until_reply() -> io::Result<()> {
        use crate::profile::capture::Stream;
        use pg_spd_protocol::{Fork, RelationId, Status};
        use std::io::Seek;

        let mut profile = ReactorProfile::new(2)?;
        profile.capture = Some(Capture::default());
        let capture = profile.capture.as_ref().unwrap();
        let mut setup = Header::request(
            Operation::Create,
            StoreIdentity {
                cluster_id: 1,
                page_size: 8192,
            },
            1,
        );
        setup.request_id = 1;
        setup.relation = Some(RelationId {
            tablespace: 1,
            database: 2,
            relfilenumber: 3,
            fork: Fork::Main,
        });
        assert!(profile.admit(setup, || 0)?.is_none());
        capture.reply(setup.response(Status::Ok, 0, 0), true);
        profile.started.store(true, Ordering::Relaxed);
        let a = Header {
            operation: Operation::Read,
            count: 1,
            request_id: 2,
            ..setup
        };
        let b = Header {
            request_id: 3,
            block: 1,
            count: 2,
            ..a
        };
        assert!(profile.admit(a, || 0)?.is_some());
        assert!(profile.admit(b, || 1)?.is_none());
        profile.stopped.store(true, Ordering::Relaxed);
        capture.reply(b.response(Status::Ok, 2, 16384), true);
        capture.reply(a.response(Status::Ok, 1, 8192), true);
        assert!(profile.admit(b, || 0)?.is_none());
        let mut file = tempfile::tempfile()?;
        capture.write(file.try_clone()?)?;
        file.rewind()?;
        let stream: Stream = serde_json::from_reader(file)?;
        assert_eq!(stream.setup.len(), 1);
        assert_eq!(stream.requests.len(), 2);
        assert_eq!(stream.requests[1].outstanding, [0]);
        assert_eq!(stream.requests[0].reply_count, Some(1));
        assert_eq!(stream.requests[1].reply_count, Some(2));
        Ok(())
    }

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
        assert!(profile.admit(header, || 0)?.is_none());
        header.request_id = 2;
        let sample = profile.admit(header, || 0)?.expect("even read sampled");
        assert!(
            profile
                .admit(
                    Header {
                        operation: Operation::Write,
                        ..header
                    },
                    || 0
                )?
                .is_none()
        );
        profile.stopped.store(true, Ordering::Relaxed);
        assert!(profile.admit(header, || 0)?.is_none());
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
