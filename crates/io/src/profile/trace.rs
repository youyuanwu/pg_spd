use std::{io, sync::Mutex, time::Instant};

use pg_spd_protocol::{Header, Status};
pub use pg_spd_storage::file::growth_profile::{GrowthTimings, TimedCalls};
use serde::{Deserialize, Serialize};

const MAX_EVENTS: usize = 8192;

fn fork_key(header: Header) -> Option<[u32; 4]> {
    header
        .relation
        .map(|r| [r.tablespace, r.database, r.relfilenumber, r.fork as u32])
}

#[derive(Default, Deserialize, Serialize)]
pub struct ReadTrace {
    pub reads: Vec<TracedRead>,
    pub lifecycle: Vec<LifecycleSpan>,
    pub omitted: u64,
}

#[derive(Deserialize, Serialize)]
pub struct TracedRead {
    pub client_id: u64,
    #[serde(default)]
    pub request_id: u64,
    pub fork: [u32; 4],
    pub block: u32,
    pub pages: u32,
    pub admitted_ns: u64,
    pub selected_ns: u64,
    pub submitted_ns: u64,
    pub started_ns: u64,
    pub finished_ns: u64,
    pub reaped_ns: u64,
    pub replied_ns: u64,
}

#[derive(Deserialize, Serialize)]
pub struct LifecycleSpan {
    pub client_id: u64,
    #[serde(default)]
    pub request_id: u64,
    pub fork: Option<[u32; 4]>,
    pub block: u32,
    pub operation: String,
    pub ok: bool,
    pub selected_ns: u64,
    pub worker_started_ns: u64,
    pub worker_finished_ns: u64,
    pub released_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub growth: Option<Box<GrowthTimings>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_dirty_objects: Option<usize>,
}

pub(crate) struct Recorder {
    origin: Instant,
    trace: Mutex<ReadTrace>,
}

impl Recorder {
    pub(super) fn new() -> Self {
        Self {
            origin: Instant::now(),
            trace: Mutex::default(),
        }
    }

    fn ns(&self, t: Instant) -> u64 {
        u64::try_from((t - self.origin).as_nanos()).expect("profile duration overflow")
    }

    fn record(&self, append: impl FnOnce(&mut ReadTrace)) -> io::Result<()> {
        let mut trace = self
            .trace
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        if trace.reads.len() + trace.lifecycle.len() < MAX_EVENTS {
            append(&mut trace);
        } else {
            trace.omitted += 1;
        }
        Ok(())
    }

    pub(crate) fn read(&self, header: Header, stages: [Instant; 7]) -> io::Result<()> {
        self.record(|trace| {
            let [
                admitted_ns,
                selected_ns,
                submitted_ns,
                started_ns,
                finished_ns,
                reaped_ns,
                replied_ns,
            ] = stages.map(|t| self.ns(t));
            trace.reads.push(TracedRead {
                client_id: header.client_id,
                request_id: header.request_id,
                fork: fork_key(header).expect("validated read relation"),
                block: header.block,
                pages: header.count,
                admitted_ns,
                selected_ns,
                submitted_ns,
                started_ns,
                finished_ns,
                reaped_ns,
                replied_ns,
            });
        })
    }

    pub(crate) fn lifecycle(
        &self,
        response: Header,
        start: Instant,
        worker: (Instant, Instant),
        end: Instant,
        growth: Option<GrowthTimings>,
        sync_dirty_objects: Option<usize>,
    ) -> io::Result<()> {
        self.record(|trace| {
            trace.lifecycle.push(LifecycleSpan {
                client_id: response.client_id,
                request_id: response.request_id,
                fork: fork_key(response),
                block: response.block,
                operation: format!("{:?}", response.operation),
                ok: response.status == Status::Ok,
                selected_ns: self.ns(start),
                worker_started_ns: self.ns(worker.0),
                worker_finished_ns: self.ns(worker.1),
                released_ns: self.ns(end),
                growth: growth.map(Box::new),
                sync_dirty_objects,
            })
        })
    }

    pub(super) fn report(&self) -> io::Result<serde_json::Value> {
        let trace = self
            .trace
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        Ok(serde_json::to_value(&*trace)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg_spd_protocol::{Operation, StoreIdentity};

    #[test]
    fn full_trace_counts_omissions_without_replacing_earlier_events() -> io::Result<()> {
        let recorder = Recorder::new();
        let now = Instant::now();
        let mut h = Header::request(
            Operation::Sync,
            StoreIdentity {
                cluster_id: 1,
                page_size: 8192,
            },
            1,
        );
        for id in 1..=MAX_EVENTS + 2 {
            h.client_id = id as u64;
            recorder.lifecycle(
                h.response(Status::Ok, 0, 0),
                now,
                (now, now),
                now,
                None,
                Some(0),
            )?;
        }
        let trace = recorder.trace.lock().unwrap();
        assert_eq!(trace.omitted, 2);
        assert_eq!(trace.lifecycle.len(), MAX_EVENTS);
        assert_eq!(trace.lifecycle[0].client_id, 1);
        assert_eq!(trace.lifecycle[MAX_EVENTS - 1].client_id, MAX_EVENTS as u64);
        Ok(())
    }
}
