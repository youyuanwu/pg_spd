use std::{fs::File, io, time::Instant};

use serde::{Deserialize, Serialize};

use crate::ObjectId;

#[derive(Default, Deserialize, Serialize)]
pub struct TimedCalls {
    pub calls: u64,
    pub ns: u64,
}

impl TimedCalls {
    pub(super) fn record(&mut self, start: Instant) {
        self.calls += 1;
        self.ns += u64::try_from(start.elapsed().as_nanos()).expect("profile duration overflow");
    }
}

#[derive(Default, Deserialize, Serialize)]
pub struct BarrierTimings {
    pub total: TimedCalls,
    pub target: TimedCalls,
    pub journal: TimedCalls,
    pub other_objects: TimedCalls,
    pub directory: TimedCalls,
}

#[derive(Default, Deserialize, Serialize)]
pub struct GrowthTimings {
    pub allocate: TimedCalls,
    pub zero_write: TimedCalls,
    pub payload_write: TimedCalls,
    pub journal_write: TimedCalls,
    pub allocated_bytes: u64,
    pub zero_bytes: u64,
    #[serde(default)]
    pub spare_zero_bytes: u64,
    #[serde(default)]
    pub reused_zero_bytes: u64,
    pub payload_bytes: u64,
    pub journal_bytes: u64,
    pub data_barrier: BarrierTimings,
    pub journal_barrier: BarrierTimings,
}

pub(crate) struct Probe {
    pub timings: GrowthTimings,
    pub target: Option<ObjectId>,
    pub metadata: ObjectId,
    pub payload_offset: Option<u64>,
}

impl Probe {
    pub(super) fn write(&mut self, id: ObjectId, offset: u64, bytes: usize, start: Instant) {
        let t = &mut self.timings;
        let (cost, size) = if id == self.metadata {
            (&mut t.journal_write, &mut t.journal_bytes)
        } else if self.payload_offset == Some(offset) {
            (&mut t.payload_write, &mut t.payload_bytes)
        } else {
            (&mut t.zero_write, &mut t.zero_bytes)
        };
        cost.record(start);
        *size += bytes as u64;
    }

    pub(super) fn barrier(&mut self) -> &mut BarrierTimings {
        if self.timings.journal_write.calls == 0 {
            &mut self.timings.data_barrier
        } else {
            &mut self.timings.journal_barrier
        }
    }
}

pub(super) fn sync(file: &File, id: Option<ObjectId>, probe: Option<&mut Probe>) -> io::Result<()> {
    let start = probe.as_ref().map(|_| Instant::now());
    file.sync_all()?;
    if let Some((probe, start)) = probe.zip(start) {
        let target = probe.target;
        let metadata = probe.metadata;
        let b = probe.barrier();
        let cost = match id {
            None => &mut b.directory,
            Some(id) if id == metadata => &mut b.journal,
            Some(id) if Some(id) == target => &mut b.target,
            Some(_) => &mut b.other_objects,
        };
        cost.record(start);
    }
    Ok(())
}
