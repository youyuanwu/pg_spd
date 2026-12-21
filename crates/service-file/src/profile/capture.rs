use std::{
    collections::BTreeMap, fs::File, io, os::unix::fs::OpenOptionsExt, path::PathBuf, sync::Mutex,
};

use pg_spd_protocol::{Header, MAX_HEADER_BYTES, Operation, Status};
use serde::{Deserialize, Serialize};

pub const LIMIT: usize = 32768;

#[derive(Default, Serialize, Deserialize)]
pub struct Stream {
    pub setup: Vec<Vec<u8>>,
    pub requests: Vec<Record>,
}

#[derive(Serialize, Deserialize)]
pub struct Record {
    pub header: Vec<u8>,
    /// Earlier measured admissions still outstanding when this request arrived.
    pub outstanding: Vec<usize>,
    pub reply_count: Option<u32>,
}

#[derive(Default)]
struct State {
    stream: Stream,
    pending: BTreeMap<(u64, u64), Option<usize>>,
    error: Option<&'static str>,
}

#[derive(Default)]
pub struct Capture(Mutex<State>);

impl Capture {
    pub fn create_file(path: PathBuf) -> io::Result<File> {
        File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }

    pub(crate) fn admit(&self, h: Header, measuring: bool, accepted: usize) -> io::Result<()> {
        if !measuring
            && !matches!(
                h.operation,
                Operation::Create
                    | Operation::Drop
                    | Operation::Truncate
                    | Operation::Extend
                    | Operation::ZeroExtend
            )
        {
            return Ok(());
        }
        let mut s = self.0.lock().map_err(|e| io::Error::other(e.to_string()))?;
        if s.error.is_some() {
            return Ok(());
        }
        if s.stream.requests.len() + s.stream.setup.len() >= LIMIT {
            s.error = Some("request capture exceeded its header budget");
            return Ok(());
        }
        let mut buf = [0; MAX_HEADER_BYTES];
        let header = h.encode(&mut buf)?.to_vec();
        let index = if measuring {
            if accepted != s.pending.len()
                || s.pending.values().any(Option::is_none)
                || (s.stream.requests.is_empty() && accepted != 0)
            {
                s.error = Some("request capture did not start at a quiescent boundary");
                return Ok(());
            }
            let outstanding = s.pending.values().flatten().copied().collect();
            let i = s.stream.requests.len();
            s.stream.requests.push(Record {
                header,
                outstanding,
                reply_count: None,
            });
            Some(i)
        } else {
            s.stream.setup.push(header);
            None
        };
        if s.pending
            .insert((h.client_id, h.request_id), index)
            .is_some()
        {
            s.error = Some("duplicate outstanding capture request");
        }
        Ok(())
    }

    pub(crate) fn reply(&self, h: Header, delivered: bool) {
        let Ok(mut s) = self.0.lock() else {
            eprintln!("request capture mutex poisoned; capture cannot be saved");
            return;
        };
        if let Some(slot) = s.pending.remove(&(h.client_id, h.request_id)) {
            if !delivered || h.status != Status::Ok {
                s.error = Some("captured request did not complete successfully");
            } else if let Some(i) = slot {
                s.stream.requests[i].reply_count = Some(h.count);
            }
        }
    }

    pub fn write(&self, file: File) -> io::Result<()> {
        let s = self.0.lock().map_err(|e| io::Error::other(e.to_string()))?;
        if let Some(e) = s.error {
            return Err(io::Error::other(e));
        }
        if !s.pending.is_empty() || s.stream.requests.is_empty() || s.stream.setup.is_empty() {
            return Err(io::Error::other("incomplete replay capture"));
        }
        use std::io::Write;
        let mut out = io::BufWriter::new(file);
        serde_json::to_writer(&mut out, &s.stream)?;
        out.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pg_spd_protocol::{Fork, RelationId, StoreIdentity};
    use std::io::Seek;

    fn request(op: Operation, pid: u64) -> Header {
        let mut h = Header::request(
            op,
            StoreIdentity {
                cluster_id: 1,
                page_size: 8192,
            },
            pid,
        );
        h.request_id = 1;
        if op != Operation::Sync {
            h.relation = Some(RelationId {
                tablespace: 1,
                database: 2,
                relfilenumber: 3,
                fork: Fork::Main,
            });
        }
        if op == Operation::BufferedWrite {
            h.count = 1;
            h.payload_len = 8192;
        }
        h
    }

    #[test]
    fn capture_keeps_headers_and_outstanding_ordinals_not_page_contents() -> io::Result<()> {
        let c = Capture::default();
        let setup = request(Operation::Create, 1);
        c.admit(setup, false, 0)?;
        c.reply(setup.response(Status::Ok, 0, 0), true);
        let w = request(Operation::BufferedWrite, 1);
        let s = request(Operation::Sync, 2);
        c.admit(w, true, 0)?;
        c.admit(s, true, 1)?;
        c.reply(w.response(Status::Ok, 0, 0), true);
        c.reply(s.response(Status::Ok, 0, 0), true);
        c.admit(s, true, 0)?;
        c.reply(s.response(Status::Ok, 0, 0), true);
        let mut file = tempfile::tempfile()?;
        c.write(file.try_clone()?)?;
        file.rewind()?;
        let stream: Stream = serde_json::from_reader(file)?;
        assert_eq!(Header::decode(&stream.setup[0])?, setup);
        assert_eq!(Header::decode(&stream.requests[0].header)?, w);
        assert_eq!(stream.requests[1].outstanding, [0]);
        assert!(stream.requests[2].outstanding.is_empty());
        assert_eq!(stream.requests[2].reply_count, Some(0));
        Ok(())
    }

    #[test]
    fn rejected_or_incomplete_capture_is_not_written() -> io::Result<()> {
        for delivered in [true, false] {
            let c = Capture::default();
            let setup = request(Operation::Create, 1);
            c.admit(setup, false, 0)?;
            c.reply(setup.response(Status::Ok, 0, 0), true);
            let s = request(Operation::Sync, 2);
            c.admit(s, true, 0)?;
            if !delivered {
                c.reply(s.response(Status::Ok, 0, 0), false);
            }
            let f = tempfile::tempfile()?;
            assert!(c.write(f.try_clone()?).is_err());
            assert_eq!(f.metadata()?.len(), 0);
        }
        Ok(())
    }
}
