//! Unit-test binary only. Both replay arms feed the same production admission loop.
use super::*;
use pg_spd_protocol::{MAX_HEADER_BYTES, encode_message};
use std::{
    cell::RefCell,
    os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd},
    sync::mpsc,
};

pub(in crate::coordinator) enum Request {
    Ipc(shm::Request),
    Local(LocalRequest),
}

impl Request {
    pub(in crate::coordinator) fn payload(&self) -> &[u8] {
        match self {
            Self::Ipc(r) => r.payload(),
            Self::Local(r) => &r.bytes,
        }
    }
}

pub(in crate::coordinator) struct LocalRequest {
    bytes: Vec<u8>,
    reply: mpsc::SyncSender<Vec<u8>>,
}

#[derive(Clone)]
pub(super) struct LocalClient {
    queue: mpsc::SyncSender<LocalRequest>,
    event: Arc<OwnedFd>,
}

fn encoded(h: Header, payload: &[u8]) -> io::Result<Vec<u8>> {
    let mut buffer = vec![0; MAX_HEADER_BYTES + payload.len()];
    let n = encode_message(h, payload, &mut buffer)?.len();
    buffer.truncate(n);
    Ok(buffer)
}

impl LocalClient {
    pub(super) fn exchange(&self, h: Header, payload: &[u8]) -> io::Result<Frame> {
        let (reply, rx) = mpsc::sync_channel(1);
        self.queue
            .try_send(LocalRequest {
                bytes: encoded(h, payload)?,
                reply,
            })
            .map_err(io::Error::other)?;
        let rc = unsafe { libc::eventfd_write(self.event.as_raw_fd(), 1) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        decode_message(&rx.recv_timeout(TIMEOUT).map_err(io::Error::other)?)
    }
}

pub(super) struct LocalPort {
    queue: mpsc::Receiver<LocalRequest>,
    event: Arc<OwnedFd>,
}

pub(super) fn channel() -> io::Result<(LocalClient, LocalPort)> {
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let event = Arc::new(unsafe { OwnedFd::from_raw_fd(fd) });
    let (tx, queue) = mpsc::sync_channel(shm::DEFAULT_MAX_CLIENTS);
    Ok((
        LocalClient {
            queue: tx,
            event: event.clone(),
        },
        LocalPort { queue, event },
    ))
}

struct Order {
    plan: Arc<Plan>,
    next: usize,
    parked: BTreeMap<usize, Request>,
    active: BTreeSet<usize>,
    depths: Depths,
    result: Arc<std::sync::OnceLock<Depths>>,
}

pub(super) type Depths = [usize; shm::DEFAULT_MAX_CLIENTS + 1];

pub(in crate::coordinator) struct Transport {
    ipc: shm::Server,
    local: Option<LocalPort>,
    order: RefCell<Option<Order>>,
}

impl Transport {
    pub(in crate::coordinator) fn new(ipc: shm::Server) -> Self {
        Self {
            ipc,
            local: None,
            order: RefCell::default(),
        }
    }
    pub(super) fn replay(
        &mut self,
        local: Option<LocalPort>,
        plan: Arc<Plan>,
    ) -> Arc<std::sync::OnceLock<Depths>> {
        self.local = local;
        let result = Arc::new(std::sync::OnceLock::new());
        *self.order.get_mut() = Some(Order {
            plan,
            next: 0,
            parked: BTreeMap::new(),
            active: BTreeSet::new(),
            depths: Default::default(),
            result: result.clone(),
        });
        result
    }
    fn raw(&self) -> io::Result<Option<Request>> {
        if let Some(port) = &self.local {
            match port.queue.try_recv() {
                Ok(r) => Ok(Some(Request::Local(r))),
                Err(mpsc::TryRecvError::Empty | mpsc::TryRecvError::Disconnected) => Ok(None),
            }
        } else {
            Ok(self.ipc.receive()?.map(Request::Ipc))
        }
    }
    pub(in crate::coordinator) fn receive(&self) -> io::Result<Option<Request>> {
        let mut order = self.order.borrow_mut();
        let Some(o) = order.as_mut() else {
            return self.raw();
        };
        let Some(expected) = o.plan.steps.get(o.next) else {
            return Ok(None);
        };
        let end = expected.batch_end;
        while o.parked.len() < end - o.next {
            let Some(r) = self.raw()? else {
                return Ok(None);
            };
            let bytes = r.payload();
            let len = u32::from_le_bytes(
                bytes
                    .get(..4)
                    .ok_or_else(|| invalid("missing replay header"))?
                    .try_into()
                    .unwrap(),
            ) as usize;
            let h = Header::decode(
                bytes
                    .get(..len)
                    .ok_or_else(|| invalid("truncated replay header"))?,
            )?;
            let i = index(h)?;
            if i < o.next
                || i >= end
                || o.plan.steps.get(i).is_none_or(|s| s.h != h)
                || o.parked.insert(i, r).is_some()
            {
                return Err(invalid("replay header or ordinal mismatch"));
            }
        }
        if !o.active.iter().all(|i| expected.outstanding.contains(i)) {
            return Err(invalid("replay exceeded captured overlap"));
        }
        let request = o
            .parked
            .remove(&o.next)
            .ok_or_else(|| invalid("missing batch request"))?;
        o.active.insert(o.next);
        if o.next + 1 < o.plan.steps.len() {
            o.depths[o.active.len()] += 1;
        }
        o.next += 1;
        Ok(Some(request))
    }
    pub(in crate::coordinator) fn verify_end(&self) -> io::Result<()> {
        let order = self.order.borrow();
        let Some(o) = order.as_ref() else {
            return Ok(());
        };
        if o.next != o.plan.steps.len() || !o.parked.is_empty() || !o.active.is_empty() {
            return Err(invalid("incomplete replay admissions"));
        }
        o.result
            .set(o.depths)
            .map_err(|_| invalid("repeated replay verification"))
    }
    pub(in crate::coordinator) fn targets_this_server(&self, r: &Request) -> bool {
        match r {
            Request::Ipc(r) => self.ipc.targets_this_server(r),
            Request::Local(_) => self.local.is_some(),
        }
    }
    pub(in crate::coordinator) fn respond_with_timings(
        &self,
        r: &Request,
        f: &Frame,
        t: Option<&mut shm::ReplyTimings>,
    ) -> io::Result<()> {
        match r {
            Request::Ipc(r) => self.ipc.respond_with_timings(r, f, t)?,
            Request::Local(r) => r
                .reply
                .try_send(encoded(f.header, &f.payload)?)
                .map_err(io::Error::other)?,
        }
        if let Some(o) = self.order.borrow_mut().as_mut()
            && !o.active.remove(&index(f.header)?)
        {
            return Err(invalid("unexpected replay completion"));
        }
        Ok(())
    }
    pub(in crate::coordinator) fn notification_fd(&self) -> io::Result<OwnedFd> {
        match &self.local {
            Some(p) => p.event.as_fd().try_clone_to_owned(),
            None => self.ipc.notification_fd(),
        }
    }
    pub(in crate::coordinator) fn drain_notifications(&self) -> io::Result<()> {
        if let Some(p) = &self.local {
            let mut n = 0;
            if unsafe { libc::eventfd_read(p.event.as_raw_fd(), &mut n) } != 0 {
                let e = io::Error::last_os_error();
                if e.kind() != io::ErrorKind::WouldBlock {
                    return Err(e);
                }
            }
            Ok(())
        } else {
            self.ipc.drain_notifications()
        }
    }
    pub(in crate::coordinator) fn cleanup_config(&self) -> iceoryx2::config::Config {
        self.ipc.cleanup_config()
    }
}
