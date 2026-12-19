use std::{
    io::{self, ErrorKind},
    path::Path,
    time::{Duration, Instant},
};

use crate::{
    Header, Kind, MAX_ERROR_BYTES, Operation, OperationMode, RelationId, Status, StoreIdentity,
    malformed, profile::timed, shm,
};

mod pipeline;
pub use pipeline::ReadPipeline;

#[derive(Default)]
pub struct ConnectionTimings {
    pub transport: shm::ConnectionTimings,
    pub hello: Duration,
    pub exchange: shm::ExchangeTimings,
}

#[derive(Default)]
pub struct ReadCopyTimings {
    pub typed_exchange: Duration,
    pub transport: shm::ExchangeTimings,
    pub copy_out: Duration,
}

pub struct Client<W = shm::EventWait> {
    transport: shm::Client,
    identity: StoreIdentity,
    client_id: u64,
    next_request: u64,
    timeout: Duration,
    broken: bool,
    wait: W,
}

impl Client<shm::EventWait> {
    pub fn connect(
        path: impl AsRef<Path>,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
    ) -> io::Result<Self> {
        Self::connect_with_wait(path, identity, client_id, timeout, shm::EventWait)
    }

    pub fn connect_with_node(
        node: &shm::ClientNode,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
    ) -> io::Result<Self> {
        Self::connect_with_node_and_wait(node, identity, client_id, timeout, shm::EventWait)
    }

    /// Profile reused-node setup and Hello; the client retains ordinary ownership.
    pub fn connect_with_node_profiled(
        node: &shm::ClientNode,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
    ) -> io::Result<(Self, ConnectionTimings)> {
        let mut timings = ConnectionTimings::default();
        let client = Self::connect_using(
            || shm::Client::open_with_node_profiled(node, &mut timings.transport),
            identity,
            client_id,
            timeout,
            shm::EventWait,
            Some(&mut timings.hello),
            Some(&mut timings.exchange),
        )?;
        Ok((client, timings))
    }
}

impl<W: shm::Wait> Client<W> {
    /// Select instrumentation for the next request without reserving or advancing its ID.
    pub fn next_request_is_sampled(&self, every: u64) -> bool {
        every != 0 && self.next_request.is_multiple_of(every)
    }

    pub fn server_incarnation(&self) -> u128 {
        self.transport.server_incarnation()
    }

    /// Retain the local node without retaining a client or service registration.
    pub fn node(&self) -> shm::ClientNode {
        self.transport.node()
    }

    /// Setup still performs synchronous IPC metadata/filesystem operations.
    /// Interrupt hooks run before and after setup and throughout each exchange.
    pub fn connect_with_wait(
        path: impl AsRef<Path>,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
        wait: W,
    ) -> io::Result<Self> {
        Self::connect_using(
            || shm::Client::open(path),
            identity,
            client_id,
            timeout,
            wait,
            None,
            None,
        )
    }

    pub fn connect_with_node_and_wait(
        node: &shm::ClientNode,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
        wait: W,
    ) -> io::Result<Self> {
        Self::connect_using(
            || shm::Client::open_with_node(node),
            identity,
            client_id,
            timeout,
            wait,
            None,
            None,
        )
    }

    fn connect_using(
        open: impl FnOnce() -> io::Result<shm::Client>,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
        mut wait: W,
        hello: Option<&mut Duration>,
        exchange: Option<&mut shm::ExchangeTimings>,
    ) -> io::Result<Self> {
        wait.check_interrupts()?;
        identity.validate()?;
        if client_id == 0 || timeout.is_zero() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "client ID and timeout must be nonzero",
            ));
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "timeout overflow"))?;
        let mut client = Self {
            transport: open()?,
            identity,
            client_id,
            next_request: 1,
            timeout,
            broken: false,
            wait,
        };
        client.wait.check_interrupts()?;
        let header = client.header(Operation::Hello, None);
        timed(hello, || {
            client.exchange_until(header, &[], deadline, exchange, |_| {})
        })?;
        Ok(client)
    }

    fn header(&self, operation: Operation, relation: Option<RelationId>) -> Header {
        let mut header = Header::request(operation, self.identity, self.client_id);
        header.relation = relation;
        header
    }

    fn exchange(&mut self, header: Header, payload: &[u8]) -> io::Result<Header> {
        self.exchange_until(header, payload, self.deadline()?, None, |_| {})
    }

    fn deadline(&self) -> io::Result<Instant> {
        Instant::now()
            .checked_add(self.timeout)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "timeout overflow"))
    }

    fn check_connected(&self) -> io::Result<()> {
        if self.broken {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "client is disconnected; requests are never automatically replayed",
            ));
        }
        Ok(())
    }

    fn prepare_request(&mut self, mut header: Header, payload_len: usize) -> io::Result<Header> {
        self.check_connected()?;
        header.request_id = self.next_request;
        header.payload_len = u32::try_from(payload_len)
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "payload length overflow"))?;
        header.validate_request()?;
        self.next_request = self
            .next_request
            .checked_add(1)
            .ok_or_else(|| io::Error::other("request ID exhausted"))?;
        Ok(header)
    }

    fn exchange_until(
        &mut self,
        header: Header,
        payload: &[u8],
        deadline: Instant,
        timings: Option<&mut shm::ExchangeTimings>,
        consume: impl FnOnce(&[u8]),
    ) -> io::Result<Header> {
        let header = self.prepare_request(header, payload.len())?;
        self.broken = true;
        // Only a well-formed remote rejection is recoverable. Transport, validation,
        // or unwinding failures leave the client broken, including during observation.
        let (reply, rejection) = self.transport.exchange_using(
            header,
            payload,
            deadline,
            &mut self.wait,
            timings,
            |result, bytes, copy| -> io::Result<_> {
                let rejection = Self::validate_response(header, result, bytes)?;
                if rejection.is_none() && header.operation == Operation::Read {
                    timed(copy, || consume(bytes));
                }
                Ok((result, rejection))
            },
        )??;
        self.broken = false;
        rejection.map_or(Ok(reply), Err)
    }

    fn validate_response(
        header: Header,
        result: Header,
        payload: &[u8],
    ) -> io::Result<Option<io::Error>> {
        if result.kind != Kind::Response
            || result.operation != header.operation
            || result.client_id != header.client_id
            || result.request_id != header.request_id
            || result.identity != header.identity
            || result.relation != header.relation
            || result.mode != header.mode
            || result.block != header.block
        {
            return Err(malformed("response does not match the active request"));
        }
        if result.status != Status::Ok {
            if result.count != 0 || payload.len() > MAX_ERROR_BYTES {
                return Err(malformed("invalid error completion"));
            }
            let message = std::str::from_utf8(payload)
                .map_err(|_| malformed("invalid error message encoding"))?;
            return Ok(Some(io::Error::new(
                result.status.error_kind(),
                format!("{:?}: {message}", result.status),
            )));
        }
        let valid = match header.operation {
            Operation::Read => {
                result.count == header.count
                    && payload.len() == header.identity.page_bytes(header.count)?
            }
            Operation::Exists => result.count <= 1 && payload.is_empty(),
            Operation::Nblocks => payload.is_empty(),
            _ => result.count == 0 && payload.is_empty(),
        };
        if !valid {
            return Err(malformed("invalid successful completion shape"));
        }
        Ok(None)
    }

    pub fn ping(&mut self) -> io::Result<()> {
        self.exchange(self.header(Operation::Ping, None), &[])
            .map(|_| ())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.exchange(self.header(Operation::Sync, None), &[])
            .map(|_| ())
    }

    pub fn create(&mut self, relation: RelationId, mode: OperationMode) -> io::Result<()> {
        let mut header = self.header(Operation::Create, Some(relation));
        header.mode = mode;
        self.exchange(header, &[]).map(|_| ())
    }

    pub fn drop_relation(&mut self, relation: RelationId, mode: OperationMode) -> io::Result<()> {
        let mut header = self.header(Operation::Drop, Some(relation));
        header.mode = mode;
        self.exchange(header, &[]).map(|_| ())
    }

    pub fn exists(&mut self, relation: RelationId) -> io::Result<bool> {
        self.exchange(self.header(Operation::Exists, Some(relation)), &[])
            .map(|response| response.count == 1)
    }

    pub fn nblocks(&mut self, relation: RelationId) -> io::Result<u32> {
        self.exchange(self.header(Operation::Nblocks, Some(relation)), &[])
            .map(|response| response.count)
    }

    pub fn read_pages(
        &mut self,
        relation: RelationId,
        block: u32,
        buffer: &mut [u8],
    ) -> io::Result<()> {
        self.read_pages_with_timings(relation, block, buffer, None)
    }

    /// Copy-out is nested within the scoped exchange; host observers run after release.
    pub fn read_pages_with_timings(
        &mut self,
        relation: RelationId,
        block: u32,
        buffer: &mut [u8],
        timings: Option<&mut ReadCopyTimings>,
    ) -> io::Result<()> {
        self.read_pages_scoped(relation, block, buffer.len(), timings, |bytes| {
            buffer.copy_from_slice(bytes)
        })
    }

    /// Consume the complete validated payload while its shared-memory response is
    /// borrowed. The consumer must only copy data, not wait, reenter the client or
    /// call host APIs. No borrowed data can escape the callback.
    pub fn read_pages_scoped(
        &mut self,
        relation: RelationId,
        block: u32,
        byte_len: usize,
        mut timings: Option<&mut ReadCopyTimings>,
        consume: impl FnOnce(&[u8]),
    ) -> io::Result<()> {
        let mut header = self.header(Operation::Read, Some(relation));
        header.block = block;
        let (exchange, transport) = timings
            .as_deref_mut()
            .map(|t| {
                *t = ReadCopyTimings::default();
                (&mut t.typed_exchange, &mut t.transport)
            })
            .unzip();
        header.count = self.page_count(byte_len)?;
        let result = timed(exchange, || {
            self.exchange_until(header, &[], self.deadline()?, transport, consume)
        });
        if let Some(t) = timings {
            t.copy_out = t.transport.response_payload_copy;
        }
        result.map(|_| ())
    }

    pub fn write_pages(
        &mut self,
        relation: RelationId,
        block: u32,
        pages: &[u8],
    ) -> io::Result<()> {
        self.send_pages(Operation::Write, relation, block, pages)
    }

    pub fn extend(&mut self, relation: RelationId, block: u32, pages: &[u8]) -> io::Result<()> {
        self.send_pages(Operation::Extend, relation, block, pages)
    }

    /// Success guarantees ordered visibility, not durability. A queued server
    /// may still be writing the page; the caller must order a successful Sync.
    pub fn write_pages_buffered(
        &mut self,
        relation: RelationId,
        block: u32,
        pages: &[u8],
    ) -> io::Result<()> {
        self.send_pages(Operation::BufferedWrite, relation, block, pages)
    }

    fn send_pages(
        &mut self,
        operation: Operation,
        relation: RelationId,
        block: u32,
        pages: &[u8],
    ) -> io::Result<()> {
        let mut header = self.header(operation, Some(relation));
        header.block = block;
        header.count = self.page_count(pages.len())?;
        self.exchange(header, pages).map(|_| ())
    }

    pub fn zero_extend(&mut self, relation: RelationId, block: u32, count: u32) -> io::Result<()> {
        let mut header = self.header(Operation::ZeroExtend, Some(relation));
        header.block = block;
        header.count = count;
        self.exchange(header, &[]).map(|_| ())
    }

    pub fn truncate(&mut self, relation: RelationId, blocks: u32) -> io::Result<()> {
        let mut header = self.header(Operation::Truncate, Some(relation));
        header.block = blocks;
        self.exchange(header, &[]).map(|_| ())
    }

    fn page_count(&self, bytes: usize) -> io::Result<u32> {
        if !bytes.is_multiple_of(self.identity.page_size as usize) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "payload must contain whole pages",
            ));
        }
        let count = u32::try_from(bytes / self.identity.page_size as usize)
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "page count overflow"))?;
        self.identity.page_bytes(count)?;
        Ok(count)
    }
}
