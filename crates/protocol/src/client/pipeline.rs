use std::{
    io::{self, ErrorKind},
    path::Path,
    time::Duration,
};

use super::Client;
use crate::{Header, Operation, RelationId, StoreIdentity, decode_message_parts, shm};

/// Split-phase reads on one port. Dropping the pipeline abandons all replies;
/// no destination buffer is retained by a pending request.
pub struct ReadPipeline {
    pending: Vec<shm::PendingRead>,
    client: Client,
    depth: usize,
}

impl ReadPipeline {
    /// The service must support at least `depth` (1, 2 or 4) active requests per client.
    pub fn connect(
        path: impl AsRef<Path>,
        identity: StoreIdentity,
        client_id: u64,
        timeout: Duration,
        depth: usize,
    ) -> io::Result<Self> {
        let client = Client::connect_using(
            || shm::Client::open_read_pipeline(path, depth),
            identity,
            client_id,
            timeout,
            shm::EventWait,
            None,
            None,
        )?;
        Ok(Self {
            pending: Vec::with_capacity(depth),
            client,
            depth,
        })
    }

    /// Submit without waiting for data. Returns the request ID, or `WouldBlock`
    /// at the configured limit without consuming an ID or sending a request.
    pub fn submit(&mut self, relation: RelationId, block: u32, count: u32) -> io::Result<u64> {
        self.check_window()?;
        if self.pending.len() == self.depth {
            return Err(io::Error::new(ErrorKind::WouldBlock, "read pipeline full"));
        }
        let mut header = self.client.header(Operation::Read, Some(relation));
        header.block = block;
        header.count = count;
        let header = self.client.prepare_request(header, 0)?;
        self.with_pending(|client, pending| {
            pending.push(client.transport.submit_read(header, client.deadline()?)?);
            Ok(header.request_id)
        })
    }

    fn check_window(&mut self) -> io::Result<()> {
        self.client.check_connected()?;
        if let Some(oldest) = self.pending.first()
            && let Err(error) = shm::remaining(oldest.deadline)
        {
            self.client.broken = true;
            self.pending.clear();
            return Err(error);
        }
        Ok(())
    }

    /// Consume one ready reply, possibly out of order. `None` means no reply
    /// is ready. The callback gets the original request and either validated
    /// bytes or a service rejection. Only copy data while the loan is borrowed.
    pub fn try_next<T>(
        &mut self,
        consume: impl FnOnce(Header, io::Result<&[u8]>) -> T,
    ) -> io::Result<Option<T>> {
        self.next(false, consume)
    }

    /// Like `try_next`, but wait until any completion or the oldest deadline.
    pub fn wait_next<T>(
        &mut self,
        consume: impl FnOnce(Header, io::Result<&[u8]>) -> T,
    ) -> io::Result<T> {
        self.next(true, consume)?
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "no pending read"))
    }

    fn next<T>(
        &mut self,
        block: bool,
        consume: impl FnOnce(Header, io::Result<&[u8]>) -> T,
    ) -> io::Result<Option<T>> {
        self.client.check_connected()?;
        if self.pending.is_empty() {
            return Ok(None);
        }
        self.with_pending(|client, pending| {
            let Some((index, response)) = client.transport.next_read(pending, block)? else {
                return Ok(None);
            };
            let request = pending[index].header;
            let (reply, bytes) = decode_message_parts(response.payload())?;
            let rejection = Client::<shm::EventWait>::validate_response(request, reply, bytes)?;
            let value = consume(request, rejection.map_or(Ok(bytes), Err));
            drop(response);
            pending.remove(index);
            Ok(Some(value))
        })
    }

    // On a transport error, malformed reply or unwind, release every loan and
    // prevent any further sends, including replay of an abandoned request.
    fn with_pending<T>(
        &mut self,
        action: impl FnOnce(&Client, &mut Vec<shm::PendingRead>) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut pending = std::mem::take(&mut self.pending);
        self.client.broken = true;
        let result = action(&self.client, &mut pending)?;
        self.pending = pending;
        self.client.broken = false;
        Ok(result)
    }
}
