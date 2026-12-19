use std::io::{self, ErrorKind};

use vercode::{VerCodable, Vercode};

#[cfg(feature = "shm")]
pub mod client;
#[cfg(feature = "shm")]
pub mod shm;

pub const HEADER_PREFIX_BYTES: usize = 4;
pub const MAX_HEADER_BYTES: usize = 256;
pub const WIRE_VERSION: u16 = 2;
pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
pub const MAX_ERROR_BYTES: usize = 1024;
pub const MAX_MESSAGE_BYTES: usize = MAX_HEADER_BYTES + MAX_PAYLOAD_BYTES;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Vercode)]
pub struct StoreIdentity {
    pub cluster_id: u64,
    pub page_size: u32,
}

impl StoreIdentity {
    pub fn validate(self) -> io::Result<()> {
        if self.cluster_id == 0
            || !(1024..=32768).contains(&self.page_size)
            || !self.page_size.is_power_of_two()
        {
            return Err(invalid("invalid cluster ID or page size"));
        }
        Ok(())
    }

    pub fn page_bytes(self, count: u32) -> io::Result<usize> {
        self.validate()?;
        let bytes = u64::from(count) * u64::from(self.page_size);
        if count == 0 || bytes > MAX_PAYLOAD_BYTES as u64 {
            return Err(invalid("page range exceeds the per-request byte limit"));
        }
        Ok(bytes as usize)
    }
}

// Vercode wire tags follow variant declaration order, not repr discriminants.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Vercode)]
#[repr(u8)]
pub enum Fork {
    Main = 0,
    FreeSpaceMap = 1,
    VisibilityMap = 2,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Vercode)]
pub struct RelationId {
    pub tablespace: u32,
    pub database: u32,
    pub relfilenumber: u32,
    pub fork: Fork,
}

impl RelationId {
    pub fn validate(self) -> io::Result<()> {
        if self.tablespace == 0 || self.database == 0 || self.relfilenumber == 0 {
            return Err(invalid("relation identity components must be nonzero"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Vercode)]
#[repr(u8)]
pub enum OperationMode {
    Normal = 0,
    Redo = 1,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Vercode)]
#[repr(u8)]
pub enum Operation {
    Hello = 1,
    Ping = 2,
    Create = 3,
    Exists = 4,
    Nblocks = 5,
    Read = 6,
    Write = 7,
    Extend = 8,
    ZeroExtend = 9,
    Truncate = 10,
    Drop = 11,
    Sync = 12,
    /// Existing pages only. Later conflicting I/O must observe the write or
    /// fail; Sync must cover all acknowledged writes, including queued ones.
    BufferedWrite = 13,
}

impl Operation {
    /// Group both acknowledgement policies for scheduling and page-I/O statistics.
    pub fn page_operation(self) -> Option<Self> {
        match self {
            Self::Read => Some(Self::Read),
            Self::Write | Self::BufferedWrite => Some(Self::Write),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Vercode)]
#[repr(u16)]
pub enum Status {
    Ok = 0,
    NotFound = 1,
    AlreadyExists = 2,
    InvalidInput = 3,
    StorageFull = 4,
    Corruption = 5,
    Io = 6,
    Fenced = 7,
    Busy = 8,
}

impl Status {
    pub fn from_error(error: &io::Error) -> Self {
        match error.kind() {
            ErrorKind::NotFound => Self::NotFound,
            ErrorKind::AlreadyExists => Self::AlreadyExists,
            ErrorKind::InvalidInput => Self::InvalidInput,
            ErrorKind::StorageFull => Self::StorageFull,
            ErrorKind::InvalidData | ErrorKind::UnexpectedEof => Self::Corruption,
            _ => Self::Io,
        }
    }

    pub fn error_kind(self) -> ErrorKind {
        match self {
            Self::Ok | Self::InvalidInput => ErrorKind::InvalidInput,
            Self::NotFound => ErrorKind::NotFound,
            Self::AlreadyExists => ErrorKind::AlreadyExists,
            Self::StorageFull => ErrorKind::StorageFull,
            Self::Corruption => ErrorKind::InvalidData,
            Self::Io | Self::Fenced => ErrorKind::Other,
            Self::Busy => ErrorKind::WouldBlock,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Vercode)]
#[repr(u8)]
pub enum Kind {
    Request = 1,
    Response = 2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Vercode)]
pub struct Header {
    pub kind: Kind,
    pub operation: Operation,
    pub client_id: u64,
    pub request_id: u64,
    pub identity: StoreIdentity,
    pub relation: Option<RelationId>,
    pub mode: OperationMode,
    pub status: Status,
    pub block: u32,
    pub count: u32,
    pub payload_len: u32,
}

#[derive(Vercode)]
struct WireHeader {
    magic: [u8; 4],
    version: u16,
    header: Header,
}

impl Header {
    pub fn request(operation: Operation, identity: StoreIdentity, client_id: u64) -> Self {
        Self {
            kind: Kind::Request,
            operation,
            client_id,
            request_id: 0,
            identity,
            relation: None,
            mode: OperationMode::Normal,
            status: Status::Ok,
            block: 0,
            count: 0,
            payload_len: 0,
        }
    }

    pub fn response(mut self, status: Status, value: u32, payload_len: usize) -> Self {
        self.kind = Kind::Response;
        self.status = status;
        self.count = value;
        self.payload_len = payload_len as u32;
        self
    }

    pub fn validate_request(self) -> io::Result<()> {
        self.identity.validate()?;
        if self.kind != Kind::Request
            || self.status != Status::Ok
            || self.client_id == 0
            || self.request_id == 0
        {
            return Err(invalid("invalid request envelope"));
        }
        let global = matches!(
            self.operation,
            Operation::Hello | Operation::Ping | Operation::Sync
        );
        if global != self.relation.is_none() {
            return Err(invalid("operation has an invalid relation target"));
        }
        if let Some(relation) = self.relation {
            relation.validate()?;
        }
        if self.mode != OperationMode::Normal
            && !matches!(self.operation, Operation::Create | Operation::Drop)
        {
            return Err(invalid("redo mode is only valid for create/drop"));
        }
        match self.operation {
            Operation::Read
            | Operation::Write
            | Operation::BufferedWrite
            | Operation::Extend
            | Operation::ZeroExtend => {
                let bytes = self.identity.page_bytes(self.count)?;
                self.block
                    .checked_add(self.count)
                    .ok_or_else(|| invalid("block range overflow"))?;
                let payload = if matches!(
                    self.operation,
                    Operation::Write | Operation::BufferedWrite | Operation::Extend
                ) {
                    bytes
                } else {
                    0
                };
                if self.payload_len as usize != payload {
                    return Err(invalid("payload length does not match the page range"));
                }
            }
            _ => {
                if self.count != 0
                    || self.payload_len != 0
                    || (self.operation != Operation::Truncate && self.block != 0)
                {
                    return Err(invalid("unexpected range or payload for operation"));
                }
            }
        }
        Ok(())
    }

    pub fn encode(self, buffer: &mut [u8]) -> io::Result<&[u8]> {
        let limit = buffer.len().min(MAX_HEADER_BYTES);
        vercode::serialize(
            &WireHeader {
                magic: *b"SPDI",
                version: WIRE_VERSION,
                header: self,
            },
            &mut buffer[..limit],
        )
        .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if !(HEADER_PREFIX_BYTES..=MAX_HEADER_BYTES).contains(&bytes.len()) {
            return Err(malformed("invalid encoded header length"));
        }
        let (wire, consumed) = WireHeader::read_version(WireHeader::MAX_VERSION, bytes)
            .map_err(|_| malformed("invalid vercode header"))?;
        if consumed != bytes.len() {
            return Err(malformed("trailing bytes after encoded header"));
        }
        if wire.magic != *b"SPDI" || wire.version != WIRE_VERSION {
            return Err(malformed("unsupported protocol magic or version"));
        }
        let header = wire.header;
        if header.payload_len as usize > MAX_PAYLOAD_BYTES {
            return Err(malformed("frame exceeds the payload limit"));
        }
        if let Some(relation) = header.relation {
            relation
                .validate()
                .map_err(|_| malformed("invalid relation target"))?;
        }
        if header.kind == Kind::Response
            && header.status != Status::Ok
            && header.payload_len as usize > MAX_ERROR_BYTES
        {
            return Err(malformed("error frame exceeds the diagnostic limit"));
        }
        Ok(header)
    }
}

pub(crate) fn header_len(prefix: [u8; HEADER_PREFIX_BYTES]) -> io::Result<usize> {
    let length = u32::from_le_bytes(prefix) as usize;
    if !(HEADER_PREFIX_BYTES..=MAX_HEADER_BYTES).contains(&length) {
        return Err(malformed("encoded header exceeds framing bounds"));
    }
    Ok(length)
}

pub fn decode_message(bytes: &[u8]) -> io::Result<Frame> {
    let (header, payload) = decode_message_parts(bytes)?;
    Ok(Frame {
        header,
        payload: payload.to_vec(),
    })
}

fn decode_message_parts(bytes: &[u8]) -> io::Result<(Header, &[u8])> {
    let prefix = bytes
        .get(..HEADER_PREFIX_BYTES)
        .ok_or_else(|| malformed("message has no header prefix"))?;
    let length = header_len(prefix.try_into().expect("header prefix"))?;
    let encoded = bytes
        .get(..length)
        .ok_or_else(|| malformed("message has a truncated header"))?;
    let header = Header::decode(encoded)?;
    let payload = &bytes[length..];
    if payload.len() != header.payload_len as usize {
        return Err(malformed(
            "message length differs from its declared payload",
        ));
    }
    Ok((header, payload))
}

pub fn encode_message<'a>(
    header: Header,
    payload: &[u8],
    buffer: &'a mut [u8],
) -> io::Result<&'a [u8]> {
    let mut encoded = [0; MAX_HEADER_BYTES];
    let encoded = encode_header(header, payload, &mut encoded)?;
    write_message(encoded, payload, buffer, <[u8]>::copy_from_slice)
}

fn encode_header<'a>(
    header: Header,
    payload: &[u8],
    buffer: &'a mut [u8; MAX_HEADER_BYTES],
) -> io::Result<&'a [u8]> {
    if payload.len() > MAX_PAYLOAD_BYTES || payload.len() != header.payload_len as usize {
        return Err(invalid("invalid outgoing payload length"));
    }
    header.encode(buffer)
}

fn write_message<'a>(
    encoded: &[u8],
    payload: &[u8],
    buffer: &'a mut [u8],
    copy_payload: impl FnOnce(&mut [u8], &[u8]),
) -> io::Result<&'a [u8]> {
    let length = encoded.len() + payload.len();
    let output = buffer
        .get_mut(..length)
        .ok_or_else(|| invalid("message buffer is too small"))?;
    output[..encoded.len()].copy_from_slice(encoded);
    copy_payload(&mut output[encoded.len()..], payload);
    Ok(output)
}

pub mod profile;

pub struct Frame {
    pub header: Header,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn error(request: Header, status: Status, message: &str) -> Self {
        let mut end = message.len().min(MAX_ERROR_BYTES);
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        let payload = message.as_bytes()[..end].to_vec();
        Self {
            header: request.response(status, 0, payload.len()),
            payload,
        }
    }
}

pub fn malformed(message: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message)
}
