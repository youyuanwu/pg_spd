use std::io::{self, ErrorKind};

use pg_spd_protocol::{
    Fork, Header, MAX_HEADER_BYTES, Operation, OperationMode, RelationId, Status, StoreIdentity,
    WIRE_VERSION, decode_message, encode_message,
};
use vercode::Vercode;

fn hello() -> Header {
    let mut header = Header::request(
        Operation::Hello,
        StoreIdentity {
            cluster_id: 3,
            page_size: 8192,
        },
        1,
    );
    header.request_id = 2;
    header
}

fn relation() -> RelationId {
    RelationId {
        tablespace: 8000,
        database: 100,
        relfilenumber: 200,
        fork: Fork::VisibilityMap,
    }
}

#[test]
fn version_two_wire_fixture_and_relation_headers_roundtrip() -> io::Result<()> {
    let expected = [
        83, 0, 0, 0, b'S', b'P', b'D', b'I', 2, 0, 73, 0, 0, 0, 6, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0,
        1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 32,
        0, 0, 0, 6, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];
    let header = hello();
    assert_eq!(header.encode(&mut [0; MAX_HEADER_BYTES])?, expected);
    assert_eq!(Header::decode(&expected)?, header);
    assert!(header.encode(&mut [0; 82]).is_err());

    let mut header = Header::request(Operation::Create, header.identity, 9);
    header.request_id = 1;
    header.relation = Some(relation());
    header.mode = OperationMode::Redo;
    for header in [header, header.response(Status::Fenced, 0, 16)] {
        let mut buffer = [0; MAX_HEADER_BYTES];
        let encoded = header.encode(&mut buffer)?;
        assert_eq!(encoded.len(), 105);
        assert_eq!(Header::decode(encoded)?, header);
    }
    Ok(())
}

#[test]
fn invalid_enums_nested_lengths_and_trailing_bytes_are_rejected() -> io::Result<()> {
    let mut buffer = [0; MAX_HEADER_BYTES];
    let encoded = hello().encode(&mut buffer)?.to_vec();
    // Enum tags in the wire-v2 global-header fixture: kind, operation, mode, status.
    for offset in [18, 24, 63, 69] {
        let mut invalid = encoded.clone();
        invalid[offset..offset + 2].copy_from_slice(&u16::MAX.to_le_bytes());
        assert_eq!(
            Header::decode(&invalid).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let mut targeted = hello();
    targeted.operation = Operation::Create;
    targeted.relation = Some(relation());
    let mut invalid = targeted.encode(&mut buffer)?.to_vec();
    invalid[79..81].copy_from_slice(&u16::MAX.to_le_bytes());
    assert_eq!(
        Header::decode(&invalid).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    for offset in [10, 14, 20, 42] {
        let mut invalid = encoded.clone();
        invalid[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            Header::decode(&invalid).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    for length in 0..encoded.len() {
        assert_eq!(
            Header::decode(&encoded[..length]).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let mut missing_field = encoded[..encoded.len() - 4].to_vec();
    missing_field[..4].copy_from_slice(&79u32.to_le_bytes());
    missing_field[10..14].copy_from_slice(&69u32.to_le_bytes());
    assert_eq!(
        Header::decode(&missing_field).unwrap_err().kind(),
        ErrorKind::InvalidData
    );

    let mut trailing = encoded.clone();
    trailing.push(0);
    assert_eq!(
        Header::decode(&trailing).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    for (offset, value) in [(4, b'X'), (8, 1)] {
        let mut invalid = encoded.clone();
        invalid[offset] = value;
        assert_eq!(
            Header::decode(&invalid).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    Ok(())
}

#[derive(Vercode)]
struct ExtendedWireHeader {
    magic: [u8; 4],
    version: u16,
    header: Header,
    #[version(1)]
    diagnostic_id: u64,
}

#[test]
fn bounded_forward_extensions_preserve_raw_payloads_and_message_boundaries() -> io::Result<()> {
    let mut header = hello();
    header.operation = Operation::Write;
    header.relation = Some(relation());
    header.count = 1;
    header.payload_len = 8192;
    let future = ExtendedWireHeader {
        magic: *b"SPDI",
        version: WIRE_VERSION,
        header,
        diagnostic_id: 42,
    };
    let mut buffer = [0; MAX_HEADER_BYTES];
    let mut extended = vercode::serialize(&future, &mut buffer)
        .map_err(io::Error::other)?
        .to_vec();
    extended.resize(MAX_HEADER_BYTES, 0xa5);
    extended[..4].copy_from_slice(&(MAX_HEADER_BYTES as u32).to_le_bytes());
    assert_eq!(Header::decode(&extended)?, header);

    let payload: Vec<_> = (0..8192).map(|index| (index % 256) as u8).collect();
    let mut message = extended;
    message.extend_from_slice(&payload);
    let frame = decode_message(&message)?;
    assert_eq!(frame.header, header);
    assert_eq!(frame.payload, payload);
    let mut output = vec![0; MAX_HEADER_BYTES + payload.len()];
    let output = encode_message(header, &payload, &mut output)?;
    assert_eq!(decode_message(output)?.payload, payload);
    message.extend_from_slice(hello().encode(&mut buffer)?);
    assert_eq!(
        decode_message(&message)
            .err()
            .expect("extra frame must fail")
            .kind(),
        ErrorKind::InvalidData
    );
    Ok(())
}

#[test]
fn untrusted_header_lengths_are_bounded_before_copying_the_body() {
    for prefix in [
        0u32.to_le_bytes(),
        3u32.to_le_bytes(),
        (MAX_HEADER_BYTES as u32 + 1).to_le_bytes(),
        u32::MAX.to_le_bytes(),
        *b"SPDI",
    ] {
        let error = decode_message(&prefix)
            .err()
            .expect("invalid header length must fail before body read");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}
