use std::io::{self, ErrorKind};

use pg_spd_storage::{ObjectId, StorageBackendOps};

pub const FIRST: ObjectId = ObjectId(1);
pub const SECOND: ObjectId = ObjectId(2);

pub fn assert_error<T>(result: io::Result<T>, expected: ErrorKind) {
    assert_eq!(result.err().expect("operation must fail").kind(), expected);
}

pub async fn exact_io_contract(backend: &mut impl StorageBackendOps) -> io::Result<()> {
    assert_error(backend.open_object(FIRST).await, ErrorKind::NotFound);
    backend.create_object(FIRST).await?;
    assert_eq!(backend.capacity(FIRST).await?, 0);
    assert_error(
        backend.write_at(FIRST, 0, &[1]).await,
        ErrorKind::InvalidInput,
    );
    backend.ensure_capacity(FIRST, 8192).await?;
    let capacity = backend.capacity(FIRST).await?;
    assert!(capacity >= 8192);
    let mut expected = vec![0x51; usize::try_from(capacity).unwrap()];
    backend.write_at(FIRST, 0, &expected).await?;
    backend.write_at(FIRST, 4093, &[2, 3, 5, 7]).await?;
    expected[4093..4097].copy_from_slice(&[2, 3, 5, 7]);

    assert_error(backend.create_object(FIRST).await, ErrorKind::AlreadyExists);
    backend.ensure_capacity(FIRST, 1).await?;
    assert_eq!(backend.capacity(FIRST).await?, capacity);
    assert_error(
        backend.write_at(FIRST, capacity - 1, &[1, 2]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        backend.read_at(FIRST, capacity, &mut [0]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        backend.read_at(FIRST, u64::MAX, &mut [0]).await,
        ErrorKind::InvalidInput,
    );
    assert_error(
        backend.write_at(FIRST, u64::MAX, &[0]).await,
        ErrorKind::InvalidInput,
    );

    backend.create_object(SECOND).await?;
    backend.ensure_capacity(SECOND, 8192).await?;
    backend.write_at(SECOND, 0, &[8; 8192]).await?;
    backend.close_object(FIRST).await?;
    backend.barrier().await?;
    backend.open_object(FIRST).await?;
    let mut actual = vec![0; expected.len()];
    backend.read_at(FIRST, 0, &mut actual).await?;
    assert_eq!(actual, expected);
    let mut second = vec![0; 8192];
    backend.read_at(SECOND, 0, &mut second).await?;
    assert_eq!(second, vec![8; 8192]);
    Ok(())
}
