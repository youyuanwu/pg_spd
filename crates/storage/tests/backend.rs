use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind},
    os::unix::fs::symlink,
};

use futures_executor::block_on;
use pg_spd_storage::{
    ObjectId, StorageBackendOps,
    file::{FileBackend, FileBackendOptions},
};
use tempfile::tempdir;

#[path = "support/exact_io.rs"]
mod exact_io;
use exact_io::{FIRST, SECOND, assert_error, exact_io_contract};
const UNIT: u64 = 32 * 1024;

fn options() -> FileBackendOptions {
    FileBackendOptions {
        allocation_unit: UNIT,
        max_bytes: UNIT * 2,
        max_objects: 2,
    }
}

#[test]
fn file_backend_satisfies_exact_io_contract_and_reopens() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let mut backend = FileBackend::open(directory.path(), options())?;
        exact_io_contract(&mut backend).await?;
        assert_eq!(backend.capacity(FIRST).await?, UNIT);
        drop(backend);

        let mut backend = FileBackend::open(directory.path(), options())?;
        assert_error(backend.create_object(FIRST).await, ErrorKind::AlreadyExists);
        assert_eq!(backend.capacity(FIRST).await?, UNIT);
        assert_eq!(backend.capacity(SECOND).await?, UNIT);
        let mut actual = [0; 6];
        backend.read_at(FIRST, 4092, &mut actual).await?;
        assert_eq!(actual, [0x51, 2, 3, 5, 7, 0x51]);
        let mut second = [0; 8192];
        backend.read_at(SECOND, 0, &mut second).await?;
        assert_eq!(second, [8; 8192]);
        Ok(())
    })
}

#[test]
fn limits_apply_across_objects_and_reopen_without_changing_data() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let mut backend = FileBackend::open(directory.path(), options())?;
        backend.create_object(FIRST).await?;
        backend.create_object(SECOND).await?;
        assert_error(
            backend.create_object(ObjectId(3)).await,
            ErrorKind::StorageFull,
        );
        assert_error(
            backend.ensure_capacity(FIRST, u64::MAX).await,
            ErrorKind::InvalidInput,
        );
        backend.ensure_capacity(FIRST, UNIT + 1).await?;
        assert_error(
            backend.ensure_capacity(SECOND, 1).await,
            ErrorKind::StorageFull,
        );
        assert_eq!(backend.capacity(SECOND).await?, 0);
        backend.write_at(FIRST, UNIT, &[13]).await?;
        backend.barrier().await?;
        drop(backend);

        assert_error(
            FileBackend::open(
                directory.path(),
                FileBackendOptions {
                    max_bytes: UNIT,
                    ..options()
                },
            ),
            ErrorKind::StorageFull,
        );
        assert_error(
            FileBackend::open(
                directory.path(),
                FileBackendOptions {
                    max_objects: 1,
                    ..options()
                },
            ),
            ErrorKind::StorageFull,
        );
        let mut backend = FileBackend::open(directory.path(), options())?;
        let mut actual = [0];
        backend.read_at(FIRST, UNIT, &mut actual).await?;
        assert_eq!(actual, [13]);
        assert_eq!(backend.capacity(SECOND).await?, 0);
        Ok(())
    })
}

#[test]
fn ownership_is_exclusive_until_the_backend_is_dropped() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let mut backend = FileBackend::open(directory.path(), options())?;
        backend.create_object(FIRST).await?;
        backend.close_object(FIRST).await?;
        assert_error(
            FileBackend::open(directory.path(), options()),
            ErrorKind::WouldBlock,
        );
        drop(backend);
        FileBackend::open(directory.path(), options())?;
        Ok(())
    })
}

#[test]
fn short_reads_and_failed_barriers_are_not_successful_completions() -> io::Result<()> {
    block_on(async {
        let directory = tempdir()?;
        let mut backend = FileBackend::open(directory.path(), options())?;
        backend.create_object(FIRST).await?;
        backend.ensure_capacity(FIRST, 8192).await?;
        backend.write_at(FIRST, 0, &[17; 8192]).await?;
        backend.barrier().await?;

        let path = directory.path().join("0000000000000001.object");
        let fixture = OpenOptions::new().write(true).open(&path)?;
        fixture.set_len(4096)?;
        assert_error(
            backend.read_at(FIRST, 0, &mut [0; 8192]).await,
            ErrorKind::UnexpectedEof,
        );

        // Recovery marks discovered objects dirty before opening their descriptors.
        // A successful close of a dirty descriptor would already have synced it.
        drop(backend);
        let mut backend = FileBackend::open(directory.path(), options())?;
        fs::remove_file(&path)?;
        assert_error(backend.barrier().await, ErrorKind::NotFound);
        assert_error(backend.create_object(SECOND).await, ErrorKind::Other);
        assert_error(backend.read_at(FIRST, 0, &mut [0]).await, ErrorKind::Other);
        assert_error(backend.barrier().await, ErrorKind::Other);
        backend.close_object(FIRST).await?;
        Ok(())
    })
}

#[test]
fn incompatible_or_unrecognized_stores_are_not_reinitialized() -> io::Result<()> {
    let directory = tempdir()?;
    FileBackend::open(directory.path(), options())?;
    assert_error(
        FileBackend::open(
            directory.path(),
            FileBackendOptions {
                allocation_unit: UNIT / 2,
                ..options()
            },
        ),
        ErrorKind::InvalidData,
    );
    let format_path = directory.path().join("format");
    fs::write(&format_path, b"another backend")?;
    assert_error(
        FileBackend::open(directory.path(), options()),
        ErrorKind::InvalidData,
    );
    assert_eq!(fs::read(&format_path)?, b"another backend");

    let foreign = tempdir()?;
    let keep = foreign.path().join("keep");
    fs::write(&keep, b"unrelated data")?;
    assert_error(
        FileBackend::open(foreign.path(), options()),
        ErrorKind::InvalidData,
    );
    assert_eq!(fs::read(&keep)?, b"unrelated data");
    assert!(!foreign.path().join("format").exists());
    Ok(())
}

#[test]
fn symlinked_objects_are_rejected_without_touching_the_target() -> io::Result<()> {
    let directory = tempdir()?;
    FileBackend::open(directory.path(), options())?;
    let outside = tempdir()?;
    let keep = outside.path().join("keep");
    fs::write(&keep, b"unrelated data")?;
    symlink(&keep, directory.path().join("0000000000000001.object"))?;
    assert_error(
        FileBackend::open(directory.path(), options()),
        ErrorKind::InvalidData,
    );
    assert_eq!(fs::read(&keep)?, b"unrelated data");
    Ok(())
}
