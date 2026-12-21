use std::{
    env, fs,
    future::Future,
    io,
    os::fd::AsRawFd,
    process,
    task::{Context as TaskContext, Poll, Waker},
    thread,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use pg_spd_service_spdk::{APP_MEM_MIB, Mount, SpdkBackend, cache_device, with_bdev};
use pg_spd_storage::{
    ObjectId, SharedIoBackend, StorageBackendOps,
    store::{Fork, PageStore, RelationId, StoreConfig},
};
use serde_json::json;
use spdk_io::SpdkApp;

#[path = "../../storage/tests/support/exact_io.rs"]
mod exact_io;
#[cfg(feature = "ocf")]
#[path = "blob_reopen/ocf_flush.rs"]
mod ocf_flush;
#[path = "../../storage/tests/support/pages.rs"]
mod pages;
#[path = "support/rpc.rs"]
mod rpc;
use pages::{MAIN, PAGE};

// These bdevs register their RPC methods in static constructors.
#[link(name = "spdk_bdev_aio", kind = "static", modifiers = "+whole-archive")]
unsafe extern "C" {}

#[link(
    name = "spdk_bdev_error",
    kind = "static",
    modifiers = "+whole-archive"
)]
unsafe extern "C" {}

const CHILD: &str = "PG_SPD_BLOB_PROBE_PHASE";
const DEVICE: &str = "EE_Disk";

fn rpc_addr(phase: &str) -> String {
    format!("rpc-{phase}.sock")
}

async fn fail_next(phase: &str, io_type: &str) -> io::Result<()> {
    let reply = rpc::call(
        &rpc_addr(phase),
        "bdev_error_inject_error",
        json!({"name":DEVICE,"io_type":io_type,"error_type":"failure","num":1}),
    )
    .await?;
    if reply != true {
        return Err(io::Error::other(format!(
            "{io_type} injection not acknowledged: {reply}"
        )));
    }
    Ok(())
}

async fn exercise(phase: &str, mode: Mount, device: &str) -> io::Result<()> {
    let slots = if phase.starts_with("physical") { 2 } else { 5 };
    // child() holds the image lock across app initialization, the mount, and teardown.
    if phase == "wrong-budget" {
        let result = with_bdev(device, Mount::Open, slots, async |_| {
            panic!("unexpected mount")
        })
        .await;
        exact_io::assert_error::<()>(result, io::ErrorKind::InvalidData);
        return Ok(());
    }
    with_bdev(device, mode, slots, async |backend| {
        contract(phase, backend).await
    })
    .await
}

async fn contract(phase: &str, mut backend: SpdkBackend<'_>) -> io::Result<()> {
    let config = StoreConfig {
        cluster_id: 12345,
        page_size: PAGE as u32,
        max_relations: 4,
        journal_records: 64,
    };
    match phase {
        "physical" => {
            exact_io::exact_io_contract(&mut backend).await?;
            // Cross DMA chunks with partial first/last units. Both neighbors
            // must survive the read-modify-write.
            backend
                .write_at(exact_io::FIRST, 8193, &vec![0x37; 129 * 1024])
                .await?;
            exact_io::assert_error(
                backend.create_object(ObjectId(3)).await,
                io::ErrorKind::StorageFull,
            );
            exact_io::assert_error(
                backend.ensure_capacity(exact_io::FIRST, 1 << 30).await,
                io::ErrorKind::StorageFull,
            );
            return backend.barrier().await;
        }
        "physical-cancel" => {
            let mut barrier = Box::pin(backend.barrier());
            assert!(
                barrier
                    .as_mut()
                    .poll(&mut TaskContext::from_waker(Waker::noop()))
                    .is_pending()
            );
            drop(barrier);
            assert!(backend.is_fenced());
            assert!(backend.open_object(exact_io::FIRST).await.is_err());
            return Ok(());
        }
        "physical-reopen" => {
            exact_io::assert_error(
                backend.create_object(exact_io::FIRST).await,
                io::ErrorKind::AlreadyExists,
            );
            let mut actual = [0; 6];
            backend.read_at(exact_io::FIRST, 4092, &mut actual).await?;
            assert_eq!(actual, [0x51, 2, 3, 5, 7, 0x51]);
            let mut range = vec![0; 129 * 1024 + 2];
            backend
                .read_open_at(exact_io::FIRST, 8192, &mut range)
                .await?;
            assert_eq!(range[0], 0x51);
            assert_eq!(range[range.len() - 1], 0x51);
            assert!(range[1..range.len() - 1].iter().all(|&b| b == 0x37));
            fail_next(phase, "flush").await?;
            assert!(backend.barrier().await.is_err());
            assert!(backend.is_fenced());
            assert!(backend.open_object(exact_io::FIRST).await.is_err());
            return Ok(());
        }
        "create" => {
            let mut store = PageStore::initialize(backend, config).await?;
            return pages::page_contract(&mut store).await;
        }
        _ => {}
    }
    let mut store = PageStore::open(backend, config).await?;
    #[cfg(feature = "ocf")]
    if phase.starts_with("ocf-") {
        return ocf_flush::exercise(phase, &mut store).await;
    }
    if phase == "queued" {
        assert!(store.submit_buffered_page(MAIN, 5, &[1; PAGE]).is_err());
        assert!(store.submit_buffered_page(MAIN, 0, &[1; 2 * PAGE]).is_err());
        assert!(!store.is_fenced());
        let pages = [[11; PAGE], [12; PAGE], [13; PAGE], [14; PAGE]];
        let mut submitted = Vec::new();
        for (block, page) in pages.iter().enumerate() {
            submitted.push(store.submit_buffered_page(MAIN, block as u32, page)?);
        }
        for write in submitted.into_iter().rev() {
            write.await?;
        }
        store.sync().await?;
        process::exit(0);
    }
    if phase == "queued-reopen" {
        let mut page = [0; PAGE];
        for block in 0..4 {
            store.read_pages(MAIN, block, &mut page).await?;
            assert!(page == [11 + block as u8; PAGE]);
        }
        let peer = store.submit_buffered_page(MAIN, 1, &[78; PAGE])?;
        drop(store.submit_buffered_page(MAIN, 2, &[77; PAGE])?);
        assert!(store.is_fenced(), "unpolled write was already submitted");
        assert!(peer.await.is_err());
        assert!(store.sync().await.is_err());
        return Ok(());
    }
    if phase == "queued-failure" {
        fail_next(phase, "write").await?;
        let write = store.submit_buffered_page(MAIN, 1, &[19; PAGE])?;
        assert!(write.await.is_err());
        assert!(store.is_fenced() && store.sync().await.is_err());
        return Ok(());
    }
    if phase == "shared-write" {
        exact_io::assert_error(
            store.write_pages_buffered_shared(MAIN, 5, &[1; PAGE]).await,
            io::ErrorKind::InvalidInput,
        );
        assert!(!store.is_fenced());
        store.zero_extend(MAIN, 5, 30).await?;
        let large = vec![72; 32 * PAGE];
        let mut a = Box::pin(store.write_pages_buffered_shared(MAIN, 0, &large));
        let mut b = Box::pin(store.write_pages_buffered_shared(MAIN, 32, &[85; 2 * PAGE]));
        let mut page = [1; PAGE];
        let mut read = Box::pin(store.read_pages_shared(MAIN, 34, &mut page));
        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert!(b.as_mut().poll(&mut cx).is_pending());
        assert!(read.as_mut().poll(&mut cx).is_pending());
        read.await?;
        assert_eq!(page, [0; PAGE]);
        b.await?;
        a.await?;
        store.read_pages_shared(MAIN, 31, &mut page).await?;
        assert_eq!(page, [72; PAGE]);
        store.sync().await?;
        process::exit(0);
    }
    if phase == "verify-shared" {
        let mut data = vec![0; 35 * PAGE];
        store.read_pages_shared(MAIN, 0, &mut data).await?;
        assert!(data[..32 * PAGE].iter().all(|&v| v == 72));
        assert!(data[32 * PAGE..34 * PAGE].iter().all(|&v| v == 85));
        assert!(data[34 * PAGE..].iter().all(|&v| v == 0));

        let mut a = Box::pin(store.write_pages_buffered_shared(MAIN, 0, &[33; PAGE]));
        let mut b = Box::pin(store.write_pages_buffered_shared(MAIN, 1, &[44; PAGE]));
        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(a.as_mut().poll(&mut cx).is_pending());
        assert!(b.as_mut().poll(&mut cx).is_pending());
        drop(a);
        assert!(store.is_fenced());
        assert!(b.await.is_err());
        assert!(store.is_fenced() && store.sync().await.is_err());
        return Ok(());
    }
    let expected = if phase == "verify-six" { 6 } else { 5 };
    assert_eq!(store.nblocks(MAIN)?, expected);
    if phase == "verify-five" {
        let visibility = RelationId {
            fork: Fork::VisibilityMap,
            ..MAIN
        };
        let mut pages = vec![[0xff; PAGE]; 4];
        let mut reads = Vec::new();
        for (page, (relation, block)) in
            pages
                .iter_mut()
                .zip([(MAIN, 0), (MAIN, 1), (MAIN, 0), (visibility, 0)])
        {
            let mut read = Box::pin(store.read_pages_shared(relation, block, page));
            // All four native submissions must succeed before the reactor runs callbacks.
            assert!(
                read.as_mut()
                    .poll(&mut TaskContext::from_waker(Waker::noop()))
                    .is_pending()
            );
            reads.push(read);
        }
        exact_io::assert_error(
            store
                .read_pages_shared(MAIN, expected, &mut [0; PAGE])
                .await,
            io::ErrorKind::InvalidInput,
        );
        for read in reads {
            read.await?;
        }
        for (page, value) in pages.iter().zip([29, 0, 29, 41]) {
            assert_eq!(*page, [value; PAGE]);
        }
    }
    let mut buf = [0xff; PAGE];
    for i in 0..expected {
        store.read_pages(MAIN, i, &mut buf).await?;
        assert_eq!(
            buf,
            [match i {
                0 => 29,
                5 => 73,
                _ => 0,
            }; PAGE]
        );
    }
    store
        .read_pages(
            RelationId {
                fork: Fork::VisibilityMap,
                ..MAIN
            },
            0,
            &mut buf,
        )
        .await?;
    assert_eq!(buf, [41; PAGE]);
    match phase {
        "fail-sync" => {
            fail_next(phase, "flush").await?;
            store.write_pages_buffered(MAIN, 2, &[52; PAGE]).await?;
            store
                .write_pages_buffered_shared(MAIN, 1, &[53; PAGE])
                .await?;
            store.read_pages(MAIN, 1, &mut buf).await?;
            assert_eq!(buf, [53; PAGE]);
            let err = store.sync().await.expect_err("deferred flush must fail");
            assert_eq!(err.to_string(), "I/O operation failed");
            assert!(store.is_fenced() && store.sync().await.is_err());
            Ok(())
        }
        "fail-write" => {
            fail_next(phase, "write").await?;
            assert!(
                store
                    .write_pages_buffered_shared(MAIN, 0, &[11; PAGE])
                    .await
                    .is_err()
            );
            assert!(store.is_fenced() && store.sync().await.is_err());
            Ok(())
        }
        "fail-grow" => {
            fail_next(phase, "flush").await?;
            let err = store
                .extend(MAIN, 5, &[73; PAGE])
                .await
                .expect_err("growth must not be acknowledged");
            assert_eq!(err.to_string(), "I/O operation failed");
            assert!(store.is_fenced() && store.nblocks(MAIN).is_err());
            process::exit(72); // Abort at the failed data barrier without clean unload.
        }
        "grow" => {
            store.extend(MAIN, 5, &[73; PAGE]).await?;
            process::exit(0); // No clean close or unload after acknowledgement.
        }
        "verify-five" | "verify-six" => Ok(()),
        _ => Err(io::Error::other("unknown phase")),
    }
}

fn child(phase: String) -> Result<()> {
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(60));
        eprintln!("timed out waiting for the SPDK child");
        process::exit(2);
    });
    let create = matches!(phase.as_str(), "create" | "physical");
    let image = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(create)
        .open("aio.img")?;
    image.try_lock()?;
    if create {
        image.set_len(64 << 20)?;
    }
    let mut ops = vec![
        json!({"method":"bdev_aio_create","params":{"name":"Disk","filename":format!("/proc/self/fd/{}", image.as_raw_fd()),"block_size":4096}}),
        json!({"method":"bdev_error_create","params":{"base_name":"Disk"}}),
    ];
    // Format the plain core as the service does. Each reopen gets a new empty RAM cache.
    let device = cache_device(
        &mut ops,
        DEVICE,
        cfg!(feature = "ocf") && !create && phase != "ocf-reopen",
    )?;
    #[cfg(feature = "ocf")]
    let device = if phase.starts_with("ocf-") && phase != "ocf-reopen" {
        ocf_flush::configure(&phase, &mut ops)?
    } else {
        device
    };
    let config = json!({"subsystems":[{"subsystem":"bdev","config":ops}]});
    SpdkApp::builder()
        .name("pg_spd_blob_probe")
        .rpc_addr(&rpc_addr(&phase))
        .json_data(&config.to_string())
        .no_pci(true)
        .no_huge(true)
        .mem_size_mb(APP_MEM_MIB)
        .run_async(move || async move {
            if let Err(error) = exercise(
                &phase,
                if create {
                    Mount::FormatNew
                } else {
                    Mount::Open
                },
                device,
            )
            .await
            {
                eprintln!("{phase}: {error:#}");
                process::exit(1);
            }
        })?;
    Ok(())
}

#[test]
fn mount_requires_an_active_spdk_thread() {
    let mut mount = std::pin::pin!(with_bdev(DEVICE, Mount::Open, 1, async |_| Ok(())));
    let Poll::Ready(Err(err)) = mount
        .as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()))
    else {
        panic!("mount must reject a missing SPDK thread before submitting");
    };
    assert!(matches!(
        err.downcast::<spdk_io::Error>(),
        Ok(spdk_io::Error::NotInitialized)
    ));
}

#[test]
fn cache_size_requires_opt_in_and_rejects_invalid_sizes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let service = env!("CARGO_BIN_EXE_pg_spd_service_spdk");
    for (args, error) in [
        (&["--ocf-cache-mib", "80"][..], "requires --ocf-wt"),
        (&["--ocf-wt", "--ocf-cache-mib", "invalid"], "usage:"),
        (
            &["--ocf-wt", "--ocf-cache-mib", "72", "--ocf-cache-mib", "80"],
            "usage:",
        ),
    ] {
        let output = process::Command::new(service)
            .arg("serve")
            .arg(dir.path())
            .arg(dir.path())
            .arg("1")
            .args(args)
            .output()?;
        ensure!(
            !output.status.success() && String::from_utf8_lossy(&output.stderr).contains(error),
            "unexpected result for {args:?}: {output:?}"
        );
    }
    for mib in [0, 63, 81, u32::MAX] {
        let mut commands = Vec::new();
        let err = pg_spd_service_spdk::cache_device_with_size(&mut commands, DEVICE, Some(mib))
            .expect_err("unsupported cache size");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(commands.is_empty());
    }
    Ok(())
}

fn run_phase(dir: &std::path::Path, phase: &str) -> Result<()> {
    let output = process::Command::new(env::current_exe()?)
        .args(["--exact", "blob_reopen", "--nocapture"])
        .current_dir(dir)
        .env(CHILD, phase)
        .output()
        .with_context(|| format!("start {phase}"))?;
    let log = String::from_utf8_lossy(&output.stderr);
    if phase == "fail-grow" {
        ensure!(
            output.status.code() == Some(72),
            "expected a failed flush completion, got {}: {log}",
            output.status
        );
    } else {
        ensure!(
            output.status.success(),
            "{phase} failed ({}): {log}",
            output.status
        );
    }
    Ok(())
}

#[test]
fn blob_reopen() -> Result<()> {
    if let Some(phase) = env::var_os(CHILD) {
        return child(
            phase
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid phase"))?,
        );
    }
    for phases in [
        &[
            "physical",
            "wrong-budget",
            "physical-cancel",
            "physical-reopen",
        ][..],
        &["create", "fail-sync"],
        &["create", "fail-write"],
        &["create", "queued", "queued-reopen"],
        &["create", "queued-failure"],
        &["create", "shared-write", "verify-shared"],
        &["create", "fail-grow", "verify-five", "grow", "verify-six"],
    ] {
        let dir = tempfile::Builder::new()
            .prefix("pg-spd-blob-")
            .tempdir_in("/var/tmp")?;
        for &phase in phases {
            run_phase(dir.path(), phase)?;
        }
    }
    Ok(())
}
