use super::*;
use serde_json::Value;

const CACHE: &str = "Probe";

// Keep volatile write-back confined to disposable test images, never the service.
pub(super) fn configure(phase: &str, ops: &mut [Value]) -> Result<&'static str> {
    let create = ops.last_mut().context("missing OCF device")?;
    ensure!(create["method"] == "bdev_ocf_create" && create["params"]["mode"] == "wt");
    create["params"]["name"] = json!(CACHE);
    match phase {
        "ocf-wt" => (),
        "ocf-wb" | "ocf-drain" | "ocf-fail-write" | "ocf-fail-flush" => {
            create["params"]["mode"] = json!("wb");
        }
        _ => anyhow::bail!("unknown OCF phase: {phase}"),
    }
    Ok(CACHE)
}

async fn dirty(phase: &str) -> io::Result<u64> {
    let stats = rpc::call(
        &rpc_addr(phase),
        "bdev_ocf_get_stats",
        json!({"name": CACHE}),
    )
    .await?;
    stats["usage"]["dirty"]["count"]
        .as_u64()
        .ok_or_else(|| io::Error::other(format!("missing OCF dirty count: {stats}")))
}

async fn drain(phase: &str) -> io::Result<i64> {
    let socket = rpc_addr(phase);
    let started = rpc::call(&socket, "bdev_ocf_flush_start", json!({"name": CACHE})).await?;
    if started != true {
        return Err(io::Error::other(format!("OCF flush start: {started}")));
    }
    loop {
        let reply = rpc::call(&socket, "bdev_ocf_flush_status", json!({"name": CACHE})).await?;
        match (reply["in_progress"].as_bool(), reply["status"].as_i64()) {
            (Some(true), _) => continue,
            (Some(false), Some(status)) => return Ok(status),
            _ => return Err(io::Error::other(format!("OCF flush status: {reply}"))),
        }
    }
}

pub(super) async fn exercise(
    phase: &str,
    store: &mut PageStore<SpdkBackend<'_>>,
) -> io::Result<()> {
    if phase == "ocf-reopen" {
        let blocks = store.nblocks(MAIN)?;
        assert!(matches!(blocks, 5 | 6));
        let mut pages = vec![0; blocks as usize * PAGE];
        store.read_pages(MAIN, 0, &mut pages).await?;
        return fs::write("reopened", pages);
    }

    store.write_pages(MAIN, 1, &[51; PAGE]).await?;
    store
        .write_pages_buffered_shared(MAIN, 2, &[52; PAGE])
        .await?;
    store.sync().await?;
    store.extend(MAIN, 5, &[53; PAGE]).await?;
    store.sync().await?;
    for (block, byte) in [(1, 51), (2, 52), (5, 53)] {
        let mut page = [0; PAGE];
        store.read_pages(MAIN, block, &mut page).await?;
        assert!(page == [byte; PAGE], "incorrect live page {block}");
    }
    let after_sync = dirty(phase).await?;
    let mut status = None;
    if phase != "ocf-wt" && phase != "ocf-wb" {
        if let Some(op) = phase.strip_prefix("ocf-fail-") {
            fail_next(phase, op).await?;
        }
        status = Some(drain(phase).await?);
        if status == Some(0) {
            store.sync().await?;
        }
    }
    let report = json!({
        "dirty_after_sync": after_sync, "drain_status": status, "dirty_at_exit": dirty(phase).await?,
    });
    fs::write("result.json", serde_json::to_vec(&report)?)?;
    // A normal SPDK shutdown would perform its own management flush.
    process::exit(0);
}

#[test]
#[ignore = "characterizes volatile OCF cache loss on the pinned SDK; needs disk-backed /var/tmp"]
fn volatile_cache_barriers() -> Result<()> {
    for phase in [
        "ocf-wt",
        "ocf-wb",
        "ocf-drain",
        "ocf-fail-write",
        "ocf-fail-flush",
    ] {
        let dir = tempfile::Builder::new()
            .prefix("spd-ocf-")
            .tempdir_in("/var/tmp")?;
        run_phase(dir.path(), "create")?;
        run_phase(dir.path(), phase)?;
        let report: Value = serde_json::from_slice(&fs::read(dir.path().join("result.json"))?)?;
        println!("{phase}: {report}");
        let dirty = report["dirty_after_sync"].as_u64().context("dirty count")?;
        ensure!(
            (dirty == 0) == (phase == "ocf-wt"),
            "unexpected dirty lines: {report}"
        );
        run_phase(dir.path(), "ocf-reopen")?;
        let data = fs::read(dir.path().join("reopened"))?;
        let pages = data.as_chunks::<PAGE>().0;
        println!("{phase}: reopened {} pages", pages.len());
        if phase.starts_with("ocf-fail-") {
            ensure!(
                report["drain_status"].as_i64().context("drain status")? != 0,
                "failed backing I/O was not reported: {report}"
            );
            // A failed drain can leave some or all of the bytes on the core.
            continue;
        }
        if phase == "ocf-drain" {
            ensure!(report["drain_status"] == 0 && report["dirty_at_exit"] == 0);
        }
        let expected: &[u8] = if phase == "ocf-wb" {
            &[29, 0, 0, 0, 0]
        } else {
            &[29, 51, 52, 0, 0, 53]
        };
        ensure!(
            data.len() == expected.len() * PAGE,
            "{phase}: unexpected recovered EOF"
        );
        for (i, (&byte, page)) in expected.iter().zip(pages).enumerate() {
            ensure!(
                *page == [byte; PAGE],
                "{phase}: unexpected bytes in page {i}"
            );
        }
    }
    Ok(())
}
