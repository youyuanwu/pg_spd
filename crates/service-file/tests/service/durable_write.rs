use super::*;
use serde_json::{Value, json};

const PAGES: usize = 2048;

fn measure(pages_per_request: usize, profile: bool) -> io::Result<Value> {
    let profile_every = u32::from(profile);
    let mut service = Service::with_binary(
        2,
        profile_every,
        Path::new(env!("CARGO_BIN_EXE_pg_spd_service_file")),
    )?;
    let stat = Command::new("stat")
        .args(["-f", "--format=%T", "--"])
        .arg(&service.store)
        .output()?;
    if !stat.status.success() {
        return Err(io::Error::other(
            String::from_utf8_lossy(&stat.stderr).into_owned(),
        ));
    }
    let fs_type = std::str::from_utf8(&stat.stdout)
        .map_err(io::Error::other)?
        .trim();
    if matches!(fs_type, "tmpfs" | "ramfs") {
        return Err(io::Error::other(
            "durable-write benchmark requires a file-backed TMPDIR",
        ));
    }
    let mut client = service.client(2)?;
    client.create(MAIN, OperationMode::Normal)?;
    let initial = vec![0xa5; MAX_PAYLOAD_BYTES];
    for block in (0..PAGES).step_by(initial.len() / PAGE) {
        client.extend(MAIN, block as u32, &initial)?;
    }
    client.sync()?;
    assert_eq!(client.nblocks(MAIN)?, PAGES as u32);
    let mut expected = vec![0; PAGES * PAGE];
    for (block, page) in expected.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
        page.as_chunks_mut::<8>()
            .0
            .fill((block as u64 + 1).to_le_bytes());
    }
    if profile {
        service.signal(libc::SIGUSR1)?;
    }
    client.ping()?;
    let mut acks = Vec::with_capacity(PAGES / pages_per_request);
    let start = Instant::now();
    for (i, pages) in expected.chunks_exact(pages_per_request * PAGE).enumerate() {
        let sent = Instant::now();
        if sent - start > Duration::from_secs(60) {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "fixed-work durable overwrites",
            ));
        }
        client.write_pages(MAIN, (i * pages_per_request) as u32, pages)?;
        acks.push(sent.elapsed());
    }
    let elapsed = start.elapsed();
    assert_eq!(acks.len() * pages_per_request, PAGES);
    if profile {
        service.signal(libc::SIGUSR2)?;
    }
    drop(client);
    service.stop(false)?;

    let mib = expected.len() as f64 / (1024.0 * 1024.0);
    acks.sort_unstable();
    let mut row = json!({
        "pages_per_request": pages_per_request, "bytes": expected.len(), "acks": acks.len(),
        "profile_every": profile_every, "filesystem": fs_type, "seconds": elapsed.as_secs_f64(),
        "mib_per_second": mib / elapsed.as_secs_f64(),
        "ack_p95_us": acks[(acks.len() * 95).div_ceil(100) - 1].as_secs_f64() * 1e6,
    });
    if profile {
        let report: Value =
            serde_json::from_slice(&fs::read(service.directory.path().join("profile.json"))?)?;
        assert_eq!(report["status"], "ok");
        assert_eq!(report["started"], true);
        assert_eq!(report["stopped"], true);
        let writes = &report["operations"]["write"];
        assert_eq!(writes["attempted"], acks.len());
        assert_eq!(writes["failed"], 0);
        assert_eq!(writes["unfinished"], 0);
        let stages = &report["successful_write_jobs"];
        let mut total = 0;
        for name in ["write_all_at", "sync_all"] {
            let stage = &stages[name];
            assert_eq!(stage["samples"], acks.len());
            let ns = stage["total_ns"].as_u64().expect("timed write stage");
            assert!(ns > 0);
            total += ns;
            row[format!("{name}_ns")] = json!(ns);
        }
        let file_job = &writes["stages"]["file_job"];
        assert_eq!(file_job["samples"], acks.len());
        assert!(total <= file_job["total_ns"].as_u64().expect("enclosing file time"));
        row["syncs_per_mib"] =
            json!(stages["sync_all"]["samples"].as_u64().expect("sync count") as f64 / mib);
    }

    service.start(0)?;
    let mut reopened = service.client(3)?;
    assert_eq!(reopened.nblocks(MAIN)?, PAGES as u32);
    let mut actual = vec![0; MAX_PAYLOAD_BYTES];
    for (i, pages) in expected.chunks_exact(actual.len()).enumerate() {
        reopened.read_pages(MAIN, (i * actual.len() / PAGE) as u32, &mut actual)?;
        assert!(actual == pages, "reopened data differs in chunk {i}");
    }
    drop(reopened);
    service.stop(false)?;
    Ok(row)
}

#[test]
#[ignore = "opt-in fixed-work durable overwrite benchmark; use a disk-backed TMPDIR"]
fn fixed_work_overwrites() -> io::Result<()> {
    let mut sizes = [1, 16];
    let mut sampling = [false, true];
    for repetition in 1..=3 {
        for pages in sizes {
            for profile in sampling {
                let mut row = measure(pages, profile)?;
                row["repetition"] = json!(repetition);
                println!("durable_write {row}");
            }
        }
        sizes.reverse();
        sampling.reverse();
    }
    Ok(())
}
