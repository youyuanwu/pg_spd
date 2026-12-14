use super::*;
use postgres::Client;

const ROWS: i32 = 1536;

#[derive(Serialize)]
struct Counters {
    calls: i64,
    blocks: i64,
    checkpointer_calls: i64,
    requested: i64,
    done: i64,
    timed: i64,
    buffers_written: i64,
}

fn counters(client: &mut Client) -> Result<Counters> {
    let row = client.query_one(
        "SELECT calls, blocks, checkpointer_calls, num_requested, num_done, num_timed, buffers_written
         FROM pg_spd_smgr_stats(), pg_stat_checkpointer WHERE operation = 'writev'",
        &[],
    )?;
    Ok(Counters {
        calls: row.try_get(0)?,
        blocks: row.try_get(1)?,
        checkpointer_calls: row.try_get(2)?,
        requested: row.try_get(3)?,
        done: row.try_get(4)?,
        timed: row.try_get(5)?,
        buffers_written: row.try_get(6)?,
    })
}

fn after_checkpoint(client: &mut Client, before: &Counters) -> Result<Counters> {
    // CHECKPOINT can return just before the checkpointer publishes its statistics.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let now = counters(client)?;
        if now.done > before.done {
            ensure!(
                now.done - before.done == 1
                    && now.requested - before.requested == 1
                    && now.timed == before.timed,
                "expected exactly one requested checkpoint and no timed checkpoint"
            );
            return Ok(now);
        }
        ensure!(
            Instant::now() < deadline,
            "checkpoint statistics not published"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn verify_heap(client: &mut Client, version: i32) -> Result<i64> {
    let row = client.query_one(
        "SELECT count(*) = $1::int AND count(DISTINCT id) = $1 AND min(id) = 1 AND max(id) = $1
                AND bool_and(v = $2 AND pad = repeat('x', 128)),
                count(DISTINCT (ctid::text::point)[0]), max((ctid::text::point)[0])::bigint + 1
         FROM checkpoint_probe",
        &[&ROWS, &version],
    )?;
    ensure!(
        row.try_get::<_, bool>(0)?,
        "checkpoint heap contents mismatch"
    );
    let pages: i64 = row.try_get(1)?;
    ensure!(
        pages == row.try_get::<_, i64>(2)? && (32..=128).contains(&pages),
        "expected a small contiguous heap, got {pages} occupied pages"
    );
    Ok(pages)
}

fn measure(options: &Options, bin: &Path, output: &Path, stop: &AtomicBool) -> Result<Value> {
    let mut fixture = Fixture::new(options, output, bin, Mode::FileService)?;
    eprintln!("Checkpoint fixture: {}", fixture.path().display());
    let mut client = fixture.provision_cluster(options, stop)?;
    let block_bytes: i32 = client
        .query_one("SELECT current_setting('block_size')::int", &[])?
        .try_get(0)?;
    client.batch_execute(
        "CREATE TABLE checkpoint_probe(id int NOT NULL, v int NOT NULL, pad text NOT NULL)
         WITH (fillfactor=40) TABLESPACE bench_target",
    )?;
    ensure!(client.execute("INSERT INTO checkpoint_probe SELECT i, 0, repeat('x', 128) FROM generate_series(1, $1::int) i", &[&ROWS])? == ROWS as u64, "setup insert incomplete");
    client.batch_execute("VACUUM (FREEZE, ANALYZE) checkpoint_probe")?;
    let pages = verify_heap(&mut client, 0)?;
    let setup = counters(&mut client)?;
    client.batch_execute("CHECKPOINT")?;
    let clean = after_checkpoint(&mut client, &setup)?;
    ensure!(
        client.execute("UPDATE checkpoint_probe SET v = 1", &[])? == ROWS as u64,
        "update incomplete"
    );
    ensure!(
        verify_heap(&mut client, 1)? == pages,
        "heap grew during update"
    );
    let before = counters(&mut client)?;
    ensure!(
        before.calls == clean.calls && before.done == clean.done,
        "routed buffers were flushed before the measured checkpoint"
    );

    fixture.signal_profile(true)?;
    let start = Instant::now();
    client.batch_execute("CHECKPOINT")?;
    let seconds = start.elapsed().as_secs_f64();
    fixture.signal_profile(false)?;
    let after = after_checkpoint(&mut client, &before)?;
    let calls = after.calls - before.calls;
    let blocks = after.blocks - before.blocks;
    let all_buffers = after.buffers_written - before.buffers_written;
    ensure!(
        calls > 0 && calls == after.checkpointer_calls - before.checkpointer_calls,
        "not all routed writes came from the checkpointer"
    );
    ensure!(
        blocks >= pages && all_buffers >= blocks,
        "checkpoint did not cover the dirty heap"
    );
    drop(client);
    fixture.restart_pg(stop)?;
    ensure!(
        verify_heap(&mut fixture.connect()?, 1)? == pages,
        "heap changed on restart"
    );
    fixture.finish(false)?;

    let report: Value = serde_json::from_slice(&fs::read(output.join("service-profile.json"))?)?;
    let writes = &report["writes"];
    let requests = writes["requests"]
        .as_u64()
        .context("missing service write shape")?;
    let bins: std::collections::BTreeMap<u32, u64> =
        serde_json::from_value(writes["requests_by_page_count"].clone())?;
    let outstanding = writes["peak_outstanding"]
        .as_u64()
        .context("missing admitted write depth")?;
    let submitted = writes["peak_submitted"]
        .as_u64()
        .context("missing submitted write depth")?;
    ensure!(
        submitted > 0
            && submitted <= outstanding
            && outstanding <= requests
            && bins.iter().all(|(&pages, &count)| pages > 0 && count > 0)
            && bins.values().map(|&n| u128::from(n)).sum::<u128>() == u128::from(requests)
            && bins
                .iter()
                .map(|(&pages, &n)| i128::from(pages) * i128::from(n))
                .sum::<i128>()
                == i128::from(blocks),
        "invalid service write depth or histogram for the observed checkpoint"
    );
    let timed = &report["operations"]["write"];
    let sync = &report["successful_write_jobs"]["sync_all"];
    ensure!(
        requests > 0
            && writes["pages"] == blocks
            && timed["attempted"] == requests
            && timed["failed"] == 0
            && timed["unfinished"] == 0
            && sync["samples"] == requests,
        "service window does not match the successful PostgreSQL checkpoint writes"
    );
    Ok(json!({
        "rows_updated": ROWS, "block_bytes": block_bytes, "occupied_heap_pages": pages, "checkpoint_seconds": seconds,
        "before": before, "after": after, "checkpointer_writev_calls": calls,
        "routed_blocks": blocks, "all_checkpoint_buffers": all_buffers, "wire_writes": writes,
        "file_sync_calls": sync["samples"], "file_sync_ns": sync["total_ns"].as_u64().context("missing sync time")?,
    }))
}

#[test]
#[ignore = "requires installed patched PostgreSQL, extension, and a profiling-capable file service"]
fn fixed_dirty_heap() -> Result<()> {
    let mut options = Cli::try_parse_from([
        "pg_spd_bench",
        "--modes",
        "file-service",
        "--profile-io-every",
        "1",
    ])?
    .resolve()?;
    options.service = PathBuf::from(
        env::var_os("PG_SPD_BENCH_TEST_SERVICE").context("select the release pg_spd_io binary")?,
    )
    .canonicalize()?;
    if let Some(pg_config) = env::var_os("PG_SPD_BENCH_TEST_PG_CONFIG") {
        options.pg_config = pg_config.into();
    }
    let bin = PathBuf::from(process::text(
        Command::new(&options.pg_config).arg("--bindir"),
    )?);
    options.work_root = options.work_root.canonicalize()?;
    preflight(&options.work_root, 512 * 1024 * 1024)?;
    let fs_type = process::text(
        Command::new("stat")
            .args(["-f", "--format=%T", "--"])
            .arg(&options.work_root),
    )?;
    ensure!(
        !matches!(fs_type.as_str(), "tmpfs" | "ramfs"),
        "checkpoint probe requires a disk-backed PGRX_HOME"
    );
    fs::create_dir_all(options.output.parent().context("benchmark result parent")?)?;
    fs::create_dir(&options.output)?;
    eprintln!("Checkpoint write results: {}", options.output.display());
    let stop = AtomicBool::new(false);
    for repetition in 1..=3 {
        let output = options.output.join(format!("checkpoint-{repetition}"));
        fs::create_dir(&output)?;
        let row = measure(&options, &bin, &output, &stop)?;
        write_json(&output.join("checkpoint.json"), &row)?;
        println!("checkpoint_writes {row}");
    }
    Ok(())
}
