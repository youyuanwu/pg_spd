use super::*;
use pg_spd_service_file::ReactorIpc;
use postgres::Client;

mod updates;

const ROWS: i32 = 1536;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy {
    Native,
    NativeDirect,
    Durable,
    Buffered,
    DurableOcf,
    BufferedOcf,
    BufferedRead4,
    BufferedIo4(ReactorIpc),
    BufferedOcfRead4,
    BufferedOcfIo4(ReactorIpc),
    Queued,
    QueuedOcf,
    BufferedGrowthReads,
    BufferedScopedGrowth,
}
impl Policy {
    fn name(self) -> &'static str {
        match self {
            Self::Native => "md",
            Self::NativeDirect => "md-direct",
            Self::Durable => "durable",
            Self::Buffered => "buffered",
            Self::DurableOcf => "durable-ocf",
            Self::BufferedOcf => "buffered-ocf",
            Self::BufferedRead4 => "buffered-read4",
            Self::BufferedIo4(ReactorIpc::Threaded) => "buffered-io4",
            Self::BufferedIo4(ReactorIpc::Poll) => "buffered-io4-poll",
            Self::BufferedIo4(ReactorIpc::PollYield) => "buffered-io4-yield",
            Self::BufferedOcfRead4 => "buffered-ocf-read4",
            Self::BufferedOcfIo4(ReactorIpc::Threaded) => "buffered-ocf-io4",
            Self::BufferedOcfIo4(ReactorIpc::Poll) => "buffered-ocf-io4-poll",
            Self::BufferedOcfIo4(ReactorIpc::PollYield) => "buffered-ocf-io4-yield",
            Self::Queued => "queued-yield",
            Self::QueuedOcf => "queued-ocf-yield",
            Self::BufferedGrowthReads => "buffered-growth-reads",
            Self::BufferedScopedGrowth => "buffered-scoped-growth",
        }
    }

    fn native(self) -> bool {
        matches!(self, Self::Native | Self::NativeDirect)
    }

    fn buffered(self) -> bool {
        matches!(
            self,
            Self::Buffered
                | Self::BufferedOcf
                | Self::BufferedRead4
                | Self::BufferedIo4(_)
                | Self::BufferedOcfRead4
                | Self::BufferedOcfIo4(_)
                | Self::Queued
                | Self::QueuedOcf
                | Self::BufferedGrowthReads
                | Self::BufferedScopedGrowth
        )
    }
}

#[derive(Clone, Copy, Serialize)]
struct Counters {
    calls: i64,
    blocks: i64,
    checkpointer_calls: i64,
    requested: i64,
    done: i64,
    timed: i64,
    buffers_written: i64,
    service_barriers: Option<i64>,
}

fn counters(client: &mut Client, policy: Policy) -> Result<Counters> {
    let sql = if policy.native() {
        "SELECT writes, (write_bytes / current_setting('block_size')::int)::bigint, writes, num_requested, num_done, num_timed, buffers_written, NULL::bigint
         FROM pg_stat_io, pg_stat_checkpointer WHERE backend_type='checkpointer' AND object='relation' AND context='normal'"
    } else {
        "SELECT calls, blocks, checkpointer_calls, num_requested, num_done, num_timed, buffers_written,
                (SELECT calls FROM pg_spd_smgr_stats() WHERE operation='checkpoint_sync')
         FROM pg_spd_smgr_stats(), pg_stat_checkpointer WHERE operation = 'writev'"
    };
    let row = client.query_one(sql, &[])?;
    Ok(Counters {
        calls: row.try_get(0)?,
        blocks: row.try_get(1)?,
        checkpointer_calls: row.try_get(2)?,
        requested: row.try_get(3)?,
        done: row.try_get(4)?,
        timed: row.try_get(5)?,
        buffers_written: row.try_get(6)?,
        service_barriers: row.try_get(7)?,
    })
}

fn after_checkpoint(client: &mut Client, before: &Counters, policy: Policy) -> Result<Counters> {
    // CHECKPOINT can return just before the checkpointer publishes its statistics.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let now = counters(client, policy)?;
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

fn measure(
    options: &Options,
    bin: &Path,
    output: &Path,
    stop: &AtomicBool,
    policy: Policy,
) -> Result<Value> {
    let mode = if policy.native() {
        Mode::Md
    } else {
        options.modes[0]
    };
    let mut fixture = Fixture::new(options, output, bin, mode)?;
    fixture.direct_data = policy == Policy::NativeDirect;
    fixture.trace_reads = options.profile_io_every != 0;
    eprintln!("Checkpoint fixture: {}", fixture.path().display());
    let mut client = fixture.provision_cluster(options, stop, policy.buffered(), None)?;
    if policy.buffered() {
        ensure!(
            client
                .query_one(
                    "SELECT current_setting('pg_spd.checkpoint_writes')::bool",
                    &[]
                )?
                .try_get::<_, bool>(0)?,
            "buffered policy not active"
        );
    }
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
    let setup = counters(&mut client, policy)?;
    client.batch_execute("CHECKPOINT")?;
    let clean = after_checkpoint(&mut client, &setup, policy)?;
    ensure!(
        client.execute("UPDATE checkpoint_probe SET v = 1", &[])? == ROWS as u64,
        "update incomplete"
    );
    ensure!(
        verify_heap(&mut client, 1)? == pages,
        "heap grew during update"
    );
    let before = counters(&mut client, policy)?;
    ensure!(
        before.calls == clean.calls && before.done == clean.done,
        "routed buffers were flushed before the measured checkpoint"
    );

    let writeback_hints =
        |client: &mut Client| -> Result<i64> {
            Ok(client.query_one(
            "SELECT checkpointer_calls FROM pg_spd_smgr_stats() WHERE operation='writeback'",
            &[],
        )?.try_get(0)?)
        };
    let mut hints = 0;
    if options.profile_io_every != 0 {
        hints = writeback_hints(&mut client)?;
        fixture.signal_profile(true)?;
    }
    let start = Instant::now();
    client.batch_execute("CHECKPOINT")?;
    let seconds = start.elapsed().as_secs_f64();
    if options.profile_io_every != 0 {
        fixture.signal_profile(false)?;
        hints = writeback_hints(&mut client)? - hints;
    }
    let after = after_checkpoint(&mut client, &before, policy)?;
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

    let mut row = json!({
        "policy": policy.name(), "profile_every": options.profile_io_every, "rows_updated": ROWS, "block_bytes": block_bytes,
        "occupied_heap_pages": pages, "checkpoint_seconds": seconds, "before": before, "after": after,
        "checkpointer_writes": calls, "all_checkpoint_buffers": all_buffers,
    });
    if policy.native() {
        return Ok(row);
    }
    let barriers = after
        .service_barriers
        .zip(before.service_barriers)
        .map(|(a, b)| a - b);
    ensure!(
        barriers == Some(i64::from(policy.buffered())),
        "unexpected checkpoint barrier count: {barriers:?}"
    );
    row["service"] = json!(mode);
    row["service_checkpoint_barriers"] = json!(barriers);
    row["checkpointer_writev_calls"] = json!(calls);
    row["routed_blocks"] = json!(blocks);
    if options.profile_io_every == 0 {
        return Ok(row);
    }
    let report: Value = serde_json::from_slice(&fs::read(output.join("service-profile.json"))?)?;
    let trace: pg_spd_service_file::profile::trace::ReadTrace =
        serde_json::from_value(report["read_trace"].clone())?;
    let wire_syncs = trace
        .lifecycle
        .iter()
        .filter(|span| span.operation == "Sync")
        .count();
    ensure!(
        !cfg!(target_os = "linux") || hints > 0,
        "checkpoint did not exercise writeback hints"
    );
    let expected_syncs = barriers.context("missing checkpoint barrier count")?;
    ensure!(
        trace.omitted == 0 && i64::try_from(wire_syncs)? == expected_syncs,
        "{hints} writeback hints: expected {expected_syncs} checkpoint-hook barriers, observed {wire_syncs} Sync requests"
    );
    row["wire_syncs"] = json!(wire_syncs);
    row["writeback_hints"] = json!(hints);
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
            && sync["samples"] == if policy.buffered() { 0 } else { requests },
        "service window does not match the successful PostgreSQL checkpoint writes"
    );
    row["wire_writes"] = writes.clone();
    row["file_sync_calls"] = sync["samples"].clone();
    row["file_sync_ns"] = json!(sync["total_ns"].as_u64().context("missing sync time")?);
    Ok(row)
}

#[test]
#[ignore = "requires installed patched PostgreSQL, extension, and a profiling-capable file service"]
fn fixed_dirty_heap() -> Result<()> {
    run(Mode::FileService, &[(Policy::Durable, 1)])
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and file service"]
fn compare_sync_policies() -> Result<()> {
    run(
        Mode::FileService,
        &[
            (Policy::Native, 0),
            (Policy::Durable, 0),
            (Policy::Buffered, 0),
            (Policy::Durable, 1),
            (Policy::Buffered, 1),
        ],
    )
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and SPDK service"]
fn compare_spdk_sync_policies() -> Result<()> {
    run(
        Mode::SpdkService,
        &[(Policy::Durable, 0), (Policy::Buffered, 0)],
    )
}

fn probe_options(service: Mode) -> Result<(Options, PathBuf)> {
    let mut options =
        Cli::try_parse_from(["pg_spd_bench", "--modes", service.name()])?.resolve()?;
    options.service = PathBuf::from(
        env::var_os("PG_SPD_BENCH_TEST_SERVICE").context("select the release service binary")?,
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
    Ok((options, bin))
}

fn run(service: Mode, policies: &[(Policy, u32)]) -> Result<()> {
    let (mut options, bin) = probe_options(service)?;
    let stop = AtomicBool::new(false);
    for repetition in 1..=3 {
        let mut geometry = None;
        for i in 0..policies.len() {
            let (policy, every) = policies[(i + repetition - 1) % policies.len()];
            options.profile_io_every = every;
            let output = options.output.join(if policies.len() == 1 {
                format!("checkpoint-{repetition}")
            } else {
                format!("{}-{every}-{repetition}", policy.name())
            });
            fs::create_dir(&output)?;
            let row = measure(&options, &bin, &output, &stop, policy)?;
            write_json(&output.join("checkpoint.json"), &row)?;
            let work = (
                row["occupied_heap_pages"].as_i64(),
                row["all_checkpoint_buffers"].as_i64(),
            );
            ensure!(
                *geometry.get_or_insert(work) == work,
                "checkpoint arms flushed different numbers of buffers"
            );
            println!("checkpoint_writes {row}");
        }
    }
    Ok(())
}
