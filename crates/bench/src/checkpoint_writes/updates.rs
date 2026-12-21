use super::*;
use std::{
    io::{ErrorKind, Read},
    ops::Range,
};

mod foreground;
mod read_path;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Instrumentation {
    Off,
    Waits,
    ReadPath,
    Capture,
}

const TRANSACTIONS: usize = 3072;
const STORE_MIB: u32 = 448;
const CHECKPOINTS: usize = 3;
const REPETITIONS: usize = 3;
const SPDK_IMAGE_BYTES: u64 = 256 << 20;

fn journal_bound(snapshot: &Value) -> Result<u64> {
    let rows = snapshot["smgr"]
        .as_array()
        .context("missing service setup counters")?;
    let mut records = 0;
    for (op, field, weight) in [
        ("create", "calls", 2),
        ("unlink", "calls", 3), // One unlink can drop main, FSM and VM.
        ("truncate", "calls", 1),
        ("extend", "blocks", 1),
        ("zeroextend", "blocks", 1),
    ] {
        let row = rows
            .iter()
            .find(|r| r["operation"] == op)
            .with_context(|| format!("missing {op} counter"))?;
        records += row[field].as_u64().context("invalid lifecycle counter")? * weight;
    }
    Ok(records)
}

fn check_setup(fixture: &Fixture, snapshot: &Value) -> Result<Value> {
    let records = journal_bound(snapshot)?;
    let store = fixture.path().join("store");
    if fixture.mode == Mode::SpdkService {
        let image = fs::metadata(store.join("store.aio"))?.len();
        let config = pg_spd_service_file::store_config(1);
        ensure!(
            image == SPDK_IMAGE_BYTES && records <= u64::from(config.journal_records / 2),
            "blocked before timing: SPDK image {image} bytes, setup used up to {records} journal records"
        );
        return Ok(json!({"image_bytes":image, "journal_record_upper_bound":records}));
    }
    let mut bytes = 0;
    for entry in fs::read_dir(store)? {
        let entry = entry?;
        if entry.path().extension().is_some_and(|ext| ext == "object") {
            bytes += entry.metadata()?.len();
        }
    }
    ensure!(
        bytes > 0 && bytes <= 64 << 20 && records <= 4096,
        "blocked before timing: setup used {bytes} object bytes and up to {records} journal records"
    );
    Ok(json!({"object_bytes":bytes, "journal_record_upper_bound":records}))
}

fn budget(store_mib: u32, tx: usize) -> Result<Value> {
    let (store, file) = pg_spd_service_file::store_options(1, store_mib)?;
    // Reserve the entire validated scale-1 setup budget, then eight new pages
    // and length records per update for account/index, history and auxiliary forks.
    let growth_pages = u64::try_from(tx)? * 8;
    let bytes = (64 << 20) + growth_pages * u64::from(store.page_size);
    let records = 4096 + growth_pages;
    ensure!(
        bytes <= file.max_bytes && records <= u64::from(store.journal_records),
        "blocked before timing: update case budgets {bytes} bytes and {records} journal records; configured {} and {}",
        file.max_bytes,
        store.journal_records
    );
    Ok(
        json!({"store_mib":store_mib, "journal_records":store.journal_records,
        "budget_bytes":bytes, "budget_records":records, "transactions":tx}),
    )
}

fn epoch_us() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_micros()
        .try_into()?)
}

#[derive(Serialize)]
struct Window {
    start_us: u64,
    end_us: u64,
    observed_completions_before: usize,
    checkpoint_buffers: i64,
    checkpointer_calls: i64,
    service_barriers: Option<i64>,
}

fn phase(samples: &mut [f64], micros: u64) -> Result<Value> {
    ensure!(micros > 0, "empty measurement interval");
    let percentiles = (!samples.is_empty())
        .then(|| results::percentiles_ms(samples))
        .transpose()?;
    Ok(
        json!({"seconds":micros as f64 / 1e6, "completed":samples.len(),
        "tps":samples.len() as f64 * 1e6 / micros as f64,
        "p95_ms":percentiles.map(|p| p[1]), "p99_ms":percentiles.map(|p| p[2])}),
    )
}

fn transaction_span(samples: &[(u64, u64)]) -> Result<Range<u64>> {
    let mut first = u64::MAX;
    let mut last = 0;
    for &(end, latency) in samples {
        first = first.min(
            end.checked_sub(latency)
                .context("invalid transaction start")?,
        );
        last = last.max(end);
    }
    ensure!(first < last, "empty transaction interval");
    Ok(first..last)
}

fn phases(windows: &[Window], samples: &[(u64, u64)], span: &Range<u64>) -> Result<Value> {
    let mut during = Vec::new();
    let mut between = Vec::new();
    let mut overlap = Vec::new();
    for &(end, latency) in samples {
        let start = end - latency;
        let ms = latency as f64 / 1000.;
        if windows.iter().any(|w| w.start_us <= end && end < w.end_us) {
            during.push(ms);
        } else {
            between.push(ms);
        }
        if windows
            .iter()
            .any(|w| start < w.end_us && end >= w.start_us)
        {
            overlap.push(ms);
        }
    }
    let mut previous = span.start;
    let mut checkpoint_us = 0;
    for w in windows {
        ensure!(
            previous <= w.start_us && w.start_us < w.end_us && w.end_us < span.end,
            "checkpoint windows must be ordered and entirely inside the transaction workload"
        );
        checkpoint_us += w.end_us - w.start_us;
        previous = w.end_us;
    }
    let overlapping = overlap.len();
    let tails = (!overlap.is_empty())
        .then(|| results::percentiles_ms(&mut overlap))
        .transpose()?;
    Ok(json!({"during":phase(&mut during, checkpoint_us)?,
        "between":phase(&mut between, span.end - span.start - checkpoint_us)?,
        "any_overlap":{"transactions":overlapping,"p95_ms":tails.map(|p|p[1]),"p99_ms":tails.map(|p|p[2])}}))
}

fn measure_updates(
    options: &Options,
    bin: &Path,
    out: &Path,
    policy: Policy,
    stop: &AtomicBool,
    instrumentation: Instrumentation,
    verify_direct_io: bool,
) -> Result<String> {
    let mode = if policy.native() {
        Mode::Md
    } else {
        options.modes[0]
    };
    let mut fixture = Fixture::new(options, out, bin, mode)?;
    fixture.direct_data = policy == Policy::NativeDirect;
    let trace_reads = instrumentation == Instrumentation::ReadPath;
    let profile_foreground = instrumentation != Instrumentation::Off;
    fixture.trace_reads = trace_reads;
    fixture.capture_requests = instrumentation == Instrumentation::Capture;
    fixture.growth_reads = policy == Policy::BufferedGrowthReads;
    fixture.scoped_growth_sync = policy == Policy::BufferedScopedGrowth;
    fixture.ocf_wt = matches!(
        policy,
        Policy::DurableOcf
            | Policy::BufferedOcf
            | Policy::BufferedOcfRead4
            | Policy::BufferedOcfIo4(_)
            | Policy::QueuedOcf
    );
    fixture.spdk_depth = match policy {
        Policy::BufferedRead4 | Policy::BufferedOcfRead4 => {
            Some(pg_spd_service_file::ReactorDepth::Reads(4))
        }
        Policy::BufferedIo4(_) | Policy::BufferedOcfIo4(_) => {
            Some(pg_spd_service_file::ReactorDepth::Pages(4))
        }
        Policy::Queued | Policy::QueuedOcf => Some(pg_spd_service_file::ReactorDepth::QueuedWrites),
        _ => None,
    };
    fixture.ipc_mode = match policy {
        Policy::BufferedIo4(mode) | Policy::BufferedOcfIo4(mode) => mode,
        Policy::Queued | Policy::QueuedOcf => ReactorIpc::PollYield,
        _ => ReactorIpc::Threaded,
    };
    eprintln!("Update fixture: {}", fixture.path().display());
    let capacity = (mode == Mode::FileService).then_some(STORE_MIB);
    fixture.provision_pgbench(options, stop, policy.buffered(), capacity)?;
    let mut client = fixture.connect()?;
    if verify_direct_io {
        #[cfg(target_os = "linux")]
        spdk_comparison::verify_data_io(&fixture, &mut client, out)?;
        #[cfg(not(target_os = "linux"))]
        bail!("direct I/O verification requires Linux");
    }
    let checkpointer = if trace_reads {
        Some(u64::try_from(
            client
                .query_one(
                    "SELECT pid FROM pg_stat_activity WHERE backend_type='checkpointer'",
                    &[],
                )?
                .try_get::<_, i32>(0)?,
        )?)
    } else {
        None
    };
    let before = counters(&mut client, policy)?;
    let mut baseline = before;
    let mut windows = Vec::new();
    let mut log = None;
    let mut completed = 0;
    let mut command = fixture.pgbench(if profile_foreground {
        foreground::DBNAME
    } else {
        "postgres"
    });
    if profile_foreground {
        command.arg("--report-per-command");
    }
    command
        .args([
            "-n",
            "-N",
            "-j",
            "1",
            "-M",
            "prepared",
            "--exit-on-abort",
            "-l",
            "--log-prefix",
        ])
        .arg(out.join("transactions"))
        .arg("--random-seed")
        .arg(options.seed.to_string())
        .arg("-c")
        .arg(options.clients.to_string())
        .arg("-t")
        .arg((TRANSACTIONS / options.clients as usize).to_string());
    let snapshot = fixture.snapshot()?;
    if mode.service() {
        write_json(
            &out.join("setup-budget.json"),
            &check_setup(&fixture, &snapshot)?,
        )?;
    }
    write_json(&out.join("stats-before.json"), &snapshot)?;
    let observer = profile_foreground.then(|| fixture.connect()).transpose()?;
    if trace_reads || fixture.capture_requests {
        fixture.signal_profile(true)?;
    }
    let mut run = || {
        let start = Instant::now();
        process::run_observed(
            &mut command,
            out,
            "pgbench",
            Duration::from_secs(120),
            stop,
            |pid| {
                if windows.len() == CHECKPOINTS {
                    return Ok(());
                }
                if log.is_none() {
                    match File::open(out.join(format!("transactions.{pid}"))) {
                        Ok(file) => log = Some(file),
                        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
                        Err(e) => return Err(e.into()),
                    }
                }
                let mut bytes = Vec::new();
                log.as_mut()
                    .expect("opened transaction log")
                    .read_to_end(&mut bytes)?;
                completed += bytes.iter().filter(|&&b| b == b'\n').count();
                if completed >= (windows.len() + 1) * TRANSACTIONS / (CHECKPOINTS + 2) {
                    let start_us = epoch_us()?;
                    client.batch_execute("CHECKPOINT")?;
                    let end_us = epoch_us()?;
                    let now = after_checkpoint(&mut client, &baseline, policy)?;
                    let calls = now.checkpointer_calls - baseline.checkpointer_calls;
                    let barriers = now
                        .service_barriers
                        .zip(baseline.service_barriers)
                        .map(|(a, b)| a - b);
                    ensure!(
                        calls > 0
                            && barriers == mode.service().then_some(i64::from(policy.buffered())),
                        "checkpoint did not exercise the requested write policy"
                    );
                    windows.push(Window {
                        start_us,
                        end_us,
                        observed_completions_before: completed,
                        checkpoint_buffers: now.buffers_written - baseline.buffers_written,
                        checkpointer_calls: calls,
                        service_barriers: barriers,
                    });
                    baseline = now;
                }
                Ok(())
            },
        )?;
        Ok(start.elapsed().as_secs_f64())
    };
    let (seconds, polls) = if let Some(observer) = observer {
        let (seconds, polls) = foreground::observe(observer, run)?;
        (seconds, Some(polls))
    } else {
        (run()?, None)
    };
    if trace_reads || fixture.capture_requests {
        fixture.signal_profile(false)?;
    }
    ensure!(
        windows.len() == CHECKPOINTS,
        "workload finished before all requested checkpoints"
    );
    let after = counters(&mut client, policy)?;
    ensure!(
        after.done == before.done + CHECKPOINTS as i64 && after.timed == before.timed,
        "unexpected checkpoints during workload"
    );
    let after_snapshot = fixture.snapshot()?;
    if mode == Mode::SpdkService {
        let growth = journal_bound(&after_snapshot)?
            .checked_sub(journal_bound(&snapshot)?)
            .context("SPDK lifecycle counters decreased")?;
        ensure!(
            growth <= u64::from(pg_spd_service_file::store_config(1).journal_records / 2),
            "SPDK update growth exceeded the reserved half journal: {growth} records"
        );
    }
    if trace_reads {
        write_json(
            &out.join("client-profile.json"),
            &profile::client_window(&snapshot, &after_snapshot)?,
        )?;
    }
    write_json(&out.join("stats-after.json"), &after_snapshot)?;
    let start = Instant::now();
    client.batch_execute("CHECKPOINT")?;
    let final_seconds = start.elapsed().as_secs_f64();
    let mut samples = Vec::new();
    let tx = results::transactions_observed(out, |_, _, end, latency| {
        samples.push((end, latency));
        Ok(())
    })?;
    ensure!(tx.successful == TRANSACTIONS, "fixed update count mismatch");
    let span = transaction_span(&samples)?;
    let by_phase = phases(&windows, &samples, &span)?;
    let mut pgbench_pids = None;
    if let Some(polls) = polls {
        write_json(&out.join("wait-samples.json"), &polls)?;
        let waits = foreground::wait_phases(&polls, &windows, &span, options.clients, policy)?;
        let io = foreground::io_deltas(&snapshot, &after_snapshot, tx.successful)?;
        if trace_reads || fixture.capture_requests {
            pgbench_pids = Some(foreground::measured_pids(&polls, &span, options.clients)?);
        }
        write_json(
            &out.join("foreground.json"),
            &json!({"waits":waits, "io":io}),
        )?;
    }
    drop(client);
    fixture.restart_pg(stop)?;
    let mut client = fixture.connect()?;
    let row = client.query_one(
        "WITH h AS (SELECT aid, sum(delta) AS balance FROM pgbench_history GROUP BY aid)
         SELECT (SELECT count(*) FROM pgbench_history), count(*),
                bool_and(a.aid IS NOT NULL AND a.abalance = coalesce(h.balance, 0)),
                md5(string_agg(a.abalance::text, ',' ORDER BY a.aid))
         FROM pgbench_accounts a FULL JOIN h USING (aid)",
        &[],
    )?;
    ensure!(
        row.try_get::<_, i64>(0)? == TRANSACTIONS as i64
            && row.try_get::<_, i64>(1)? == 100_000
            && row.try_get::<_, bool>(2)?,
        "restarted account balances/history do not reconcile"
    );
    let digest: String = row.try_get(3)?;
    drop(client);
    fixture.finish(false)?;
    if fixture.capture_requests {
        let captured: pg_spd_service_file::profile::capture::Stream = serde_json::from_reader(
            std::io::BufReader::new(File::open(out.join("replay-input.json"))?),
        )?;
        let headers = captured
            .requests
            .iter()
            .map(|r| pg_spd_protocol::Header::decode(&r.header))
            .collect::<std::io::Result<Vec<_>>>()?;
        let count = |op| headers.iter().filter(|h| h.operation == op).count() as u64;
        // PG statistics snapshots also include background writes outside the signal window.
        let service: Value = serde_json::from_slice(&fs::read(out.join("service-profile.json"))?)?;
        for (name, op) in [
            ("reads", pg_spd_protocol::Operation::Read),
            ("writes", pg_spd_protocol::Operation::BufferedWrite),
        ] {
            ensure!(
                count(op) > 0 && service[name]["requests"] == count(op),
                "capture disagrees with service {name} admissions"
            );
        }
        ensure!(
            count(pg_spd_protocol::Operation::Sync) == CHECKPOINTS as u64
                && pgbench_pids
                    .as_ref()
                    .expect("tagged clients")
                    .iter()
                    .all(|pid| headers.iter().any(|h| h.client_id == *pid)),
            "capture missed a checkpoint or a pgbench client"
        );
    }
    if let Some((pids, checkpointer)) = pgbench_pids.zip(checkpointer) {
        read_path::summarize(out, &pids, checkpointer, tx.successful, policy)?;
    }
    let result = json!({"mode":mode,"policy":policy.name(),"clients":options.clients,"seed":options.seed,"transactions":tx,
        "windows":windows,"phases":by_phase,"before":before,"after":after,"transaction_wall_seconds":seconds,
        "final_checkpoint_seconds":final_seconds,"transaction_plus_final_checkpoint_seconds":seconds+final_seconds,
        "account_digest":digest});
    write_json(&out.join("updates.json"), &result)?;
    println!("simple_update {result}");
    Ok(digest)
}

#[test]
#[ignore = "requires disk-backed checkpoint-hook PostgreSQL, matching extension and file service"]
fn compare_update_policies() -> Result<()> {
    run_updates(
        &[
            (1, &[Policy::Native, Policy::Durable, Policy::Buffered]),
            (4, &[Policy::Buffered, Policy::Durable, Policy::Native]),
        ],
        Instrumentation::Off,
    )
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and OCF-enabled SPDK service"]
fn compare_spdk_update_policies() -> Result<()> {
    use Policy::{Buffered, BufferedOcf, Durable, DurableOcf};
    run_updates_with_baseline(
        Mode::SpdkService,
        &[
            (1, &[Durable, Buffered, DurableOcf, BufferedOcf]),
            (4, &[BufferedOcf, DurableOcf, Buffered, Durable]),
        ],
        Instrumentation::Off,
        None,
    )
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and OCF-enabled SPDK service"]
fn compare_spdk_buffered_concurrency() -> Result<()> {
    use Policy::{
        Buffered, BufferedIo4, BufferedOcf, BufferedOcfIo4, BufferedOcfRead4, BufferedRead4,
    };
    run_updates_with_baseline(
        Mode::SpdkService,
        &[
            (
                4,
                &[Buffered, BufferedRead4, BufferedIo4(ReactorIpc::Threaded)],
            ),
            (
                4,
                &[
                    BufferedOcf,
                    BufferedOcfRead4,
                    BufferedOcfIo4(ReactorIpc::Threaded),
                ],
            ),
        ],
        Instrumentation::Off,
        None,
    )
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and OCF-enabled SPDK service"]
fn compare_queued_writes() -> Result<()> {
    run_updates_with_baseline(
        Mode::SpdkService,
        &[(
            4,
            &[
                Policy::BufferedIo4(ReactorIpc::PollYield),
                Policy::Queued,
                Policy::BufferedOcfIo4(ReactorIpc::PollYield),
                Policy::QueuedOcf,
            ],
        )],
        Instrumentation::Off,
        None,
    )
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and OCF-enabled SPDK service"]
fn profile_spdk_foreground_waits() -> Result<()> {
    run_updates_with_baseline(
        Mode::SpdkService,
        &[(4, &[Policy::Buffered, Policy::BufferedOcf])],
        Instrumentation::Waits,
        None,
    )
}

#[test]
#[ignore = "requires disk-backed checkpoint-hook PostgreSQL, matching extension and file service"]
fn profile_foreground_waits() -> Result<()> {
    run_updates(
        &[(4, &[Policy::Native, Policy::Buffered])],
        Instrumentation::Waits,
    )
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and read-trace-enabled file service"]
fn profile_read_path() -> Result<()> {
    run_updates(&[(4, &[Policy::Buffered])], Instrumentation::ReadPath)
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and capturing file service"]
fn capture_replay_input() -> Result<()> {
    run_updates(&[(4, &[Policy::Buffered])], Instrumentation::Capture)
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and file service"]
fn growth_read_comparison() -> Result<()> {
    let arms: &[(u32, &[Policy])] = &[(4, &[Policy::Buffered, Policy::BufferedGrowthReads])];
    run_updates(arms, Instrumentation::Off)?;
    run_updates(arms, Instrumentation::ReadPath)
}

#[test]
#[ignore = "requires checkpoint-hook PostgreSQL, matching extension and file service"]
fn scoped_growth_comparison() -> Result<()> {
    let arms: &[(u32, &[Policy])] = &[(4, &[Policy::Buffered, Policy::BufferedScopedGrowth])];
    run_updates(arms, Instrumentation::Off)?;
    run_updates(arms, Instrumentation::ReadPath)
}

fn run_updates(groups: &[(u32, &[Policy])], instrumentation: Instrumentation) -> Result<()> {
    run_updates_with_baseline(Mode::FileService, groups, instrumentation, None)
}

#[test]
#[ignore = "requires upstream PG19 and a separate matching checkpoint-hook PostgreSQL install"]
fn compare_upstream_updates() -> Result<()> {
    compare_upstream(
        Mode::FileService,
        &[
            Policy::Native,
            Policy::Durable,
            Policy::Buffered,
            Policy::BufferedScopedGrowth,
        ],
    )
}

#[test]
#[ignore = "requires upstream PG19, patched PG19 and an OCF-enabled SPDK service"]
fn compare_upstream_mixed_io() -> Result<()> {
    compare_upstream(
        Mode::SpdkService,
        &[
            Policy::Native,
            Policy::BufferedOcfIo4(ReactorIpc::Poll),
            Policy::BufferedOcfIo4(ReactorIpc::PollYield),
        ],
    )
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires upstream PG19, patched PG19, OCF-enabled SPDK and direct I/O support"]
fn compare_direct_io() -> Result<()> {
    compare_upstream(
        Mode::SpdkService,
        &[
            Policy::Native,
            Policy::NativeDirect,
            Policy::BufferedIo4(ReactorIpc::PollYield),
            Policy::BufferedOcfIo4(ReactorIpc::PollYield),
        ],
    )
}

fn compare_upstream(service: Mode, policies: &[Policy]) -> Result<()> {
    let upstream = PathBuf::from(
        env::var_os("PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG")
            .context("select the unmodified upstream PostgreSQL pg_config")?,
    );
    run_updates_with_baseline(
        service,
        &[(4, policies)],
        Instrumentation::Off,
        Some(&upstream),
    )
}

fn run_updates_with_baseline(
    service: Mode,
    groups: &[(u32, &[Policy])],
    instrumentation: Instrumentation,
    upstream: Option<&Path>,
) -> Result<()> {
    let (mut options, bin) = probe_options(service)?;
    let native_bin = if let Some(pg_config) = upstream {
        let native_bin = PathBuf::from(process::text(Command::new(pg_config).arg("--bindir"))?);
        ensure!(
            native_bin.canonicalize()? != bin.canonicalize()?,
            "upstream baseline needs a separate install"
        );
        let build_flags = ["--version", "--cc", "--cflags"];
        let build = process::text(Command::new(pg_config).args(build_flags))?;
        ensure!(
            build == process::text(Command::new(&options.pg_config).args(build_flags))?,
            "upstream and routed builds must match version, compiler and CFLAGS"
        );
        write_json(
            &options.output.join("upstream-build.json"),
            &json!({
                "version_compiler_cflags": build,
                "configure": process::text(Command::new(pg_config).arg("--configure"))?,
                "binary_sha256": process::text(Command::new("sha256sum").arg(native_bin.join("postgres")).arg(native_bin.join("pgbench")))?,
            }),
        )?;
        native_bin
    } else {
        bin.clone()
    };
    options.profile_io_every = u32::from(matches!(
        instrumentation,
        Instrumentation::ReadPath | Instrumentation::Capture
    ));
    let repetitions = if instrumentation == Instrumentation::Capture {
        1
    } else {
        REPETITIONS
    };
    let cases: usize = groups
        .iter()
        .map(|(_, policies)| policies.len() * repetitions)
        .sum();
    let (storage_bytes, limits) = if service == Mode::SpdkService {
        let config = pg_spd_service_file::store_config(1);
        // The fixed SPDK image has no --store-mib. Split its journal between
        // scale-1 setup and the measured updates, checking both against routed counters.
        (
            SPDK_IMAGE_BYTES,
            json!({"image_bytes":SPDK_IMAGE_BYTES,
            "journal_records":config.journal_records, "growth_records":config.journal_records / 2,
            "transactions":TRANSACTIONS}),
        )
    } else {
        (u64::from(STORE_MIB) << 20, budget(STORE_MIB, TRANSACTIONS)?)
    };
    let reserve = (512 << 20) + storage_bytes + cases as u64 * process::LOG_LIMIT;
    preflight(&options.work_root, reserve)?;
    preflight(&options.output, reserve)?;
    write_json(&options.output.join("budget.json"), &limits)?;
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(SIGINT, stop.clone())?;
    signal_hook::flag::register(SIGTERM, stop.clone())?;
    write_json(
        &options.output.join("build.json"),
        &json!({
            "version":process::text(Command::new(&options.pg_config).arg("--version"))?,
            "configure":process::text(Command::new(&options.pg_config).arg("--configure"))?,
            "binary_sha256":process::text(Command::new("sha256sum")
                .arg(bin.join("postgres")).arg(bin.join("pgbench")).arg(&options.service)
                .arg(PathBuf::from(process::text(Command::new(&options.pg_config).arg("--pkglibdir"))?).join("pg_spd.so")))?,
        }),
    )?;
    for &(clients, policies) in groups {
        options.clients = clients;
        let mut expected = None;
        for rep in 1..=repetitions {
            for i in 0..policies.len() {
                let policy = policies[(i + rep - 1) % policies.len()];
                let out = options
                    .output
                    .join(format!("{}-{clients}-{rep}", policy.name()));
                fs::create_dir(&out)?;
                let case_bin = if policy.native() { &native_bin } else { &bin };
                let digest = measure_updates(
                    &options,
                    case_bin,
                    &out,
                    policy,
                    &stop,
                    instrumentation,
                    policies.contains(&Policy::NativeDirect),
                )?;
                ensure!(
                    expected.get_or_insert(digest.clone()) == &digest,
                    "seeded update outcomes differ between policies or repetitions"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn update_budget_and_checkpoint_boundaries() -> Result<()> {
    assert!(budget(64, TRANSACTIONS).is_err());
    budget(STORE_MIB, TRANSACTIONS)?;
    let w = Window {
        start_us: 10_000,
        end_us: 20_000,
        observed_completions_before: 1,
        checkpoint_buffers: 1,
        checkpointer_calls: 1,
        service_barriers: None,
    };
    let samples = [
        (5_000, 5_000),
        (10_000, 1_000),
        (21_000, 6_000),
        (30_000, 2_000),
    ];
    let p = phases(&[w], &samples, &transaction_span(&samples)?)?;
    assert_eq!(p["during"]["tps"], 100.);
    assert_eq!(p["between"]["tps"], 150.);
    assert_eq!(p["any_overlap"]["p99_ms"], 6.);
    Ok(())
}
