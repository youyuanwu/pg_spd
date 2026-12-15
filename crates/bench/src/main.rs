#[cfg(test)]
mod checkpoint_writes;
mod fixture;
mod probes;
mod process;
mod profile;
mod results;
#[cfg(all(test, target_os = "linux"))]
mod spdk_comparison;

use std::{
    env,
    ffi::CString,
    fs::{self, File},
    io::Write,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use signal_hook::consts::{SIGINT, SIGTERM};

use fixture::Fixture;
use results::{Transactions, write_json};

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum Workload {
    PointRead,
    SeqScan,
}

const SCAN_SQL: &str = "SELECT sum(abalance) FROM pgbench_accounts;";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Mode {
    Md,
    MdPreload,
    MdAdapter,
    FileService,
    SpdkService,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Md => "md",
            Self::MdPreload => "md-preload",
            Self::MdAdapter => "md-adapter",
            Self::FileService => "file-service",
            Self::SpdkService => "spdk-service",
        }
    }

    fn service(self) -> bool {
        matches!(self, Self::FileService | Self::SpdkService)
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "pg_spd_bench",
    version,
    about = "Bounded pgbench point-read and sequential-scan runner",
    after_help = "Uses installed binaries; does not build/install. Debug builds are smoke evidence only."
)]
struct Cli {
    #[arg(
        long,
        help = "pg_config path (default: $PGRX_HOME/pg19/bin/pg_config, or .pgrx/pg19/bin/pg_config)"
    )]
    pg_config: Option<PathBuf>,
    #[arg(
        long,
        help = "Service executable (default: pg_spd_io or pg_spd_spdk_io beside this runner)"
    )]
    service: Option<PathBuf>,
    #[arg(
        long,
        help = "New result directory (default: $PGRX_HOME/bench-results/<run-id>)"
    )]
    output: Option<PathBuf>,
    #[arg(long, help = "Temporary fixture parent (default: $PGRX_HOME or .pgrx)")]
    work_root: Option<PathBuf>,
    #[arg(
        long,
        help = "Separate IPC namespace parent, e.g. /dev/shm (default: inside each fixture)"
    )]
    ipc_root: Option<PathBuf>,
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "md,file-service"
    )]
    modes: Vec<Mode>,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=4))]
    clients: u32,
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=60))]
    seconds: u64,
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u64).range(..=30))]
    warmup: u64,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=5))]
    repetitions: u32,
    #[arg(long, default_value_t = 42, value_parser = clap::value_parser!(u64).range(..=i64::MAX as u64))]
    seed: u64,
    #[arg(
        long,
        default_value_t = 0,
        value_parser = clap::value_parser!(u32).range(..=256),
        help = "Untimed-phase samples of service setup and round-trips (0 disables)"
    )]
    attribution_samples: u32,
    #[arg(long, value_enum, default_value = "point-read")]
    workload: Workload,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=2),
        help = "pgbench scale for sequential scans (default 1; maximum 2)")]
    scan_scale: Option<u32>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(4..=24),
        help = "Heap scan shared buffers in MiB (default 4; maximum 12 per scale unit)")]
    scan_buffers_mib: Option<u32>,
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=16),
        help = "Heap scan io_combine_limit in PostgreSQL blocks (default: server setting)")]
    scan_combine_pages: Option<u32>,
    #[arg(
        long,
        help = "Restart only fixture PostgreSQL after load verification, before scan warmup"
    )]
    scan_restart_before_warmup: bool,
    #[arg(
        long,
        default_value_t = 1,
        value_parser = clap::value_parser!(u32).range(1..=64),
        help = "Point reads per transaction; values above 1 use an explicit read-only SQL group"
    )]
    queries_per_transaction: u32,
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u32).range(..=1_000_000),
        help = "Sample every Nth page exchange and collect measurement CPU/RSS (0 disables; e.g. 64)")]
    profile_io_every: u32,
}

#[derive(Debug)]
struct Options {
    pg_config: PathBuf,
    service: PathBuf,
    output: PathBuf,
    work_root: PathBuf,
    ipc_root: Option<PathBuf>,
    modes: Vec<Mode>,
    clients: u32,
    seconds: u64,
    warmup: u64,
    repetitions: u32,
    seed: u64,
    attribution_samples: u32,
    workload: Workload,
    scale: u32,
    shared_buffers_mib: u32,
    scan_combine_pages: Option<u32>,
    scan_restart_before_warmup: bool,
    queries_per_transaction: u32,
    profile_io_every: u32,
}

impl Cli {
    fn resolve(self) -> Result<Options> {
        let spdk = self.modes.contains(&Mode::SpdkService);
        ensure!(
            !spdk || !self.modes.contains(&Mode::FileService),
            "select file-service and spdk-service in separate runs with their respective binaries"
        );
        ensure!(
            !spdk || self.profile_io_every == 0,
            "the serial SPDK service does not support file-worker profiling"
        );
        ensure!(
            self.workload == Workload::SeqScan
                || (self.scan_scale.is_none()
                    && self.scan_buffers_mib.is_none()
                    && self.scan_combine_pages.is_none()
                    && !self.scan_restart_before_warmup),
            "scan controls require --workload seq-scan"
        );
        let scale = self.scan_scale.unwrap_or(1);
        let shared_buffers_mib = self.scan_buffers_mib.unwrap_or(4);
        ensure!(
            shared_buffers_mib <= 12 * scale,
            "scan buffers must not exceed 12 MiB per pgbench scale unit"
        );
        ensure!(
            self.workload != Workload::SeqScan || self.queries_per_transaction == 1,
            "seq-scan runs one full heap scan per transaction; grouped point reads are not applicable"
        );
        for (index, mode) in self.modes.iter().enumerate() {
            ensure!(
                !self.modes[..index].contains(mode),
                "duplicate mode {}",
                mode.name()
            );
        }
        let home = PathBuf::from(env::var_os("PGRX_HOME").unwrap_or_else(|| ".pgrx".into()));
        let output = match self.output {
            Some(output) => output,
            None => {
                let id = format!(
                    "{}-{}",
                    SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
                    std::process::id()
                );
                home.join("bench-results").join(id)
            }
        };
        Ok(Options {
            pg_config: self
                .pg_config
                .unwrap_or_else(|| home.join("pg19/bin/pg_config")),
            service: match self.service {
                Some(service) => service,
                None => env::current_exe()?.with_file_name(if spdk {
                    "pg_spd_spdk_io"
                } else {
                    "pg_spd_io"
                }),
            },
            output,
            work_root: self.work_root.unwrap_or(home),
            ipc_root: self.ipc_root,
            modes: self.modes,
            clients: self.clients,
            seconds: self.seconds,
            warmup: self.warmup,
            repetitions: self.repetitions,
            seed: self.seed,
            attribution_samples: self.attribution_samples,
            workload: self.workload,
            scale,
            shared_buffers_mib,
            scan_combine_pages: self.scan_combine_pages,
            scan_restart_before_warmup: self.scan_restart_before_warmup,
            queries_per_transaction: self.queries_per_transaction,
            profile_io_every: self.profile_io_every,
        })
    }
}

#[derive(Deserialize, Serialize)]
struct Case {
    mode: Mode,
    repetition: u32,
    queries_per_transaction: u32,
    status: String,
    error: Option<String>,
    fixture_path: Option<PathBuf>,
    ipc_path: Option<PathBuf>,
    transaction_wall_seconds: Option<f64>,
    checkpoint_seconds: Option<f64>,
    transaction_plus_checkpoint_seconds: Option<f64>,
    transactions: Option<Transactions>,
    point_reads_per_second: Option<f64>,
    scan: Option<results::ScanMetrics>,
}

impl Case {
    fn new(mode: Mode, repetition: u32, queries_per_transaction: u32) -> Self {
        Self {
            mode,
            repetition,
            queries_per_transaction,
            status: "incomplete".into(),
            error: None,
            fixture_path: None,
            ipc_path: None,
            transaction_wall_seconds: None,
            checkpoint_seconds: None,
            transaction_plus_checkpoint_seconds: None,
            transactions: None,
            point_reads_per_second: None,
            scan: None,
        }
    }
}

fn main() -> ExitCode {
    match Cli::parse().resolve().and_then(run) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pg_spd_bench: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn run(mut options: Options) -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(SIGINT, stop.clone())?;
    signal_hook::flag::register(SIGTERM, stop.clone())?;
    fs::create_dir_all(&options.work_root)?;
    options.work_root = options.work_root.canonicalize()?;
    if let Some(root) = options.ipc_root.as_mut() {
        fs::create_dir_all(&*root)?;
        *root = root.canonicalize()?;
    }
    if let Some(parent) = options.output.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir(&options.output).context("output directory must be new")?;
    options.output = options.output.canonicalize()?;
    let manifest = json!({
        "schema_version": 1, "status": "incomplete",
        "workload": match (options.workload, options.queries_per_transaction) {
            (Workload::SeqScan, _) => "seq-scan",
            (Workload::PointRead, 1) => "pgbench-select-only",
            _ => "grouped-point-reads",
        },
        "queries_per_transaction": options.queries_per_transaction,
        "scale": options.scale, "protocol": "prepared",
        "clients": options.clients, "jobs": 1, "seed": options.seed,
        "seconds": options.seconds, "warmup_seconds": options.warmup,
        "attribution_samples": options.attribution_samples,
        "profile_io_every": options.profile_io_every,
        "repetitions": options.repetitions, "modes": options.modes,
        "order": "listed modes on odd repetitions, reversed on even repetitions",
        "cache_policy": format!("{} MiB shared buffers; declared warmup; OS/device caches uncontrolled", options.shared_buffers_mib),
        "shared_buffers_mib": options.shared_buffers_mib, "scan_combine_pages_override": options.scan_combine_pages,
        "scan_restart_before_warmup": options.scan_restart_before_warmup,
        "service_client_lifetime": "lazy PostgreSQL process lifetime; standalone diagnostic clients are short-lived",
        "runner_debug_assertions": cfg!(debug_assertions),
        "limits": { "service_bytes": if options.modes.contains(&Mode::SpdkService) {256 << 20} else {64 << 20}, "journal_records": 4096,
            "service_clients": pg_spd_protocol::shm::DEFAULT_MAX_CLIENTS,
            "file_workers": if options.modes.contains(&Mode::SpdkService) {0} else {2}, "case_log_bytes": process::LOG_LIMIT },
        "unavailable_metrics": {
            "cpu_rss": if options.modes.contains(&Mode::SpdkService) { "use the equal_cpu_budget comparison for SPDK CPU accounting" } else if options.profile_io_every == 0 { "disabled; enable --profile-io-every" } else { "sampled /proc accounting; summed RSS double-counts shared mappings" },
            "ipc_queue_barrier_latencies": if options.profile_io_every == 0 { "disabled; enable --profile-io-every" } else { "sampled page exchanges and file jobs; lifecycle barrier execution is not separately profiled" },
            "flamegraph": "not collected; no privileged profiling or shared host policy changes"
        }
    });
    write_json(&options.output.join("manifest.json"), &manifest)?;
    let outcome = suite(&mut options, &stop, manifest);
    if let Err(error) = &outcome {
        write_json(
            &options.output.join("failure.json"),
            &json!({"error": format!("{error:#}")}),
        )?;
    }
    eprintln!("Benchmark artifacts: {}", options.output.display());
    outcome
}

fn suite(options: &mut Options, stop: &AtomicBool, mut manifest: Value) -> Result<()> {
    let setup = (|| {
        let required = 512 * 1024 * 1024
            + options.modes.len() as u64 * u64::from(options.repetitions) * process::LOG_LIMIT;
        preflight(&options.work_root, required)?;
        preflight(&options.output, required)?;
        if let Some(root) = &options.ipc_root {
            preflight(root, 16 * 1024 * 1024)?;
        }
        options.pg_config = options
            .pg_config
            .canonicalize()
            .context("pg_config is missing; run just init")?;
        let bin = PathBuf::from(process::text(
            Command::new(&options.pg_config).arg("--bindir"),
        )?);
        if options.modes.iter().any(|mode| mode.service()) {
            options.service = options
                .service
                .canonicalize()
                .context("selected service binary is missing")?;
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let git = |directory: &Path, args: &[&str]| {
            process::text(Command::new("git").arg("-C").arg(directory).args(args))
        };
        manifest["build"] = json!({
            "parent_revision": git(&root, &["rev-parse", "HEAD"])?,
            "parent_dirty": git(&root, &["status", "--porcelain"])?,
            "postgres_revision": git(&root.join("postgres"), &["rev-parse", "HEAD"])?,
            "postgres_dirty": git(&root.join("postgres"), &["status", "--porcelain"])?,
            "pg_config": options.pg_config,
            "postgres_version": process::text(Command::new(&options.pg_config).arg("--version"))?,
            "configure": process::text(Command::new(&options.pg_config).arg("--configure"))?,
            "pgbench_version": process::text(Command::new(bin.join("pgbench")).arg("--version"))?,
            "service": options.service,
            "postgres_binary_hash": git(&root, &["hash-object", "--no-filters", bin.join("postgres").to_str().context("binary path")?])?,
            "runner_binary_hash": git(&root, &["hash-object", "--no-filters", env::current_exe()?.to_str().context("runner path")?])?,
        });
        if options.modes.iter().any(|mode| mode.service()) {
            manifest["build"]["service_binary_hash"] = json!(git(
                &root,
                &[
                    "hash-object",
                    "--no-filters",
                    options.service.to_str().context("service path")?
                ]
            )?);
        }
        if options.modes.iter().any(|mode| *mode != Mode::Md) {
            let library = PathBuf::from(process::text(
                Command::new(&options.pg_config).arg("--pkglibdir"),
            )?)
            .join("pg_spd.so");
            manifest["build"]["extension_binary_hash"] = json!(git(
                &root,
                &[
                    "hash-object",
                    "--no-filters",
                    library.to_str().context("extension path")?
                ],
            )?);
        }
        manifest["environment"] = json!({
            "kernel": process::text(Command::new("uname").arg("-srvm"))?,
            "memory": fs::read_to_string("/proc/meminfo")?,
            "cpu": fs::read_to_string("/proc/cpuinfo")?,
            "work_root": options.work_root, "result_root": options.output,
            "ipc_root": options.ipc_root,
            "placement": "operator-selected filesystem paths; device traffic/cache state not isolated",
        });
        Ok(bin)
    })();
    let bin = match setup {
        Ok(bin) => bin,
        Err(error) => {
            manifest["status"] = json!("failed");
            manifest["error"] = json!(format!("{error:#}"));
            write_json(&options.output.join("manifest.json"), &manifest)?;
            return Err(error);
        }
    };
    write_json(&options.output.join("manifest.json"), &manifest)?;
    let mut csv = File::create(options.output.join("results.csv"))?;
    writeln!(
        csv,
        "mode,repetition,status,successful_transactions,tps,p50_ms,p95_ms,p99_ms,transaction_wall_seconds,checkpoint_seconds,queries_per_transaction,point_reads_per_second,logical_scan_mib_per_second"
    )?;
    for repetition in 1..=options.repetitions {
        let mut modes = options.modes.clone();
        if repetition % 2 == 0 {
            modes.reverse();
        }
        for mode in modes {
            let prefix = match options.workload {
                Workload::SeqScan => "seq-scan",
                Workload::PointRead => "select-only",
            };
            let directory = options
                .output
                .join(mode.name())
                .join(format!("{prefix}-{}-{repetition}", options.clients));
            fs::create_dir_all(&directory)?;
            let mut case = Case::new(mode, repetition, options.queries_per_transaction);
            write_json(&directory.join("result.json"), &case)?;
            let outcome = execute_case(options, &bin, &directory, stop, &mut case);
            case.status = if outcome.is_ok() { "ok" } else { "failed" }.into();
            case.error = outcome.as_ref().err().map(|error| format!("{error:#}"));
            write_json(&directory.join("result.json"), &case)?;
            let metrics = case.transactions.as_ref();
            writeln!(
                csv,
                "{},{},{},{},{},{},{},{},{},{},{},{},{}",
                mode.name(),
                repetition,
                case.status,
                metrics
                    .map(|m| m.successful.to_string())
                    .unwrap_or_default(),
                metrics.map(|m| m.tps.to_string()).unwrap_or_default(),
                metrics.map(|m| m.p50_ms.to_string()).unwrap_or_default(),
                metrics.map(|m| m.p95_ms.to_string()).unwrap_or_default(),
                metrics.map(|m| m.p99_ms.to_string()).unwrap_or_default(),
                case.transaction_wall_seconds
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                case.checkpoint_seconds
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                case.queries_per_transaction,
                case.point_reads_per_second
                    .map(|v| v.to_string())
                    .unwrap_or_default(),
                case.scan
                    .as_ref()
                    .map(|scan| scan.logical_mib_per_second.to_string())
                    .unwrap_or_default()
            )?;
            csv.flush()?;
            eprintln!(
                "{} repetition {repetition}: {}{}",
                mode.name(),
                case.status,
                case.error
                    .as_ref()
                    .map(|e| format!(": {e}"))
                    .unwrap_or_default()
            );
            if stop.load(Ordering::Relaxed) {
                manifest["status"] = json!("incomplete");
                write_json(&options.output.join("manifest.json"), &manifest)?;
                bail!("benchmark interrupted; remaining cases were not started");
            }
            if outcome.is_err() {
                manifest["status"] = json!("failed");
                write_json(&options.output.join("manifest.json"), &manifest)?;
                return outcome.context("remaining cases were not started after a failed case");
            }
        }
    }
    manifest["status"] = json!("ok");
    write_json(&options.output.join("manifest.json"), &manifest)?;
    Ok(())
}

fn execute_case(
    options: &Options,
    bin: &Path,
    directory: &Path,
    stop: &AtomicBool,
    case: &mut Case,
) -> Result<()> {
    let mut fixture = Fixture::new(options, directory, bin, case.mode)?;
    case.fixture_path = Some(fixture.path().to_owned());
    case.ipc_path = Some(fixture.ipc_path());
    write_json(&directory.join("result.json"), &case)?;
    let outcome = (|| {
        fixture.provision(options, stop)?;
        let script = directory.join("workload.sql");
        let scan = match options.workload {
            Workload::SeqScan => {
                fs::write(&script, SCAN_SQL)?;
                Some(fixture.scan_geometry()?)
            }
            Workload::PointRead => {
                if options.queries_per_transaction > 1 {
                    fs::write(
                        &script,
                        grouped_point_reads(options.queries_per_transaction),
                    )?;
                }
                None
            }
        };
        if options.warmup > 0 {
            process::run(
                benchmark(&fixture, options, &script)
                    .arg("-T")
                    .arg(options.warmup.to_string()),
                directory,
                "warmup",
                Duration::from_secs(options.warmup + 15),
                stop,
            )?;
        }
        let before = fixture.snapshot()?;
        write_json(&directory.join("stats-before.json"), &before)?;
        let mut resources = if options.profile_io_every > 0 {
            let (postgres, service) = fixture.process_ids()?;
            if case.mode == Mode::FileService {
                fixture.signal_profile(true)?;
            }
            Some(profile::Resources::new(postgres, service)?)
        } else {
            None
        };
        let started = Instant::now();
        let mut command = benchmark(&fixture, options, &script);
        command
            .arg("-T")
            .arg(options.seconds.to_string())
            .arg("-l")
            .arg("--log-prefix")
            .arg(directory.join("transactions"));
        let run = if let Some(resources) = &mut resources {
            process::run_observed(
                &mut command,
                directory,
                "pgbench",
                Duration::from_secs(options.seconds + 15),
                stop,
                |pid| resources.observe(pid),
            )
        } else {
            process::run(
                &mut command,
                directory,
                "pgbench",
                Duration::from_secs(options.seconds + 15),
                stop,
            )
        };
        case.transaction_wall_seconds = Some(started.elapsed().as_secs_f64());
        let stopped = if options.profile_io_every > 0 && case.mode == Mode::FileService {
            fixture.signal_profile(false)
        } else {
            Ok(())
        };
        if let Err(error) = &stopped {
            eprintln!("benchmark profile stop: {error:#}");
        }
        let sampled = if let Some(resources) = resources {
            resources
                .finish(run.is_ok() && stopped.is_ok())
                .and_then(|report| {
                    write_json(&directory.join("resources.json"), &report)?;
                    Ok(Some(report))
                })
        } else {
            Ok(None)
        };
        if let Err(error) = &sampled {
            eprintln!("benchmark resource sampling: {error:#}");
        }
        let resources = run.and(stopped).and(sampled)?;
        let after = fixture.snapshot()?;
        write_json(&directory.join("stats-after.json"), &after)?;
        if options.profile_io_every > 0 && case.mode == Mode::FileService {
            write_json(
                &directory.join("client-profile.json"),
                &profile::client_window(&before, &after)?,
            )?;
        }
        let mut client = fixture.connect()?;
        let checkpoint = Instant::now();
        client.batch_execute("CHECKPOINT")?;
        let checkpoint_seconds = checkpoint.elapsed().as_secs_f64();
        drop(client);
        case.checkpoint_seconds = Some(checkpoint_seconds);
        case.transaction_plus_checkpoint_seconds =
            Some(case.transaction_wall_seconds.expect("transaction timing") + checkpoint_seconds);
        write_json(
            &directory.join("stats-after-checkpoint.json"),
            &fixture.snapshot()?,
        )?;
        fixture.verify(options.scale)?;
        let transactions = results::transactions(directory)?;
        if let Some(geometry) = scan {
            case.scan = Some(geometry.metrics(
                case.mode,
                &transactions,
                &before,
                &after,
                resources.as_ref(),
            )?);
        } else {
            case.point_reads_per_second =
                Some(transactions.tps * f64::from(options.queries_per_transaction));
        }
        case.transactions = Some(transactions);
        if options.attribution_samples > 0 {
            if case.mode.service() {
                probes::run(&fixture, directory, options.attribution_samples, stop)?;
            } else {
                write_json(
                    &directory.join("attribution.json"),
                    &json!({"status": "not-applicable", "reason": "requires a service mode"}),
                )?;
            }
        }
        Ok(())
    })();
    let cleanup = fixture.finish(outcome.is_err());
    match (outcome, cleanup) {
        (Ok(()), Ok(_)) => {
            case.fixture_path = None;
            case.ipc_path = None;
            Ok(())
        }
        (Err(error), Ok(_)) => Err(error),
        (outcome, Err(cleanup)) => {
            // Drop retries owned shutdown and retains data if it still cannot finish.
            bail!("case outcome: {outcome:?}; cleanup failed: {cleanup:#}")
        }
    }
}

fn grouped_point_reads(queries: u32) -> String {
    let mut script = String::from("BEGIN;\n");
    for _ in 0..queries {
        script.push_str(
            "\\set aid random(1,100000)\nSELECT abalance FROM pgbench_accounts WHERE aid = :aid;\n",
        );
    }
    script.push_str("COMMIT;\n");
    script
}

fn benchmark(fixture: &Fixture, options: &Options, script: &Path) -> Command {
    let mut command = fixture.pgbench("postgres");
    command
        .args([
            "-n",
            "-j",
            "1",
            "-M",
            "prepared",
            "--exit-on-abort",
            "--max-tries=1",
        ])
        .arg("-c")
        .arg(options.clients.to_string())
        .arg("--random-seed")
        .arg(options.seed.to_string());
    if options.workload == Workload::PointRead && options.queries_per_transaction == 1 {
        command.arg("-S");
    } else {
        command.arg("-f").arg(script);
    }
    command
}

fn preflight(path: &Path, required: u64) -> Result<()> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    ensure!(
        unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } == 0,
        "statvfs: {}",
        std::io::Error::last_os_error()
    );
    let stat = unsafe { stat.assume_init() };
    ensure!(
        u128::from(stat.f_bavail) * u128::from(stat.f_frsize) >= u128::from(required),
        "insufficient disk reserve: need {required} bytes"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Options> {
        Cli::try_parse_from(std::iter::once("pg_spd_bench").chain(args.iter().copied()))?.resolve()
    }

    #[test]
    fn resource_limits_reject_unsafe_or_duplicate_requests() {
        for args in [
            vec!["--clients", "8"],
            vec!["--seconds", "0"],
            vec!["--warmup", "31"],
            vec!["--repetitions", "6"],
            vec!["--modes", "md,md"],
            vec!["--modes", "unknown-service"],
            vec!["--seed", "9223372036854775808"],
            vec!["--attribution-samples", "257"],
            vec!["--queries-per-transaction", "0"],
            vec!["--queries-per-transaction", "65"],
            vec!["--workload", "seq-scan", "--queries-per-transaction", "2"],
            vec!["--scan-buffers-mib", "8"],
            vec!["--scan-restart-before-warmup"],
            vec!["--scan-scale", "2"],
            vec!["--workload", "seq-scan", "--scan-scale", "3"],
            vec!["--scan-combine-pages", "1"],
            vec!["--workload", "seq-scan", "--scan-buffers-mib", "13"],
            vec!["--workload", "seq-scan", "--scan-combine-pages", "0"],
        ] {
            assert!(parse(&args).is_err(), "{args:?}");
        }
    }

    #[test]
    fn spdk_mode_selects_its_binary_and_rejects_file_only_options() -> Result<()> {
        let opts = parse(&["--modes", "md,spdk-service"])?;
        assert!(opts.service.ends_with("pg_spd_spdk_io"));
        assert!(parse(&["--modes", "file-service,spdk-service"]).is_err());
        assert!(parse(&["--modes", "spdk-service", "--profile-io-every", "1"]).is_err());
        Ok(())
    }

    #[test]
    fn larger_scan_requires_explicit_scale_for_pin_headroom() -> Result<()> {
        let options = parse(&[
            "--workload",
            "seq-scan",
            "--scan-scale",
            "2",
            "--scan-buffers-mib",
            "16",
        ])?;
        assert_eq!((options.scale, options.shared_buffers_mib), (2, 16));
        assert!(parse(&["--workload", "seq-scan", "--scan-buffers-mib", "16"]).is_err());
        Ok(())
    }

    #[test]
    fn grouped_reads_share_one_transaction_and_have_fresh_keys() {
        let script = grouped_point_reads(3);
        assert!(script.starts_with("BEGIN;\n") && script.ends_with("COMMIT;\n"));
        assert_eq!(script.matches("BEGIN;").count(), 1);
        assert_eq!(script.matches("COMMIT;").count(), 1);
        assert_eq!(script.matches("\\set aid random(1,100000)").count(), 3);
        assert_eq!(script.matches("SELECT abalance").count(), 3);
    }

    #[test]
    fn separate_ipc_namespace_is_private_owned_and_cleaned() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let parent = tempfile::tempdir()?;
        let work = parent.path().join("work");
        let ipc = parent.path().join("ipc");
        fs::create_dir(&work)?;
        fs::create_dir(&ipc)?;
        fs::set_permissions(&ipc, fs::Permissions::from_mode(0o755))?;
        let options = parse(&[
            "--work-root",
            work.to_str().context("test work path")?,
            "--ipc-root",
            ipc.to_str().context("test IPC path")?,
        ])?;
        let mut fixture = Fixture::new(&options, parent.path(), parent.path(), Mode::Md)?;
        let data = fixture.path().to_owned();
        let namespace = fixture.ipc_path();
        assert!(data.starts_with(&work) && namespace.starts_with(&ipc));
        assert_eq!(
            fs::metadata(&namespace)?.permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(fs::metadata(&ipc)?.permissions().mode() & 0o777, 0o755);
        fixture.finish(false)?;
        assert!(!data.exists() && !namespace.exists());
        assert!(ipc.is_dir() && work.is_dir());
        Ok(())
    }

    #[test]
    fn clap_preserves_mode_order_paths_and_boundary_values() -> Result<()> {
        let options = parse(&[
            "--modes",
            "file-service,md-adapter,md-preload,md",
            "--pg-config",
            "/custom pg/bin/pg_config",
            "--service",
            "/custom pg/pg_spd_io",
            "--output",
            "/custom results/run",
            "--work-root",
            "/custom work",
            "--ipc-root",
            "/custom ipc",
            "--clients",
            "4",
            "--seconds",
            "60",
            "--warmup",
            "0",
            "--repetitions",
            "5",
            "--seed",
            "9223372036854775807",
        ])?;
        assert_eq!(
            options.modes,
            [
                Mode::FileService,
                Mode::MdAdapter,
                Mode::MdPreload,
                Mode::Md
            ]
        );
        assert_eq!(options.pg_config, Path::new("/custom pg/bin/pg_config"));
        assert_eq!(options.service, Path::new("/custom pg/pg_spd_io"));
        assert_eq!(options.output, Path::new("/custom results/run"));
        assert_eq!(options.work_root, Path::new("/custom work"));
        assert_eq!(options.ipc_root.as_deref(), Some(Path::new("/custom ipc")));
        assert_eq!(
            (
                options.clients,
                options.seconds,
                options.warmup,
                options.repetitions,
                options.seed
            ),
            (4, 60, 0, 5, i64::MAX as u64)
        );
        Ok(())
    }
}
