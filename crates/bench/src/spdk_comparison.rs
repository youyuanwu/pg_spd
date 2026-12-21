use super::*;
use crate::fixture::pinned;
use pg_spd_service_file::ReactorIpc::{Poll, PollYield, Threaded};
use std::collections::BTreeSet;

mod mixed;
#[path = "../../service-spdk/tests/support/exchange.rs"]
mod spdk_rpc;

fn path_var(name: &str) -> Result<PathBuf> {
    PathBuf::from(env::var_os(name).with_context(|| format!("set {name}"))?)
        .canonicalize()
        .with_context(|| format!("resolve {name}"))
}

fn affinity(pid: u32) -> Result<String> {
    fs::read_to_string(format!("/proc/{pid}/status"))?
        .lines()
        .find_map(|s| s.strip_prefix("Cpus_allowed_list:"))
        .map(|s| s.trim().to_owned())
        .context("missing CPU affinity")
}

fn cpus(list: &str) -> Result<BTreeSet<u32>> {
    let mut ids = BTreeSet::new();
    for item in list.split(',') {
        let (lo, hi) = item.split_once('-').unwrap_or((item, item));
        let (lo, hi): (u32, u32) = (lo.parse()?, hi.parse()?);
        ensure!(lo <= hi && hi < 65536, "bad cpulist {list}");
        ids.extend(lo..=hi);
    }
    Ok(ids)
}

fn ocf_stats(f: &Fixture) -> Result<Value> {
    Ok(spdk_rpc::call(
        &f.path().join("store/spdk.sock"),
        "bdev_ocf_get_stats",
        json!({"name":"Wt"}),
    )?)
}

fn snapshot(
    f: &Fixture,
    db: &mut postgres::Client,
    service: Option<u32>,
    include_ocf: bool,
) -> Result<Value> {
    let mut snapshot = f.snapshot()?;
    if include_ocf {
        snapshot["ocf"] = ocf_stats(f)?;
    }
    let row = db.query_one(
        "SELECT heap_blks_read, heap_blks_hit, idx_blks_read, idx_blks_hit
         FROM pg_statio_user_tables WHERE relid='pgbench_accounts'::regclass",
        &[],
    )?;
    snapshot["accounts_buffers"] = json!({
        "heap_read":row.try_get::<_, i64>(0)?, "heap_hit":row.try_get::<_, i64>(1)?,
        "index_read":row.try_get::<_, i64>(2)?, "index_hit":row.try_get::<_, i64>(3)?,
    });
    if let Some(pid) = service {
        let io = fs::read_to_string(format!("/proc/{pid}/io"))?;
        let bytes = io
            .lines()
            .find_map(|s| s.strip_prefix("read_bytes: "))
            .context("missing service storage read_bytes")?
            .parse::<u64>()?;
        snapshot["service_storage_read_bytes"] = json!(bytes);
    }
    Ok(snapshot)
}

#[derive(Clone, Copy)]
struct SchedulerStats {
    runtime_ns: u64,
    runnable_ns: u64,
    timeslices: u64,
}

impl SchedulerStats {
    fn read(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let mut fields = text.split_whitespace();
        Ok(Self {
            runtime_ns: fields
                .next()
                .context("missing scheduler runtime")?
                .parse()?,
            runnable_ns: fields.next().context("missing run queue delay")?.parse()?,
            timeslices: fields.next().context("missing timeslices")?.parse()?,
        })
    }

    fn delta(&self, before: &Self) -> Result<Value> {
        let diff = |end: u64, start| {
            end.checked_sub(start)
                .context("scheduler counter decreased")
        };
        Ok(json!({
            "runtime_ns": diff(self.runtime_ns, before.runtime_ns)?,
            "runnable_ns": diff(self.runnable_ns, before.runnable_ns)?,
            "timeslices": diff(self.timeslices, before.timeslices)?,
        }))
    }
}

fn measure(
    f: &Fixture,
    root: &Path,
    clients: u32,
    cpu: u32,
    (workload, count, warmup_per_client): (&str, u32, u32),
    geometry: Option<&results::ScanGeometry>,
) -> Result<Value> {
    let out = root.join(workload);
    fs::create_dir(&out)?;
    let mix = mixed::schedule(workload);
    let write = matches!(workload, "insert" | "update" | "point-update" | "oltp");
    let mut cmd = f.pgbench("postgres");
    cmd.args([
        "-n",
        "-M",
        "prepared",
        "-j",
        "1",
        "--random-seed=42",
        "--exit-on-abort",
        "-c",
    ])
    .arg(clients.to_string());
    match workload {
        "point" => {
            cmd.arg("-S");
        }
        "update" => {
            cmd.arg("-N");
        }
        "scan" | "insert" => {
            let script = out.join("workload.sql");
            fs::write(
                &script,
                if write {
                    "INSERT INTO bench_insert VALUES (:client_id, repeat('x',192));\n"
                } else {
                    SCAN_SQL
                },
            )?;
            cmd.arg("-f").arg(script);
        }
        _ => {
            let mix = mix.context("unknown workload")?;
            let script = out.join("workload.sql");
            fs::write(&script, mix.script(clients))?;
            cmd.args(["-D", "step=0", "-f"]).arg(script);
        }
    }
    let stop = AtomicBool::new(false);
    if warmup_per_client > 0 {
        process::run(
            pinned(&cmd, cpu)
                .arg("-t")
                .arg(warmup_per_client.to_string()),
            &out,
            "warmup",
            Duration::from_secs(30),
            &stop,
        )?;
    }
    let mut db = f.connect()?;
    db.batch_execute("CHECKPOINT")?;
    let (pg, service) = f.process_ids()?;
    let ocf_stats = f.ocf_wt && (geometry.is_some() || f.ocf_cache_mib.is_some());
    let before = snapshot(f, &mut db, service, ocf_stats)?;
    let mut resources = profile::Resources::new(pg, service)?;
    let reactor_pid = service.filter(|_| f.mode == Mode::SpdkService);
    let reactor_start = reactor_pid.map(profile::main_thread_cpu).transpose()?;
    let sched_path =
        reactor_pid.map(|pid| PathBuf::from(format!("/proc/{pid}/task/{pid}/schedstat")));
    let sched_start = match sched_path.as_deref() {
        Some(path) if path.try_exists()? => Some((path, SchedulerStats::read(path)?)),
        _ => None,
    };
    let capture_scan = f.capture_requests && workload == "scan";
    if capture_scan {
        f.signal_profile(true)?;
    }
    let start = Instant::now();
    let mut backends =
        (mix.is_some() && f.track_io_timing).then(|| mixed::BackendSamples::new(workload));
    let mut verified = false;
    let exe = PathBuf::from(cmd.get_program()).canonicalize()?;
    let mut cmd = pinned(&cmd, cpu);
    let tagged = f.track_io_timing || mix.is_some();
    if tagged {
        cmd.env("PGAPPNAME", format!("spd-timed-{workload}"));
    }
    cmd.arg("-t")
        .arg((count / clients).to_string())
        .arg("-l")
        .arg("--log-prefix")
        .arg(out.join("transactions"));
    process::run_observed(
        &mut cmd,
        &out,
        "pgbench",
        Duration::from_secs(180),
        &stop,
        |pid| {
            if !verified {
                match fs::read_link(format!("/proc/{pid}/exe")) {
                    Ok(path) if path == exe => {
                        ensure!(
                            affinity(pid)? == cpu.to_string(),
                            "load generator not pinned"
                        );
                        verified = true;
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
            if let Some(samples) = &mut backends {
                samples.observe(&mut db)?;
            }
            resources.observe(pid)
        },
    )?;
    ensure!(verified, "did not observe pinned pgbench");
    let timed = start.elapsed().as_secs_f64();
    if capture_scan {
        f.signal_profile(false)?;
    }
    let checkpoint = Instant::now();
    if write {
        db.batch_execute("CHECKPOINT")?;
    }
    let checkpoint = if write {
        checkpoint.elapsed().as_secs_f64()
    } else {
        0.0
    };
    let scheduler = sched_start
        .map(|(path, begin)| SchedulerStats::read(path)?.delta(&begin))
        .transpose()?;
    let reactor = reactor_pid
        .map(profile::main_thread_cpu)
        .transpose()?
        .zip(reactor_start)
        .map(|(end, begin)| end - begin);
    let resources = resources.finish(true)?;
    write_json(&out.join("resources.json"), &resources)?;
    write_json(&out.join("stats-before.json"), &before)?;
    if tagged {
        // pgbench can exit before the backends flush their final pg_stat_io counters.
        let deadline = Instant::now() + Duration::from_secs(5);
        let name = format!("spd-timed-{workload}");
        while !db.query(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND application_name = $1",
            &[&name],
        )?.is_empty() {
            ensure!(Instant::now() < deadline, "timed {workload} sessions did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let after = snapshot(f, &mut db, service, ocf_stats)?;
    write_json(&out.join("stats-after.json"), &after)?;
    if before.get("io_profile").is_some() {
        write_json(
            &out.join("client-profile.json"),
            &profile::client_window(&before, &after)?,
        )?;
    }
    let (tx, classes) = if let Some(mix) = mix {
        let (tx, classes) = mix.results(&out, clients, count)?;
        (tx, Some(classes))
    } else {
        (results::transactions(&out)?, None)
    };
    ensure!(tx.successful == count as usize, "fixed work differs");
    if tagged {
        let commits = |snapshot: &Value| {
            snapshot["database"]["xact_commit"]
                .as_u64()
                .context("missing committed transactions")
        };
        ensure!(
            commits(&after)?
                .checked_sub(commits(&before)?)
                .is_some_and(|n| n >= u64::from(count)),
            "incomplete PostgreSQL statistics for {workload}"
        );
    }
    let mut row = json!({"workload":workload,"transactions":tx,"pgbench_wall_s":timed,"final_checkpoint_s":checkpoint,
        "total_s":timed+checkpoint,"groups":resources["groups"],"reactor_cpu_s":reactor,"reactor_cpu_percent":reactor.map(|s|100.*s/(timed+checkpoint)),
        "reactor_schedstat":scheduler});
    if let Some(classes) = classes {
        row["classes"] = classes;
    }
    if let Some(samples) = backends {
        row["backend_schedstat"] = samples.finish(clients)?;
    }
    if let Some(geometry) = geometry {
        row["scan"] = json!(geometry.metrics(f.mode, &tx, &before, &after, Some(&resources))?);
    }
    Ok(row)
}

fn cpu_budget() -> Result<(BTreeSet<u32>, u32)> {
    let server = cpus(&env::var("PG_SPD_BENCH_SERVER_CPUS")?)?;
    ensure!(
        cpus(&affinity(std::process::id())?)? == server,
        "start this probe with taskset on the server CPUs"
    );
    let cpu: u32 = env::var("PG_SPD_BENCH_CLIENT_CPU")?.parse()?;
    ensure!(
        !server.contains(&cpu),
        "load generator CPU overlaps the server mask"
    );
    Ok((server, cpu))
}

fn record_affinity(
    f: &Fixture,
    db: &mut postgres::Client,
    path: &Path,
    server: &BTreeSet<u32>,
) -> Result<()> {
    let (postmaster, service) = f.process_ids()?;
    let pg_mask = affinity(postmaster)?;
    let backend: i32 = db.query_one("SELECT pg_backend_pid()", &[])?.get(0);
    let backend_mask = affinity(backend.try_into()?)?;
    let expected_pg = f.postgres_cpu.map(|cpu| BTreeSet::from([cpu]));
    ensure!(
        &cpus(&pg_mask)? == expected_pg.as_ref().unwrap_or(server) && pg_mask == backend_mask,
        "PostgreSQL mask differs"
    );
    let mut service_threads = vec![];
    if let Some(pid) = service {
        if f.mode == Mode::SpdkService && f.postgres_cpu.is_some() {
            ensure!(affinity(pid)? == "0", "expected SPDK reactor on CPU 0");
        }
        for task in fs::read_dir(format!("/proc/{pid}/task"))? {
            let tid: u32 = task?.file_name().to_string_lossy().parse()?;
            let mask = affinity(tid)?;
            ensure!(
                cpus(&mask)?.is_subset(server),
                "service thread {tid} escaped server budget: {mask}"
            );
            if let Some(cpu) = f.service_cpu {
                ensure!(
                    mask == cpu.to_string(),
                    "service thread {tid} not pinned to CPU {cpu}: {mask}"
                );
            }
            service_threads.push(json!({"tid":tid,"name":fs::read_to_string(format!("/proc/{tid}/comm"))?.trim(),"affinity":mask}));
        }
    }
    write_json(
        path,
        &json!({"postmaster":pg_mask,"backend":backend_mask,"service_threads":service_threads}),
    )
}

fn verify_events(f: &Fixture, dir: &Path, expected: usize) -> Result<()> {
    use iceoryx2::prelude::{MessagingPattern, ServiceName, ipc};
    use iceoryx2::service::Service;
    let events = ipc::Service::details(
        &ServiceName::new("pg_spd/events")?,
        &pg_spd_protocol::shm::endpoint_config(&f.ipc_path())?,
        MessagingPattern::Event,
    )?
    .context("missing IPC event service")?;
    let max_id = events.static_details.event().event_id_max_value();
    ensure!(
        max_id == expected,
        "unexpected event ID maximum in {}: {max_id}",
        dir.display()
    );
    write_json(&dir.join("events.json"), &json!({"event_id_max": max_id}))
}

fn measure_idle(f: &Fixture, dir: &Path) -> Result<()> {
    let pid = f.process_ids()?.1.context("missing reactor")?;
    ensure!(affinity(pid)? == "0", "expected SPDK reactor on CPU 0");
    let path = PathBuf::from(format!("/proc/{pid}/task/{pid}/schedstat"));
    let before = f.snapshot()?;
    let start = SchedulerStats::read(&path)?;
    let now = Instant::now();
    std::thread::sleep(Duration::from_secs(1));
    let elapsed = now.elapsed().as_secs_f64();
    let delta = SchedulerStats::read(&path)?.delta(&start)?;
    ensure!(
        before["smgr"] == f.snapshot()?["smgr"],
        "storage activity during idle measurement"
    );
    write_json(
        &dir.join("idle.json"),
        &json!({"wall_s":elapsed, "reactor_schedstat":delta}),
    )
}

pub(super) fn verify_data_io(f: &Fixture, db: &mut postgres::Client, dir: &Path) -> Result<()> {
    let mut tx = db.transaction()?;
    // Touch the actual heap on every arm; pg_relation_size alone only stats the path.
    let row = tx.query_one(
        "SELECT pg_backend_pid(), pg_relation_filepath('pgbench_accounts'), \
         current_setting('debug_io_direct'), abalance FROM pgbench_accounts WHERE aid=1",
        &[],
    )?;
    let setting: String = row.try_get(2)?;
    ensure!(
        setting == if f.direct_data { "data" } else { "" },
        "unexpected debug_io_direct={setting:?}"
    );
    let (pid, path) = if let Some(service) = f.process_ids()?.1 {
        let store = f.path().join("store");
        if f.mode == Mode::FileService {
            (service, store)
        } else {
            (service, store.join("store.aio"))
        }
    } else {
        let pid: i32 = row.try_get(0)?;
        (
            pid.try_into()?,
            f.path().join("data").join(row.try_get::<_, String>(1)?),
        )
    };
    let target = path.canonicalize()?;
    let mut flags = Vec::new();
    let mut direct_count = 0;
    let proc = PathBuf::from(format!("/proc/{pid}"));
    for entry in fs::read_dir(proc.join("fd"))? {
        let entry = entry?;
        let path = match fs::read_link(entry.path()) {
            Ok(path) => path,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let data_file = if f.mode == Mode::FileService {
            path.parent() == Some(&target) && path.extension().is_some_and(|ext| ext == "object")
        } else {
            path == target
        };
        if !data_file {
            continue;
        }
        let info = fs::read_to_string(proc.join("fdinfo").join(entry.file_name()))?;
        let raw = info
            .lines()
            .find_map(|s| s.strip_prefix("flags:"))
            .context("missing fd flags")?
            .trim();
        let direct = u32::from_str_radix(raw, 8)? & libc::O_DIRECT as u32 != 0;
        direct_count += usize::from(direct);
        flags.push(json!({"path":path, "flags":raw, "direct":direct}));
    }
    tx.commit()?;
    write_json(
        &dir.join("data-io.json"),
        &json!({"debug_io_direct":setting,"path":target,"pid":pid,"descriptors":flags}),
    )?;
    // SPDK also holds a buffered descriptor for the exclusive image lock.
    let valid = match f.mode {
        Mode::SpdkService => direct_count > 0,
        _ if f.direct_data => direct_count == flags.len(),
        _ => direct_count == 0,
    };
    ensure!(
        !flags.is_empty() && valid,
        "unexpected descriptors for {}: {flags:?}",
        target.display()
    );
    Ok(())
}

#[test]
#[ignore = "requires vanilla and patched PG installs, release file and SPDK services, taskset and a disk-backed work root"]
fn equal_cpu_budget() -> Result<()> {
    compare_services(Comparison::Backends)
}

#[test]
#[ignore = "requires patched PG and a release OCF-enabled service"]
fn ocf_write_through() -> Result<()> {
    compare_services(Comparison::Cache)
}

#[test]
#[ignore = "requires patched PG and a release OCF-enabled SPDK service with --read-depth"]
fn read_depth() -> Result<()> {
    compare_services(Comparison::ReadDepth)
}

#[test]
#[ignore = "requires patched PG and a release OCF-enabled SPDK service with --poll-ipc"]
fn poll_ipc() -> Result<()> {
    compare_services(Comparison::Polling)
}

#[test]
#[ignore = "requires two patched PG installs differing only in the extension, file and OCF services"]
fn ipc_client() -> Result<()> {
    compare_services(Comparison::Client)
}

#[test]
#[ignore = "requires two patched PG installs differing only in the extension and an OCF service"]
fn idle_yield() -> Result<()> {
    compare_services(Comparison::IdleYield)
}

#[test]
#[ignore = "requires upstream PG19, patched PG19 and an OCF-enabled SPDK service"]
fn mixed_upstream() -> Result<()> {
    compare_services(Comparison::MixedUpstream)
}

#[test]
#[ignore = "requires upstream PG19, patched PG19, OCF-enabled SPDK and direct I/O support"]
fn direct_io() -> Result<()> {
    compare_services(Comparison::DirectIo)
}

#[test]
#[ignore = "requires upstream and patched PG19, file and OCF-enabled SPDK services and direct I/O"]
fn five_way() -> Result<()> {
    compare_services(Comparison::FiveWay)
}

#[test]
#[ignore = "requires both PG19 installs, file and OCF services, and separate PG and service CPUs"]
fn dedicated_five_way() -> Result<()> {
    compare_services(Comparison::DedicatedFiveWay)
}

#[test]
#[ignore = "separate instrumented pass over the three service arms of five_way"]
fn service_profile() -> Result<()> {
    compare_services(Comparison::ServiceProfile)
}

#[test]
#[ignore = "requires patched PG19 and an OCF-enabled SPDK service with --queue-writes"]
fn queued_writes() -> Result<()> {
    compare_services(Comparison::QueuedWrites)
}

#[test]
#[ignore = "requires control and candidate PG19 installs and OCF-enabled SPDK services"]
fn ipc_round_trip() -> Result<()> {
    compare_services(Comparison::RoundTrip)
}

#[test]
#[ignore = "requires worker-capable PG19 and a release OCF-enabled SPDK service"]
fn worker_reads() -> Result<()> {
    compare_services(Comparison::WorkerReads)
}

#[test]
#[ignore = "requires patched PG19, OCF-enabled SPDK, two server CPUs and Linux schedstat"]
fn reactor_placement() -> Result<()> {
    compare_services(Comparison::Placement { profile: false })
}

#[test]
#[ignore = "separate instrumented pairs for reactor_placement"]
fn reactor_placement_profile() -> Result<()> {
    compare_services(Comparison::Placement { profile: true })
}

#[test]
#[ignore = "requires CAL and retained-token PG19 installs and an isolated polling SPDK service"]
fn owner_checks() -> Result<()> {
    compare_services(Comparison::OwnerChecks { profile: false })
}

#[test]
#[ignore = "separate instrumented pass for owner_checks"]
fn owner_checks_profile() -> Result<()> {
    compare_services(Comparison::OwnerChecks { profile: true })
}

#[test]
#[ignore = "requires paired extension and OCF service builds, identical PG19 and isolated CPUs"]
fn ipc_pair() -> Result<()> {
    compare_services(Comparison::IpcPair { profile: false })
}

#[test]
#[ignore = "separate instrumented pass for ipc_pair"]
fn ipc_pair_profile() -> Result<()> {
    compare_services(Comparison::IpcPair { profile: true })
}

#[test]
#[ignore = "requires upstream PG19, adaptive and solo PG19 installs and an OCF service"]
fn workload_mix() -> Result<()> {
    mixed::compare(false)
}

#[test]
#[ignore = "separate instrumented pass for workload_mix"]
fn workload_mix_profile() -> Result<()> {
    mixed::compare(true)
}

#[test]
#[ignore = "requires patched PG19 and two OCF-enabled SPDK services with different event capacities"]
fn event_drain() -> Result<()> {
    compare_services(Comparison::EventDrain { profile: false })
}

#[test]
#[ignore = "separate instrumented pass for event_drain"]
fn event_drain_profile() -> Result<()> {
    compare_services(Comparison::EventDrain { profile: true })
}

#[test]
#[ignore = "requires patched PG19 and a capture-capable OCF-enabled SPDK service"]
fn scan_capture() -> Result<()> {
    compare_services(Comparison::ScanCapture)
}

#[test]
#[ignore = "requires upstream and patched PG19, isolated CPUs and an OCF-enabled SPDK service"]
fn large_scans() -> Result<()> {
    compare_services(Comparison::LargeScans { profile: false })
}

#[test]
#[ignore = "separate bounded service captures for large_scans"]
fn large_scans_profile() -> Result<()> {
    compare_services(Comparison::LargeScans { profile: true })
}

#[test]
#[ignore = "requires patched PG19, isolated CPUs and a size-configurable OCF service"]
fn ocf_capacity() -> Result<()> {
    compare_services(Comparison::OcfCapacity)
}

#[test]
#[ignore = "requires upstream and patched PG19, both release services and isolated CPUs"]
fn backend_path() -> Result<()> {
    compare_services(Comparison::BackendPath { profile: false })
}

#[test]
#[ignore = "separate PostgreSQL I/O timing and IPC profiles for backend_path"]
fn backend_path_profile() -> Result<()> {
    compare_services(Comparison::BackendPath { profile: true })
}

fn scan_requests(dir: &Path, clients: u32, worker: bool, heap: u32) -> Result<Value> {
    use pg_spd_protocol::{Fork, Header, Operation};
    use pg_spd_service_file::profile::capture::Stream;
    use std::os::unix::fs::OpenOptionsExt;
    let capture: Stream = serde_json::from_reader(std::io::BufReader::new(File::open(
        dir.join("replay-input.json"),
    )?))?;
    let headers = capture
        .requests
        .iter()
        .map(|r| Header::decode(&r.header))
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut readers = BTreeSet::new();
    let mut requests = Vec::new();
    let mut depths = [0usize; 4];
    let mut sizes = std::collections::BTreeMap::new();
    let mut pages = 0u64;
    let mut other_reads = 0usize;
    let mut other_pages = 0u64;
    for (i, (record, h)) in capture.requests.iter().zip(&headers).enumerate() {
        if h.operation != Operation::Read {
            continue;
        }
        let rel = h.relation.context("missing scan relation")?;
        ensure!(
            h.identity.page_size == 8192 && record.reply_count == Some(h.count),
            "unexpected scan read {h:?}"
        );
        // Planning a sequential scan can still fetch an index metapage.
        if rel.relfilenumber != heap || rel.fork != Fork::Main {
            other_reads += 1;
            other_pages += u64::from(h.count);
            continue;
        }
        readers.insert(h.client_id);
        let mut depth = 0;
        for &prior in &record.outstanding {
            ensure!(
                prior < i && headers[prior].client_id != h.client_id,
                "invalid overlap for blocking IPC reader"
            );
            depth += usize::from(headers[prior].operation == Operation::Read);
        }
        *depths.get_mut(depth).context("exceeded reactor depth")? += 1;
        *sizes.entry(h.count).or_insert(0usize) += 1;
        requests.push((h.block, h.count));
        pages += u64::from(h.count);
    }
    let service: Value = serde_json::from_slice(&fs::read(dir.join("service-profile.json"))?)?;
    let client: Value = serde_json::from_slice(&fs::read(dir.join("scan/client-profile.json"))?)?;
    let reads = &service["reads"];
    ensure!(
        (worker || readers.len() == clients as usize)
            && !requests.is_empty()
            && reads["requests"] == requests.len() + other_reads
            && reads["pages"] == pages + other_pages
            && reads["failed"] == 0
            && reads["unfinished"] == 0
            && client["operations"]["read"]["attempted"] == requests.len() + other_reads
            && client["operations"]["read"]["returned"] == requests.len() + other_reads,
        "scan capture disagrees with profiles"
    );
    let file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.join("scan-reads.json"))?;
    serde_json::to_writer(file, &requests)?;
    Ok(
        json!({"reads_by_depth":depths,"reads_by_size":sizes,"pages":pages,"requests":requests.len(),
            "readers":readers.len(),"other_reads":other_reads,"other_pages":other_pages}),
    )
}

enum Comparison {
    Backends,
    Cache,
    ReadDepth,
    Polling,
    Client,
    IdleYield,
    MixedUpstream,
    DirectIo,
    FiveWay,
    DedicatedFiveWay,
    ScanCapture,
    LargeScans { profile: bool },
    OcfCapacity,
    BackendPath { profile: bool },
    ServiceProfile,
    QueuedWrites,
    RoundTrip,
    WorkerReads,
    Placement { profile: bool },
    OwnerChecks { profile: bool },
    IpcPair { profile: bool },
    EventDrain { profile: bool },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StorageOption {
    Standard,
    PgDirect,
    Ocf,
    Queued,
    QueuedOcf,
    SplitOcf,
    Worker,
    WorkerOcf,
}

type Arm<'a> = (
    Mode,
    &'a PathBuf,
    &'static str,
    Option<&'a PathBuf>,
    StorageOption,
);

fn prepare_scan(
    f: &mut Fixture,
    opts: &Options,
    server: &BTreeSet<u32>,
    dir: &Path,
    stop: &AtomicBool,
) -> Result<(results::ScanGeometry, u32)> {
    f.postgres_cpu = server.last().copied();
    if f.mode.service() {
        f.service_cpu = Some(0);
        f.service_clients = 16;
        f.spdk_depth = Some(pg_spd_service_file::ReactorDepth::QueuedWrites);
        f.ipc_mode = Poll;
    }
    f.provision_pgbench(opts, stop, f.mode.service(), None)?;
    f.connect()?
        .batch_execute("ALTER SYSTEM SET checkpoint_timeout='15min'")?;
    f.restart_pg(stop)?;
    let mut db = f.connect()?;
    let settings = db.query_one(
        "SELECT current_setting('io_method'), setting::int,
         pg_size_bytes(current_setting('shared_buffers')), pg_relation_filenode('pgbench_accounts')
         FROM pg_settings WHERE name='io_combine_limit'",
        &[],
    )?;
    ensure!(
        settings.get::<_, String>(0) == if f.worker_reads { "worker" } else { "sync" }
            && u32::try_from(settings.get::<_, i32>(1))?
                == opts.scan_combine_pages.context("missing combine limit")?
            && settings.get::<_, i64>(2) == i64::from(opts.shared_buffers_mib) << 20,
        "unexpected scan settings in {}",
        dir.display()
    );
    if f.mode.service() {
        verify_events(f, dir, 0)?;
        let policy = db.query_one(
            "SELECT current_setting('pg_spd.worker_reads')::bool,
             current_setting('pg_spd.checkpoint_writes')::bool",
            &[],
        )?;
        ensure!(
            policy.get::<_, bool>(0) == f.worker_reads && policy.get::<_, bool>(1),
            "unexpected service policy in {}",
            dir.display()
        );
    }
    record_affinity(f, &mut db, &dir.join("affinity.json"), server)?;
    verify_data_io(f, &mut db, dir)?;
    Ok((f.scan_geometry()?, settings.get(3)))
}

fn compare_ocf_capacity(
    bin: &Path,
    service: &Path,
    server: &BTreeSet<u32>,
    cpu: u32,
    work: &Path,
    out: &Path,
) -> Result<()> {
    let stop = AtomicBool::new(false);
    let mut rows = Vec::new();
    let mut scales = [1, 2, 4];
    let mut sizes = [64, 72, 80];
    for repetition in 1..=3 {
        for scale in scales {
            for mib in sizes {
                let mut opts = Cli::try_parse_from([
                    "pg_spd_bench",
                    "--modes",
                    "spdk-service",
                    "--workload",
                    "seq-scan",
                    "--scan-buffers-mib",
                    "8",
                    "--scan-combine-pages",
                    "8",
                ])?
                .resolve()?;
                // The scale-four case is confined to the disposable 256 MiB SPDK fixture.
                opts.scale = scale;
                opts.work_root = work.to_owned();
                opts.ipc_root = Some("/dev/shm".into());
                opts.service = service.to_owned();
                let case = format!("{repetition}-s{scale}-{mib}m");
                let dir = out.join(&case);
                fs::create_dir(&dir)?;
                let mut f = Fixture::new(&opts, &dir, bin, Mode::SpdkService)?;
                f.worker_reads = true;
                f.ocf_wt = true;
                f.ocf_cache_mib = Some(mib);
                let (geometry, _) = prepare_scan(&mut f, &opts, server, &dir, &stop)?;
                let stats = ocf_stats(&f)?;
                let lines = |key: &str| {
                    stats["usage"][key]["count"]
                        .as_u64()
                        .with_context(|| format!("missing OCF {key}"))
                };
                let usable_kib = 4 * (lines("occupancy")? + lines("free")?);
                let log = fs::read_to_string(dir.join("service.log"))?;
                let metadata_kib: u64 = log
                    .lines()
                    .find_map(|line| {
                        line.split_once("Wt: Metadata size on device: ")?
                            .1
                            .strip_suffix(" kiB")
                    })
                    .context("missing OCF metadata size")?
                    .parse()?;
                ensure!(
                    usable_kib + metadata_kib == u64::from(mib) * 1024,
                    "unexpected OCF device size for {case}"
                );
                for (name, n, warmup) in [("scan", 64, 16), ("point", 8192, 128)] {
                    let mut row = measure(
                        &f,
                        &dir,
                        1,
                        cpu,
                        (name, n, warmup),
                        (name == "scan").then_some(&geometry),
                    )?;
                    row["scale"] = json!(scale);
                    row["cache_mib"] = json!(mib);
                    row["usable_kib"] = json!(usable_kib);
                    row["repetition"] = json!(repetition);
                    println!(
                        "{case} {name}: {} TPS, p99 {} ms",
                        row["transactions"]["tps"], row["transactions"]["p99_ms"]
                    );
                    rows.push(row);
                }
                f.restart_pg(&stop)?;
                f.verify(scale)?;
                f.finish(false)?;
                write_json(&out.join("rows.json"), &rows)?;
            }
        }
        scales.rotate_left(1);
        sizes.rotate_left(1);
    }
    Ok(())
}

fn compare_large_scans(
    arms: &[Arm<'_>],
    server: &BTreeSet<u32>,
    cpu: u32,
    work: &Path,
    out: &Path,
    capture: bool,
) -> Result<()> {
    let stop = AtomicBool::new(false);
    let mut rows = Vec::new();
    // Short captures leave room for setup and fragmented reads in the header budget.
    let scans = if capture { 32 } else { 128 };
    let mut limits = [4, 8, 16];
    for repetition in 1..=if capture { 1 } else { 3 } {
        let mut order = arms.to_vec();
        order.rotate_left(2 * (repetition - 1));
        if repetition == 2 {
            for pair in order.as_chunks_mut::<2>().0 {
                pair.reverse();
            }
        }
        for (mode, config, label, service, option) in order {
            let worker = matches!(option, StorageOption::Worker | StorageOption::WorkerOcf);
            let bin = PathBuf::from(process::text(Command::new(config).arg("--bindir"))?);
            for pages in limits {
                let mut opts = Cli::try_parse_from([
                    "pg_spd_bench",
                    "--modes",
                    mode.name(),
                    "--workload",
                    "seq-scan",
                    "--scan-scale",
                    "2",
                    "--scan-buffers-mib",
                    "16",
                    "--scan-combine-pages",
                    &pages.to_string(),
                ])?
                .resolve()?;
                opts.work_root = work.to_owned();
                opts.ipc_root = Some("/dev/shm".into());
                opts.profile_io_every = u32::from(capture);
                if let Some(service) = service {
                    opts.service.clone_from(service);
                }
                let case = format!("{repetition}-{label}-p{pages}");
                let dir = out.join(&case);
                fs::create_dir(&dir)?;
                let mut f = Fixture::new(&opts, &dir, &bin, mode)?;
                f.worker_reads = worker;
                if mode.service() {
                    f.ocf_wt =
                        matches!(option, StorageOption::QueuedOcf | StorageOption::WorkerOcf);
                    f.capture_requests = capture;
                }
                let (geometry, heap) = prepare_scan(&mut f, &opts, server, &dir, &stop)?;
                let mut row = measure(&f, &dir, 1, cpu, ("scan", scans, 32), Some(&geometry))?;
                f.restart_pg(&stop)?;
                f.verify(opts.scale)?;
                f.finish(false)?;
                row["backend"] = json!(label);
                row["repetition"] = json!(repetition);
                row["combine_pages"] = json!(pages);
                row["profile_io_every"] = json!(opts.profile_io_every);
                if capture {
                    row["capture"] = scan_requests(&dir, 1, worker, heap)?;
                }
                println!(
                    "{case}: {} scans/s, p99 {} ms",
                    row["transactions"]["tps"], row["transactions"]["p99_ms"]
                );
                rows.push(row);
                write_json(&out.join("rows.json"), &rows)?;
            }
        }
        limits.rotate_left(1);
    }
    Ok(())
}

fn reconcile(f: &Fixture, inserts: i64, updates: i64) -> Result<String> {
    let row = f.connect()?.query_one(
        "WITH h AS (SELECT aid,sum(delta) AS b FROM pgbench_history GROUP BY aid) SELECT
         (SELECT count(*)=$1 AND bool_and(length(payload)=192) FROM bench_insert)
         AND (SELECT count(*) FROM pgbench_history)=$2
         AND count(*)=100000 AND bool_and(a.aid IS NOT NULL AND a.abalance=coalesce(h.b,0)),
         md5(string_agg(a.abalance::text,',' ORDER BY a.aid))
         FROM pgbench_accounts a FULL JOIN h USING(aid)",
        &[&inserts, &updates],
    )?;
    ensure!(row.get::<_, bool>(0), "restarted data did not reconcile");
    Ok(row.get(1))
}

fn compare_services(comparison: Comparison) -> Result<()> {
    use StorageOption::{Ocf, PgDirect, Queued, QueuedOcf, SplitOcf, Standard, Worker, WorkerOcf};
    let (server, cpu) = cpu_budget()?;
    let patched = path_var("PG_SPD_BENCH_TEST_PG_CONFIG")?;
    let spdk_service = path_var("PG_SPD_BENCH_TEST_SERVICE")?;
    let round_trip = matches!(comparison, Comparison::RoundTrip);
    let ipc_pair = matches!(comparison, Comparison::IpcPair { .. });
    let event_drain = matches!(comparison, Comparison::EventDrain { .. });
    let backend_path = matches!(comparison, Comparison::BackendPath { .. });
    let dedicated = matches!(comparison, Comparison::DedicatedFiveWay) || backend_path;
    let large_scans = matches!(comparison, Comparison::LargeScans { .. });
    let capacity = matches!(comparison, Comparison::OcfCapacity);
    let scan_capture = matches!(comparison, Comparison::ScanCapture);
    let isolated_clients =
        matches!(comparison, Comparison::OwnerChecks { .. }) || event_drain || ipc_pair;
    let isolated = isolated_clients || dedicated || scan_capture || large_scans || capacity;
    let queued_clients = round_trip || isolated_clients;
    let clients_only =
        matches!(comparison, Comparison::Client | Comparison::IdleYield) || queued_clients;
    let control_service = (round_trip || event_drain || ipc_pair)
        .then(|| path_var("PG_SPD_BENCH_TEST_CONTROL_SERVICE"))
        .transpose()?;
    let mixed = matches!(comparison, Comparison::MixedUpstream);
    let direct_io = matches!(
        comparison,
        Comparison::DirectIo | Comparison::FiveWay | Comparison::DedicatedFiveWay
    );
    let placement = matches!(comparison, Comparison::Placement { .. });
    let profiling = matches!(
        comparison,
        Comparison::ServiceProfile
            | Comparison::BackendPath { profile: true }
            | Comparison::ScanCapture
            | Comparison::LargeScans { profile: true }
            | Comparison::Placement { profile: true }
            | Comparison::OwnerChecks { profile: true }
            | Comparison::IpcPair { profile: true }
            | Comparison::EventDrain { profile: true }
    );
    let current_services =
        matches!(comparison, Comparison::FiveWay | Comparison::ServiceProfile) || dedicated;
    let queue_probe = matches!(comparison, Comparison::QueuedWrites);
    let worker_probe = matches!(comparison, Comparison::WorkerReads) || scan_capture || large_scans;
    let queued_only = current_services || worker_probe || placement || capacity;
    let control = if event_drain {
        Some(patched.clone())
    } else if clients_only
        || mixed
        || direct_io
        || backend_path
        || (large_scans && !profiling)
        || matches!(comparison, Comparison::Backends)
    {
        let control = path_var(if clients_only {
            "PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG"
        } else {
            "PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG"
        })?;
        ensure!(control != patched, "control requires a separate install");
        Some(control)
    } else {
        None
    };
    let file =
        if current_services || matches!(comparison, Comparison::Client | Comparison::Backends) {
            let file = path_var("PG_SPD_BENCH_TEST_FILE_SERVICE")?;
            ensure!(
                spdk_service != file,
                "select distinct SPDK and file service executables"
            );
            Some(file)
        } else {
            None
        };
    let work = path_var("PG_SPD_BENCH_WORK")?;
    let out = PathBuf::from(env::var_os("PG_SPD_BENCH_OUTPUT").context("set PG_SPD_BENCH_OUTPUT")?);
    fs::create_dir(&out)?;
    let out = out.canonicalize()?;
    preflight(&work, 512 << 20)?;
    let stop = AtomicBool::new(false);
    let pg = |config: &Path, arg| process::text(Command::new(config).arg(arg));
    let mut arms = vec![];
    if let Some(control) = &control {
        for flag in ["--cc", "--cflags", "--version"] {
            ensure!(
                pg(control, flag)? == pg(&patched, flag)?,
                "PostgreSQL build mismatch: {flag}"
            );
        }
        if large_scans {
            arms.push((Mode::Md, control, "vanilla-sync", None, Standard));
            arms.push((Mode::Md, control, "vanilla-worker", None, Worker));
        } else if clients_only {
            if let Some(file) = &file {
                arms.push((
                    Mode::FileService,
                    control,
                    "file-control",
                    Some(file),
                    Standard,
                ));
            }
            arms.push((
                Mode::SpdkService,
                control,
                "ocf-control",
                Some(control_service.as_ref().unwrap_or(&spdk_service)),
                if queued_clients { QueuedOcf } else { Ocf },
            ));
        } else {
            arms.push((Mode::Md, control, "vanilla", None, Standard));
            if backend_path {
                for mode in [Mode::Md, Mode::MdPreload, Mode::MdAdapter] {
                    arms.push((mode, &patched, mode.name(), None, Standard));
                }
            } else if direct_io {
                arms.push((Mode::Md, control, "vanilla-direct", None, PgDirect));
            }
        }
    }
    if let Some(file) = &file {
        arms.push((
            Mode::FileService,
            &patched,
            "file-service",
            Some(file),
            Standard,
        ));
    }
    if placement || isolated {
        ensure!(
            server.len() == 2 && server.contains(&0),
            "placement requires CPU 0 and one other server CPU"
        );
    }
    if placement {
        for (label, option) in [("shared", QueuedOcf), ("split", SplitOcf)] {
            arms.push((
                Mode::SpdkService,
                &patched,
                label,
                Some(&spdk_service),
                option,
            ));
        }
    } else if worker_probe {
        for (label, option) in [
            ("aio-sync", Queued),
            ("aio-worker", Worker),
            ("ocf-sync", QueuedOcf),
            ("ocf-worker", WorkerOcf),
        ] {
            arms.push((
                Mode::SpdkService,
                &patched,
                label,
                Some(&spdk_service),
                option,
            ));
        }
    }
    if !clients_only && !mixed && !queued_only {
        arms.push((
            Mode::SpdkService,
            &patched,
            "spdk-aio",
            Some(&spdk_service),
            Standard,
        ));
    }
    if !matches!(comparison, Comparison::Backends) && !queued_only {
        arms.push((
            Mode::SpdkService,
            &patched,
            "spdk-ocf-wt",
            Some(&spdk_service),
            if queued_clients { QueuedOcf } else { Ocf },
        ));
    }
    if queue_probe || current_services {
        if !backend_path {
            arms.push((
                Mode::SpdkService,
                &patched,
                "spdk-aio-queued",
                Some(&spdk_service),
                Queued,
            ));
        }
        arms.push((
            Mode::SpdkService,
            &patched,
            "spdk-ocf-wt-queued",
            Some(&spdk_service),
            QueuedOcf,
        ));
    }
    let mut builds = Vec::new();
    for config in control.iter().chain(std::iter::once(&patched)) {
        let bin = PathBuf::from(pg(config, "--bindir")?);
        let mut build = json!({"pg_config":config,"configure":pg(config,"--configure")?,
            "cflags":pg(config,"--cflags")?, "postgres":process::text(Command::new("sha256sum").arg(bin.join("postgres")))?});
        if clients_only {
            let extension = PathBuf::from(pg(config, "--pkglibdir")?).join("pg_spd.so");
            build["extension"] = json!(process::text(Command::new("sha256sum").arg(extension))?);
        }
        builds.push(build);
    }
    let service_hash = process::text(Command::new("sha256sum").arg(&spdk_service))?;
    if let Some(control_service) = &control_service {
        let control_hash = process::text(Command::new("sha256sum").arg(control_service))?;
        if event_drain {
            ensure!(
                control_hash.split_whitespace().next() != service_hash.split_whitespace().next(),
                "identical storage services"
            );
        }
        builds[0]["service"] = json!(control_hash);
        if ipc_pair {
            builds[1]["service"] = json!(service_hash);
        }
    }
    if clients_only {
        let hash =
            |i: usize, field: &str| builds[i][field].as_str().unwrap().split_whitespace().next();
        ensure!(
            hash(0, "postgres") == hash(1, "postgres"),
            "different postgres binaries"
        );
        if ipc_pair {
            ensure!(
                hash(0, "extension") != hash(1, "extension")
                    || hash(0, "service") != hash(1, "service"),
                "identical IPC builds"
            );
        } else if !event_drain {
            ensure!(
                hash(0, "extension") != hash(1, "extension"),
                "identical client extensions"
            );
        }
    }
    write_json(
        &out.join("builds.json"),
        &json!({"builds":builds,"service":service_hash,
        "file_service":file.as_ref().map(|file|process::text(Command::new("sha256sum").arg(file))).transpose()?,
        "extension":process::text(Command::new("sha256sum").arg(PathBuf::from(pg(&patched,"--pkglibdir")?).join("pg_spd.so")))?,
        "cpu_topology":process::text(Command::new("lscpu").arg("-e=CPU,CORE,SOCKET,NODE"))?,"server_cpus":server,"client_cpu":cpu}),
    )?;
    if large_scans {
        return compare_large_scans(&arms, &server, cpu, &work, &out, profiling);
    }
    if capacity {
        let bin = PathBuf::from(pg(&patched, "--bindir")?);
        return compare_ocf_capacity(&bin, &spdk_service, &server, cpu, &work, &out);
    }
    let mut rows = vec![];
    let client_counts: &[u32] = match comparison {
        Comparison::ReadDepth
        | Comparison::Polling
        | Comparison::Client
        | Comparison::IdleYield
        | Comparison::DirectIo
        | Comparison::FiveWay
        | Comparison::ServiceProfile
        | Comparison::QueuedWrites
        | Comparison::RoundTrip
        | Comparison::WorkerReads
        | Comparison::Placement { .. }
        | Comparison::MixedUpstream => &[4],
        _ => &[1, 4],
    };
    let repetitions = if placement {
        if profiling { 2 } else { 4 }
    } else if profiling {
        1
    } else if ipc_pair {
        4
    } else if direct_io || queue_probe || worker_probe || isolated {
        arms.len()
    } else {
        3
    };
    for repetition in 1..=repetitions {
        for &clients in client_counts {
            let mut digest = None;
            let mut order = arms.clone();
            let shift = if mixed {
                0
            } else if matches!(comparison, Comparison::Client) {
                2 * (repetition - 1)
            } else {
                repetition - 1
            };
            order.rotate_left(shift % arms.len());
            if clients == 4 {
                order.reverse();
            }
            let mut cases = Vec::new();
            for arm in order {
                let cached = arm.4 == Ocf;
                let mut settings = match comparison {
                    Comparison::ReadDepth => vec![
                        (Some(1), Threaded),
                        (Some(2), Threaded),
                        (Some(4), Threaded),
                    ],
                    Comparison::Polling => vec![(Some(4), Threaded), (Some(4), Poll)],
                    _ if isolated && arm.0 == Mode::SpdkService => {
                        vec![(Some(4), Poll)]
                    }
                    Comparison::Client if cached => vec![(Some(4), Poll)],
                    Comparison::DirectIo
                    | Comparison::FiveWay
                    | Comparison::ServiceProfile
                    | Comparison::QueuedWrites
                    | Comparison::RoundTrip
                    | Comparison::WorkerReads
                    | Comparison::Placement { .. }
                        if arm.0 == Mode::SpdkService =>
                    {
                        vec![(Some(4), PollYield)]
                    }
                    Comparison::IdleYield | Comparison::MixedUpstream if cached => {
                        vec![(Some(4), Poll), (Some(4), PollYield)]
                    }
                    _ => vec![(None, Threaded)],
                };
                if !mixed {
                    let shift = (repetition - 1) % settings.len();
                    settings.rotate_left(shift);
                }
                cases.extend(settings.into_iter().map(|setting| (arm, setting)));
            }
            if mixed {
                // Rotate the two SPDK modes and the single vanilla case as peers.
                cases.rotate_left(repetition - 1);
            }
            for ((mode, config, label, service_bin, option), (depth, ipc_mode)) in cases {
                let buffered = if current_services || placement {
                    mode.service()
                } else {
                    (mixed || direct_io || queue_probe || queued_clients || worker_probe)
                        && mode == Mode::SpdkService
                };
                let worker = matches!(option, Worker | WorkerOcf);
                let queued = matches!(option, Queued | QueuedOcf | SplitOcf) || worker;
                let mut opts =
                    Cli::try_parse_from(["pg_spd_bench", "--modes", mode.name()])?.resolve()?;
                opts.work_root.clone_from(&work);
                opts.ipc_root = Some("/dev/shm".into());
                opts.shared_buffers_mib = 8;
                if profiling && mode.service() {
                    opts.profile_io_every = 1;
                }
                if let Some(service_bin) = service_bin {
                    opts.service.clone_from(service_bin);
                }
                let case = match depth {
                    Some(n) if ipc_mode == PollYield => format!("{label}-d{n}-yield"),
                    Some(n) if ipc_mode == Poll => format!("{label}-d{n}-poll"),
                    Some(n) => format!("{label}-d{n}"),
                    None => label.to_owned(),
                };
                let dir = out.join(format!("{repetition}-{clients}-{case}"));
                fs::create_dir(&dir)?;
                let bin = PathBuf::from(pg(config, "--bindir")?);
                let mut f = Fixture::new(&opts, &dir, &bin, mode)?;
                f.ocf_wt = matches!(option, Ocf | QueuedOcf | WorkerOcf | SplitOcf);
                if option == SplitOcf || isolated {
                    f.postgres_cpu = server.last().copied();
                }
                f.capture_requests = scan_capture;
                f.track_io_timing = (backend_path || ipc_pair) && profiling;
                if (dedicated || scan_capture || ipc_pair) && mode.service() {
                    f.service_cpu = Some(0);
                }
                if worker_probe {
                    f.service_clients = 16;
                    f.worker_reads = worker;
                }
                f.direct_data = option == PgDirect;
                f.spdk_depth = depth.map(|n| {
                    if queued {
                        pg_spd_service_file::ReactorDepth::QueuedWrites
                    } else if buffered {
                        pg_spd_service_file::ReactorDepth::Pages(n)
                    } else {
                        pg_spd_service_file::ReactorDepth::Reads(n)
                    }
                });
                f.ipc_mode = ipc_mode;
                f.provision_pgbench(&opts, &stop, buffered, None)?;
                let mut db = f.connect()?;
                db.batch_execute("ALTER SYSTEM SET checkpoint_timeout='15min'")?;
                db.batch_execute("CREATE TABLE bench_insert(client_id int NOT NULL, payload text NOT NULL) TABLESPACE bench_target")?;
                drop(db);
                f.restart_pg(&stop)?;
                let mut db = f.connect()?;
                if backend_path {
                    let settings = db.query_one(
                        "SELECT current_setting('track_io_timing')::bool,
                         current_setting('track_wal_io_timing')::bool,
                         current_setting('shared_preload_libraries'),
                         coalesce(current_setting('pg_spd.tablespace_oid',true)::oid =
                            (SELECT oid FROM pg_tablespace WHERE spcname='bench_target'),false),
                         current_setting('pg_spd.sync_reads',true)::bool,
                         current_setting('pg_spd.service',true)::bool",
                        &[],
                    )?;
                    ensure!(
                        settings.get::<_, bool>(0) == profiling
                            && settings.get::<_, bool>(1) == profiling
                            && settings.get::<_, String>(2)
                                == if mode == Mode::Md { "" } else { "pg_spd" }
                            && settings.get::<_, bool>(3)
                                == (mode == Mode::MdAdapter || mode.service())
                            && settings.get::<_, Option<bool>>(4)
                                == (mode != Mode::Md).then_some(false)
                            && settings.get::<_, Option<bool>>(5)
                                == (mode != Mode::Md).then_some(mode.service()),
                        "unexpected backend path for {case}"
                    );
                }
                if worker_probe {
                    let settings = db.query_one("SELECT current_setting('io_method'), current_setting('pg_spd.worker_reads')::bool", &[])?;
                    ensure!(
                        settings.get::<_, String>(0) == if worker { "worker" } else { "sync" }
                            && settings.get::<_, bool>(1) == worker,
                        "read mode mismatch for {case}"
                    );
                }
                if buffered {
                    ensure!(
                        db.query_one(
                            "SELECT current_setting('pg_spd.checkpoint_writes')::bool",
                            &[]
                        )?
                        .try_get::<_, bool>(0)?,
                        "buffered policy not active"
                    );
                }
                record_affinity(&f, &mut db, &dir.join("affinity.json"), &server)?;
                if event_drain || ((dedicated || scan_capture || ipc_pair) && mode.service()) {
                    verify_events(
                        &f,
                        &dir,
                        if event_drain && label == "ocf-control" {
                            255
                        } else {
                            0
                        },
                    )?;
                }
                if direct_io || profiling || placement || isolated {
                    verify_data_io(&f, &mut db, &dir)?;
                }
                let geometry = f.scan_geometry()?;
                if placement {
                    measure_idle(&f, &dir)?;
                }
                let scan_heap = if scan_capture {
                    Some(
                        db.query_one("SELECT pg_relation_filenode('pgbench_accounts')", &[])?
                            .get(0),
                    )
                } else {
                    None
                };
                if profiling && !scan_capture && mode.service() {
                    f.signal_profile(true)?;
                }
                let first_row = rows.len();
                for (wl, n, warmup) in [
                    ("point", 32768, 128),
                    ("scan", 128, 2),
                    ("insert", 3072, 0),
                    ("update", 3072, 0),
                ] {
                    let worker_calls = |db: &mut postgres::Client| -> Result<i64> {
                        Ok(db.query_one("SELECT calls FROM pg_spd_smgr_stats() WHERE operation='worker_readv'", &[])?.get(0))
                    };
                    let before_scan = (worker_probe && wl == "scan")
                        .then(|| worker_calls(&mut db))
                        .transpose()?;
                    let mut row = measure(
                        &f,
                        &dir,
                        clients,
                        cpu,
                        (wl, n, warmup),
                        (f.track_io_timing && wl == "scan").then_some(&geometry),
                    )?;
                    if placement && profiling && wl == "point" {
                        f.signal_profile(false)?;
                    }
                    row["backend"] = json!(label);
                    if profiling {
                        row["profile_io_every"] = json!(opts.profile_io_every);
                    }
                    if worker_probe {
                        row["worker_reads"] = json!(worker);
                        row["service_clients"] = json!(f.service_clients);
                        if let Some(before) = before_scan {
                            ensure!(
                                (worker_calls(&mut db)? > before) == worker,
                                "unexpected worker reads for {case}"
                            );
                        }
                    }
                    if queue_probe || queued_clients || queued_only {
                        row["queue_writes"] = json!(queued);
                    }
                    if buffered {
                        if let Some(depth) = depth {
                            row["io_depth"] = json!(depth);
                        }
                        row["checkpoint_writes"] = json!(true);
                        row["yield_idle"] = json!(ipc_mode == PollYield);
                    } else if let Some(depth) = depth {
                        row["read_depth"] = json!(depth);
                    }
                    if matches!(comparison, Comparison::Polling) || clients_only || buffered {
                        row["poll_ipc"] = json!(ipc_mode != Threaded);
                    }
                    if matches!(comparison, Comparison::IdleYield) {
                        ensure!(
                            row["reactor_schedstat"]["runtime_ns"]
                                .as_u64()
                                .is_some_and(|n| n > 0),
                            "idle yield comparison requires per-thread Linux schedstat"
                        );
                        row["yield_idle"] = json!(ipc_mode == PollYield);
                    }
                    row["clients"] = json!(clients);
                    row["repetition"] = json!(repetition);
                    println!(
                        "{case} c{clients} #{repetition} {wl}: {} TPS, p99 {} ms",
                        row["transactions"]["tps"], row["transactions"]["p99_ms"]
                    );
                    rows.push(row);
                }
                if profiling && !placement && !scan_capture && mode.service() {
                    f.signal_profile(false)?;
                }
                drop(db);
                f.restart_pg(&stop)?;
                let hash = reconcile(&f, 3072, 3072)?;
                ensure!(
                    digest.get_or_insert(hash.clone()) == &hash,
                    "update digest differs for {case} at {clients} clients, repetition {repetition}"
                );
                f.finish(false)?;
                if let Some(heap) = scan_heap {
                    let scan = rows[first_row..]
                        .iter_mut()
                        .find(|r| r["workload"] == "scan")
                        .context("missing scan window")?;
                    scan["capture"] = scan_requests(&dir, clients, worker, heap)?;
                }
                write_json(&out.join("rows.json"), &rows)?;
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires patched PG, release file and SPDK services, taskset and a disk-backed work root"]
fn postgres_memory_control() -> Result<()> {
    let (server, cpu) = cpu_budget()?;
    let config = path_var("PG_SPD_BENCH_TEST_PG_CONFIG")?;
    let bin = PathBuf::from(process::text(Command::new(config).arg("--bindir"))?);
    let file = path_var("PG_SPD_BENCH_TEST_FILE_SERVICE")?;
    let spdk = path_var("PG_SPD_BENCH_TEST_SERVICE")?;
    ensure!(file != spdk, "select distinct service binaries");
    let work = path_var("PG_SPD_BENCH_WORK")?;
    let out = PathBuf::from(env::var_os("PG_SPD_BENCH_OUTPUT").context("set PG_SPD_BENCH_OUTPUT")?);
    fs::create_dir(&out)?;
    let out = out.canonicalize()?;
    preflight(&work, 512 << 20)?;
    let stop = AtomicBool::new(false);
    let mut rows = vec![];
    for rep in 1..=3 {
        let mut pools = [8, 16, 64];
        pools.rotate_left(rep - 1);
        for (i, mib) in pools.into_iter().enumerate() {
            let mut arms = [(Mode::FileService, &file), (Mode::SpdkService, &spdk)];
            if (i + rep) % 2 == 0 {
                arms.reverse();
            }
            for (mode, service) in arms {
                let mut opts =
                    Cli::try_parse_from(["pg_spd_bench", "--modes", mode.name()])?.resolve()?;
                opts.work_root.clone_from(&work);
                opts.ipc_root = Some("/dev/shm".into());
                opts.service.clone_from(service);
                opts.shared_buffers_mib = 8;
                opts.scan_combine_pages = Some(4);
                let dir = out.join(format!("{rep}-{mib}m-{}", mode.name()));
                fs::create_dir(&dir)?;
                let mut f = Fixture::new(&opts, &dir, &bin, mode)?;
                f.provision(&opts, &stop)?;
                let mut db = f.connect()?;
                db.batch_execute(&format!("ALTER SYSTEM SET shared_buffers='{mib}MB'"))?;
                db.batch_execute("ALTER SYSTEM SET checkpoint_timeout='15min'")?;
                drop(db);
                for (wl, n, warmup) in [("point", 32768, 16384), ("scan", 128, 2)] {
                    f.restart_pg(&stop)?;
                    record_affinity(
                        &f,
                        &mut f.connect()?,
                        &dir.join(format!("{wl}-affinity.json")),
                        &server,
                    )?;
                    let (geometry, shared) = f.scan_plan()?;
                    ensure!(shared == mib * 1024 * 1024, "wrong measurement buffer pool");
                    let mut row = measure(&f, &dir, 1, cpu, (wl, n, warmup), None)?;
                    row["mode"] = json!(mode.name());
                    row["pool_mib"] = json!(mib);
                    row["heap_pages"] = json!(geometry.heap_pages);
                    row["rep"] = json!(rep);
                    println!(
                        "{} {mib} MiB #{rep} {wl}: {} TPS",
                        mode.name(),
                        row["transactions"]["tps"]
                    );
                    rows.push(row);
                }
                f.verify(1)?;
                f.finish(false)?;
                write_json(&out.join("rows.json"), &rows)?;
            }
        }
    }
    Ok(())
}
