use super::*;
use std::collections::BTreeSet;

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

fn pinned(command: &Command, cpu: u32) -> Command {
    let mut pinned = Command::new("taskset");
    pinned
        .args(["-c", &cpu.to_string()])
        .arg(command.get_program())
        .args(command.get_args());
    pinned
}

fn measure(
    f: &Fixture,
    root: &Path,
    clients: u32,
    cpu: u32,
    workload: &str,
    count: u32,
) -> Result<Value> {
    let out = root.join(workload);
    fs::create_dir(&out)?;
    let write = matches!(workload, "insert" | "update");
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
        _ => bail!("unknown workload"),
    }
    let stop = AtomicBool::new(false);
    if !write {
        process::run(
            pinned(&cmd, cpu)
                .arg("-t")
                .arg(if workload == "scan" { "2" } else { "128" }),
            &out,
            "warmup",
            Duration::from_secs(30),
            &stop,
        )?;
    }
    let mut db = f.connect()?;
    db.batch_execute("CHECKPOINT")?;
    let before = f.snapshot()?;
    let (pg, service) = f.process_ids()?;
    let mut resources = profile::Resources::new(pg, service)?;
    let reactor_start = service.map(profile::main_thread_cpu).transpose()?;
    let start = Instant::now();
    let mut verified = false;
    let exe = PathBuf::from(cmd.get_program()).canonicalize()?;
    let mut cmd = pinned(&cmd, cpu);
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
            resources.observe(pid)
        },
    )?;
    ensure!(verified, "did not observe pinned pgbench");
    let timed = start.elapsed().as_secs_f64();
    let checkpoint = Instant::now();
    if write {
        db.batch_execute("CHECKPOINT")?;
    }
    let checkpoint = if write {
        checkpoint.elapsed().as_secs_f64()
    } else {
        0.0
    };
    let reactor = service
        .map(profile::main_thread_cpu)
        .transpose()?
        .zip(reactor_start)
        .map(|(end, begin)| end - begin);
    let resources = resources.finish(true)?;
    write_json(&out.join("resources.json"), &resources)?;
    write_json(&out.join("stats-before.json"), &before)?;
    write_json(&out.join("stats-after.json"), &f.snapshot()?)?;
    let tx = results::transactions(&out)?;
    ensure!(tx.successful == count as usize, "fixed work differs");
    Ok(
        json!({"workload":workload,"transactions":tx,"pgbench_wall_s":timed,"final_checkpoint_s":checkpoint,
        "total_s":timed+checkpoint,"groups":resources["groups"],"reactor_cpu_s":reactor,"reactor_cpu_percent":reactor.map(|s|100.*s/(timed+checkpoint))}),
    )
}

#[test]
#[ignore = "requires vanilla and patched PG installs, release SPDK service, taskset and a disk-backed work root"]
fn equal_cpu_budget() -> Result<()> {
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
    let upstream = path_var("PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG")?;
    let patched = path_var("PG_SPD_BENCH_TEST_PG_CONFIG")?;
    ensure!(
        upstream != patched,
        "vanilla requires a separate upstream install"
    );
    let service = path_var("PG_SPD_BENCH_TEST_SERVICE")?;
    let work = path_var("PG_SPD_BENCH_WORK")?;
    let out = PathBuf::from(env::var_os("PG_SPD_BENCH_OUTPUT").context("set PG_SPD_BENCH_OUTPUT")?);
    fs::create_dir(&out)?;
    let out = out.canonicalize()?;
    preflight(&work, 512 << 20)?;
    let stop = AtomicBool::new(false);
    let mut opts = Cli::try_parse_from(["pg_spd_bench", "--modes", "spdk-service"])?.resolve()?;
    opts.work_root = work;
    opts.ipc_root = Some("/dev/shm".into());
    opts.service = service.clone();
    opts.shared_buffers_mib = 8;
    let pg = |config: &Path, arg| process::text(Command::new(config).arg(arg));
    for flag in ["--cc", "--cflags", "--version"] {
        ensure!(
            pg(&upstream, flag)? == pg(&patched, flag)?,
            "PostgreSQL build mismatch: {flag}"
        );
    }
    let mut builds = Vec::new();
    for config in [&upstream, &patched] {
        let bin = PathBuf::from(pg(config, "--bindir")?);
        builds.push(json!({"pg_config":config,"configure":pg(config,"--configure")?,
            "cflags":pg(config,"--cflags")?, "postgres":process::text(Command::new("sha256sum").arg(bin.join("postgres")))?}));
    }
    write_json(
        &out.join("builds.json"),
        &json!({"builds":builds,"service":process::text(Command::new("sha256sum").arg(service))?,
        "extension":process::text(Command::new("sha256sum").arg(PathBuf::from(pg(&patched,"--pkglibdir")?).join("pg_spd.so")))?,
        "cpu_topology":process::text(Command::new("lscpu").arg("-e=CPU,CORE,SOCKET,NODE"))?,"server_cpus":server,"client_cpu":cpu}),
    )?;
    let mut rows = vec![];
    for repetition in 1..=3 {
        for clients in [1, 4] {
            let mut digest = None;
            let mut arms = [
                (Mode::Md, &upstream, "vanilla"),
                (Mode::SpdkService, &patched, "spdk-aio"),
            ];
            if (repetition + u32::from(clients == 4)) % 2 == 0 {
                arms.reverse();
            }
            for (mode, config, label) in arms {
                let dir = out.join(format!("{repetition}-{clients}-{label}"));
                fs::create_dir(&dir)?;
                let bin = PathBuf::from(pg(config, "--bindir")?);
                let mut f = Fixture::new(&opts, &dir, &bin, mode)?;
                f.provision(&opts, &stop)?;
                let mut db = f.connect()?;
                db.batch_execute("ALTER SYSTEM SET checkpoint_timeout='15min'")?;
                db.batch_execute("CREATE TABLE bench_insert(client_id int NOT NULL, payload text NOT NULL) TABLESPACE bench_target")?;
                drop(db);
                f.restart_pg(&stop)?;
                let mut db = f.connect()?;
                let (postmaster, service) = f.process_ids()?;
                let backend: i32 = db.query_one("SELECT pg_backend_pid()", &[])?.get(0);
                for pid in [postmaster, backend.try_into()?] {
                    ensure!(cpus(&affinity(pid)?)? == server, "PostgreSQL mask differs");
                }
                let mut service_threads = vec![];
                if let Some(pid) = service {
                    for task in fs::read_dir(format!("/proc/{pid}/task"))? {
                        let tid: u32 = task?.file_name().to_string_lossy().parse()?;
                        let mask = affinity(tid)?;
                        ensure!(
                            cpus(&mask)?.is_subset(&server),
                            "SPDK thread {tid} escaped server budget: {mask}"
                        );
                        service_threads.push(json!({"tid":tid,"name":fs::read_to_string(format!("/proc/{tid}/comm"))?.trim(),"affinity":mask}));
                    }
                }
                write_json(
                    &dir.join("affinity.json"),
                    &json!({"postmaster":affinity(postmaster)?,"backend":affinity(backend as u32)?,"service_threads":service_threads}),
                )?;
                f.scan_geometry()?;
                for (wl, n) in [
                    ("point", 32768),
                    ("scan", 128),
                    ("insert", 3072),
                    ("update", 3072),
                ] {
                    let mut row = measure(&f, &dir, clients, cpu, wl, n)?;
                    row["backend"] = json!(label);
                    row["clients"] = json!(clients);
                    row["repetition"] = json!(repetition);
                    println!(
                        "{label} c{clients} #{repetition} {wl}: {} TPS",
                        row["transactions"]["tps"]
                    );
                    rows.push(row);
                }
                drop(db);
                f.restart_pg(&stop)?;
                let row=f.connect()?.query_one("WITH h AS (SELECT aid,sum(delta) AS b FROM pgbench_history GROUP BY aid) SELECT
                    (SELECT count(*) FROM bench_insert WHERE length(payload)=192)=3072 AND (SELECT count(*) FROM pgbench_history)=3072
                    AND count(*)=100000 AND bool_and(a.aid IS NOT NULL AND a.abalance=coalesce(h.b,0)),md5(string_agg(a.abalance::text,',' ORDER BY a.aid))
                    FROM pgbench_accounts a FULL JOIN h USING(aid)",&[])?;
                ensure!(row.get::<_, bool>(0), "restarted data did not reconcile");
                let hash: String = row.get(1);
                ensure!(
                    digest.get_or_insert(hash.clone()) == &hash,
                    "paired update digests differ"
                );
                f.finish(false)?;
                write_json(&out.join("rows.json"), &rows)?;
            }
        }
    }
    Ok(())
}
