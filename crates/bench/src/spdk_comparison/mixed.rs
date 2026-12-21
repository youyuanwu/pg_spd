use super::*;
use std::collections::BTreeMap;

const POINT: &str =
    "\\set aid random(1, 100000)\nSELECT abalance FROM pgbench_accounts WHERE aid = :aid;";
const UPDATE: &str = r"\set aid random(1, 100000)
\set tid random(1, 10)
\set delta random(-5000, 5000)
BEGIN;
UPDATE pgbench_accounts SET abalance = abalance + :delta WHERE aid = :aid;
SELECT abalance FROM pgbench_accounts WHERE aid = :aid;
INSERT INTO pgbench_history (tid,bid,aid,delta,mtime) VALUES (:tid,1,:aid,:delta,CURRENT_TIMESTAMP);
END;";
const INSERT: &str = "INSERT INTO bench_insert VALUES (:client_id, repeat('x',192));";

#[derive(Clone, Copy)]
pub(super) struct Schedule {
    period: u32,
    // All other slots run a point lookup.
    slots: &'static [(u32, &'static str, &'static str)],
}

pub(super) fn schedule(name: &str) -> Option<Schedule> {
    let (period, slots): (_, &'static [_]) = match name {
        "scan-only" => (1, &[(0, "scan", SCAN_SQL)]),
        "point-scan" => (128, &[(0, "scan", SCAN_SQL)]),
        "point-update" => (16, &[(0, "update", UPDATE)]),
        "oltp" => (8, &[(0, "update", UPDATE), (4, "insert", INSERT)]),
        _ => return None,
    };
    Some(Schedule { period, slots })
}

impl Schedule {
    pub(super) fn script(self, clients: u32) -> String {
        if self.period == 1 {
            return SCAN_SQL.into();
        }
        // Stagger expensive operations. Random script selection would assign
        // different transactions to clients as their completion order changes.
        let mut script = format!(
            "\\set step :step + 1\n\\set slot (:step + :client_id * {}) % {}\n",
            self.period / clients,
            self.period
        );
        for (i, (slot, _, sql)) in self.slots.iter().enumerate() {
            let branch = if i == 0 { "if" } else { "elif" };
            script.push_str(&format!("\\{branch} :slot = {slot}\n{sql}\n"));
        }
        format!("{script}\\else\n{POINT}\n\\endif\n")
    }

    pub(super) fn results(
        self,
        dir: &Path,
        clients: u32,
        count: u32,
    ) -> Result<(Transactions, Value)> {
        ensure!(
            count.is_multiple_of(clients * self.period),
            "incomplete mix cycle"
        );
        let mut sequences = vec![0; clients as usize];
        let mut spans = Vec::new();
        let tx = results::transactions_observed(dir, |client, ordinal, end, latency| {
            let last = sequences
                .get_mut(client as usize)
                .context("unexpected client ID")?;
            ensure!(
                ordinal == *last + 1,
                "missing or duplicate transaction for client {client}"
            );
            *last = ordinal;
            let slot = (ordinal + client * (self.period / clients)) % self.period;
            let class = self
                .slots
                .iter()
                .find(|s| s.0 == slot)
                .map_or("point", |s| s.1);
            spans.push((
                end.checked_sub(latency).context("invalid start time")?,
                end,
                client,
                class,
            ));
            Ok(())
        })?;
        ensure!(
            sequences.iter().all(|&n| n == count / clients),
            "unbalanced client counts"
        );
        spans.sort_unstable();
        let mut latest = BTreeMap::new();
        let mut samples = BTreeMap::<_, Vec<f64>>::new();
        let mut overlaps = 0;
        for (start, end, client, class) in spans {
            if latest.iter().any(|(&other, &(finish, peer))| {
                peer != client && finish > start && (self.period == 1 || other != class)
            }) {
                overlaps += 1;
            }
            latest
                .entry(class)
                .and_modify(|v| {
                    if end > v.0 {
                        *v = (end, client);
                    }
                })
                .or_insert((end, client));
            samples
                .entry(class)
                .or_default()
                .push((end - start) as f64 / 1000.);
        }
        ensure!(
            clients == 1 || overlaps > 0,
            "no concurrent transaction overlap"
        );
        let mut classes = json!({});
        for (class, mut latencies) in samples {
            let [p50, p95, p99] = results::percentiles_ms(&mut latencies)?;
            classes[class] =
                json!({"count":latencies.len(),"p50_ms":p50,"p95_ms":p95,"p99_ms":p99});
        }
        Ok((tx, json!({"latency":classes,"overlapping_starts":overlaps})))
    }
}

// Sample only tagged pgbench backends in the diagnostic pass. Exclude the
// first and last partial intervals rather than charging a PID's lifetime.
pub(super) struct BackendSamples {
    name: String,
    next: Instant,
    snapshots: BTreeMap<i32, (SchedulerStats, SchedulerStats)>,
}

impl BackendSamples {
    pub(super) fn new(workload: &str) -> Self {
        Self {
            name: format!("spd-timed-{workload}"),
            next: Instant::now() + Duration::from_millis(40),
            snapshots: BTreeMap::new(),
        }
    }

    pub(super) fn observe(&mut self, db: &mut postgres::Client) -> Result<()> {
        if Instant::now() < self.next {
            return Ok(());
        }
        self.next = Instant::now() + Duration::from_millis(100);
        for row in db.query(
            "SELECT pid FROM pg_stat_activity WHERE datname=current_database()
             AND backend_type='client backend' AND application_name=$1",
            &[&self.name],
        )? {
            let pid: i32 = row.try_get(0)?;
            let path = PathBuf::from(format!("/proc/{pid}/schedstat"));
            let sample = match SchedulerStats::read(&path) {
                Ok(sample) => sample,
                Err(e)
                    if e.downcast_ref::<std::io::Error>().is_some_and(|e| {
                        matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ESRCH))
                    }) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            };
            self.snapshots.entry(pid).or_insert((sample, sample)).1 = sample;
        }
        Ok(())
    }

    pub(super) fn finish(self, clients: u32) -> Result<Value> {
        ensure!(
            self.snapshots.len() == clients as usize,
            "incomplete pgbench PID sample"
        );
        let mut deltas = json!({});
        for (pid, (first, last)) in self.snapshots {
            ensure!(
                last.runtime_ns > first.runtime_ns,
                "no CPU interval for {pid}"
            );
            deltas[pid.to_string()] = last.delta(&first)?;
        }
        Ok(deltas)
    }
}

pub(super) fn compare(profile: bool) -> Result<()> {
    let (server, cpu) = cpu_budget()?;
    ensure!(
        server.len() == 2 && server.contains(&0),
        "need CPU 0 and one PG CPU"
    );
    let work = path_var("PG_SPD_BENCH_WORK")?;
    preflight(&work, 512 << 20)?;
    let out = PathBuf::from(env::var_os("PG_SPD_BENCH_OUTPUT").context("set PG_SPD_BENCH_OUTPUT")?);
    fs::create_dir(&out)?;
    let out = out.canonicalize()?;
    let service = path_var("PG_SPD_BENCH_TEST_SERVICE")?;
    let mut builds = Vec::new();
    let mut arms = Vec::new();
    let hash = |path: &Path| -> Result<String> {
        let text = process::text(Command::new("sha256sum").arg(path))?;
        Ok(text
            .split_whitespace()
            .next()
            .context("missing hash")?
            .to_owned())
    };
    for (label, var, mode) in [
        ("vanilla", "PG_SPD_BENCH_TEST_UPSTREAM_PG_CONFIG", Mode::Md),
        (
            "adaptive",
            "PG_SPD_BENCH_TEST_CONTROL_PG_CONFIG",
            Mode::SpdkService,
        ),
        ("solo", "PG_SPD_BENCH_TEST_PG_CONFIG", Mode::SpdkService),
    ] {
        let config = path_var(var)?;
        let pg = |arg: &str| process::text(Command::new(&config).arg(arg));
        let bin = PathBuf::from(pg("--bindir")?);
        let mut build = json!({"backend":label,"pg_config":config,"postgres":hash(&bin.join("postgres"))?,
            "configure":pg("--configure")?,"version":pg("--version")?,"cc":pg("--cc")?,"cflags":pg("--cflags")?});
        if mode.service() {
            build["extension"] = json!(hash(&PathBuf::from(pg("--pkglibdir")?).join("pg_spd.so"))?);
        }
        builds.push(build);
        arms.push((label, mode, bin));
    }
    for key in ["version", "cc", "cflags"] {
        ensure!(
            builds.iter().all(|b| b[key] == builds[0][key]),
            "PG build mismatch: {key}"
        );
    }
    ensure!(
        builds[0]["postgres"] != builds[1]["postgres"]
            && builds[1]["postgres"] == builds[2]["postgres"]
            && builds[1]["extension"] != builds[2]["extension"],
        "expected upstream and two distinct extensions on identical patched PG"
    );
    write_json(
        &out.join("builds.json"),
        &json!({"builds":builds,"service":service,"service_hash":hash(&service)?,
        "server_cpus":server,"client_cpu":cpu,"cpu_topology":process::text(Command::new("lscpu").arg("-e=CPU,CORE,SOCKET,NODE"))?}),
    )?;
    let stop = AtomicBool::new(false);
    let mut rows = Vec::new();
    for repetition in 1..=if profile { 1 } else { 3 } {
        for clients in [1, 2, 4, 8] {
            let mut digest = None;
            for (label, mode, bin) in &arms {
                let dir = out.join(format!("{repetition}-{clients}-{label}"));
                fs::create_dir(&dir)?;
                let mut opts = Cli::try_parse_from([
                    "pg_spd_bench",
                    "--modes",
                    mode.name(),
                    "--workload",
                    "seq-scan",
                    "--scan-buffers-mib",
                    "8",
                    "--scan-combine-pages",
                    "16",
                ])?
                .resolve()?;
                opts.work_root.clone_from(&work);
                opts.ipc_root = Some("/dev/shm".into());
                opts.service.clone_from(&service);
                opts.profile_io_every = u32::from(profile && mode.service());
                let mut f = Fixture::new(&opts, &dir, bin, *mode)?;
                f.ocf_wt = mode.service();
                f.track_io_timing = profile;
                let (geometry, _) = prepare_scan(&mut f, &opts, &server, &dir, &stop)?;
                f.connect()?.batch_execute("CREATE TABLE bench_insert(client_id int NOT NULL, payload text NOT NULL) TABLESPACE bench_target")?;
                if profile && mode.service() {
                    f.signal_profile(true)?;
                }
                for spec in [
                    ("scan-only", 128, 2),
                    ("point-scan", 16384, 128),
                    ("point-update", 16384, 0),
                    ("oltp", 8192, 0),
                ] {
                    let mut row = measure(
                        &f,
                        &dir,
                        clients,
                        cpu,
                        spec,
                        (spec.0 == "scan-only").then_some(&geometry),
                    )?;
                    row["backend"] = json!(label);
                    row["clients"] = json!(clients);
                    row["repetition"] = json!(repetition);
                    row["profile_io_every"] = json!(opts.profile_io_every);
                    println!(
                        "#{repetition} {label} c{clients} {}: {} TPS",
                        spec.0, row["transactions"]["tps"]
                    );
                    rows.push(row);
                }
                if profile && mode.service() {
                    f.signal_profile(false)?;
                }
                f.restart_pg(&stop)?;
                let hash = reconcile(&f, 1024, 2048)?;
                ensure!(
                    digest.get_or_insert(hash.clone()) == &hash,
                    "mixed update digest mismatch"
                );
                f.finish(false)?;
                write_json(&out.join("rows.json"), &rows)?;
            }
        }
        arms.rotate_left(1);
    }
    Ok(())
}

#[test]
fn staggered_oltp_attributes_latency_by_client_and_rejects_gaps() -> Result<()> {
    let dir = tempfile::tempdir()?;
    fs::write(
        dir.path().join("pgbench.stdout"),
        "number of transactions actually processed: 16/16\nnumber of failed transactions: 0\ntps = 42\n",
    )?;
    let mut log = String::new();
    for n in 1..=8 {
        for id in 0..2 {
            let latency = match (id, n) {
                (0, 4) | (1, 8) => 2000,
                (1, 4) | (0, 8) => 3000,
                _ => 1000,
            };
            log.push_str(&format!(
                "{id} {n} {latency} 0 1 {}\n",
                n * 10000 + latency + id
            ));
        }
    }
    let path = dir.path().join("transactions.1");
    fs::write(&path, &log)?;
    let mix = schedule("oltp").unwrap();
    let (_, classes) = mix.results(dir.path(), 2, 16)?;
    assert_eq!(classes["latency"]["point"]["count"], 12);
    assert_eq!(classes["latency"]["insert"]["p99_ms"], 2.0);
    assert_eq!(classes["latency"]["update"]["p99_ms"], 3.0);
    assert_eq!(classes["overlapping_starts"], 2);
    fs::write(path, log.replace("1 8 2000", "1 7 2000"))?;
    assert!(mix.results(dir.path(), 2, 16).is_err());
    Ok(())
}
