use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use iceoryx2::{
    node::Node,
    prelude::{CallbackProgression, ipc},
};
use pg_spd_protocol::shm;
use postgres::{Client, Config, NoTls, SimpleQueryMessage};
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::{
    Mode, Options, SCAN_SQL, Workload, process,
    results::{ScanGeometry, write_json},
};

#[cfg(test)]
pub(super) fn pinned(command: &Command, cpu: u32) -> Command {
    let mut pinned = Command::new("taskset");
    pinned
        .args(["-c", &cpu.to_string()])
        .arg(command.get_program())
        .args(command.get_args());
    pinned
}

pub struct Fixture {
    root: Option<TempDir>,
    ipc: Option<TempDir>,
    bin: PathBuf,
    output: PathBuf,
    postgres: Option<Child>,
    service: Option<Child>,
    pub mode: Mode,
    workload: Workload,
    profile_io_every: u32,
    pub trace_reads: bool,
    pub growth_reads: bool,
    pub scoped_growth_sync: bool,
    pub capture_requests: bool,
    pub ocf_wt: bool,
    #[cfg(test)]
    pub ocf_cache_mib: Option<u32>,
    pub service_clients: usize,
    #[cfg(test)]
    pub worker_reads: bool,
    #[cfg(test)]
    pub track_io_timing: bool,
    #[cfg(test)]
    pub direct_data: bool,
    #[cfg(test)]
    pub postgres_cpu: Option<u32>,
    #[cfg(test)]
    pub service_cpu: Option<u32>,
    #[cfg(test)]
    pub spdk_depth: Option<pg_spd_service_file::ReactorDepth>,
    #[cfg(test)]
    pub ipc_mode: pg_spd_service_file::ReactorIpc,
}

impl Fixture {
    pub fn new(options: &Options, output: &Path, bin: &Path, mode: Mode) -> Result<Self> {
        let root = tempfile::Builder::new()
            .prefix("bench.")
            .tempdir_in(&options.work_root)?;
        ensure!(
            root.path().as_os_str().as_bytes().len() < 70,
            "work root is too long for private IPC/socket paths"
        );
        let ipc = options
            .ipc_root
            .as_ref()
            .map(|root| {
                tempfile::Builder::new()
                    .prefix("spd-bench.")
                    .tempdir_in(root)
            })
            .transpose()?;
        let fixture = Self {
            root: Some(root),
            ipc,
            bin: bin.to_owned(),
            output: output.to_owned(),
            postgres: None,
            service: None,
            mode,
            workload: options.workload,
            profile_io_every: options.profile_io_every,
            trace_reads: false,
            growth_reads: false,
            scoped_growth_sync: false,
            capture_requests: false,
            ocf_wt: false,
            #[cfg(test)]
            ocf_cache_mib: None,
            service_clients: pg_spd_protocol::shm::DEFAULT_MAX_CLIENTS,
            #[cfg(test)]
            worker_reads: false,
            #[cfg(test)]
            track_io_timing: false,
            #[cfg(test)]
            direct_data: false,
            #[cfg(test)]
            postgres_cpu: None,
            #[cfg(test)]
            service_cpu: None,
            #[cfg(test)]
            spdk_depth: None,
            #[cfg(test)]
            ipc_mode: pg_spd_service_file::ReactorIpc::Threaded,
        };
        for name in ["socket", "tablespace", "store"] {
            let path = fixture.path().join(name);
            fs::create_dir(&path)?;
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
        let ipc = fixture.ipc_path();
        ensure!(
            ipc.as_os_str().as_bytes().len() < 70,
            "IPC root is too long"
        );
        if fixture.ipc.is_none() {
            fs::create_dir(&ipc)?;
        }
        fs::set_permissions(ipc, fs::Permissions::from_mode(0o700))?;
        Ok(fixture)
    }

    pub fn path(&self) -> &Path {
        self.root.as_ref().expect("owned fixture").path()
    }

    pub fn ipc_path(&self) -> PathBuf {
        match &self.ipc {
            Some(ipc) => ipc.path().to_owned(),
            None => self.path().join("ipc"),
        }
    }

    pub fn provision_cluster(
        &mut self,
        options: &Options,
        stop: &AtomicBool,
        checkpoint_writes: bool,
        store_mib: Option<u32>,
    ) -> Result<Client> {
        process::run(
            Command::new(self.bin.join("initdb"))
                .arg("-D")
                .arg(self.path().join("data"))
                .args([
                    "-U",
                    "spd_bench",
                    "--auth-local=trust",
                    "--auth-host=reject",
                    "--encoding=UTF8",
                    "--locale=C",
                    "--data-checksums",
                ]),
            &self.output,
            "initdb",
            Duration::from_secs(60),
            stop,
        )?;
        let mut config = OpenOptions::new()
            .append(true)
            .open(self.path().join("data/postgresql.conf"))?;
        writeln!(
            config,
            "\n\
            listen_addresses = ''\n\
            unix_socket_directories = {}\n\
            port = 54339\n\
            io_method = 'sync'\n\
            shared_buffers = '{}MB'\n\
            work_mem = '1MB'\n\
            maintenance_work_mem = '16MB'\n\
            max_connections = 12\n\
            max_parallel_workers_per_gather = 0\n\
            autovacuum = off\n\
            fsync = on\n\
            full_page_writes = on\n\
            synchronous_commit = on\n\
            wal_level = replica\n\
            max_wal_senders = 0\n\
            checkpoint_timeout = '30s'\n\
            max_wal_size = '256MB'\n\
            log_checkpoints = on\n\
            shared_preload_libraries = {}\n",
            quote(self.path().join("socket").to_str().context("socket path")?),
            options.shared_buffers_mib,
            quote(if self.mode == Mode::Md { "" } else { "pg_spd" })
        )?;
        if let Some(pages) = options.scan_combine_pages {
            writeln!(config, "io_combine_limit = {pages}")?;
        }
        #[cfg(test)]
        if self.track_io_timing {
            writeln!(config, "track_io_timing = on\ntrack_wal_io_timing = on")?;
        }
        #[cfg(test)]
        if self.mode == Mode::Md && self.worker_reads {
            writeln!(config, "io_method = 'worker'")?;
        }
        #[cfg(test)]
        if self.direct_data {
            ensure!(
                self.mode == Mode::Md,
                "direct data control requires native md"
            );
            writeln!(config, "debug_io_direct = 'data'")?;
        }
        drop(config);
        self.start_pg(stop)?;
        let mut client = self.connect()?;
        if self.mode != Mode::Md {
            client.batch_execute("CREATE EXTENSION pg_spd")?;
        }
        let tablespace: String = client
            .query_one(
                "SELECT quote_literal($1::text)",
                &[&self
                    .path()
                    .join("tablespace")
                    .to_str()
                    .context("tablespace path")?],
            )?
            .get(0);
        client.batch_execute(&format!(
            "CREATE TABLESPACE bench_target LOCATION {tablespace}"
        ))?;
        if self.mode == Mode::MdAdapter || self.mode.service() {
            let oid: String = client
                .query_one(
                    "SELECT oid::text FROM pg_tablespace WHERE spcname = 'bench_target'",
                    &[],
                )?
                .get(0);
            client.batch_execute(&format!("ALTER SYSTEM SET pg_spd.tablespace_oid = '{oid}'"))?;
            if self.mode.service() {
                let identity: String = client
                    .query_one(
                        "SELECT system_identifier::text FROM pg_control_system()",
                        &[],
                    )?
                    .get(0);
                self.start_service(options, &identity, store_mib, stop)?;
                client.query_one(
                    "SELECT pg_spd_service_ping($1)",
                    &[&self.ipc_path().to_str().context("IPC path")?],
                )?;
                let directory: String = client
                    .query_one(
                        "SELECT quote_literal($1::text)",
                        &[&self.ipc_path().to_str().context("IPC path")?],
                    )?
                    .get(0);
                client.batch_execute("ALTER SYSTEM SET pg_spd.service = on")?;
                #[cfg(test)]
                if self.worker_reads {
                    client.batch_execute("ALTER SYSTEM SET io_method='worker'")?;
                    client.batch_execute("ALTER SYSTEM SET pg_spd.worker_reads=on")?;
                }
                if checkpoint_writes {
                    client.batch_execute("ALTER SYSTEM SET pg_spd.checkpoint_writes = on")?;
                }
                if options.profile_io_every > 0 {
                    client.batch_execute(&format!(
                        "ALTER SYSTEM SET pg_spd.profile_io_every = {}",
                        options.profile_io_every
                    ))?;
                }
                client.batch_execute(&format!(
                    "ALTER SYSTEM SET pg_spd.ipc_directory = {directory}"
                ))?;
            }
            drop(client);
            self.stop_pg()?;
            self.start_pg(stop)?;
        }
        let mut client = self.connect()?;
        let settings: Vec<Value> = client
            .query(
                "SELECT name, setting, unit, source FROM pg_settings ORDER BY name",
                &[],
            )?
            .iter()
            .map(|row| {
                json!({
                    "name": row.get::<_, String>(0), "setting": row.get::<_, String>(1),
                    "unit": row.get::<_, Option<String>>(2), "source": row.get::<_, String>(3),
                })
            })
            .collect();
        write_json(&self.output.join("settings.json"), &settings)?;
        Ok(client)
    }

    pub fn provision(&mut self, options: &Options, stop: &AtomicBool) -> Result<()> {
        self.provision_pgbench(options, stop, false, None)
    }

    pub fn provision_pgbench(
        &mut self,
        options: &Options,
        stop: &AtomicBool,
        checkpoint_writes: bool,
        store_mib: Option<u32>,
    ) -> Result<()> {
        let mut client = self.provision_cluster(options, stop, checkpoint_writes, store_mib)?;
        process::run(
            self.pgbench("postgres").args([
                "-i",
                "-s",
                &options.scale.to_string(),
                "-I",
                "tgp",
                "--tablespace=bench_target",
                "--index-tablespace=bench_target",
            ]),
            &self.output,
            "load",
            Duration::from_secs(120),
            stop,
        )?;
        for sql in [
            "VACUUM (ANALYZE) pgbench_accounts",
            "VACUUM (ANALYZE) pgbench_branches",
            "VACUUM (ANALYZE) pgbench_tellers",
            "VACUUM (ANALYZE) pgbench_history",
            "CHECKPOINT",
        ] {
            client.batch_execute(sql)?;
        }
        drop(client);
        self.verify(options.scale)?;
        if options.scan_restart_before_warmup {
            self.restart_pg(stop)?;
        }
        Ok(())
    }

    pub fn restart_pg(&mut self, stop: &AtomicBool) -> Result<()> {
        self.stop_pg()?;
        self.start_pg(stop)
    }

    pub fn connect(&self) -> Result<Client> {
        Ok(Config::new()
            .host_path(self.path().join("socket"))
            .port(54339)
            .user("spd_bench")
            .dbname("postgres")
            .connect_timeout(Duration::from_secs(2))
            .options("-c statement_timeout=30000 -c lock_timeout=10000")
            .connect(NoTls)?)
    }

    pub fn pgbench(&self, dbname: &str) -> Command {
        let mut command = Command::new(self.bin.join("pgbench"));
        command.arg("-h").arg(self.path().join("socket")).args([
            "-p",
            "54339",
            "-U",
            "spd_bench",
            "-d",
            dbname,
        ]);
        command
    }

    pub fn process_ids(&self) -> Result<(u32, Option<u32>)> {
        Ok((
            self.postgres
                .as_ref()
                .context("PostgreSQL is not running")?
                .id(),
            self.service.as_ref().map(Child::id),
        ))
    }

    pub fn signal_profile(&self, start: bool) -> Result<()> {
        ensure!(
            self.profile_io_every > 0 && self.mode.service(),
            "service profiling is disabled"
        );
        let pid = self
            .service
            .as_ref()
            .context("service is not running")?
            .id();
        ensure!(
            unsafe {
                libc::kill(
                    pid as i32,
                    if start { libc::SIGUSR1 } else { libc::SIGUSR2 },
                )
            } == 0,
            "service profiling signal: {}",
            std::io::Error::last_os_error()
        );
        Ok(())
    }

    fn start_pg(&mut self, stop: &AtomicBool) -> Result<()> {
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.output.join("postgres.log"))?;
        let mut command = Command::new(self.bin.join("postgres"));
        #[cfg(test)]
        if let Some(cpu) = self.postgres_cpu {
            command = pinned(&command, cpu);
        }
        self.postgres = Some(
            command
                .arg("-D")
                .arg(self.path().join("data"))
                .env("LC_ALL", "C")
                .env_remove("PGOPTIONS")
                .stdin(Stdio::null())
                .stdout(Stdio::from(log.try_clone()?))
                .stderr(Stdio::from(log))
                .spawn()?,
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            ensure!(!stop.load(Ordering::Relaxed), "benchmark interrupted");
            ensure!(
                self.postgres
                    .as_mut()
                    .expect("postgres child")
                    .try_wait()?
                    .is_none(),
                "PostgreSQL exited; see postgres.log"
            );
            match self.connect() {
                Ok(_) => return Ok(()),
                Err(error) => ensure!(
                    Instant::now() < deadline,
                    "PostgreSQL readiness timeout: {error:#}"
                ),
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn start_service(
        &mut self,
        options: &Options,
        identity: &str,
        store_mib: Option<u32>,
        stop: &AtomicBool,
    ) -> Result<()> {
        let capacity = store_mib.map(|mib| ["--store-mib".to_owned(), mib.to_string()]);
        process::run(
            Command::new(&options.service)
                .arg("init")
                .arg(self.path().join("store"))
                .arg(identity)
                .args(capacity.iter().flatten()),
            &self.output,
            "service-init",
            Duration::from_secs(30),
            stop,
        )?;
        let log = File::create(self.output.join("service.log"))?;
        let mut command = Command::new(&options.service);
        #[cfg(test)]
        if let Some(cpu) = self.service_cpu {
            command = pinned(&command, cpu);
        }
        command
            .arg("serve")
            .arg(self.path().join("store"))
            .arg(self.ipc_path())
            .arg(identity)
            .args(capacity.iter().flatten())
            .arg("--max-clients")
            .arg(self.service_clients.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log));
        if self.growth_reads {
            command.arg("--growth-reads");
        }
        if self.ocf_wt {
            command.arg("--ocf-wt");
        }
        #[cfg(test)]
        if let Some(mib) = self.ocf_cache_mib {
            command.arg("--ocf-cache-mib").arg(mib.to_string());
        }
        #[cfg(test)]
        match self.ipc_mode {
            pg_spd_service_file::ReactorIpc::Threaded => (),
            pg_spd_service_file::ReactorIpc::Poll => {
                command.arg("--poll-ipc");
            }
            pg_spd_service_file::ReactorIpc::PollYield => {
                command.arg("--poll-ipc-yield");
            }
        }
        #[cfg(test)]
        let expected_depth = self.spdk_depth.map(|mode| {
            let (flag, name, depth) = match mode {
                pg_spd_service_file::ReactorDepth::Reads(n) => ("--read-depth", "read_depth", n),
                pg_spd_service_file::ReactorDepth::Pages(n) => ("--io-depth", "io_depth", n),
                pg_spd_service_file::ReactorDepth::QueuedWrites => {
                    command.arg("--queue-writes");
                    return "write_queue_depth=4)".to_owned();
                }
            };
            command.arg(flag).arg(depth.to_string());
            format!("{name}={depth})")
        });
        if self.scoped_growth_sync {
            command.arg("--scoped-growth-sync");
        }
        if options.profile_io_every > 0 {
            command
                .arg("--profile-every")
                .arg(options.profile_io_every.to_string())
                .arg("--profile-output")
                .arg(self.output.join("service-profile.json"));
            if self.trace_reads {
                command.arg("--trace-reads");
            }
            if self.capture_requests {
                command
                    .arg("--capture-requests")
                    .arg(self.output.join("replay-input.json"));
            }
        }
        self.service = Some(command.spawn()?);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            ensure!(!stop.load(Ordering::Relaxed), "benchmark interrupted");
            ensure!(
                self.service
                    .as_mut()
                    .expect("service child")
                    .try_wait()?
                    .is_none(),
                "service exited; see service.log"
            );
            let log = fs::read_to_string(self.output.join("service.log"))?;
            if let Some((service, _ready)) = log
                .lines()
                .find_map(|s| s.split_once(": shared-memory service ready "))
            {
                let expected = if self.mode == Mode::SpdkService {
                    "pg_spd_service_spdk"
                } else {
                    "pg_spd_service_file"
                };
                ensure!(
                    service == expected,
                    "expected {expected}, but {service} reported ready"
                );
                #[cfg(test)]
                if let Some(depth) = expected_depth {
                    ensure!(
                        _ready.ends_with(&depth),
                        "service did not confirm {depth}: {_ready}"
                    );
                }
                #[cfg(test)]
                if self.ipc_mode != pg_spd_service_file::ReactorIpc::Threaded {
                    ensure!(
                        _ready.contains("poll_ipc=true,")
                            && _ready.contains("yield_idle=true,")
                                == (self.ipc_mode == pg_spd_service_file::ReactorIpc::PollYield),
                        "service did not confirm IPC polling mode: {_ready}"
                    );
                }
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "service readiness timeout");
            thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn snapshot(&self) -> Result<Value> {
        let mut client = self.connect()?;
        let mut snapshot = serde_json::Map::new();
        for (key, query) in [
            (
                "database",
                "SELECT row_to_json(s)::text FROM pg_stat_database s WHERE datname=current_database()",
            ),
            ("wal", "SELECT row_to_json(s)::text FROM pg_stat_wal s"),
            (
                "checkpointer",
                "SELECT row_to_json(s)::text FROM pg_stat_checkpointer s",
            ),
            ("io", "SELECT json_agg(s)::text FROM pg_stat_io s"),
        ] {
            let raw: String = client.query_one(query, &[])?.get(0);
            snapshot.insert(key.into(), serde_json::from_str(&raw)?);
        }
        let smgr = if self.mode == Mode::Md {
            json!({"value": null, "reason": "extension not loaded in md baseline"})
        } else {
            let raw: String = client
                .query_one("SELECT json_agg(s)::text FROM pg_spd_smgr_stats() s", &[])?
                .get(0);
            serde_json::from_str(&raw)?
        };
        snapshot.insert("smgr".into(), smgr);
        if self.mode.service() && self.profile_io_every > 0 {
            let raw: String = client
                .query_one("SELECT json_agg(s)::text FROM pg_spd_io_profile() s", &[])?
                .get(0);
            snapshot.insert("io_profile".into(), serde_json::from_str(&raw)?);
        }
        Ok(Value::Object(snapshot))
    }

    pub fn scan_geometry(&self) -> Result<ScanGeometry> {
        let (geometry, shared_bytes) = self.scan_plan()?;
        ensure!(
            geometry.heap_bytes() > shared_bytes,
            "scan heap must exceed shared_buffers"
        );
        Ok(geometry)
    }

    pub fn scan_plan(&self) -> Result<(ScanGeometry, u64)> {
        let mut client = self.connect()?;
        // pg_relation_size walks md files and is intentionally unsupported in service mode.
        // VACUUM (ANALYZE) just recorded relpages; no workload changes the heap.
        let row = client.query_one(
            "SELECT relpages, current_setting('block_size')::int, \
             pg_size_bytes(current_setting('shared_buffers')) \
             FROM pg_class WHERE oid = 'pgbench_accounts'::regclass",
            &[],
        )?;
        let geometry = ScanGeometry {
            heap_pages: row.try_get::<_, i32>(0)?.try_into()?,
            block_bytes: row.try_get::<_, i32>(1)?.try_into()?,
        };
        let shared_bytes: u64 = row.try_get::<_, i64>(2)?.try_into()?;
        let messages = client.simple_query(&format!("EXPLAIN (FORMAT JSON) {SCAN_SQL}"))?;
        let raw = messages
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .context("missing scan plan")?;
        let plan: Value = serde_json::from_str(raw)?;
        write_json(
            &self.output.join("scan-plan.json"),
            &json!({
                "plan": plan, "heap_pages_after_vacuum": geometry.heap_pages,
                "block_bytes": geometry.block_bytes, "shared_buffer_bytes": shared_bytes,
            }),
        )?;
        let root = &plan[0]["Plan"];
        let child = &root["Plans"][0];
        ensure!(
            root["Node Type"] == "Aggregate"
                && child["Node Type"] == "Seq Scan"
                && child["Relation Name"] == "pgbench_accounts"
                && child["Parallel Aware"] == false,
            "expected a serial aggregate over a sequential scan of pgbench_accounts; see scan-plan.json"
        );
        Ok((geometry, shared_bytes))
    }

    pub fn verify(&self, scale: u32) -> Result<()> {
        let mut client = self.connect()?;
        let accounts = 100_000 * i64::from(scale);
        let valid: bool = client
            .query_one(
                "SELECT count(*)=$1 AND sum(aid)=$2 AND sum(abalance)=0 FROM pgbench_accounts",
                &[&accounts, &(accounts * (accounts + 1) / 2)],
            )?
            .get(0);
        ensure!(valid, "pgbench account contents changed or are incomplete");
        let rows = client.query(
            "SELECT c.relname, c.reltablespace = t.oid, pg_relation_filepath(c.oid) \
             FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace \
             CROSS JOIN pg_tablespace t WHERE n.nspname='public' AND t.spcname='bench_target' \
             AND c.relname LIKE 'pgbench_%' AND c.relkind IN ('r','i')",
            &[],
        )?;
        ensure!(
            rows.len() == 7,
            "expected four pgbench tables and three primary keys"
        );
        for row in rows {
            let name: String = row.get(0);
            ensure!(row.get::<_, bool>(1), "{name} not in target tablespace");
            let path: String = row.get(2);
            ensure!(
                self.path().join("data").join(path).try_exists()? != self.mode.service(),
                "{name} has unexpected md file placement"
            );
        }
        if self.mode == Mode::MdAdapter || self.mode.service() {
            let reads: i64 = client
                .query_one(
                    "SELECT sum(calls)::bigint FROM pg_spd_smgr_stats() WHERE operation IN ('readv','startreadv')",
                    &[],
                )?
                .get(0);
            ensure!(reads > 0, "no routed read callbacks observed");
        }
        Ok(())
    }

    fn stop_pg(&mut self) -> Result<()> {
        if let Some(child) = self.postgres.as_mut() {
            if child.try_wait()?.is_none() {
                // Post-restart verification can dirty hint bits that the shutdown checkpoint must write.
                let mut control = process::spawn(
                    Command::new(self.bin.join("pg_ctl"))
                        .arg("-D")
                        .arg(self.root.as_ref().expect("fixture").path().join("data"))
                        .args(["-m", "fast", "-w", "-t", "60", "stop"]),
                    &self.output,
                    "stop",
                )?;
                let result = process::wait(&mut control, Duration::from_secs(65));
                if result.is_err() && control.try_wait()?.is_none() {
                    control.kill()?;
                    control.wait()?;
                }
                ensure!(result?.success(), "pg_ctl stop failed; see stop.stderr");
            }
            let status = process::wait(child, Duration::from_secs(5))?;
            self.postgres = None;
            ensure!(status.success(), "PostgreSQL shutdown failed: {status}");
        }
        Ok(())
    }

    pub fn finish(&mut self, preserve: bool) -> Result<Option<PathBuf>> {
        self.stop_pg()?;
        if let Some(child) = self.service.as_mut() {
            if child.try_wait()?.is_none() {
                // This child exclusively owns this fixture's store and namespace.
                ensure!(
                    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) } == 0,
                    "service SIGTERM: {}",
                    std::io::Error::last_os_error()
                );
            }
            let status = process::wait(child, Duration::from_secs(10))?;
            self.service = None;
            ensure!(status.success(), "service shutdown failed: {status}");
        }
        if !preserve && self.mode.service() && self.profile_io_every > 0 {
            let report: Value =
                serde_json::from_slice(&fs::read(self.output.join("service-profile.json"))?)?;
            ensure!(
                report["status"] == "ok" && report["started"] == true && report["stopped"] == true,
                "service profile window/output is incomplete"
            );
            if self.workload == Workload::SeqScan {
                ensure!(
                    report["reads"]["requests"].as_u64().context(
                        "missing service read admissions; use a matching service binary"
                    )? > 0,
                    "no reads admitted during profiled scan"
                );
            }
        }
        if self.mode.service() {
            let ipc_directory = self.ipc_path();
            shm::cleanup_endpoint(&ipc_directory)?;
            let config = shm::endpoint_config(&ipc_directory)?;
            let mut occupied = false;
            Node::<ipc::Service>::list(&config, |_| {
                occupied = true;
                CallbackProgression::Stop
            })
            .map_err(std::io::Error::other)?;
            ensure!(!occupied, "private IPC namespace still occupied");
            // All owned children and clients are gone; this namespace cannot have live users.
            unsafe { iceoryx2::testing::remove_global_mgmt_segment::<ipc::Service>(&config) }
                .map_err(std::io::Error::other)?;
        }
        let root = self.root.take().expect("owned fixture");
        if preserve {
            if let Some(ipc) = self.ipc.take() {
                eprintln!("retained private IPC directory: {}", ipc.keep().display());
            }
            Ok(Some(root.keep()))
        } else {
            if let Some(ipc) = self.ipc.take() {
                ipc.close()?;
            }
            root.close()?;
            Ok(None)
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.root.is_some()
            && let Err(error) = self.finish(true)
        {
            let root = self.root.take().map(TempDir::keep);
            let ipc = self.ipc.take().map(TempDir::keep);
            eprintln!(
                "benchmark cleanup failed: {error:#}; retained fixture: {root:?}; IPC: {ipc:?}"
            );
        }
    }
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}
