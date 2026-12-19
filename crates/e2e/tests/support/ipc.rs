use std::{
    fs::{self, File},
    io,
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, atomic::AtomicBool},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use iceoryx2::{
    node::NodeBuilder,
    prelude::{CallbackProgression, PortFactory as _, SignalHandlingMode, ipc},
};
use pg_spd_protocol::{Fork, RelationId, StoreIdentity, client::Client as StorageClient, shm};
use pg_spd_service_file::{Server, ServerOptions, file_options, file_runtime, store_config};
use pg_spd_storage::{file::FileBackend, store::PageStore};
use postgres::{Client, error::SqlState};

use super::Cluster;

#[path = "../../../protocol/tests/support/mod.rs"]
mod support;

const CHILD_ROOT: &str = "PG_SPD_WAIT_TEST_SERVICE";
const CHILD_CLUSTER: &str = "PG_SPD_WAIT_TEST_CLUSTER";
const CHILD_REOPEN: &str = "PG_SPD_WAIT_TEST_REOPEN";
const CHILD_CLIENTS: &str = "PG_SPD_WAIT_TEST_CLIENTS";
const SPDK_SERVICE: &str = "PG_SPD_TEST_SPDK_SERVICE";

#[test]
fn service_child() -> Result<()> {
    let Some(root) = std::env::var_os(CHILD_ROOT) else {
        return Ok(());
    };
    let root = Path::new(&root);
    let identity: u64 = std::env::var(CHILD_CLUSTER)?.parse()?;
    let max_clients: usize = std::env::var(CHILD_CLIENTS)?.parse()?;
    file_runtime()?.block_on(async {
        let backend = FileBackend::open(root.join("store"), file_options())?;
        let store = if std::env::var_os(CHILD_REOPEN).is_some() {
            PageStore::open(backend, store_config(identity)).await?
        } else {
            PageStore::initialize(backend, store_config(identity)).await?
        };
        Server::bind(store, root.join("ipc"), ServerOptions { max_clients })?
            .run_async(Arc::new(AtomicBool::new(false)))
            .await
    })?;
    Ok(())
}

struct Service {
    child: Option<Child>,
    directory: support::TestDirectory,
    cluster_id: u64,
    max_clients: usize,
}

impl Service {
    fn new(cluster_id: u64) -> Result<Self> {
        Self::with_capacity(cluster_id, shm::DEFAULT_MAX_CLIENTS)
    }

    fn with_capacity(cluster_id: u64, max_clients: usize) -> Result<Self> {
        let directory = support::TestDirectory::new()?;
        support::private_dir(directory.path(), "store")?;
        let log = File::create(directory.path().join("service.log"))?;
        let mut service = Self {
            child: None,
            directory,
            cluster_id,
            max_clients,
        };
        service.start(log, false)?;
        Ok(service)
    }

    fn start(&mut self, log: File, reopen: bool) -> Result<()> {
        ensure!(self.child.is_none(), "service already running");
        let mut command = if let Some(binary) = std::env::var_os(SPDK_SERVICE) {
            let dir = self.directory.path().join("store");
            if !reopen {
                let init = Command::new(&binary)
                    .arg("init")
                    .arg(&dir)
                    .arg(self.cluster_id.to_string())
                    .output()?;
                ensure!(
                    init.status.success(),
                    "SPDK initialization failed: {}",
                    String::from_utf8_lossy(&init.stderr)
                );
            }
            let mut command = Command::new(binary);
            command
                .arg("serve")
                .arg(dir)
                .arg(self.directory.ipc())
                .arg(self.cluster_id.to_string())
                .arg("--max-clients")
                .arg(self.max_clients.to_string());
            command
        } else {
            let mut command = Command::new(std::env::current_exe()?);
            command
                .args(["--exact", "ipc_wait::service_child", "--nocapture"])
                .env(CHILD_ROOT, self.directory.path())
                .env(CHILD_CLUSTER, self.cluster_id.to_string())
                .env(CHILD_CLIENTS, self.max_clients.to_string());
            if reopen {
                command.env(CHILD_REOPEN, "1");
            }
            command
        };
        command
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log));
        self.child = Some(command.spawn()?);
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            ensure!(
                self.child
                    .as_mut()
                    .expect("service child")
                    .try_wait()?
                    .is_none(),
                "storage service exited: {}",
                fs::read_to_string(self.directory.path().join("service.log"))?
            );
            match StorageClient::connect(
                self.directory.ipc(),
                StoreIdentity {
                    cluster_id: self.cluster_id,
                    page_size: 8192,
                },
                u64::MAX,
                Duration::from_secs(1),
            ) {
                Ok(mut client) => {
                    client.ping()?;
                    return Ok(());
                }

                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) => {}
                Err(error) => return Err(error.into()),
            }
            ensure!(
                Instant::now() < deadline,
                "storage service readiness timeout"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn restart(&mut self) -> Result<()> {
        self.kill()?;
        self.start(
            File::create(self.directory.path().join("service.log"))?,
            true,
        )
    }

    fn finish(&mut self) -> Result<()> {
        if std::env::var_os(SPDK_SERVICE).is_none() {
            return self.kill();
        }
        let child = self.child.as_mut().context("missing SPDK service")?;
        signal(child.id(), libc::SIGTERM)?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = child.try_wait()? {
                ensure!(
                    status.success(),
                    "SPDK shutdown failed ({status}): {}",
                    fs::read_to_string(self.directory.path().join("service.log"))?
                );
                self.child = None;
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "SPDK shutdown timed out");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn directory(&self) -> Result<&str> {
        self.directory
            .ipc()
            .to_str()
            .context("non-UTF8 IPC directory")
    }

    fn pause(&self) -> Result<()> {
        let pid = self.child.as_ref().expect("service child").id();
        signal(pid, libc::SIGSTOP)?;
        wait_stopped(pid)
    }

    fn resume(&self) -> Result<()> {
        signal(
            self.child.as_ref().expect("service child").id(),
            libc::SIGCONT,
        )
    }

    fn kill(&mut self) -> Result<()> {
        if let Some(child) = self.child.as_mut() {
            if child.try_wait()?.is_none() {
                child.kill()?;
            }
            child.wait()?;
            self.child = None;
        }
        Ok(())
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Err(error) = self.kill() {
            eprintln!("IPC test service cleanup: {error:#}");
        }
    }
}

struct Postmaster<'a> {
    cluster: &'a Cluster,
    child: Child,
}

impl<'a> Postmaster<'a> {
    fn start(cluster: &'a Cluster) -> Result<Self> {
        let log = File::create(&cluster.log)?;
        let mut postmaster = Self {
            cluster,
            child: Command::new(cluster.bin.join("postgres"))
                .arg("-D")
                .arg(&cluster.data)
                .args([
                    "-c",
                    "io_method=sync",
                    "-c",
                    "shared_preload_libraries=pg_spd",
                ])
                .stdout(Stdio::from(log.try_clone()?))
                .stderr(Stdio::from(log))
                .spawn()?,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            ensure!(
                postmaster.child.try_wait()?.is_none(),
                "PostgreSQL exited: {}",
                fs::read_to_string(&cluster.log)?
            );
            if cluster.connect().is_ok() {
                return Ok(postmaster);
            }
            ensure!(Instant::now() < deadline, "PostgreSQL readiness timeout");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn kill(&mut self) -> Result<()> {
        self.child.kill()?;
        self.child.wait()?;
        Ok(())
    }
}

impl Drop for Postmaster<'_> {
    fn drop(&mut self) {
        let result = (|| -> Result<()> {
            if self.child.try_wait()?.is_none() {
                self.cluster.stop("immediate")?;
                self.child.wait()?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            eprintln!("IPC test postmaster cleanup: {error:#}");
        }
    }
}

fn signal(pid: u32, signal: libc::c_int) -> Result<()> {
    if unsafe { libc::kill(libc::pid_t::try_from(pid)?, signal) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

fn wait_stopped(pid: u32) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        if status.lines().any(|line| line.starts_with("State:\tT")) {
            return Ok(());
        }
        ensure!(Instant::now() < deadline, "process {pid} did not stop");
        thread::sleep(Duration::from_millis(5));
    }
}

fn wait_for_ipc(control: &mut Client, pid: i32) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let waiting: bool = control
            .query_one(
                "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Extension' AND wait_event = 'PgSpdIpc')",
                &[&pid],
            )?
            .get(0);
        if waiting {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "backend {pid} did not enter IPC wait"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn ping(client: &mut Client, directory: &str, timeout: i32) -> Result<()> {
    ensure!(
        client
            .query_one(
                "SELECT pg_spd_service_ping($1, $2)",
                &[&directory, &timeout]
            )?
            .get::<_, bool>(0),
        "ping did not succeed"
    );
    Ok(())
}

#[test]
fn postgres_waits_handle_notifications_interrupts_and_process_death() -> Result<()> {
    let cluster = Cluster::new()?;
    let mut postmaster = Postmaster::start(&cluster)?;
    let mut control = cluster.connect()?;
    control.batch_execute("CREATE EXTENSION pg_spd")?;
    let cluster_id: String = control
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )?
        .get(0);
    let mut service = Service::new(cluster_id.parse()?)?;
    let directory = service.directory()?.to_owned();
    let mut target = cluster.connect()?;
    let pid: i32 = target.query_one("SELECT pg_backend_pid()", &[])?.get(0);
    ping(&mut target, &directory, 5000)?;

    control.batch_execute("CREATE ROLE spd_ipc_unprivileged; SET ROLE spd_ipc_unprivileged")?;
    let error = control
        .query_one("SELECT pg_spd_service_ping($1)", &[&directory])
        .expect_err("unprivileged IPC access");
    ensure!(
        error
            .as_db_error()
            .context("SQL error")?
            .message()
            .contains("superuser")
    );
    control.batch_execute("RESET ROLE")?;

    service.pause()?;
    thread::scope(|scope| -> Result<()> {
        let task = scope.spawn(|| ping(&mut target, &directory, 5000));
        wait_for_ipc(&mut control, pid)?;
        service.resume()?;
        task.join().expect("query thread")?;
        Ok(())
    })?;

    service.pause()?;
    // Exceed the client-port limit to detect leaked loans/ports after PG ERROR unwinding.
    let epoll_descriptors = || -> Result<usize> {
        let mut count = 0;
        for entry in fs::read_dir(format!("/proc/{pid}/fd"))? {
            if fs::read_link(entry?.path())?.to_str() == Some("anon_inode:[eventpoll]") {
                count += 1;
            }
        }
        Ok(count)
    };
    let before = epoll_descriptors()?;
    for _ in 0..10 {
        thread::scope(|scope| -> Result<()> {
            let task = scope
                .spawn(|| target.query_one("SELECT pg_spd_service_ping($1, 5000)", &[&directory]));
            wait_for_ipc(&mut control, pid)?;
            ensure!(
                control
                    .query_one("SELECT pg_cancel_backend($1)", &[&pid])?
                    .get::<_, bool>(0),
                "cancel failed"
            );
            let error = task
                .join()
                .expect("query thread")
                .expect_err("query cancelled");
            ensure!(error.code() == Some(&SqlState::QUERY_CANCELED), "{error}");
            Ok(())
        })?;
        target.simple_query("SELECT 1")?;
    }
    ensure!(
        epoll_descriptors()? == before,
        "cancelled waits leaked epoll descriptors"
    );

    let started = Instant::now();
    let error = target
        .query_one("SELECT pg_spd_service_ping($1, 150)", &[&directory])
        .expect_err("completion deadline");
    ensure!(
        error
            .as_db_error()
            .context("SQL error")?
            .message()
            .contains("deadline"),
        "{error}"
    );
    ensure!(
        started.elapsed() < Duration::from_secs(3),
        "unbounded deadline"
    );
    target.batch_execute("SET statement_timeout = '150ms'")?;
    let error = target
        .query_one("SELECT pg_spd_service_ping($1, 5000)", &[&directory])
        .expect_err("statement timeout");
    ensure!(error.code() == Some(&SqlState::QUERY_CANCELED), "{error}");
    target.batch_execute("SET statement_timeout = 15000")?;
    service.resume()?;
    ping(&mut target, &directory, 5000)?;

    service.pause()?;
    thread::scope(|scope| -> Result<()> {
        let task =
            scope.spawn(|| target.query_one("SELECT pg_spd_service_ping($1, 5000)", &[&directory]));
        wait_for_ipc(&mut control, pid)?;
        let started = Instant::now();
        service.kill()?;
        let error = task
            .join()
            .expect("query thread")
            .expect_err("service died");
        ensure!(
            error
                .as_db_error()
                .context("SQL error")?
                .message()
                .contains("storage owner")
        );
        ensure!(
            started.elapsed() < Duration::from_secs(3),
            "service death was not detected"
        );
        Ok(())
    })?;
    target.simple_query("SELECT 1")?;
    drop(service);

    let mut service = Service::new(cluster_id.parse()?)?;
    let directory = service.directory()?.to_owned();
    ping(&mut target, &directory, 5000)?;
    service.pause()?;
    thread::scope(|scope| -> Result<()> {
        let task =
            scope.spawn(|| target.query_one("SELECT pg_spd_service_ping($1, 5000)", &[&directory]));
        wait_for_ipc(&mut control, pid)?;
        let started = Instant::now();
        postmaster.kill()?;
        let error = task
            .join()
            .expect("query thread")
            .expect_err("postmaster died");
        ensure!(
            error.is_closed(),
            "orphan backend remained connected: {error}"
        );
        ensure!(
            started.elapsed() < Duration::from_secs(3),
            "postmaster death was not detected"
        );
        Ok(())
    })?;
    drop(target);
    drop(control);
    service.kill()?;
    drop(service);
    drop(postmaster);
    cluster.start("sync", true)?;
    cluster.finish()
}

fn relation_id(client: &mut Client, name: &str) -> Result<RelationId> {
    let row = client.query_one(
        "SELECT reltablespace::bigint, (SELECT oid::bigint FROM pg_database WHERE datname = current_database()), pg_relation_filenode(oid)::bigint FROM pg_class WHERE oid = $1::text::regclass",
        &[&name],
    )?;
    Ok(RelationId {
        tablespace: u32::try_from(row.get::<_, i64>(0))?,
        database: u32::try_from(row.get::<_, i64>(1))?,
        relfilenumber: u32::try_from(row.get::<_, i64>(2))?,
        fork: Fork::Main,
    })
}

fn enable_service(cluster: &Cluster, client: &mut Client, service: &Service) -> Result<()> {
    let location = cluster.path().join("tablespace");
    let quoted: String = client
        .query_one(
            "SELECT quote_literal($1::text)",
            &[&location.to_str().context("tablespace path")?],
        )?
        .get(0);
    client.batch_execute(&format!("CREATE TABLESPACE spd_target LOCATION {quoted}"))?;
    let oid: String = client
        .query_one(
            "SELECT oid::text FROM pg_tablespace WHERE spcname = 'spd_target'",
            &[],
        )?
        .get(0);
    let directory: String = client
        .query_one("SELECT quote_literal($1::text)", &[&service.directory()?])?
        .get(0);
    for sql in [
        format!("ALTER SYSTEM SET pg_spd.tablespace_oid = '{oid}'"),
        format!("ALTER SYSTEM SET pg_spd.ipc_directory = {directory}"),
        "ALTER SYSTEM SET pg_spd.service = on".into(),
        "ALTER SYSTEM SET max_wal_senders = 0".into(),
        "ALTER SYSTEM SET pg_spd.service_timeout_ms = 3000".into(),
    ] {
        client.batch_execute(&sql)?;
    }
    Ok(())
}

struct StopPgOnDrop<'a>(&'a Cluster);

impl Drop for StopPgOnDrop<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.0.stop("immediate") {
            eprintln!("physical-truncation test cleanup: {error:#}");
        }
    }
}

fn service_cluster() -> Result<(Cluster, Service, u64)> {
    service_cluster_with_capacity(shm::DEFAULT_MAX_CLIENTS)
}

fn service_cluster_with_capacity(max_clients: usize) -> Result<(Cluster, Service, u64)> {
    let cluster = Cluster::new()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    client.batch_execute("CREATE EXTENSION pg_spd; CREATE EXTENSION injection_points")?;
    let cluster_id: String = client
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )?
        .get(0);
    let cluster_id = cluster_id.parse()?;
    let service = Service::with_capacity(cluster_id, max_clients)?;
    enable_service(&cluster, &mut client, &service)?;
    drop(client);
    cluster.restart("sync", true)?;
    Ok((cluster, service, cluster_id))
}

fn storage_client(service: &Service, cluster_id: u64) -> Result<StorageClient> {
    Ok(StorageClient::connect(
        service.directory()?,
        StoreIdentity {
            cluster_id,
            page_size: 8192,
        },
        u64::MAX,
        Duration::from_secs(3),
    )?)
}

fn registered_client_ids(service: &Service, backend_pid: i32) -> Result<Vec<u128>> {
    let node = NodeBuilder::new()
        .config(&shm::endpoint_config(service.directory.ipc())?)
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .map_err(io::Error::other)?;
    let name = "pg_spd/requests".try_into().map_err(io::Error::other)?;
    let factory = node
        .service_builder(&name)
        .request_response::<[u8], [u8]>()
        .request_user_header::<shm::RequestTarget>()
        .enable_safe_overflow_for_requests(false)
        .enable_safe_overflow_for_responses(false)
        .enable_fire_and_forget_requests(false)
        .max_servers(1)
        .max_clients(1)
        .max_active_requests_per_client(1)
        .max_loaned_requests(1)
        .max_response_buffer_size(1)
        .max_borrowed_responses_per_pending_response(1)
        .open()
        .map_err(io::Error::other)?;
    let mut clients = Vec::new();
    factory.dynamic_config().list_clients(|details| {
        clients.push((
            details.client_id.value(),
            details.node_id.pid::<ipc::Service>(),
        ));
        CallbackProgression::Continue
    });
    let mut ids = Vec::new();
    for (id, pid) in clients {
        if pid.map_err(io::Error::other)?.value() == backend_pid {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

#[test]
fn persistent_backend_clients_survive_transactions_and_release_on_exit() -> Result<()> {
    let (cluster, mut service, cluster_id) = service_cluster_with_capacity(16)?;
    let stop = StopPgOnDrop(&cluster);
    let mut setup = cluster.connect()?;
    setup.batch_execute("ALTER SYSTEM SET max_prepared_transactions = 4")?;
    drop(setup);
    cluster.restart("sync", true)?;
    let mut idle = Vec::new();
    for index in 0..9 {
        let mut client = cluster.connect()?;
        let pid: i32 = client.query_one("SELECT pg_backend_pid()", &[])?.get(0);
        ensure!(
            registered_client_ids(&service, pid)?.is_empty(),
            "ordinary SQL opened an external-storage client"
        );
        client.batch_execute(&format!(
            "CREATE TABLE persistent_{index}(id integer) TABLESPACE spd_target"
        ))?;
        let ids = registered_client_ids(&service, pid)?;
        ensure!(ids.len() == 1, "autocommit dropped its storage client");
        client.batch_execute(&format!(
            "BEGIN; CREATE TABLE aborted_persistent_{index}(id integer) TABLESPACE spd_target; ROLLBACK"
        ))?;
        ensure!(
            registered_client_ids(&service, pid)? == ids,
            "rollback replaced the storage client"
        );
        ensure!(
            client.batch_execute("SELECT 1/0").is_err(),
            "expected SQL error"
        );
        client.batch_execute(&format!(
            "CREATE TABLE subsequent_{index}(id integer) TABLESPACE spd_target"
        ))?;
        ensure!(
            registered_client_ids(&service, pid)? == ids,
            "a later transaction replaced the healthy storage client"
        );
        if index == 0 {
            client.batch_execute("BEGIN")?;
            client.batch_execute(
                "CREATE TABLE prepared_persistent(id integer) TABLESPACE spd_target",
            )?;
            client.batch_execute("PREPARE TRANSACTION 'persistent-client'")?;
            ensure!(
                registered_client_ids(&service, pid)? == ids,
                "PREPARE replaced the storage client"
            );
            client.batch_execute("COMMIT PREPARED 'persistent-client'")?;
            ensure!(
                registered_client_ids(&service, pid)? == ids,
                "COMMIT PREPARED replaced the storage client"
            );
        }
        idle.push((pid, ids[0], client));
    }
    storage_client(&service, cluster_id)?.ping()?;
    let (pid, id, client) = idle.remove(0);
    drop(client);
    let deadline = Instant::now() + Duration::from_secs(5);
    while registered_client_ids(&service, pid)?.contains(&id) {
        ensure!(
            Instant::now() < deadline,
            "backend exit retained its client slot"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let mut replacement = cluster.connect()?;
    replacement
        .batch_execute("CREATE TABLE replacement_persistent(id integer) TABLESPACE spd_target")?;
    let pid = replacement
        .query_one("SELECT pg_backend_pid()", &[])?
        .get(0);
    ensure!(
        registered_client_ids(&service, pid)?.len() == 1,
        "replacement backend could not acquire a client"
    );
    replacement.batch_execute("CHECKPOINT")?;
    drop(replacement);
    drop(idle);
    cluster.stop("fast")?;
    drop(stop);
    service.kill()?;
    cluster.finish()
}

#[test]
fn physical_vacuum_truncations_survive_restart_and_default_prefetch_recovery() -> Result<()> {
    let (cluster, mut service, cluster_id) = service_cluster()?;
    let stop = StopPgOnDrop(&cluster);
    let mut client = cluster.connect()?;
    client.batch_execute(
        "CREATE TABLE physical_truncate(id integer, payload text) TABLESPACE spd_target",
    )?;
    client.batch_execute(
        "INSERT INTO physical_truncate SELECT g, repeat('x', 1000) FROM generate_series(1, 160) g",
    )?;
    client.batch_execute(
        "CREATE TABLE prefetch_probe(id integer, payload text) TABLESPACE spd_target",
    )?;
    client.batch_execute(
        "INSERT INTO prefetch_probe SELECT g, repeat('x', 1000) FROM generate_series(1, 160) g",
    )?;
    let relation = relation_id(&mut client, "physical_truncate")?;
    let before = storage_client(&service, cluster_id)?.nblocks(relation)?;
    client.batch_execute("CHECKPOINT")?;
    // Keep this fork physically long so recovery can prefetch cold WAL references.
    client.batch_execute("DELETE FROM prefetch_probe WHERE id > 1")?;
    let mut previous = before;
    for remaining in [80, 8] {
        client.execute("DELETE FROM physical_truncate WHERE id > $1", &[&remaining])?;
        client.batch_execute(
            "VACUUM (TRUNCATE ON, INDEX_CLEANUP OFF, DISABLE_PAGE_SKIPPING ON) physical_truncate",
        ).with_context(|| format!("physical VACUUM failed:\n{}", fs::read_to_string(&cluster.log).unwrap_or_else(|error| error.to_string())))?;
        let blocks = storage_client(&service, cluster_id)?.nblocks(relation)?;
        ensure!(
            blocks > 0 && blocks < previous,
            "VACUUM did not physically shrink EOF: {previous} -> {blocks}"
        );
        previous = blocks;
    }
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 8 AND sum(id) = 36 FROM physical_truncate",
    )?;
    drop(client);
    cluster.stop("immediate")?;
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 8 AND sum(id) = 36 FROM physical_truncate",
    )?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 1 AND min(id) = 1 FROM prefetch_probe",
    )?;
    super::assert_sql(
        &mut client,
        "SELECT current_setting('recovery_prefetch') IN ('on', 'try')",
    )?;
    ensure!(
        storage_client(&service, cluster_id)?.nblocks(relation)? == previous,
        "redo regrew the durable EOF"
    );
    super::assert_sql(
        &mut client,
        "SELECT startup_calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'truncate'",
    )?;
    super::assert_sql(
        &mut client,
        "SELECT startup_calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'prefetch'",
    )?;
    client.batch_execute("CHECKPOINT")?;
    drop(client);
    cluster.stop("fast")?;
    drop(stop);
    service.kill()?;
    cluster.finish()
}

const TRUNCATE_POINT: &str = "pg-spd-service-truncate-before";

struct InjectionPause {
    control: Client,
    attached: bool,
    point: &'static str,
}

impl InjectionPause {
    fn new(cluster: &Cluster, point: &'static str) -> Result<Self> {
        let mut control = cluster.connect()?;
        control.query_one("SELECT injection_points_attach($1, 'wait')", &[&point])?;
        Ok(Self {
            control,
            attached: true,
            point,
        })
    }

    fn wait_for(&mut self, pid: i32) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if self.control.query_one(
                "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1 AND wait_event = $2)",
                &[&pid, &self.point],
            )?.get::<_, bool>(0) {
                return Ok(());
            }
            ensure!(
                Instant::now() < deadline,
                "backend did not reach {}",
                self.point
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn wake(&mut self) -> Result<()> {
        self.control
            .query_one("SELECT injection_points_wakeup($1)", &[&self.point])?;
        Ok(())
    }

    fn release(&mut self) -> Result<()> {
        if self.attached {
            self.control
                .query_one("SELECT injection_points_detach($1)", &[&self.point])?;
            self.attached = false;
        }
        self.wake()
    }
}

impl Drop for InjectionPause {
    fn drop(&mut self) {
        if self.attached
            && let Err(error) = self.release()
        {
            eprintln!("could not release {}: {error:#}", self.point);
        }
    }
}

const WORKER_POINT: &str = "pg-spd-worker-second-block";
const VERIFY_SCAN: &str = "SELECT count(*) = 2048 AND sum(id) = 2098176 AND bool_and(payload = repeat(md5(id::text), 8)) FROM worker_data";

fn worker_cluster() -> Result<(Service, Cluster, u64)> {
    let (cluster, service, id) = service_cluster_with_capacity(16)?;
    let mut db = cluster.connect()?;
    db.batch_execute(
        "CREATE TABLE worker_data(id int, payload text) TABLESPACE spd_target;
        INSERT INTO worker_data SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 2048) g;
        CHECKPOINT",
    )?;
    db.batch_execute("ALTER SYSTEM SET pg_spd.worker_reads = on")?;
    drop(db);
    cluster.restart("worker", true)?;
    Ok((service, cluster, id))
}

fn wait_for_sql(control: &mut Client, sql: &str, pid: i32) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !control.query_one(sql, &[&pid])?.get::<_, bool>(0) {
        if Instant::now() >= deadline {
            let state: String = control.query_one(
                "SELECT json_build_object('aio',(SELECT json_agg(a) FROM pg_aios a WHERE operation='smgr_readv'),
                 'event',(SELECT wait_event FROM pg_stat_activity WHERE pid=$1))::text", &[&pid])?.get(0);
            anyhow::bail!("backend {pid} did not reach: {sql}; {state}");
        }
        thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

#[test]
#[ignore = "requires worker-capable PG19 and injection points"]
fn worker_reads_progress_with_stopped_issuer() -> Result<()> {
    let (mut service, cluster, _) = worker_cluster()?;
    let mut issuer = cluster.connect()?;
    issuer.batch_execute("SET io_combine_limit = 1")?;
    let pid: i32 = issuer.query_one("SELECT pg_backend_pid()", &[])?.get(0);
    let mut waiter = cluster.connect()?;
    let other: i32 = waiter.query_one("SELECT pg_backend_pid()", &[])?.get(0);
    thread::scope(|scope| -> Result<()> {
        let mut pause = InjectionPause::new(&cluster, WORKER_POINT)?;
        let scan = scope.spawn(|| super::assert_sql(&mut issuer, VERIFY_SCAN));
        wait_for_sql(&mut pause.control,
            "SELECT EXISTS (SELECT FROM pg_aios WHERE pid=$1 AND operation='smgr_readv' AND off=8192 AND state='SUBMITTED')
             AND EXISTS (SELECT FROM pg_aios WHERE pid=$1 AND operation='smgr_readv' AND off>8192 AND state='COMPLETED_SHARED')", pid)?;
        let second = scope.spawn(|| {
            super::assert_sql(
                &mut waiter,
                "SELECT payload = repeat(md5(id::text), 8) FROM worker_data WHERE ctid='(1,1)'",
            )
        });
        wait_for_sql(
            &mut pause.control,
            "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE pid=$1 AND wait_event='AioIoCompletion')",
            other,
        )?;
        let pid = u32::try_from(pid)?;
        signal(pid, libc::SIGSTOP)?;
        struct Resume(u32);
        impl Drop for Resume {
            fn drop(&mut self) {
                signal(self.0, libc::SIGCONT).expect("resume issuer");
            }
        }
        let resume = Resume(pid);
        wait_stopped(pid)?;
        pause.release()?;
        second.join().expect("waiter thread")?;
        ensure!(!scan.is_finished(), "issuer resumed prematurely");
        drop(resume);
        scan.join().expect("issuer thread")
    })?;
    super::assert_sql(
        &mut issuer,
        "SELECT sum(calls) FILTER (WHERE operation='worker_readv') > 1 AND sum(calls) FILTER (WHERE operation='fd') = 0 FROM pg_spd_smgr_stats()",
    )?;
    drop((issuer, waiter));
    cluster.restart("worker", true)?;
    let mut db = cluster.connect()?;
    db.batch_execute("SET effective_io_concurrency=0")?;
    super::assert_sql(&mut db, VERIFY_SCAN)?;
    super::assert_sql(
        &mut db,
        "SELECT calls>0 FROM pg_spd_smgr_stats() WHERE operation='sync_readv'",
    )?;
    drop(db);
    cluster.finish()?;
    service.finish()
}

#[test]
#[ignore = "requires worker-capable PG19 and injection points"]
fn worker_reads_drain_on_cancel_and_fence_on_owner_loss() -> Result<()> {
    enum Failure {
        Cancel,
        Timeout,
        OwnerLoss,
    }
    let (mut service, cluster, _) = worker_cluster()?;
    for failure in [Failure::Cancel, Failure::Timeout, Failure::OwnerLoss] {
        let cancel = matches!(failure, Failure::Cancel);
        let mut issuer = cluster.connect()?;
        issuer.batch_execute("SET io_combine_limit=1")?;
        let pid: i32 = issuer.query_one("SELECT pg_backend_pid()", &[])?.get(0);
        thread::scope(|scope| -> Result<()> {
            let mut pause = InjectionPause::new(&cluster, WORKER_POINT)?;
            let scan = scope.spawn(|| issuer.query_one(VERIFY_SCAN, &[]));
            wait_for_sql(&mut pause.control,
                "SELECT EXISTS (SELECT FROM pg_aios WHERE pid=$1 AND operation='smgr_readv' AND off=8192 AND state='SUBMITTED')
                 AND EXISTS (SELECT FROM pg_stat_activity WHERE wait_event='pg-spd-worker-second-block')", pid)?;
            let worker: i32 = pause
                .control
                .query_one(
                    "SELECT pid FROM pg_stat_activity WHERE wait_event=$1",
                    &[&WORKER_POINT],
                )?
                .get(0);
            service.pause()?;
            pause.release()?;
            wait_for_ipc(&mut pause.control, worker)?;
            if cancel {
                pause
                    .control
                    .query_one("SELECT pg_cancel_backend($1)", &[&pid])?;
                service.resume()?;
            } else if matches!(failure, Failure::OwnerLoss) {
                service.kill()?;
            }
            let err = scan
                .join()
                .expect("scan thread")
                .expect_err("read unexpectedly succeeded");
            let expected = if cancel {
                SqlState::QUERY_CANCELED
            } else {
                SqlState::IO_ERROR
            };
            ensure!(err.code() == Some(&expected), "{err:?}");
            Ok(())
        })?;
        if cancel {
            super::assert_sql(&mut issuer, VERIFY_SCAN)?;
            drop(issuer);
            cluster.restart("worker", true)?;
        } else {
            if matches!(failure, Failure::Timeout) {
                service.resume()?;
            }
            let error = cluster
                .connect()?
                .query_one(VERIFY_SCAN, &[])
                .expect_err("missing shared fence");
            ensure!(
                error
                    .as_db_error()
                    .context("SQL error")?
                    .message()
                    .contains("fenced"),
                "{error:?}"
            );
            drop(issuer);
            cluster.stop("immediate")?;
            service.restart()?;
            cluster.start("worker", true)?;
        }
    }
    super::assert_sql(&mut cluster.connect()?, VERIFY_SCAN)?;
    cluster.finish()?;
    service.finish()
}

#[test]
#[ignore = "requires worker-capable PG19 and injection points"]
fn worker_read_errors_release_pins_and_preserve_checksums() -> Result<()> {
    let (mut service, cluster, id) = worker_cluster()?;
    let mut db = cluster.connect()?;
    let relation = relation_id(&mut db, "worker_data")?;
    db.batch_execute("SET io_combine_limit=1")?;
    db.query_one(
        "SELECT injection_points_attach($1,'error')",
        &[&WORKER_POINT],
    )?;
    let error = db
        .query_one(VERIFY_SCAN, &[])
        .expect_err("worker error ignored");
    ensure!(error.code() == Some(&SqlState::IO_ERROR), "{error:?}");
    db.query_one("SELECT injection_points_detach($1)", &[&WORKER_POINT])?;
    super::assert_sql(&mut db, VERIFY_SCAN)?;
    drop(db);

    cluster.stop("fast")?;
    let mut storage = storage_client(&service, id)?;
    let mut page = vec![0; 8192];
    storage.read_pages(relation, 0, &mut page)?;
    page[200] ^= 1;
    storage.write_pages(relation, 0, &page)?;
    cluster.start("worker", true)?;
    let mut db = cluster.connect()?;
    let error = db
        .query_one(VERIFY_SCAN, &[])
        .expect_err("checksum error ignored");
    ensure!(error.code() == Some(&SqlState::DATA_CORRUPTED), "{error:?}");
    page[200] ^= 1;
    storage.write_pages(relation, 0, &page)?;
    drop(storage);
    super::assert_sql(&mut db, VERIFY_SCAN)?;
    db.batch_execute("CHECKPOINT; INSERT INTO worker_data VALUES (3000, 'redo')")?;
    drop(db);
    cluster.stop("immediate")?;
    service.restart()?;
    cluster.start("worker", true)?;
    super::assert_sql(
        &mut cluster.connect()?,
        "SELECT count(*)=2049 AND count(*) FILTER (WHERE payload='redo')=1 FROM worker_data",
    )?;
    cluster.finish()?;
    service.finish()
}

#[test]
#[ignore = "requires matching checkpoint-sync hook and injection points"]
fn buffered_checkpoint_recovery_on_either_side_of_barrier() -> Result<()> {
    for synced in [false, true] {
        buffered_checkpoint_crash(synced)?;
    }
    Ok(())
}

fn buffered_checkpoint_crash(synced: bool) -> Result<()> {
    let (cluster, mut service, cluster_id) = service_cluster()?;
    let stop = StopPgOnDrop(&cluster);
    let mut client = cluster.connect()?;
    client.batch_execute("ALTER SYSTEM SET pg_spd.checkpoint_writes = on")?;
    client.batch_execute("ALTER SYSTEM SET restart_after_crash = off")?;
    drop(client);
    cluster.restart("sync", true)?;
    let mut client = cluster.connect()?;
    super::execute(
        &mut client,
        &[
            "CREATE TABLE buffered_recovery(id int) TABLESPACE spd_target",
            "INSERT INTO buffered_recovery VALUES (1)",
            "CHECKPOINT",
        ],
    )?;
    let relation = relation_id(&mut client, "buffered_recovery")?;
    let mut old_page = vec![0; 8192];
    storage_client(&service, cluster_id)?.read_pages(relation, 0, &mut old_page)?;
    let old_checkpoint: String = client
        .query_one(
            "SELECT checkpoint_lsn::text FROM pg_control_checkpoint()",
            &[],
        )?
        .get(0);
    let pid: i32 = client
        .query_one(
            "SELECT pid FROM pg_stat_activity WHERE backend_type='checkpointer'",
            &[],
        )?
        .get(0);
    client.batch_execute("UPDATE buffered_recovery SET id=2")?;
    let mut visible = vec![0; old_page.len()];
    thread::scope(|scope| -> Result<()> {
        let mut pause = InjectionPause::new(
            &cluster,
            if synced {
                "pg-spd-checkpoint-sync-after"
            } else {
                "pg-spd-checkpoint-sync-before"
            },
        )?;
        let checkpoint = scope.spawn(move || client.batch_execute("CHECKPOINT"));
        pause.wait_for(pid)?;
        storage_client(&service, cluster_id)?.read_pages(relation, 0, &mut visible)?;
        ensure!(
            visible != old_page,
            "checkpoint did not write the updated page before its barrier"
        );
        if synced {
            cluster.stop("immediate")?;
            pause.attached = false;
        } else {
            service.kill()?;
            pause.release()?;
        }
        ensure!(
            checkpoint.join().expect("checkpoint thread").is_err(),
            "interrupted checkpoint reported success"
        );
        Ok(())
    })?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while cluster.data.join("postmaster.pid").exists() {
        ensure!(
            Instant::now() < deadline,
            "failed checkpoint did not stop the cluster"
        );
        thread::sleep(Duration::from_millis(20));
    }
    if !synced {
        let log = fs::read_to_string(&cluster.log)?;
        ensure!(
            log.contains("PANIC:") && log.contains("checkpoint sync"),
            "missing checkpoint sync failure:\n{log}"
        );
    }
    let control = super::run(
        Command::new(cluster.bin.join("pg_controldata"))
            .env("LC_ALL", "C")
            .arg(&cluster.data),
    )?;
    let control = String::from_utf8(control.stdout)?;
    ensure!(
        control
            .lines()
            .find_map(|s| s.strip_prefix("Latest checkpoint location:"))
            .map(str::trim)
            == Some(old_checkpoint.as_str()),
        "failed checkpoint advanced pg_control"
    );
    service.restart()?;
    if synced {
        let mut reopened = vec![0; visible.len()];
        storage_client(&service, cluster_id)?.read_pages(relation, 0, &mut reopened)?;
        ensure!(
            reopened == visible,
            "completed barrier lost its page on reopen"
        );
    } else {
        // Model loss of one buffered overwrite, rather than relying on a
        // process crash to discard the surviving kernel page cache.
        storage_client(&service, cluster_id)?.write_pages(relation, 0, &old_page)?;
    }
    cluster.start("sync", true)?;
    let mut reader = cluster.connect()?;
    super::assert_sql(
        &mut reader,
        "SELECT count(*)=1 AND min(id)=2 FROM buffered_recovery",
    )?;
    reader.batch_execute("CHECKPOINT")?;
    drop(reader);
    cluster.stop("fast")?;
    drop(stop);
    service.kill()?;
    cluster.finish()
}

#[test]
fn critical_truncate_service_loss_panics_cleanly_and_recovers() -> Result<()> {
    let (cluster, mut service, cluster_id) = service_cluster()?;
    let stop = StopPgOnDrop(&cluster);
    let mut client = cluster.connect()?;
    client.batch_execute(
        "CREATE TABLE critical_truncate(id integer, payload text) TABLESPACE spd_target",
    )?;
    client.batch_execute(
        "INSERT INTO critical_truncate SELECT g, repeat('x', 1000) FROM generate_series(1, 160) g",
    )?;
    let relation = relation_id(&mut client, "critical_truncate")?;
    let before = storage_client(&service, cluster_id)?.nblocks(relation)?;
    client.batch_execute("CHECKPOINT")?;
    client.batch_execute("DELETE FROM critical_truncate WHERE id > 1")?;
    let pid: i32 = client.query_one("SELECT pg_backend_pid()", &[])?.get(0);
    thread::scope(|scope| -> Result<()> {
        let mut pause = InjectionPause::new(&cluster, TRUNCATE_POINT)?;
        // Warm the injection callback's own resources outside the critical section.
        let warm = scope.spawn(move || {
            let result = client.query_one("SELECT injection_points_run($1)", &[&TRUNCATE_POINT]);
            (client, result)
        });
        pause.wait_for(pid)?;
        pause.wake()?;
        let (mut client, result) = warm.join().expect("warmup thread");
        result?;
        let vacuum = scope.spawn(move || {
            client.batch_execute(
            "VACUUM (TRUNCATE ON, INDEX_CLEANUP OFF, DISABLE_PAGE_SKIPPING ON) critical_truncate",
        )
        });
        pause.wait_for(pid)?;
        service.restart()?;
        pause.release()?;
        ensure!(
            vacuum.join().expect("VACUUM thread").is_err(),
            "critical I/O adopted a replacement service"
        );
        Ok(())
    })?;
    cluster.stop("immediate")?;
    let log = fs::read_to_string(&cluster.log)?;
    ensure!(
        log.contains("PANIC:") && log.contains("storage owner"),
        "critical failure was not reported clearly:\n{log}"
    );
    ensure!(
        !log.contains("TRAP:") && !log.contains("failed Assert"),
        "critical error reporting allocated in a forbidden context:\n{log}"
    );
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 1 AND min(id) = 1 FROM critical_truncate",
    )?;
    ensure!(
        storage_client(&service, cluster_id)?.nblocks(relation)? < before,
        "redo did not finish failed truncation"
    );
    client.batch_execute("CHECKPOINT")?;
    drop(client);
    cluster.stop("fast")?;
    drop(stop);
    service.kill()?;
    cluster.finish()
}

#[test]
fn service_backed_relations_preserve_lifecycle_and_wal_recovery() -> Result<()> {
    let cluster = Cluster::new()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    client.batch_execute("CREATE EXTENSION pg_spd; CREATE EXTENSION injection_points; CREATE TABLE ordinary(id integer); INSERT INTO ordinary VALUES (7)")?;
    let cluster_id: String = client
        .query_one(
            "SELECT system_identifier::text FROM pg_control_system()",
            &[],
        )?
        .get(0);
    let mut service = Service::new(cluster_id.parse()?)?;
    client.batch_execute("ALTER SYSTEM SET pg_spd.profile_io_every = 1")?;
    enable_service(&cluster, &mut client, &service)?;
    drop(client);
    cluster.stop("fast")?;
    for (index, setting) in [
        "io_method=worker",
        "max_wal_senders=1",
        "fsync=off",
        "full_page_writes=off",
    ]
    .iter()
    .enumerate()
    {
        let log = cluster.path().join(format!("invalid-service-{index}.log"));
        let output = cluster.start_output(
            &format!("-c shared_preload_libraries=pg_spd -c {setting}"),
            &log,
        )?;
        ensure!(
            !output.status.success(),
            "unsafe setting {setting} was accepted"
        );
        ensure!(
            fs::read_to_string(log)?.contains("pg_spd service mode requires"),
            "unexpected startup failure"
        );
    }
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::execute(
        &mut client,
        &[
            "CREATE TABLE svc(id integer NOT NULL, payload text) TABLESPACE spd_target",
            "CREATE UNIQUE INDEX svc_idx ON svc(id) TABLESPACE spd_target",
            "INSERT INTO svc SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 1024) g",
            "UPDATE svc SET payload = 'updated' WHERE id <= 32",
            "BEGIN",
            "UPDATE svc SET payload = 'rollback' WHERE id <= 32",
            "ROLLBACK",
            "CREATE TABLE svc_toast(payload text) TABLESPACE spd_target",
            "INSERT INTO svc_toast SELECT string_agg(md5(g::text), '') FROM generate_series(1, 200) g",
            "VACUUM (FREEZE, ANALYZE) svc",
            "CHECKPOINT",
        ],
    )?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 1024 AND sum(id) = 524800 AND count(*) FILTER (WHERE payload = 'updated') = 32 FROM svc",
    )?;
    super::assert_sql(&mut client, "SELECT length(payload) = 6400 FROM svc_toast")?;
    client.batch_execute("CREATE TEMP TABLE service_temp(id integer) TABLESPACE spd_target; INSERT INTO service_temp VALUES (9)")?;
    let temp_path: String = client
        .query_one("SELECT pg_relation_filepath('service_temp')", &[])?
        .get(0);
    ensure!(
        cluster.data.join(temp_path).exists(),
        "temporary data did not bypass the service"
    );
    super::assert_sql(&mut client, "SELECT sum(id) = 9 FROM service_temp")?;
    client.batch_execute("DROP TABLE service_temp")?;
    super::assert_sql(
        &mut client,
        "SELECT checkpointer_calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'writev'",
    )?;
    let relation = relation_id(&mut client, "svc")?;
    let path: String = client
        .query_one("SELECT pg_relation_filepath('svc')", &[])?
        .get(0);
    ensure!(
        !cluster.data.join(path).exists(),
        "routed data was written through md"
    );
    {
        let mut storage = StorageClient::connect(
            service.directory()?,
            StoreIdentity {
                cluster_id: cluster_id.parse()?,
                page_size: 8192,
            },
            u64::MAX,
            Duration::from_secs(3),
        )?;
        ensure!(storage.nblocks(relation)? > 0, "external relation is empty");
        let mut page = vec![0; 8192];
        storage.read_pages(relation, 0, &mut page)?;
        ensure!(
            page.iter().any(|byte| *byte != 0),
            "external data is all zero"
        );
        for fork in [Fork::FreeSpaceMap, Fork::VisibilityMap] {
            ensure!(
                storage.exists(RelationId { fork, ..relation })?,
                "fork {fork:?} was not stored externally"
            );
        }
        client.batch_execute("BEGIN; CREATE TABLE aborted(id integer) TABLESPACE spd_target")?;
        let aborted = relation_id(&mut client, "aborted")?;
        client.batch_execute("INSERT INTO aborted VALUES (1); ROLLBACK")?;
        ensure!(!storage.exists(aborted)?, "aborted relation is still live");
    }

    for sql in [
        "CREATE UNLOGGED TABLE forbidden(id integer) TABLESPACE spd_target",
        "CREATE UNLOGGED TABLE forbidden AS SELECT 1 AS id",
        "ALTER TABLE svc SET UNLOGGED",
        "ALTER TABLE svc SET TABLESPACE pg_default",
        "REINDEX (TABLESPACE pg_default) TABLE svc",
        "CREATE DATABASE forbidden",
        "DROP DATABASE postgres",
        "ALTER DATABASE postgres SET TABLESPACE spd_target",
        "DROP TABLESPACE spd_target",
        "SELECT pg_backup_start('forbidden', true)",
        "SELECT pg_relation_size('svc')",
    ] {
        let error = client
            .batch_execute(sql)
            .expect_err("unsupported operation admitted");
        ensure!(
            error.code() == Some(&SqlState::FEATURE_NOT_SUPPORTED),
            "{sql}: {error}"
        );
    }
    let backup = Command::new(cluster.bin.join("pg_basebackup"))
        .arg("-D")
        .arg(cluster.path().join("unsupported-backup"))
        .arg("-h")
        .arg(cluster.path())
        .args([
            "-p",
            &super::PORT.to_string(),
            "-U",
            "spd_test",
            "--no-password",
        ])
        .output()?;
    ensure!(
        !backup.status.success(),
        "physical replication backup was admitted"
    );
    ensure!(
        String::from_utf8_lossy(&backup.stderr).contains("max_wal_senders"),
        "unexpected backup failure"
    );

    drop(client);
    cluster.stop("fast")?;
    {
        let mut storage = StorageClient::connect(
            service.directory()?,
            StoreIdentity {
                cluster_id: cluster_id.parse()?,
                page_size: 8192,
            },
            u64::MAX,
            Duration::from_secs(3),
        )?;
        let mut original = vec![0; 8192];
        storage.read_pages(relation, 0, &mut original)?;
        let mut corrupt = original.clone();
        corrupt[200] ^= 1;
        storage.write_pages(relation, 0, &corrupt)?;
        cluster.start("sync", true)?;
        let mut reader = cluster.connect()?;
        reader.batch_execute("SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off")?;
        let error = reader
            .query_one("SELECT sum(length(payload)) FROM svc", &[])
            .expect_err("corrupt service page was accepted");
        ensure!(error.code() == Some(&SqlState::DATA_CORRUPTED), "{error}");
        storage.write_pages(relation, 0, &original)?;
        super::assert_sql(&mut reader, "SELECT count(*) = 1024 FROM svc")?;
        drop(reader);
    }
    cluster.stop("fast")?;
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 1024 AND count(*) FILTER (WHERE payload = 'updated') = 32 FROM svc",
    )?;
    super::assert_sql(&mut client, "SELECT length(payload) = 6400 FROM svc_toast")?;
    client.batch_execute("SET enable_seqscan = off")?;
    super::assert_sql(&mut client, "SELECT id = 512 FROM svc WHERE id = 512")?;
    client.batch_execute("SET enable_seqscan = on")?;
    super::assert_sql(
        &mut client,
        "SELECT calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'sync_readv'",
    )?;
    super::assert_sql(
        &mut client,
        "SELECT calls = 0 FROM pg_spd_smgr_stats() WHERE operation = 'fd'",
    )?;

    service.pause()?;
    let mut control = cluster.connect()?;
    let pid: i32 = client.query_one("SELECT pg_backend_pid()", &[])?.get(0);
    thread::scope(|scope| -> Result<()> {
        let task = scope.spawn(|| client.query_one("SELECT count(*) FROM svc", &[]));
        wait_for_ipc(&mut control, pid)?;
        control.query_one("SELECT pg_cancel_backend($1)", &[&pid])?;
        thread::sleep(Duration::from_millis(150));
        ensure!(
            !task.is_finished(),
            "smgr cancelled before draining the request"
        );
        service.resume()?;
        let error = task
            .join()
            .expect("query thread")
            .expect_err("query cancelled");
        ensure!(error.code() == Some(&SqlState::QUERY_CANCELED), "{error}");
        Ok(())
    })?;
    super::assert_sql(&mut client, "SELECT count(*) = 1024 FROM svc")?;
    drop(control);

    super::execute(
        &mut client,
        &[
            "BEGIN",
            "TRUNCATE svc",
            "ROLLBACK",
            "CHECKPOINT",
            "INSERT INTO svc VALUES (5000, 'WAL recovery')",
            "CREATE TABLE replay_drop(id integer) TABLESPACE spd_target",
            "INSERT INTO replay_drop VALUES (1)",
            "DROP TABLE replay_drop",
            "CREATE TABLE truncate_recover(id integer) TABLESPACE spd_target",
            "INSERT INTO truncate_recover VALUES (1)",
            "TRUNCATE truncate_recover",
            "INSERT INTO truncate_recover VALUES (2)",
        ],
    )?;
    drop(client);
    cluster.stop("immediate")?;
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 1025 AND count(*) FILTER (WHERE id = 5000 AND payload = 'WAL recovery') = 1 FROM svc",
    )?;
    super::assert_sql(&mut client, "SELECT to_regclass('replay_drop') IS NULL")?;
    super::assert_sql(
        &mut client,
        "SELECT count(*) = 1 AND min(id) = 2 FROM truncate_recover",
    )?;
    super::assert_sql(
        &mut client,
        "SELECT sum(startup_calls) > 0 FROM pg_spd_smgr_stats()",
    )?;
    client.batch_execute("CHECKPOINT")?;

    service.restart()?;
    let error = client
        .query_one("SELECT count(*) FROM svc", &[])
        .expect_err("replacement service was accepted");
    ensure!(
        error
            .as_db_error()
            .context("SQL error")?
            .message()
            .contains("original IPC storage owner stopped"),
        "{error}"
    );
    let mut other = cluster.connect()?;
    let error = other
        .query_one("SELECT count(*) FROM svc", &[])
        .expect_err("shared fence was bypassed");
    ensure!(
        error
            .as_db_error()
            .context("SQL error")?
            .message()
            .contains("fenced"),
        "{error}"
    );
    super::assert_sql(&mut other, "SELECT sum(id) = 7 FROM ordinary")?;
    drop(other);
    drop(client);
    cluster.stop("immediate")?;
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(&mut client, "SELECT count(*) = 1025 FROM svc")?;
    client.batch_execute("CREATE TABLE failure_drop(id integer) TABLESPACE spd_target")?;
    let failure_drop = relation_id(&mut client, "failure_drop")?;
    client.batch_execute("INSERT INTO failure_drop VALUES (1)")?;
    client.batch_execute("CHECKPOINT")?;
    service.pause()?;
    // Post-commit unlink failure must warn and fence, not turn COMMIT into ERROR.
    client.batch_execute("DROP TABLE failure_drop")?;
    super::assert_sql(&mut client, "SELECT to_regclass('failure_drop') IS NULL")?;
    let error = client
        .query_one("SELECT count(*) FROM svc", &[])
        .expect_err("unlink failure did not fence storage");
    ensure!(
        error
            .as_db_error()
            .context("SQL error")?
            .message()
            .contains("fenced"),
        "{error}"
    );
    service.resume()?;
    drop(client);
    cluster.stop("immediate")?;
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(&mut client, "SELECT count(*) = 1025 FROM svc")?;
    super::assert_sql(&mut client, "SELECT to_regclass('failure_drop') IS NULL")?;
    {
        let mut storage = StorageClient::connect(
            service.directory()?,
            StoreIdentity {
                cluster_id: cluster_id.parse()?,
                page_size: 8192,
            },
            u64::MAX,
            Duration::from_secs(3),
        )?;
        ensure!(
            !storage.exists(failure_drop)?,
            "WAL did not finish failed post-commit deletion"
        );
    }
    client.batch_execute("CREATE TABLE error_drop(id integer) TABLESPACE spd_target")?;
    let error_drop = relation_id(&mut client, "error_drop")?;
    client.batch_execute("CHECKPOINT")?;
    client
        .batch_execute("SELECT injection_points_attach('pg-spd-service-unlink-before', 'error')")?;
    // A native PG ERROR must unwind resources before PgTryBuilder downgrades cleanup.
    client.batch_execute("DROP TABLE error_drop")?;
    client.batch_execute("SELECT injection_points_detach('pg-spd-service-unlink-before')")?;
    super::assert_sql(&mut client, "SELECT to_regclass('error_drop') IS NULL")?;
    let error = client
        .query_one("SELECT count(*) FROM svc", &[])
        .expect_err("native unlink error did not fence storage");
    ensure!(
        error
            .as_db_error()
            .context("SQL error")?
            .message()
            .contains("fenced"),
        "{error}"
    );
    drop(client);
    cluster.stop("immediate")?;
    service.restart()?;
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    super::assert_sql(&mut client, "SELECT count(*) = 1025 FROM svc")?;
    {
        let mut storage = StorageClient::connect(
            service.directory()?,
            StoreIdentity {
                cluster_id: cluster_id.parse()?,
                page_size: 8192,
            },
            u64::MAX,
            Duration::from_secs(3),
        )?;
        ensure!(
            !storage.exists(error_drop)?,
            "WAL did not finish deletion after native PG ERROR"
        );
    }
    client.batch_execute("DROP TABLE svc, svc_toast, truncate_recover; CHECKPOINT")?;
    drop(client);
    cluster.stop("fast")?;
    service.finish()?;
    cluster.finish()
}
