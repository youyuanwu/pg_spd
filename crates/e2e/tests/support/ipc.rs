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
use pg_spd_io::{Server, ServerOptions, file_options, file_runtime, store_config};
use pg_spd_protocol::{StoreIdentity, client::Client as StorageClient};
use pg_spd_storage::{file::FileBackend, store::PageStore};
use postgres::{Client, error::SqlState};

use super::Cluster;

#[path = "../../../protocol/tests/support/mod.rs"]
mod support;

const CHILD_ROOT: &str = "PG_SPD_WAIT_TEST_SERVICE";
const CHILD_CLUSTER: &str = "PG_SPD_WAIT_TEST_CLUSTER";

#[test]
fn service_child() -> Result<()> {
    let Some(root) = std::env::var_os(CHILD_ROOT) else {
        return Ok(());
    };
    let root = Path::new(&root);
    let identity: u64 = std::env::var(CHILD_CLUSTER)?.parse()?;
    file_runtime()?.block_on(async {
        let backend = FileBackend::open(root.join("store"), file_options())?;
        let store = PageStore::initialize(backend, store_config(identity)).await?;
        Server::bind(store, root.join("ipc"), ServerOptions::default())?
            .run_async(Arc::new(AtomicBool::new(false)))
            .await
    })?;
    Ok(())
}

struct Service {
    child: Option<Child>,
    directory: support::TestDirectory,
}

impl Service {
    fn new(cluster_id: u64) -> Result<Self> {
        let directory = support::TestDirectory::new()?;
        support::private_dir(directory.path(), "store")?;
        let log = File::create(directory.path().join("service.log"))?;
        let mut service = Self {
            child: Some(
                Command::new(std::env::current_exe()?)
                    .args(["--exact", "ipc_wait::service_child", "--nocapture"])
                    .env(CHILD_ROOT, directory.path())
                    .env(CHILD_CLUSTER, cluster_id.to_string())
                    .stdout(Stdio::from(log.try_clone()?))
                    .stderr(Stdio::from(log))
                    .spawn()?,
            ),
            directory,
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            ensure!(
                service
                    .child
                    .as_mut()
                    .expect("service child")
                    .try_wait()?
                    .is_none(),
                "storage service exited: {}",
                fs::read_to_string(service.directory.path().join("service.log"))?
            );
            match StorageClient::connect(
                service.directory.ipc(),
                StoreIdentity {
                    cluster_id,
                    page_size: 8192,
                },
                u64::MAX,
                Duration::from_secs(1),
            ) {
                Ok(mut client) => {
                    client.ping()?;
                    return Ok(service);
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

    fn directory(&self) -> Result<&str> {
        self.directory
            .ipc()
            .to_str()
            .context("non-UTF8 IPC directory")
    }

    fn pause(&self) -> Result<()> {
        let pid = self.child.as_ref().expect("service child").id();
        signal(pid, libc::SIGSTOP)?;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
            if status.lines().any(|line| line.starts_with("State:\tT")) {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "service did not stop");
            thread::sleep(Duration::from_millis(5));
        }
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
