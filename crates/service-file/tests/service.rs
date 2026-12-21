use std::{
    env,
    fs::{self, File},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use futures_executor::block_on;
use iceoryx2::{
    node::{Node, NodeBuilder, NodeState},
    prelude::{CallbackProgression, FileName, SemanticString, SignalHandlingMode, ipc},
};
use iceoryx2_cal::{
    monitoring::{Monitoring, MonitoringBuilder, MonitoringCleaner},
    named_concept::{NamedConceptBuilder, NamedConceptConfiguration, NamedConceptMgmt},
};
use pg_spd_protocol::{
    Fork, Header, MAX_HEADER_BYTES, MAX_MESSAGE_BYTES, MAX_PAYLOAD_BYTES, Operation, OperationMode,
    RelationId, StoreIdentity, client::Client, decode_message, encode_message, shm,
};
use pg_spd_service_file::{Server, ServerOptions, file_options, store_config};
use pg_spd_storage::{file::FileBackend, store::PageStore};
use support::TestDirectory;

type IpcMonitoring = <ipc::Service as iceoryx2::service::Service>::Monitoring;

struct HeldCleaner(Option<<IpcMonitoring as Monitoring>::Cleaner>);

impl Drop for HeldCleaner {
    fn drop(&mut self) {
        if let Some(cleaner) = self.0.take() {
            cleaner.relinquish();
        }
    }
}

struct PausedProcess(u32);

impl PausedProcess {
    fn new(pid: u32) -> io::Result<Self> {
        if unsafe { libc::kill(pid as libc::pid_t, libc::SIGSTOP) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(pid))
    }
}

impl Drop for PausedProcess {
    fn drop(&mut self) {
        if unsafe { libc::kill(self.0 as libc::pid_t, libc::SIGCONT) } != 0 {
            eprintln!("test process resume: {}", io::Error::last_os_error());
        }
    }
}

const PAGE: usize = 8192;
const IDENTITY: StoreIdentity = StoreIdentity {
    cluster_id: 12345,
    page_size: PAGE as u32,
};
const MAIN: RelationId = RelationId {
    tablespace: 8000,
    database: 100,
    relfilenumber: 200,
    fork: Fork::Main,
};
const OTHER: RelationId = RelationId {
    relfilenumber: 201,
    ..MAIN
};
const TIMEOUT: Duration = Duration::from_secs(3);

#[test]
fn cli_capacity_rejects_reconfiguration_before_serving() -> io::Result<()> {
    let store = support::private_tempdir()?;
    let binary = env!("CARGO_BIN_EXE_pg_spd_service_file");
    for invalid in ["0", "513"] {
        let output = Command::new(binary)
            .arg("init")
            .arg(store.path())
            .args(["12345", "--store-mib", invalid])
            .output()?;
        assert!(!output.status.success());
        assert_eq!(fs::read_dir(store.path())?.count(), 0);
    }
    let init = Command::new(binary)
        .arg("init")
        .arg(store.path())
        .args(["12345", "--store-mib", "2"])
        .output()?;
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let rejected = Command::new(binary)
        .arg("serve")
        .arg(store.path())
        .arg(store.path().join("format/ipc"))
        .args(["12345", "--store-mib", "1"])
        .output()?;
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("configuration differs"));
    Ok(())
}

struct Service {
    binary: PathBuf,
    child: Option<Child>,
    ipc: PathBuf,
    store: PathBuf,
    directory: TestDirectory,
    max_clients: usize,
}

struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Service {
    fn new() -> io::Result<Self> {
        Self::with_capacity(shm::DEFAULT_MAX_CLIENTS)
    }

    fn with_capacity(max_clients: usize) -> io::Result<Self> {
        Self::with_binary(
            max_clients,
            0,
            Path::new(env!("CARGO_BIN_EXE_pg_spd_service_file")),
        )
    }

    fn with_binary(max_clients: usize, profile_every: u32, binary: &Path) -> io::Result<Self> {
        Self::with_args(max_clients, profile_every, binary, &[])
    }

    fn with_args(
        max_clients: usize,
        profile_every: u32,
        binary: &Path,
        args: &[&str],
    ) -> io::Result<Self> {
        let directory = TestDirectory::new()?;
        let ipc = directory.ipc().to_path_buf();
        let store = support::private_dir(directory.path(), "store")?;
        let initialized = Command::new(binary)
            .arg("init")
            .arg(&store)
            .arg(IDENTITY.cluster_id.to_string())
            .output()?;
        if !initialized.status.success() {
            return Err(io::Error::other(
                String::from_utf8_lossy(&initialized.stderr).into_owned(),
            ));
        }
        let mut service = Self {
            binary: binary.to_owned(),
            child: None,
            ipc,
            store,
            directory,
            max_clients,
        };
        service.start_with(profile_every, |command| {
            command.args(args);
        })?;
        Ok(service)
    }

    fn start(&mut self, profile_every: u32) -> io::Result<()> {
        self.start_with(profile_every, |_| {})
    }

    fn start_with(
        &mut self,
        profile_every: u32,
        configure: impl FnOnce(&mut Command),
    ) -> io::Result<()> {
        assert!(self.child.is_none());
        let log = File::create(self.directory.path().join("service.log"))?;
        let mut command = Command::new(&self.binary);
        #[cfg(feature = "telemetry")]
        for (name, _) in env::vars_os() {
            if name.as_encoded_bytes().starts_with(b"OTEL_") {
                command.env_remove(name);
            }
        }
        command
            .arg("serve")
            .arg(&self.store)
            .arg(&self.ipc)
            .arg(IDENTITY.cluster_id.to_string());
        configure(&mut command);
        if profile_every != 0 {
            command
                .arg("--profile-every")
                .arg(profile_every.to_string())
                .arg("--profile-output")
                .arg(self.directory.path().join("profile.json"));
        }
        self.child = Some(
            command
                .arg("--max-clients")
                .arg(self.max_clients.to_string())
                .stdout(Stdio::from(log.try_clone()?))
                .stderr(Stdio::from(log))
                .spawn()?,
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.child.as_mut().expect("service child").try_wait()? {
                return Err(io::Error::other(format!(
                    "service exited {status}: {}",
                    self.log()
                )));
            }
            match self.client(1) {
                Ok(mut client) => {
                    client.ping()?;
                    return Ok(());
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::NotFound | ErrorKind::ConnectionRefused
                    ) => {}
                Err(error) => return Err(io::Error::other(format!("{error}: {}", self.log()))),
            }
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    format!("service readiness: {}", self.log()),
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn client(&self, id: u64) -> io::Result<Client> {
        Client::connect(&self.ipc, IDENTITY, id, TIMEOUT)
    }

    fn log(&self) -> String {
        fs::read_to_string(self.directory.path().join("service.log"))
            .unwrap_or_else(|error| format!("cannot read service log: {error}"))
    }

    fn signal(&self, signal: libc::c_int) -> io::Result<()> {
        let pid = self.child.as_ref().expect("owned service").id();
        if unsafe { libc::kill(pid as libc::pid_t, signal) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn stop(&mut self, crash: bool) -> io::Result<()> {
        if crash {
            self.child.as_mut().expect("running service").kill()?;
        } else {
            self.signal(libc::SIGTERM)?;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = self.child.as_mut().expect("running service").try_wait()? {
                self.child = None;
                if !crash && !status.success() {
                    return Err(io::Error::other(format!(
                        "service shutdown {status}: {}",
                        self.log()
                    )));
                }
                return Ok(());
            }
            if Instant::now() >= deadline {
                let child = self.child.as_mut().expect("running service");
                child.kill()?;
                child.wait()?;
                self.child = None;
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    format!("service shutdown: {}", self.log()),
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if let Err(error) = child.kill() {
                eprintln!("test service kill: {error}");
            }
            if let Err(error) = child.wait() {
                eprintln!("test service wait: {error}");
            }
        }
    }
}

#[test]
fn configured_capacity_admits_idle_clients_and_reuses_released_slots() -> io::Result<()> {
    let mut service = Service::with_capacity(12)?;
    let mut idle = (0..12)
        .map(|id| service.client(id + 1))
        .collect::<io::Result<Vec<_>>>()?;
    assert_eq!(
        service
            .client(20)
            .err()
            .expect("configured client limit")
            .kind(),
        ErrorKind::WouldBlock
    );
    for client in &mut idle {
        client.ping()?;
    }
    drop(idle.pop());
    service.client(21)?.ping()?;
    for value in ["0", "129", "invalid"] {
        let output = Command::new(env!("CARGO_BIN_EXE_pg_spd_service_file"))
            .arg("serve")
            .arg(&service.store)
            .arg(&service.ipc)
            .arg(IDENTITY.cluster_id.to_string())
            .args(["--max-clients", value])
            .output()?;
        assert!(!output.status.success(), "invalid capacity was accepted");
        assert!(String::from_utf8_lossy(&output.stderr).contains("usage:"));
    }
    drop(idle);
    service.stop(false)
}

#[test]
#[ignore = "requires an OCF-enabled PG_SPD_TEST_SPDK_SERVICE and disk-backed TMPDIR"]
fn ocf_device_size_changes_preserve_the_same_backing_store() -> io::Result<()> {
    let binary = PathBuf::from(
        env::var_os("PG_SPD_TEST_SPDK_SERVICE")
            .ok_or_else(|| io::Error::other("set PG_SPD_TEST_SPDK_SERVICE"))?,
    )
    .canonicalize()?;
    let mut service = Service::with_args(1, 0, &binary, &["--ocf-wt"])?;
    {
        let mut client = service.client(2)?;
        client.create(MAIN, OperationMode::Normal)?;
        client.extend(MAIN, 0, &[1; PAGE])?;
    }
    service.stop(false)?;
    let mut previous = 1;
    for mib in 64..=80 {
        service.start_with(0, |cmd| {
            cmd.args(["--ocf-cache-mib", &mib.to_string(), "--ocf-wt"]);
        })?;
        {
            let mut client = service.client(2)?;
            let mut page = [0; PAGE];
            client.read_pages(MAIN, 0, &mut page)?;
            assert_eq!(page, [previous; PAGE]);
            client.write_pages(MAIN, 0, &[mib; PAGE])?;
            previous = mib;
        }
        service.stop(false)?;
    }
    service.start(0)?;
    let mut page = [0; PAGE];
    service.client(2)?.read_pages(MAIN, 0, &mut page)?;
    assert_eq!(page, [previous; PAGE]);
    service.stop(false)
}

#[test]
fn shared_memory_lifecycle_and_durable_contents_survive_service_restarts() -> io::Result<()> {
    let mut service = Service::new()?;
    let mut client = service.client(2)?;
    client.create(MAIN, OperationMode::Normal)?;
    client.extend(MAIN, 1, &[17; PAGE])?;
    assert_eq!(client.nblocks(MAIN)?, 2);
    let mut other = service.client(3)?;
    let mut pages = [255; 2 * PAGE];
    other.read_pages(MAIN, 0, &mut pages)?;
    assert_eq!(&pages[..PAGE], [0; PAGE]);
    assert_eq!(&pages[PAGE..], [17; PAGE]);
    client.write_pages(MAIN, 0, &[19; PAGE])?;
    client.truncate(MAIN, 1)?;
    client.zero_extend(MAIN, 1, 2)?;
    assert_eq!(other.nblocks(MAIN)?, 3);
    let mut pages = [255; 3 * PAGE];
    other.read_pages(MAIN, 0, &mut pages)?;
    assert_eq!(&pages[..PAGE], [19; PAGE]);
    assert_eq!(&pages[PAGE..], [0; 2 * PAGE]);

    client.create(OTHER, OperationMode::Normal)?;
    let payload = vec![23; MAX_PAYLOAD_BYTES];
    client.extend(OTHER, 0, &payload)?;
    let mut actual = vec![0; MAX_PAYLOAD_BYTES];
    other.read_pages(OTHER, 0, &mut actual)?;
    assert_eq!(actual, payload);
    assert_eq!(
        client
            .extend(
                OTHER,
                (MAX_PAYLOAD_BYTES / PAGE) as u32,
                &vec![0; MAX_PAYLOAD_BYTES + PAGE]
            )
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput,
    );
    assert_eq!(other.nblocks(OTHER)?, (MAX_PAYLOAD_BYTES / PAGE) as u32);
    client.sync()?;
    service.stop(false)?;
    assert_eq!(client.ping().unwrap_err().kind(), ErrorKind::NotConnected);

    service.start(0)?;
    let mut writer = service.client(4)?;
    writer.read_pages(OTHER, 0, &mut actual)?;
    assert_eq!(actual, payload);
    writer.write_pages(MAIN, 0, &[29; PAGE])?;
    let mut killed_owner_client = service.client(6)?;
    service.stop(true)?;
    assert_eq!(
        killed_owner_client.ping().unwrap_err().kind(),
        ErrorKind::NotConnected,
        "a killed owner must be rejected before attempting another request"
    );
    service.start(0)?;
    assert!(
        writer
            .create(
                RelationId {
                    relfilenumber: 999,
                    ..MAIN
                },
                OperationMode::Normal
            )
            .is_err()
    );
    let mut fresh = service.client(5)?;
    assert!(!fresh.exists(RelationId {
        relfilenumber: 999,
        ..MAIN
    })?);
    let mut first = [0; PAGE];
    fresh.read_pages(MAIN, 0, &mut first)?;
    assert_eq!(first, [29; PAGE]);
    fresh.drop_relation(MAIN, OperationMode::Normal)?;
    assert!(!fresh.exists(MAIN)?);
    assert_eq!(
        fresh
            .create(MAIN, OperationMode::Normal)
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    fresh.create(MAIN, OperationMode::Redo)?;
    assert_eq!(fresh.nblocks(MAIN)?, 0);
    service.stop(false)
}

#[test]
#[cfg(all(
    feature = "retained-token",
    target_os = "linux",
    target_pointer_width = "64"
))]
fn replaced_owner_context_rejects_mutation_even_with_live_server() -> io::Result<()> {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    let mut service = Service::new()?;
    let config = shm::endpoint_config(&service.ipc)?;
    let mut contexts = Vec::new();
    for entry in fs::read_dir(OsStr::from_bytes(config.global.node_dir().as_bytes()))? {
        let path = entry?.path();
        if path.as_os_str().as_bytes().ends_with(b"_context") {
            contexts.push(path);
        }
    }
    let [context] = contexts.as_slice() else {
        panic!("expected only the server's context, found {contexts:?}");
    };
    let mut client = service.client(2)?;
    client.ping()?;
    let saved = service.ipc.join("original-context");
    fs::rename(context, &saved)?;
    fs::copy(&saved, context)?;
    let result = client.create(MAIN, OperationMode::Normal);
    fs::rename(saved, context)?;
    assert_eq!(result.unwrap_err().kind(), ErrorKind::NotConnected);
    assert!(!service.client(3)?.exists(MAIN)?);
    service.stop(false)
}

#[test]
fn concurrent_clients_share_one_consistent_store() -> io::Result<()> {
    let mut service = Service::new()?;
    thread::scope(|scope| -> io::Result<()> {
        let mut clients = Vec::new();
        for index in 0..3 {
            let ipc = &service.ipc;
            clients.push(scope.spawn(move || -> io::Result<()> {
                let mut client = Client::connect(ipc, IDENTITY, 10 + u64::from(index), TIMEOUT)?;
                let relation = RelationId {
                    relfilenumber: 300 + index,
                    ..MAIN
                };
                client.create(relation, OperationMode::Normal)?;
                for block in 0..4 {
                    client.extend(relation, block, &vec![(index + block + 1) as u8; PAGE])?;
                }
                assert_eq!(client.nblocks(relation)?, 4);
                let mut pages = vec![0; 4 * PAGE];
                client.read_pages(relation, 0, &mut pages)?;
                for block in 0..4 {
                    assert_eq!(
                        &pages[block * PAGE..(block + 1) * PAGE],
                        vec![(index + block as u32 + 1) as u8; PAGE]
                    );
                }
                Ok(())
            }));
        }
        for client in clients {
            client.join().expect("client must not panic")?;
        }
        Ok(())
    })?;
    service.stop(false)
}

fn wait_disconnected(pending: &shm::Pending) -> io::Result<()> {
    let deadline = Instant::now() + TIMEOUT;
    while pending.is_connected() {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "invalid request was not released",
            ));
        }
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

#[test]
fn malformed_or_oversized_messages_do_not_execute_mutations() -> io::Result<()> {
    let mut service = Service::new()?;
    let raw = shm::Client::open(&service.ipc)?;
    let mut request = Header::request(Operation::Extend, IDENTITY, 40);
    request.request_id = 1;
    request.relation = Some(MAIN);
    request.count = 1;
    request.payload_len = PAGE as u32;
    let mut buffer = [0; MAX_HEADER_BYTES];
    for (offset, value) in [(8, 99), (24, 255)] {
        let mut encoded = request.encode(&mut buffer)?.to_vec();
        encoded[offset] = value;
        let pending = raw.send_raw(&encoded)?;
        wait_disconnected(&pending)?;
    }
    request.payload_len = MAX_PAYLOAD_BYTES as u32 + 1;
    let pending = raw.send_raw(request.encode(&mut buffer)?)?;
    wait_disconnected(&pending)?;
    drop(pending);
    request.payload_len = PAGE as u32;
    let pending = raw.send_raw(request.encode(&mut buffer)?)?;
    wait_disconnected(&pending)?;
    drop(pending);
    assert!(raw.send_raw(&vec![0; MAX_MESSAGE_BYTES + 1]).is_err());

    let mut client = service.client(41)?;
    assert!(!client.exists(MAIN)?);
    client.create(MAIN, OperationMode::Normal)?;
    assert_eq!(
        client
            .zero_extend(MAIN, u32::MAX - 1, 1)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(client.nblocks(MAIN)?, 0);
    let wrong = StoreIdentity {
        cluster_id: 999,
        ..IDENTITY
    };
    assert_eq!(
        Client::connect(&service.ipc, wrong, 42, TIMEOUT)
            .err()
            .expect("wrong cluster")
            .kind(),
        ErrorKind::InvalidInput
    );
    client.ping()?;
    service.stop(false)
}

#[test]
fn client_limits_and_storage_failure_fencing_are_explicit() -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let ipc = directory.ipc().to_path_buf();
    let store_dir = support::private_dir(directory.path(), "store")?;
    let backend = FileBackend::open(
        &store_dir,
        pg_spd_storage::file::FileBackendOptions {
            max_bytes: 32768,
            ..file_options()
        },
    )?;
    let store = block_on(PageStore::initialize(
        backend,
        pg_spd_storage::store::StoreConfig {
            journal_records: 16,
            ..store_config(IDENTITY.cluster_id)
        },
    ))?;
    let stop = Arc::new(AtomicBool::new(false));
    thread::scope(|scope| -> io::Result<()> {
        let (ready, readiness) = mpsc::sync_channel(1);
        let server_stop = stop.clone();
        let server_ipc = &ipc;
        let task = scope.spawn(move || {
            let server = Server::bind(store, server_ipc, ServerOptions { max_clients: 1 });
            ready
                .send(
                    server
                        .as_ref()
                        .map(|_| ())
                        .map_err(|error| io::Error::new(error.kind(), error.to_string())),
                )
                .map_err(io::Error::other)?;
            server?.run(server_stop)
        });
        let shutdown_guard = StopOnDrop(stop.clone());
        let result = (|| {
            readiness
                .recv_timeout(TIMEOUT)
                .map_err(io::Error::other)??;
            let mut first = Client::connect(&ipc, IDENTITY, 60, TIMEOUT)?;
            assert_eq!(
                Client::connect(&ipc, IDENTITY, 61, TIMEOUT)
                    .err()
                    .expect("client limit")
                    .kind(),
                ErrorKind::WouldBlock
            );
            first.ping()?;
            drop(first);
            let mut client = Client::connect(&ipc, IDENTITY, 62, TIMEOUT)?;
            client.create(MAIN, OperationMode::Normal)?;
            let error = client.zero_extend(MAIN, 0, 1).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Other);
            assert!(error.to_string().starts_with("Fenced:"));
            assert!(
                client
                    .ping()
                    .unwrap_err()
                    .to_string()
                    .starts_with("Fenced:")
            );
            Ok(())
        })();
        drop(shutdown_guard);
        let shutdown = task.join().expect("service must not panic");
        result.and(shutdown)
    })
}

struct ClientProcess(Option<Child>);

impl ClientProcess {
    fn start(ipc: &Path, mode: &str, number: u32) -> io::Result<Self> {
        let ready = ipc.join("client-ready");
        if ready.exists() {
            fs::remove_file(&ready)?;
        }
        let process = Self(Some(
            Command::new(env::current_exe()?)
                .args(["--exact", "client_process_fixture", "--nocapture"])
                .env("PG_SPD_CLIENT_FIXTURE", ipc)
                .env("PG_SPD_CLIENT_MODE", mode)
                .env("PG_SPD_CLIENT_NUMBER", number.to_string())
                .stdout(Stdio::null())
                .spawn()?,
        ));
        let deadline = Instant::now() + TIMEOUT;
        while !ready.exists() {
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    "client process readiness",
                ));
            }
            thread::sleep(Duration::from_millis(5));
        }
        Ok(process)
    }

    fn kill(&mut self) -> io::Result<()> {
        let child = self.0.as_mut().expect("running client");
        child.kill()?;
        child.wait()?;
        self.0 = None;
        Ok(())
    }
}

impl Drop for ClientProcess {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            if let Err(error) = child.kill() {
                eprintln!("test client kill: {error}");
            }
            if let Err(error) = child.wait() {
                eprintln!("test client wait: {error}");
            }
        }
    }
}

#[test]
fn client_process_fixture() -> io::Result<()> {
    let Some(ipc) = env::var_os("PG_SPD_CLIENT_FIXTURE") else {
        return Ok(());
    };
    let ipc = PathBuf::from(ipc);
    let preserved = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(libc::SIGTERM, preserved.clone())?;
    let mode = env::var("PG_SPD_CLIENT_MODE").map_err(io::Error::other)?;
    let number: u32 = env::var("PG_SPD_CLIENT_NUMBER")
        .map_err(io::Error::other)?
        .parse()
        .map_err(io::Error::other)?;
    if mode == "cleaner" {
        let target: u128 = fs::read_to_string(ipc.join("cleanup-target"))?
            .parse()
            .map_err(io::Error::other)?;
        let config = shm::endpoint_config(&ipc)?;
        let name = FileName::new(target.to_string().as_bytes()).map_err(io::Error::other)?;
        let monitor_config = <IpcMonitoring as NamedConceptMgmt>::Configuration::default()
            .prefix(&config.global.prefix)
            .suffix(&config.global.node.monitor_suffix)
            .path_hint(&config.global.node_dir());
        let _cleaner = HeldCleaner(Some(
            <IpcMonitoring as Monitoring>::Builder::new(&name)
                .config(&monitor_config)
                .cleaner()
                .map_err(io::Error::other)?,
        ));
        fs::write(ipc.join("client-ready"), [])?;
        loop {
            thread::park_timeout(Duration::from_secs(1));
        }
    } else if mode == "node" {
        let config = shm::endpoint_config(&ipc)?;
        let _node = NodeBuilder::new()
            .config(&config)
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<ipc::Service>()
            .map_err(io::Error::other)?;
        fs::write(ipc.join("client-ready"), [])?;
        loop {
            thread::park_timeout(Duration::from_secs(1));
        }
    } else if mode == "pending" {
        let client = shm::Client::open(&ipc)?;
        let mut header = Header::request(Operation::Extend, IDENTITY, 70);
        header.request_id = 1;
        header.relation = Some(MAIN);
        header.count = 1;
        header.payload_len = PAGE as u32;
        let mut bytes = vec![0; MAX_HEADER_BYTES + PAGE];
        let bytes = encode_message(header, &[31; PAGE], &mut bytes)?;
        let _pending = client.send_raw(bytes)?;
        unsafe { libc::raise(libc::SIGTERM) };
        assert!(
            preserved.load(Ordering::Relaxed),
            "IPC initialization replaced the caller's signal handler"
        );
        fs::write(ipc.join("client-ready"), [])?;
        loop {
            thread::park_timeout(Duration::from_secs(1));
        }
    } else if mode == "response" {
        let client = shm::Client::open(&ipc)?;
        let mut header = Header::request(Operation::Ping, IDENTITY, 80);
        header.request_id = 1;
        let mut bytes = [0; MAX_HEADER_BYTES];
        let pending = client.send_raw(header.encode(&mut bytes)?)?;
        let deadline = Instant::now() + TIMEOUT;
        let _response = loop {
            if let Some(response) = pending.receive().map_err(io::Error::other)? {
                assert_eq!(
                    decode_message(response.payload())?.header.status,
                    pg_spd_protocol::Status::Ok
                );
                break response;
            }
            if Instant::now() >= deadline {
                return Err(io::Error::new(ErrorKind::TimedOut, "client response loan"));
            }
            thread::sleep(Duration::from_millis(1));
        };
        fs::write(ipc.join("client-ready"), [])?;
        loop {
            thread::park_timeout(Duration::from_secs(1));
        }
    } else {
        assert_eq!(mode, "write");
        let mut client = Client::connect(&ipc, IDENTITY, 100 + u64::from(number), TIMEOUT)?;
        let relation = RelationId {
            relfilenumber: 400 + number,
            ..MAIN
        };
        client.create(relation, OperationMode::Normal)?;
        client.extend(relation, 0, &[37; PAGE])?;
        unsafe { libc::raise(libc::SIGTERM) };
        assert!(
            preserved.load(Ordering::Relaxed),
            "IPC initialization replaced the caller's signal handler"
        );
        fs::write(ipc.join("client-ready"), [])?;
        loop {
            thread::park_timeout(Duration::from_secs(1));
        }
    }
}

#[test]
fn killed_client_resources_are_reclaimed_and_durable_data_remains() -> io::Result<()> {
    let mut service = Service::new()?;
    let node = shm::ClientNode::new(&service.ipc)?;
    for mode in ["write", "response"] {
        for number in 0..(shm::DEFAULT_MAX_CLIENTS as u32 + 2) {
            let mut process = ClientProcess::start(&service.ipc, mode, number)?;
            process.kill()?;
            let mut client =
                Client::connect_with_node(&node, IDENTITY, 200 + u64::from(number), TIMEOUT)?;
            let mut page = [0; PAGE];
            client.read_pages(
                RelationId {
                    relfilenumber: 400 + number,
                    ..MAIN
                },
                0,
                &mut page,
            )?;
            assert_eq!(page, [37; PAGE]);
        }
    }
    service.stop(false)
}

#[test]
fn accepted_loan_survives_killed_requester_and_dead_node_cleanup() -> io::Result<()> {
    let directory = TestDirectory::new()?;
    let ipc = directory.ipc().to_path_buf();
    let store_dir = support::private_dir(directory.path(), "store")?;
    let backend = FileBackend::open(&store_dir, file_options())?;
    let mut store = block_on(PageStore::initialize(
        backend,
        store_config(IDENTITY.cluster_id),
    ))?;
    block_on(store.create(MAIN, OperationMode::Normal))?;
    let transport = shm::Server::create(&ipc, 1)?;
    let node = shm::ClientNode::new(&ipc)?;
    let mut process = ClientProcess::start(&ipc, "pending", 0)?;
    let deadline = Instant::now() + TIMEOUT;
    let request = loop {
        if let Some(request) = transport.receive()? {
            break request;
        }

        assert!(Instant::now() < deadline);
        transport.wait()?;
    };
    process.kill()?;
    let admitted = shm::Client::open_with_node(&node)?;
    assert!(
        transport.receive()?.is_none(),
        "admission cleanup sent a request"
    );
    transport.cleanup_dead_nodes()?;
    let frame = decode_message(request.payload())?;
    assert_eq!(frame.payload, [31; PAGE]);
    drop(admitted);
    block_on(store.extend(MAIN, frame.header.block, &frame.payload))?;
    let mut page = [0; PAGE];
    block_on(store.read_pages(MAIN, 0, &mut page))?;
    assert_eq!(page, [31; PAGE]);
    drop(request);
    drop(store);
    let backend = FileBackend::open(&store_dir, file_options())?;
    let mut reopened = block_on(PageStore::open(backend, store_config(IDENTITY.cluster_id)))?;
    block_on(reopened.read_pages(MAIN, 0, &mut page))?;
    assert_eq!(page, [31; PAGE]);
    Ok(())
}
#[test]
fn another_process_holding_cleanup_does_not_stop_healthy_io() -> io::Result<()> {
    let mut service = Service::new()?;
    let mut client = Client::connect(&service.ipc, IDENTITY, 81, Duration::from_millis(500))?;
    client.create(MAIN, OperationMode::Normal)?;
    client.zero_extend(MAIN, 0, 1)?;
    let paused = PausedProcess::new(service.child.as_ref().expect("service process").id())?;
    let mut dead_client = ClientProcess::start(&service.ipc, "node", 0)?;
    dead_client.kill()?;
    let config = shm::endpoint_config(&service.ipc)?;
    let mut dead = None;
    Node::<ipc::Service>::list(&config, |state| {
        if matches!(&state, NodeState::Dead(_)) {
            dead = Some(*state.node_id());
            CallbackProgression::Stop
        } else {
            CallbackProgression::Continue
        }
    })
    .map_err(io::Error::other)?;
    let dead = dead.expect("killed client's node");
    fs::write(service.ipc.join("cleanup-target"), dead.value().to_string())?;
    // Node enumeration in the client process can release its own fcntl locks: use a separate holder.
    let mut cleaner = ClientProcess::start(&service.ipc, "cleaner", 0)?;
    drop(paused);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        client.write_pages(MAIN, 0, &[61; PAGE])?;
        let mut page = [0; PAGE];
        client.read_pages(MAIN, 0, &mut page)?;
        assert_eq!(page, [61; PAGE]);
        if service.log().contains("deferred cleanup of") {
            break;
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                ErrorKind::TimedOut,
                "housekeeping did not observe the held lease",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
    client.ping()?;
    assert!(
        service
            .child
            .as_mut()
            .expect("service process")
            .try_wait()?
            .is_none()
    );
    cleaner.kill()?;
    service.stop(false)
}

#[path = "../../protocol/tests/support/mod.rs"]
mod support;

#[path = "service/read_overlap.rs"]
mod read_overlap;

#[cfg(feature = "telemetry")]
#[path = "service/telemetry.rs"]
mod telemetry;

#[cfg(target_os = "linux")]
#[path = "service/durable_write.rs"]
mod durable_write;
