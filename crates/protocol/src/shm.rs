use std::{
    cell::Cell,
    collections::hash_map::DefaultHasher,
    fmt::Display,
    fs,
    hash::{Hash, Hasher},
    io::{self, ErrorKind},
    os::{
        fd::{BorrowedFd, OwnedFd},
        unix::{ffi::OsStrExt, fs::MetadataExt},
    },
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use iceoryx2::{
    active_request::ActiveRequest,
    config::{Config, internal},
    identifiers::{UniqueNodeId, UniqueServerId},
    node::{Node, NodeBuilder, NodeCleanupFailure, NodeState},
    pending_response::PendingResponse,
    port::{
        BackpressureAction, client::Client as IoxClient, listener::Listener, notifier::Notifier,
        server::Server as IoxServer,
    },
    prelude::{
        AllocationStrategy, CallbackProgression, FileDescriptorBased, FileName, PortFactory as _,
        PortName, SemanticString, SignalHandlingMode, ZeroCopySend, ipc,
    },
    service::{port_factory::request_response::PortFactory, service_name::ServiceName},
};
use iceoryx2_cal::{
    monitoring::{Monitoring, MonitoringBuilder, MonitoringMonitor, State as MonitorState},
    named_concept::{NamedConceptBuilder, NamedConceptConfiguration, NamedConceptMgmt},
};

use crate::{
    Frame, Header, MAX_HEADER_BYTES, MAX_MESSAGE_BYTES, decode_message_parts, encode_header,
    profile::timed, write_message,
};

#[cfg(all(
    feature = "retained-token",
    target_os = "linux",
    target_pointer_width = "64"
))]
mod token;

pub const DEFAULT_MAX_CLIENTS: usize = 8;
pub const MAX_CLIENTS: usize = 128;
const WAKE_INTERVAL: Duration = Duration::from_millis(100);
const POLLED_SERVER: &str = "pg-spd-poll-reads-v1";
const READ_SPIN: Duration = Duration::from_micros(10);
const SOLO_READ_SPIN: Duration = Duration::from_micros(22);

#[derive(Default)]
pub struct ConnectionTimings {
    pub namespace_validation: Duration,
    pub request_service_open: Duration,
    pub owner_binding: Duration,
    pub client_port_creation: Duration,
    pub notification_setup: Duration,
    pub admission_cleanup: Duration,
    pub notifications: NotificationTimings,
}

#[derive(Default)]
pub struct NotificationTimings {
    pub service_open: Duration,
    pub listener_creation: Duration,
    pub notifier_creation: Duration,
}

#[derive(Default)]
pub struct CheckTiming {
    pub elapsed: Duration,
    pub calls: u64,
}

fn time_check<T>(
    timing: Option<&mut CheckTiming>,
    check: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    timed(
        timing.map(|t| {
            t.calls += 1;
            &mut t.elapsed
        }),
        check,
    )
}

#[derive(Default)]
pub struct OwnerChecks {
    pub token: CheckTiming,
    pub server_id: CheckTiming,
}

#[derive(Default)]
pub struct ExchangeTimings {
    pub wait_preparation: Duration,
    pub encoding: Duration,
    pub pre_send: OwnerChecks,
    pub pending: OwnerChecks,
    pub request_loan: Duration,
    pub request_send: Duration,
    pub notification: Duration,
    pub response_poll: Duration,
    pub response_payload_copy: Duration,
    pub response_wait: Duration,
}

#[derive(Default)]
pub struct ReplyTimings {
    pub loan: Duration,
    pub payload_copy: Duration,
    pub send: Duration,
    pub notification: Duration,
}

impl ExchangeTimings {
    pub fn owner_check_time(&self) -> Duration {
        self.pre_send.token.elapsed
            + self.pre_send.server_id.elapsed
            + self.pending.token.elapsed
            + self.pending.server_id.elapsed
    }
}

#[derive(Debug, Default, ZeroCopySend)]
#[repr(C)]
pub struct RequestTarget {
    server: u128,
}

type Factory = PortFactory<ipc::Service, [u8], RequestTarget, [u8], ()>;
type ClientPort = IoxClient<ipc::Service, [u8], RequestTarget, [u8], ()>;
type ServerPort = IoxServer<ipc::Service, [u8], RequestTarget, [u8], ()>;
type OwnerMonitoring = <ipc::Service as iceoryx2::service::Service>::Monitoring;
type CalMonitor = <OwnerMonitoring as Monitoring>::Monitor;
pub type Request = ActiveRequest<ipc::Service, [u8], RequestTarget, [u8], ()>;
pub type Pending = PendingResponse<ipc::Service, [u8], RequestTarget, [u8], ()>;
pub(crate) type Response = iceoryx2::response::Response<ipc::Service, [u8], ()>;

struct OwnerMonitor {
    cal: CalMonitor,
    #[cfg(all(
        feature = "retained-token",
        target_os = "linux",
        target_pointer_width = "64"
    ))]
    token: Option<token::RemoteToken>,
}

impl OwnerMonitor {
    fn alive(&self) -> io::Result<bool> {
        #[cfg(all(
            feature = "retained-token",
            target_os = "linux",
            target_pointer_width = "64"
        ))]
        if let Some(token) = &self.token {
            return token.alive();
        }
        cal_alive(&self.cal)
    }
}

fn cal_alive(monitor: &CalMonitor) -> io::Result<bool> {
    monitor
        .state()
        .map(|state| state == MonitorState::Alive)
        .map_err(|error| ipc_error("inspect IPC owner monitor", error))
}

fn owner_monitor(local: &Node<ipc::Service>, node: UniqueNodeId) -> io::Result<OwnerMonitor> {
    // Match the pinned iceoryx2 node-monitor layout, without loading node details.
    let config = local.config();
    let monitoring = <OwnerMonitoring as NamedConceptMgmt>::Configuration::default()
        .prefix(&config.global.prefix)
        .suffix(&internal::suffix::NODE_MONITOR)
        .path_hint(&internal::dirs::node_dir_hint(config));
    let name = FileName::new(node.value().to_string().as_bytes())
        .map_err(|error| ipc_error("IPC owner monitor name", error))?;
    let cal = <OwnerMonitoring as Monitoring>::Builder::new(&name)
        .config(&monitoring)
        .monitor()
        .map_err(|error| ipc_error("open IPC owner monitor", error))?;
    Ok(OwnerMonitor {
        #[cfg(all(
            feature = "retained-token",
            target_os = "linux",
            target_pointer_width = "64"
        ))]
        token: token::RemoteToken::bind(
            local.id(),
            &node,
            monitoring.path_for(&name).as_bytes(),
            &cal,
        )?,
        cal,
    })
}

struct Endpoint {
    node: Node<ipc::Service>,
    root: PathBuf,
}

/// Reusable local node, created after fork. Idle nodes hold no service/client slots.
#[derive(Clone)]
pub struct ClientNode {
    endpoint: Arc<Endpoint>,
}

impl ClientNode {
    pub fn new(root: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self {
            endpoint: Arc::new(Endpoint::new(root.as_ref())?),
        })
    }

    fn validate(&self) -> io::Result<()> {
        let current = endpoint_config(&self.endpoint.root)?;
        if current.global.prefix != self.endpoint.node.config().global.prefix {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "IPC directory identity changed; controlled recovery is required",
            ));
        }
        Ok(())
    }
}

pub fn endpoint_config(root: &Path) -> io::Result<Config> {
    if !root.is_absolute() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "IPC directory must be absolute",
        ));
    }
    let metadata = fs::symlink_metadata(root)?;
    if !metadata.is_dir()
        || metadata.mode() & 0o077 != 0
        || metadata.uid() != unsafe { libc::geteuid() }
    {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "IPC directory must be private and owned by this user",
        ));
    }
    let root = root.canonicalize()?;
    let mut hash = DefaultHasher::new();
    root.hash(&mut hash);
    metadata.dev().hash(&mut hash);
    metadata.ino().hash(&mut hash);
    let mut config = Config::default();
    config.global.set_root_path(
        &iceoryx2::prelude::Path::new(root.as_os_str().as_bytes())
            .map_err(|error| ipc_error("IPC directory", error))?,
    );
    config.global.prefix = FileName::new(format!("spd_{:016x}_", hash.finish()).as_bytes())
        .map_err(|error| ipc_error("IPC prefix", error))?;
    config.global.node.cleanup_dead_nodes_on_creation = false;
    config.global.node.cleanup_dead_nodes_on_destruction = false;
    // Admission and housekeeping use our scoped, nonwaiting cleanup instead.
    config.global.service.cleanup_dead_nodes_on_open = false;
    Ok(config)
}

impl Endpoint {
    fn new(root: &Path) -> io::Result<Self> {
        let config = endpoint_config(root)?;
        let node = NodeBuilder::new()
            .config(&config)
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<ipc::Service>()
            .map_err(|error| ipc_error("create IPC node", error))?;
        cleanup_node(&node)?;
        Ok(Self {
            node,
            root: root.to_owned(),
        })
    }

    fn wake(&self, create: bool, max_clients: usize, listener_name: &str) -> io::Result<Wake> {
        self.wake_using(create, max_clients, listener_name, None)
    }

    fn wake_using(
        &self,
        create: bool,
        max_clients: usize,
        listener_name: &str,
        mut timings: Option<&mut NotificationTimings>,
    ) -> io::Result<Wake> {
        let service = timed(
            timings.as_deref_mut().map(|value| &mut value.service_open),
            || {
                let name = service_name("pg_spd/events")?;
                let builder = self
                    .node
                    .service_builder(&name)
                    .event()
                    // Listener names select the peer. Every wake uses ID 0, and
                    // iceoryx2 resets every configured ID on each drain.
                    .event_id_max_value(0)
                    .max_nodes(max_clients + 2)
                    .max_notifiers(max_clients + 1)
                    .max_listeners(max_clients + 1);
                if create {
                    builder
                        .open_or_create()
                        .map_err(|error| ipc_error("create IPC events", error))
                } else {
                    builder
                        .open()
                        .map_err(|error| ipc_error("open IPC events", error))
                }
            },
        )?;
        Ok(Wake {
            listener: timed(
                timings
                    .as_deref_mut()
                    .map(|value| &mut value.listener_creation),
                || {
                    service
                        .listener_builder()
                        .name(
                            &PortName::new(listener_name)
                                .map_err(|error| ipc_error("IPC listener name", error))?,
                        )
                        .create()
                        .map_err(|error| ipc_error("create IPC listener", error))
                },
            )?,
            notifier: timed(timings.map(|value| &mut value.notifier_creation), || {
                service
                    .notifier_builder()
                    .create()
                    .map_err(|error| ipc_error("create IPC notifier", error))
            })?,
        })
    }
}

struct Wake {
    listener: Listener<ipc::Service>,
    notifier: Notifier<ipc::Service>,
}

/// Notifications borrowed only while no iceoryx2 library call is active.
pub struct Notifications<'a>(&'a Wake);

impl Notifications<'_> {
    pub fn descriptor(&self) -> BorrowedFd<'_> {
        let descriptor = unsafe { self.0.listener.file_descriptor().native_handle() };
        unsafe { BorrowedFd::borrow_raw(descriptor) }
    }

    pub fn wait(self, timeout: Duration) -> io::Result<()> {
        self.0.wait(timeout)
    }
}

/// Host interrupt and wait boundaries. Errors or unwinding abandon the pending
/// response, not storage work already accepted by the server.
pub trait Wait {
    /// Optional host-wide synchronous read counter, including this read.
    /// Used only as a contention hint, never for ownership or progress.
    fn sync_read_sequence(&self) -> Option<u64> {
        None
    }

    fn check_interrupts(&mut self) -> io::Result<()> {
        Ok(())
    }

    /// Prepare host resources before submission; repeated exchanges may reuse them.
    fn prepare(&mut self, _notifications: Notifications<'_>) -> io::Result<()> {
        Ok(())
    }

    fn sample_exchange(&mut self, _header: Header) -> bool {
        false
    }

    /// Called after transport loans are released, outside iceoryx2 library frames.
    fn record_exchange(
        &mut self,
        _header: Header,
        _timings: &ExchangeTimings,
        _elapsed: Duration,
        _failed: bool,
    ) {
    }

    fn wait(&mut self, notifications: Notifications<'_>, timeout: Duration) -> io::Result<()>;
}

pub struct EventWait;

impl Wait for EventWait {
    fn wait(&mut self, notifications: Notifications<'_>, timeout: Duration) -> io::Result<()> {
        notifications.wait(timeout)
    }
}

impl Wake {
    fn notify(&self, listener_name: &str) -> io::Result<()> {
        let name =
            PortName::new(listener_name).map_err(|error| ipc_error("IPC listener name", error))?;
        let mut found = false;
        let mut result = Ok(());
        self.notifier.for_each_listener(|notifier, details| {
            if details.listener_name == name {
                found = true;
                if let Err(error) = notifier.notify() {
                    result = Err(ipc_error("notify IPC peer", error));
                }
            }
            CallbackProgression::Continue
        });
        if !found {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "IPC notification peer stopped",
            ));
        }
        result
    }

    fn wait(&self, timeout: Duration) -> io::Result<()> {
        self.listener
            .timed_wait(|_| {}, timeout)
            .map(|_| ())
            .map_err(|error| match error {
                iceoryx2::port::listener::ListenerWaitError::InterruptSignal => {
                    io::Error::new(ErrorKind::Interrupted, "IPC wait interrupted by a signal")
                }
                error => ipc_error("wait for IPC event", error),
            })
    }

    fn drain(&self) -> io::Result<()> {
        self.listener
            .try_wait(|_| {})
            .map(|_| ())
            .map_err(|error| ipc_error("drain IPC notifications", error))
    }
}

pub struct Server {
    port: ServerPort,
    wake: Wake,
    endpoint: Endpoint,
}

impl Server {
    pub fn create(root: impl AsRef<Path>, max_clients: usize) -> io::Result<Self> {
        Self::create_with_depth(root, max_clients, 1, false)
    }

    /// The owner must poll requests for this port's entire lifetime, even when idle.
    pub fn create_polled(root: impl AsRef<Path>, max_clients: usize) -> io::Result<Self> {
        Self::create_with_depth(root, max_clients, 1, true)
    }

    /// Reserve one response per pending read, plus one for the sending owner.
    /// A polled owner must drive receive even when no event has arrived.
    pub fn create_with_depth(
        root: impl AsRef<Path>,
        max_clients: usize,
        depth: usize,
        polled: bool,
    ) -> io::Result<Self> {
        validate_depth(depth)?;
        if !(1..=MAX_CLIENTS).contains(&max_clients) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid IPC client limit",
            ));
        }
        let endpoint = Endpoint::new(root.as_ref())?;
        let wake = endpoint.wake(true, max_clients, "storage-owner")?;
        let name = service_name("pg_spd/requests")?;
        let service = endpoint
            .node
            .service_builder(&name)
            .request_response::<[u8], [u8]>()
            .request_user_header::<RequestTarget>()
            .enable_safe_overflow_for_requests(false)
            .enable_safe_overflow_for_responses(false)
            .enable_fire_and_forget_requests(false)
            .max_servers(1)
            .max_clients(max_clients)
            .max_nodes(max_clients + 2)
            .max_active_requests_per_client(depth)
            .max_loaned_requests(1)
            .max_response_buffer_size(1)
            .max_borrowed_responses_per_pending_response(1)
            .open_or_create()
            .map_err(|error| ipc_error("create IPC request service", error))?;
        if service.static_config().max_clients() != max_clients
            || service.static_config().max_active_requests_per_client() != depth
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "existing IPC client capacity differs; stop all users and select a fresh IPC directory",
            ));
        }
        let mut builder = service.server_builder();
        if polled {
            let name = PortName::new(POLLED_SERVER)
                .map_err(|error| ipc_error("IPC polling port name", error))?;
            builder = builder.name(&name);
        }
        let port = builder
            .initial_max_slice_len(MAX_MESSAGE_BYTES)
            .allocation_strategy(AllocationStrategy::Static)
            .max_loaned_responses_per_request(1)
            .override_response_preallocation(move |required| required.min(max_clients * depth + 1))
            .set_backpressure_handler(|_| BackpressureAction::DiscardDataAndFail)
            .create()
            .map_err(|error| ipc_error("create IPC server", error))?;
        Ok(Self {
            port,
            wake,
            endpoint,
        })
    }

    pub fn receive(&self) -> io::Result<Option<Request>> {
        self.port
            .receive()
            .map_err(|error| ipc_error("receive IPC request", error))
    }

    pub fn targets_this_server(&self, request: &Request) -> bool {
        request.user_header().server == self.port.id().value()
    }

    pub fn respond(&self, request: &Request, frame: &Frame) -> io::Result<()> {
        self.respond_with_timings(request, frame, None)
    }

    pub fn respond_with_timings(
        &self,
        request: &Request,
        frame: &Frame,
        mut timings: Option<&mut ReplyTimings>,
    ) -> io::Result<()> {
        if !request.is_connected() {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "requester disconnected before completion",
            ));
        }
        let mut header = [0; MAX_HEADER_BYTES];
        let encoded = encode_header(frame.header, &frame.payload, &mut header)?;
        let length = encoded.len() + frame.payload.len();
        let mut response = timed(timings.as_deref_mut().map(|t| &mut t.loan), || {
            request.loan_slice(length)
        })
        .map_err(|error| ipc_error("loan IPC response", error))?;
        write_message(
            encoded,
            &frame.payload,
            response.payload_mut(),
            |dst, src| {
                timed(timings.as_deref_mut().map(|t| &mut t.payload_copy), || {
                    dst.copy_from_slice(src)
                });
            },
        )?;
        timed(timings.as_deref_mut().map(|t| &mut t.send), || {
            response.send()
        })
        .map_err(|error| ipc_error("send IPC response", error))?;
        timed(timings.map(|t| &mut t.notification), || {
            self.wake
                .notify(&format!("client-{:032x}", request.origin().value()))
        })
    }

    pub fn wait(&self) -> io::Result<()> {
        self.wake.wait(WAKE_INTERVAL)
    }

    pub fn notification_fd(&self) -> io::Result<OwnedFd> {
        // The listener owns this descriptor for the whole borrow; duplicate it for the reactor.
        let descriptor = unsafe { self.wake.listener.file_descriptor().native_handle() };
        unsafe { BorrowedFd::borrow_raw(descriptor) }.try_clone_to_owned()
    }

    pub fn drain_notifications(&self) -> io::Result<()> {
        self.wake.drain()
    }

    pub fn cleanup_dead_nodes(&self) -> io::Result<()> {
        cleanup_node(&self.endpoint.node)
    }

    pub fn cleanup_config(&self) -> Config {
        self.endpoint.node.config().clone()
    }
}

#[derive(Default)]
struct ReadBackoff {
    misses: Cell<u8>,
    sequence: Cell<Option<u64>>,
    consecutive: Cell<u8>,
}

impl ReadBackoff {
    fn spin_budget(&self, sequence: Option<u64>) -> Duration {
        // A gap suggests another reader. Repeated values (e.g. multiple
        // chunks of one host read) also fall back to the shorter budget.
        let previous = self.sequence.replace(sequence);
        let adjacent = previous
            .zip(sequence)
            .is_some_and(|(prev, now)| prev.checked_add(1) == Some(now));
        let streak = if adjacent {
            self.consecutive.get().saturating_add(1)
        } else {
            0
        };
        self.consecutive.set(streak);
        if streak >= 16 {
            SOLO_READ_SPIN
        } else {
            READ_SPIN
        }
    }

    fn attempt<T>(&self, spin: impl FnOnce() -> io::Result<Option<T>>) -> io::Result<Option<T>> {
        const MISSES: u8 = 4;
        const SKIP: u8 = 16;
        let misses = self.misses.get();
        if misses >= MISSES {
            self.misses.set((misses + 1) % (MISSES + SKIP));
            return Ok(None);
        }
        let response = spin()?;
        self.misses
            .set(if response.is_some() { 0 } else { misses + 1 });
        Ok(response)
    }
}

fn validate_depth(depth: usize) -> io::Result<()> {
    if !matches!(depth, 1 | 2 | 4) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "IPC depth must be 1, 2 or 4",
        ));
    }
    Ok(())
}

pub(crate) struct PendingRead {
    pub header: Header,
    pub deadline: Instant,
    pending: Pending,
}

pub struct Client {
    port: ClientPort,
    factory: Factory,
    wake: Wake,
    node: ClientNode,
    server_id: UniqueServerId,
    server_monitor: OwnerMonitor,
    read_poll: Option<ReadBackoff>,
}

impl Client {
    pub fn server_incarnation(&self) -> u128 {
        self.server_id.value()
    }

    pub fn node(&self) -> ClientNode {
        self.node.clone()
    }

    pub fn open(root: impl AsRef<Path>) -> io::Result<Self> {
        Self::register(&ClientNode::new(root)?, None, None)
    }

    pub(crate) fn open_read_pipeline(root: impl AsRef<Path>, depth: usize) -> io::Result<Self> {
        validate_depth(depth)?;
        Self::register(&ClientNode::new(root)?, Some(depth), None)
    }

    pub fn open_with_node(node: &ClientNode) -> io::Result<Self> {
        Self::open_with_node_using(node, None)
    }

    /// Accumulate diagnostic timings, including any pre-submission admission retry.
    pub fn open_with_node_profiled(
        node: &ClientNode,
        timings: &mut ConnectionTimings,
    ) -> io::Result<Self> {
        Self::open_with_node_using(node, Some(timings))
    }

    fn open_with_node_using(
        node: &ClientNode,
        mut timings: Option<&mut ConnectionTimings>,
    ) -> io::Result<Self> {
        timed(
            timings
                .as_deref_mut()
                .map(|value| &mut value.namespace_validation),
            || node.validate(),
        )?;
        Self::register(node, None, timings)
    }

    fn register(
        node: &ClientNode,
        read_depth: Option<usize>,
        mut timings: Option<&mut ConnectionTimings>,
    ) -> io::Result<Self> {
        match Self::open_registered(node, read_depth, timings.as_deref_mut()) {
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                // Retry only resource admission, before sending any request.
                timed(
                    timings
                        .as_deref_mut()
                        .map(|value| &mut value.admission_cleanup),
                    || cleanup_node(&node.endpoint.node),
                )?;
                Self::open_registered(node, read_depth, timings)
            }
            result => result,
        }
    }

    fn open_registered(
        node: &ClientNode,
        read_depth: Option<usize>,
        mut timings: Option<&mut ConnectionTimings>,
    ) -> io::Result<Self> {
        let endpoint = &node.endpoint;
        // A pipeline can send only Hello and Read, both header-only.
        let (depth, request_bytes) = match read_depth {
            Some(depth) => (depth, MAX_HEADER_BYTES),
            None => (1, MAX_MESSAGE_BYTES),
        };
        let factory = timed(
            timings
                .as_deref_mut()
                .map(|value| &mut value.request_service_open),
            || {
                let name = service_name("pg_spd/requests")?;
                endpoint
                    .node
                    .service_builder(&name)
                    .request_response::<[u8], [u8]>()
                    .request_user_header::<RequestTarget>()
                    .enable_safe_overflow_for_requests(false)
                    .enable_safe_overflow_for_responses(false)
                    .enable_fire_and_forget_requests(false)
                    .max_servers(1)
                    .max_clients(1)
                    .max_active_requests_per_client(depth)
                    .max_loaned_requests(1)
                    .max_response_buffer_size(1)
                    .max_borrowed_responses_per_pending_response(1)
                    .open()
                    .map_err(|error| {
                        use iceoryx2::service::builder::request_response::RequestResponseOpenError;
                        let kind =
                            if matches!(error, RequestResponseOpenError::ExceedsMaxNumberOfNodes) {
                                ErrorKind::WouldBlock
                            } else {
                                ErrorKind::ConnectionRefused
                            };
                        io::Error::new(kind, format!("open IPC request service: {error}"))
                    })
            },
        )?;
        let (server_id, server_monitor, server_polls) = timed(
            timings.as_deref_mut().map(|value| &mut value.owner_binding),
            || -> io::Result<_> {
                let mut server = None;
                factory.dynamic_config().list_servers(|details| {
                    server = Some((
                        details.server_id,
                        details.node_id,
                        details.server_name == POLLED_SERVER,
                    ));
                    CallbackProgression::Stop
                });
                let (server_id, server_node, server_polls) = server.ok_or_else(|| {
                    io::Error::new(
                        ErrorKind::ConnectionRefused,
                        "IPC service has no storage owner",
                    )
                })?;
                Ok((
                    server_id,
                    owner_monitor(&endpoint.node, server_node)?,
                    server_polls,
                ))
            },
        )?;
        let port = timed(
            timings
                .as_deref_mut()
                .map(|value| &mut value.client_port_creation),
            || {
                factory
                    .client_builder()
                    .initial_max_slice_len(request_bytes)
                    .allocation_strategy(AllocationStrategy::Static)
                    .max_active_requests(depth)
                    .set_backpressure_handler(|_| BackpressureAction::DiscardDataAndFail)
                    .create()
                    .map_err(|error| {
                        use iceoryx2::service::port_factory::client::ClientCreateError;
                        let kind = if error == ClientCreateError::ExceedsMaxSupportedClients {
                            ErrorKind::WouldBlock
                        } else {
                            ErrorKind::Other
                        };
                        io::Error::new(kind, format!("create IPC client: {error}"))
                    })
            },
        )?;
        let (setup, notifications) = match timings {
            Some(value) => (
                Some(&mut value.notification_setup),
                Some(&mut value.notifications),
            ),
            None => (None, None),
        };
        let wake = timed(setup, || {
            endpoint.wake_using(
                false,
                1,
                &format!("client-{:032x}", port.id().value()),
                notifications,
            )
        })?;
        Ok(Self {
            port,
            factory,
            wake,
            node: node.clone(),
            server_id,
            server_monitor,
            read_poll: (cfg!(feature = "adaptive-poll") && server_polls).then(ReadBackoff::default),
        })
    }

    fn check_server(&self, mut timings: Option<&mut OwnerChecks>) -> io::Result<()> {
        time_check(timings.as_deref_mut().map(|t| &mut t.token), || {
            if !self.server_monitor.alive()? {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "original IPC storage owner stopped",
                ));
            }
            Ok(())
        })?;
        self.check_server_id(timings.map(|t| &mut t.server_id))
    }

    fn check_server_id(&self, timing: Option<&mut CheckTiming>) -> io::Result<()> {
        time_check(timing, || {
            let mut found = false;
            self.factory.dynamic_config().list_servers(|details| {
                found |= details.server_id == self.server_id;
                CallbackProgression::Continue
            });
            if !found {
                return Err(io::Error::new(
                    ErrorKind::NotConnected,
                    "IPC storage owner changed",
                ));
            }
            Ok(())
        })
    }

    pub fn send_raw(&self, bytes: &[u8]) -> io::Result<Pending> {
        if bytes.len() > MAX_MESSAGE_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "IPC request exceeds the message limit",
            ));
        }
        self.check_server(None)?;
        let mut request = self
            .port
            .loan_slice(bytes.len())
            .map_err(|error| ipc_error("loan IPC request", error))?;
        request.payload_mut().copy_from_slice(bytes);
        request.user_header_mut().server = self.server_id.value();
        let pending = request
            .send()
            .map_err(|error| ipc_error("send IPC request", error))?;
        if pending.number_of_server_connections() != 1 {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "request did not reach exactly one storage owner",
            ));
        }
        self.wake.notify("storage-owner")?;
        Ok(pending)
    }

    pub fn exchange(&self, header: Header, payload: &[u8], deadline: Instant) -> io::Result<Frame> {
        self.exchange_with_wait(header, payload, deadline, &mut EventWait)
    }

    pub fn exchange_with_wait(
        &self,
        header: Header,
        payload: &[u8],
        deadline: Instant,
        wait: &mut impl Wait,
    ) -> io::Result<Frame> {
        self.exchange_using(
            header,
            payload,
            deadline,
            wait,
            None,
            |header, bytes, copy| Frame {
                header,
                payload: timed(copy, || bytes.to_vec()),
            },
        )
    }

    pub(crate) fn exchange_using<T>(
        &self,
        header: Header,
        payload: &[u8],
        deadline: Instant,
        wait: &mut impl Wait,
        timings: Option<&mut ExchangeTimings>,
        consume: impl FnOnce(Header, &[u8], Option<&mut Duration>) -> T,
    ) -> io::Result<T> {
        let sampled = wait.sample_exchange(header);
        let mut host_timings = (sampled && timings.is_none()).then(ExchangeTimings::default);
        let mut timings = timings.or(host_timings.as_mut());
        let started = sampled.then(Instant::now);
        let result = self.exchange_inner(
            header,
            payload,
            deadline,
            wait,
            timings.as_deref_mut(),
            consume,
        );
        if let Some((timings, started)) = timings.zip(started) {
            let failed = match &result {
                Ok((status, _)) => *status != crate::Status::Ok,
                Err(_) => true,
            };
            wait.record_exchange(header, timings, started.elapsed(), failed);
        }
        result.map(|(_, value)| value)
    }

    fn submit(
        &self,
        header: Header,
        payload: &[u8],
        deadline: Instant,
        wait: &mut impl Wait,
        mut timings: Option<&mut ExchangeTimings>,
    ) -> io::Result<(Pending, Instant)> {
        wait.check_interrupts()?;
        remaining(deadline)?;
        timed(
            timings
                .as_deref_mut()
                .map(|value| &mut value.wait_preparation),
            || wait.prepare(Notifications(&self.wake)),
        )?;
        let mut encoded = [0; MAX_HEADER_BYTES];
        let encoded = timed(
            timings.as_deref_mut().map(|value| &mut value.encoding),
            || encode_header(header, payload, &mut encoded),
        )?;
        // This bound belongs to this submission only. Never reuse liveness across requests.
        let first_recheck = Instant::now() + WAKE_INTERVAL;
        self.check_server(timings.as_deref_mut().map(|t| &mut t.pre_send))?;
        let mut request = timed(
            timings.as_deref_mut().map(|value| &mut value.request_loan),
            || {
                self.port
                    .loan_slice(encoded.len() + payload.len())
                    .map_err(|error| ipc_error("loan IPC request", error))
            },
        )?;
        timed(
            timings.as_deref_mut().map(|value| &mut value.encoding),
            || {
                write_message(
                    encoded,
                    payload,
                    request.payload_mut(),
                    <[u8]>::copy_from_slice,
                )
            },
        )?;
        request.user_header_mut().server = self.server_id.value();
        wait.check_interrupts()?;
        remaining(deadline)?;
        let pending = timed(
            timings.as_deref_mut().map(|value| &mut value.request_send),
            || {
                request
                    .send()
                    .map_err(|error| ipc_error("send IPC request", error))
            },
        )?;
        if pending.number_of_server_connections() != 1 {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "request has no storage owner",
            ));
        }
        if self.read_poll.is_none() || header.operation != crate::Operation::Read {
            timed(timings.map(|value| &mut value.notification), || {
                self.wake.notify("storage-owner")
            })?;
        }
        Ok((pending, first_recheck))
    }

    pub(crate) fn submit_read(&self, header: Header, deadline: Instant) -> io::Result<PendingRead> {
        let (pending, _) = self.submit(header, &[], deadline, &mut EventWait, None)?;
        Ok(PendingRead {
            header,
            deadline,
            pending,
        })
    }

    pub(crate) fn next_read(
        &self,
        reads: &[PendingRead],
        block: bool,
    ) -> io::Result<Option<(usize, Response)>> {
        // Submission order is deadline order. A younger completion must not
        // keep an older stalled read alive.
        let deadline = reads[0].deadline;
        loop {
            remaining(deadline)?;
            // All response channels share one listener. Drain before scanning
            // every channel, never between candidates or just before sleeping.
            self.wake.drain()?;
            for (index, read) in reads.iter().enumerate() {
                if let Some(response) = self.receive_response(&read.pending)? {
                    return Ok(Some((index, response)));
                }
                if !read.pending.is_connected() {
                    if let Some(response) = self.receive_response(&read.pending)? {
                        return Ok(Some((index, response)));
                    }
                    return Err(io::Error::new(
                        ErrorKind::ConnectionAborted,
                        "storage owner dropped a read",
                    ));
                }
            }
            if let Err(error) = self.check_server(None) {
                // The last reply may have been queued just before owner exit.
                for (index, read) in reads.iter().enumerate() {
                    if let Some(response) = self.receive_response(&read.pending)? {
                        return Ok(Some((index, response)));
                    }
                }
                return Err(error);
            }
            if !block {
                return Ok(None);
            }
            self.wake.wait(remaining(deadline)?.min(WAKE_INTERVAL))?;
        }
    }

    fn exchange_inner<T>(
        &self,
        header: Header,
        payload: &[u8],
        deadline: Instant,
        wait: &mut impl Wait,
        mut timings: Option<&mut ExchangeTimings>,
        consume: impl FnOnce(Header, &[u8], Option<&mut Duration>) -> T,
    ) -> io::Result<(crate::Status, T)> {
        let (pending, recheck) =
            self.submit(header, payload, deadline, wait, timings.as_deref_mut())?;
        let mut first_recheck = Some(recheck);
        let read_poll = self
            .read_poll
            .as_ref()
            .filter(|_| header.operation == crate::Operation::Read);
        let response = loop {
            wait.check_interrupts()?;
            remaining(deadline)?;
            // External reactors observe readiness but do not consume event data.
            let response = self.poll_response(&pending, true, timings.as_deref_mut())?;
            if let Some(response) = response {
                break response;
            }
            if let (Some(backoff), Some(recheck)) = (read_poll, first_recheck) {
                let budget = backoff.spin_budget(wait.sync_read_sequence());
                let response = backoff.attempt(|| {
                    let until = deadline.min(recheck).min(Instant::now() + budget);
                    // Do not drain the event descriptor in the spin loop. A missed
                    // reply must still wake the ordinary host wait.
                    timed(timings.as_deref_mut().map(|t| &mut t.response_poll), || {
                        while Instant::now() < until {
                            std::hint::spin_loop();
                            if let Some(response) = self.receive_response(&pending)? {
                                return Ok(Some(response));
                            }
                        }
                        Ok(None)
                    })
                })?;
                wait.check_interrupts()?;
                remaining(deadline)?;
                if let Some(response) = response {
                    break response;
                }
            }
            // The first empty poll follows a fresh pre-send probe. Keep the ID and
            // connection checks, but don't probe the token back-to-back.
            let first_wait_until = first_recheck
                .take()
                .filter(|due| deadline > *due && Instant::now() < *due && pending.is_connected());
            let server_state = if first_wait_until.is_some() {
                self.check_server_id(timings.as_deref_mut().map(|t| &mut t.pending.server_id))
            } else {
                self.check_server(timings.as_deref_mut().map(|t| &mut t.pending))
            };
            if server_state.is_err() || !pending.is_connected() {
                // A final response can arrive between checking the queue and disconnection.
                if let Some(response) =
                    self.poll_response(&pending, false, timings.as_deref_mut())?
                {
                    break response;
                }
                return server_state.and(Err(io::Error::new(
                    ErrorKind::ConnectionAborted,
                    "storage owner dropped the request; outcome may be uncertain",
                )));
            }
            timed(
                timings.as_deref_mut().map(|value| &mut value.response_wait),
                || -> io::Result<()> {
                    let mut timeout = remaining(deadline)?.min(WAKE_INTERVAL);
                    if let Some(due) = first_wait_until {
                        timeout = timeout.min(due.saturating_duration_since(Instant::now()));
                    }
                    if !timeout.is_zero() {
                        wait.wait(Notifications(&self.wake), timeout)?;
                    }
                    Ok(())
                },
            )?;
        };
        let (poll, copy) = timings
            .map(|t| (&mut t.response_poll, &mut t.response_payload_copy))
            .unzip();
        timed(poll, || {
            let (reply, bytes) = decode_message_parts(response.payload())?;
            Ok((reply.status, consume(reply, bytes, copy)))
        })
    }

    fn poll_response(
        &self,
        pending: &Pending,
        drain: bool,
        timings: Option<&mut ExchangeTimings>,
    ) -> io::Result<Option<Response>> {
        timed(timings.map(|t| &mut t.response_poll), || {
            if drain {
                self.wake.drain()?;
            }
            self.receive_response(pending)
        })
    }

    fn receive_response(&self, pending: &Pending) -> io::Result<Option<Response>> {
        let Some(response) = pending
            .receive()
            .map_err(|error| ipc_error("receive IPC response", error))?
        else {
            return Ok(None);
        };
        if response.origin() != self.server_id {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "response came from a replacement storage owner",
            ));
        }
        Ok(Some(response))
    }
}

#[test]
fn longer_poll_requires_consecutive_host_reads_and_resets_on_contention() {
    for next in [None, Some(300), Some(302)] {
        let backoff = ReadBackoff::default();
        for count in 1..=16 {
            assert_eq!(backoff.spin_budget(Some(count)), READ_SPIN);
        }
        for count in 17..=300 {
            assert_eq!(backoff.spin_budget(Some(count)), SOLO_READ_SPIN);
        }
        assert_eq!(backoff.spin_budget(next), READ_SPIN);
        assert_eq!(backoff.spin_budget(next.map(|n| n + 1)), READ_SPIN);
    }
}

#[test]
fn read_poll_hit_resets_backoff_and_persistent_misses_pause_then_retry() -> io::Result<()> {
    let backoff = ReadBackoff::default();
    let miss = || backoff.attempt(|| Ok(None::<()>));
    for _ in 0..3 {
        miss()?;
    }
    assert_eq!(backoff.attempt(|| Ok(Some(())))?, Some(()));
    for _ in 0..4 {
        miss()?;
    }
    for _ in 0..16 {
        assert_eq!(backoff.attempt::<()>(|| panic!("should not spin"))?, None);
    }
    assert_eq!(backoff.attempt(|| Ok(Some(())))?, Some(()));
    Ok(())
}

pub fn cleanup_endpoint(root: impl AsRef<Path>) -> io::Result<()> {
    let endpoint = Endpoint::new(root.as_ref())?;
    cleanup_node(&endpoint.node)
}

fn cleanup_node(node: &Node<ipc::Service>) -> io::Result<()> {
    cleanup_config(node.config()).map(|_| ())
}

#[derive(Debug, Default)]
pub struct CleanupReport {
    pub deferred: usize,
}

pub fn cleanup_config(config: &Config) -> io::Result<CleanupReport> {
    let mut report = CleanupReport::default();
    let mut result = Ok(());
    Node::<ipc::Service>::list(config, |state| {
        if let NodeState::Dead(dead) = state {
            #[cfg(all(
                feature = "retained-token",
                target_os = "linux",
                target_pointer_width = "64"
            ))]
            let _guard = token::cleanup_guard();
            match cleanup_result(dead.try_remove_stale_resources()) {
                Ok(true) => report.deferred += 1,
                Ok(false) => {}
                Err(error) => {
                    result = Err(error);
                    return CallbackProgression::Stop;
                }
            }
        }
        CallbackProgression::Continue
    })
    .map_err(|error| ipc_error("list private IPC nodes", error))?;
    result?;
    if report.deferred > 0 {
        eprintln!(
            "pg_spd IPC: deferred cleanup of {} nodes owned by another cleaner",
            report.deferred
        );
    }
    Ok(report)
}

fn cleanup_result(result: Result<(), NodeCleanupFailure>) -> io::Result<bool> {
    match result {
        Ok(()) | Err(NodeCleanupFailure::ResourcesAlreadyCleanedUp) => Ok(false),
        Err(NodeCleanupFailure::AnotherInstanceIsCleaningUpTheNode) => Ok(true),
        Err(error) => Err(ipc_error("clean dead IPC node", error)),
    }
}

fn service_name(name: &str) -> io::Result<ServiceName> {
    name.try_into()
        .map_err(|error| ipc_error("IPC service name", error))
}

fn ipc_error(context: &str, error: impl Display) -> io::Error {
    io::Error::other(format!("{context}: {error}"))
}

pub(crate) fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| {
            io::Error::new(
                ErrorKind::TimedOut,
                "IPC completion deadline expired; request may have executed",
            )
        })
}
