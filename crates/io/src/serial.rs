use std::{
    io,
    path::PathBuf,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use pg_spd_protocol::{Frame, StoreIdentity, decode_message, shm};
use pg_spd_storage::{StorageBackendOps, store::PageStore};
use tokio::sync::mpsc as queue;

use crate::{ServerOptions, dispatch, request_error};

/// Start the IPC thread before the storage runtime pins its calling thread.
/// The endpoint is not published until the store owner has finished recovery.
pub fn with_serial_service(
    ipc: PathBuf,
    options: ServerOptions,
    stop: impl Fn() -> bool + Send + 'static,
    start_owner: impl FnOnce(SerialOwner) -> io::Result<()>,
) -> io::Result<()> {
    let (ready, mounted) = mpsc::sync_channel(1);
    let (submit, requests) = queue::channel(1);
    let (complete, replies) = mpsc::sync_channel(1);
    let ipc_thread =
        thread::Builder::new()
            .name("pg-spd-ipc".into())
            .spawn(move || -> io::Result<()> {
                let Some(identity) = mounted.recv().map_err(io::Error::other)? else {
                    return Err(io::Error::other("storage owner exited before IPC startup"));
                };
                drop(mounted);
                let server = shm::Server::create(&ipc, options.max_clients)?;
                println!(
                    "pg_spd_spdk_io: shared-memory service ready {} (max_clients={})",
                    ipc.display(),
                    options.max_clients
                );
                let outcome = receive(&server, identity, submit, replies, stop);
                let cleanup = server.cleanup_dead_nodes();
                if let Err(e) = &cleanup {
                    eprintln!("pg_spd_spdk_io: final IPC cleanup: {e}");
                }
                outcome.and(cleanup)
            })?;
    let outcome = start_owner(SerialOwner {
        ready: ready.clone(),
        requests,
        complete,
    });
    // Wake a listener still waiting because startup failed before entering the owner callback.
    let _ = ready.send(None);
    let frontend = ipc_thread
        .join()
        .map_err(|_| io::Error::other("serial IPC thread panicked"))?;
    if let Err(e) = &frontend {
        eprintln!("pg_spd_spdk_io: IPC thread: {e}");
    }
    outcome.and(frontend)
}

pub struct SerialOwner {
    ready: mpsc::SyncSender<Option<StoreIdentity>>,
    requests: queue::Receiver<Frame>,
    complete: mpsc::SyncSender<Frame>,
}

impl SerialOwner {
    /// Only owned frames cross the thread boundary. The owner executes one at a
    /// time, including accepted mutations whose client has since disconnected.
    pub async fn run(mut self, store: &mut PageStore<impl StorageBackendOps>) -> io::Result<()> {
        self.ready
            .try_send(Some(store.identity()))
            .map_err(io::Error::other)?;
        while let Some(frame) = self.requests.recv().await {
            let reply = dispatch(store, frame).await;
            if let Err(e) = self.complete.try_send(reply) {
                store.fence();
                return Err(io::Error::other(format!(
                    "delivering serial completion: {e}"
                )));
            }
        }
        store.sync().await
    }
}

fn receive(
    server: &shm::Server,
    identity: StoreIdentity,
    submit: queue::Sender<Frame>,
    replies: mpsc::Receiver<Frame>,
    stop: impl Fn() -> bool,
) -> io::Result<()> {
    let mut cleanup = Instant::now();
    while !stop() {
        if submit.is_closed() {
            return Err(io::Error::other("storage owner stopped"));
        }
        if Instant::now() >= cleanup {
            server.cleanup_dead_nodes()?;
            cleanup = Instant::now() + Duration::from_secs(1);
        }
        let Some(request) = server.receive()? else {
            if let Err(e) = server.wait()
                && e.kind() != io::ErrorKind::Interrupted
            {
                return Err(e);
            }
            continue;
        };
        let frame = match decode_message(request.payload()) {
            Ok(frame) => frame,
            Err(error) => {
                eprintln!("pg_spd_spdk_io: invalid shared-memory request: {error}");
                continue;
            }
        };
        let reply = if let Some(error) =
            request_error(frame.header, server.targets_this_server(&request), identity)
        {
            error
        } else {
            // This thread receives the reply before admitting the next request.
            submit
                .try_send(frame)
                .map_err(|e| io::Error::other(format!("submitting serial request: {e}")))?;
            replies
                .recv()
                .map_err(|_| io::Error::other("storage owner stopped before reply"))?
        };
        if let Err(e) = server.respond(&request, &reply) {
            eprintln!("pg_spd_spdk_io: completion not delivered: {e}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_ready_endpoint_without_recovered_store() -> io::Result<()> {
        let ipc = tempfile::tempdir()?;
        let error = with_serial_service(
            ipc.path().into(),
            ServerOptions::default(),
            || false,
            |_| Ok(()),
        )
        .expect_err("owner did not open a store");
        assert!(error.to_string().contains("before IPC startup"));
        assert!(ipc.path().read_dir()?.next().is_none());
        Ok(())
    }
}
