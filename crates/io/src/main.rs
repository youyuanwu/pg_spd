use std::{
    env,
    io::{self, ErrorKind},
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::AtomicBool},
};

use pg_spd_io::{Server, ServerOptions, file_options, file_runtime, store_config};
use pg_spd_protocol::shm;
use pg_spd_storage::{file::FileBackend, store::PageStore};
use signal_hook::consts::{SIGINT, SIGTERM};

fn main() -> ExitCode {
    match file_runtime().and_then(|runtime| runtime.block_on(run())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pg_spd_io: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let usage = || {
        io::Error::new(
            ErrorKind::InvalidInput,
            "usage: pg_spd_io init STORE CLUSTER_ID | pg_spd_io serve STORE IPC_DIR CLUSTER_ID [--max-clients N] (1..128 clients, default 8; 8 KiB pages)",
        )
    };
    let command = args.next().ok_or_else(usage)?;
    let store = PathBuf::from(args.next().ok_or_else(usage)?);
    let ipc_directory = if command == "serve" {
        Some(PathBuf::from(args.next().ok_or_else(usage)?))
    } else {
        None
    };
    let cluster_id = args
        .next()
        .and_then(|value| value.to_str().and_then(|value| value.parse::<u64>().ok()))
        .ok_or_else(usage)?;
    let mut options = ServerOptions::default();
    if let Some(flag) = args.next() {
        if command != "serve" || flag != "--max-clients" {
            return Err(usage());
        }
        options.max_clients = args
            .next()
            .and_then(|value| value.to_str().and_then(|value| value.parse::<usize>().ok()))
            .filter(|value| (1..=shm::MAX_CLIENTS).contains(value))
            .ok_or_else(usage)?;
    }
    if args.next().is_some() || (command != "init" && command != "serve") {
        return Err(usage());
    }
    let backend = FileBackend::open(store, file_options())?;
    let config = store_config(cluster_id);
    match ipc_directory {
        None => {
            PageStore::initialize(backend, config).await?;
            println!("pg_spd_io: initialized cluster {cluster_id}");
            Ok(())
        }
        Some(ipc_directory) => {
            let store = PageStore::open(backend, config).await?;
            let stop = Arc::new(AtomicBool::new(false));
            signal_hook::flag::register(SIGINT, stop.clone())?;
            signal_hook::flag::register(SIGTERM, stop.clone())?;
            let server = Server::bind(store, &ipc_directory, options)?;
            println!(
                "pg_spd_io: shared-memory service ready {} (max_clients={})",
                ipc_directory.display(),
                options.max_clients,
            );
            server.run_async(stop).await
        }
    }
}
