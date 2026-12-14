use std::{
    env,
    fs::File,
    io::{self, ErrorKind},
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, atomic::AtomicBool},
};

use pg_spd_io::{
    DEFAULT_STORE_MIB, Server, ServerOptions, file_runtime, profile::Profile, store_options,
};
use pg_spd_protocol::shm;
use pg_spd_storage::{file::FileBackend, store::PageStore};
use signal_hook::consts::{SIGINT, SIGTERM, SIGUSR1, SIGUSR2};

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
            "usage: pg_spd_io init STORE CLUSTER_ID [--store-mib N] | pg_spd_io serve STORE IPC_DIR CLUSTER_ID [--store-mib N] [--max-clients N] [--growth-reads] [--scoped-growth-sync [--prezero-growth]] [--profile-every N --profile-output NEW_FILE [--trace-reads] [--capture-requests NEW_FILE]] (1..512 MiB, default 64; 64 journal records/MiB; 1..128 clients, default 8; profiling 1..1000000, initially disabled; 8 KiB pages)",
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
    let mut profile_every = 0;
    let mut profile_output = None;
    let mut seen_max = false;
    let mut seen_profile = false;
    let mut trace_reads = false;
    let mut capture_output = None;
    let mut growth_reads = false;
    let mut scoped_growth_sync = false;
    let mut prezero_growth = false;
    let mut store_mib = None;
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--store-mib") if store_mib.is_none() => {
                store_mib = Some(
                    args.next()
                        .and_then(|value| value.to_str()?.parse::<u32>().ok())
                        .ok_or_else(usage)?,
                );
            }
            _ if command != "serve" => return Err(usage()),
            Some("--max-clients") if !seen_max => {
                seen_max = true;
                options.max_clients = args
                    .next()
                    .and_then(|value| value.to_str().and_then(|value| value.parse::<usize>().ok()))
                    .filter(|value| (1..=shm::MAX_CLIENTS).contains(value))
                    .ok_or_else(usage)?;
            }
            Some("--profile-every") if !seen_profile => {
                seen_profile = true;
                profile_every = args
                    .next()
                    .and_then(|value| value.to_str().and_then(|value| value.parse::<u32>().ok()))
                    .filter(|value| (1..=1_000_000).contains(value))
                    .ok_or_else(usage)?;
            }
            Some("--profile-output") if profile_output.is_none() => {
                profile_output = Some(PathBuf::from(args.next().ok_or_else(usage)?));
            }
            Some("--trace-reads") if !trace_reads => trace_reads = true,
            Some("--capture-requests") if capture_output.is_none() => {
                capture_output = Some(PathBuf::from(args.next().ok_or_else(usage)?))
            }
            Some("--growth-reads") if !growth_reads => growth_reads = true,
            Some("--scoped-growth-sync") if !scoped_growth_sync => scoped_growth_sync = true,
            Some("--prezero-growth") if !prezero_growth => prezero_growth = true,
            _ => return Err(usage()),
        }
    }
    if (command != "init" && command != "serve")
        || (profile_every != 0) != profile_output.is_some()
        || ((trace_reads || capture_output.is_some()) && profile_every == 0)
        || (prezero_growth && !scoped_growth_sync)
    {
        return Err(usage());
    }
    let (config, limits) = store_options(cluster_id, store_mib.unwrap_or(DEFAULT_STORE_MIB))?;
    let backend = FileBackend::open(store, limits)?;
    match ipc_directory {
        None => {
            PageStore::initialize(backend, config).await?;
            println!("pg_spd_io: initialized cluster {cluster_id}");
            Ok(())
        }
        Some(ipc_directory) => {
            let backend = if scoped_growth_sync {
                backend.with_scoped_growth_sync()
            } else {
                backend
            };
            let backend = if prezero_growth {
                backend.with_prezero_growth()
            } else {
                backend
            };
            let store = PageStore::open(backend, config).await?;
            let stop = Arc::new(AtomicBool::new(false));
            signal_hook::flag::register(SIGINT, stop.clone())?;
            signal_hook::flag::register(SIGTERM, stop.clone())?;
            let profiling = profile_output
                .map(|path| -> io::Result<_> {
                    let mut profile = Profile::new(profile_every)?;
                    use std::os::unix::fs::OpenOptionsExt;
                    let capture_file = capture_output
                        .map(|path| {
                            File::options()
                                .write(true)
                                .create_new(true)
                                .mode(0o600)
                                .open(path)
                        })
                        .transpose()?;
                    if capture_file.is_some() {
                        profile.capture = Some(Default::default());
                    }
                    Ok((
                        Arc::new(if trace_reads {
                            profile.with_read_trace()
                        } else {
                            profile
                        }),
                        File::create_new(path)?,
                        capture_file,
                    ))
                })
                .transpose()?;
            let mut server = Server::bind(store, &ipc_directory, options)?;
            if growth_reads {
                server = server.with_growth_reads();
            }
            if let Some((profile, _, _)) = &profiling {
                signal_hook::flag::register(SIGUSR1, profile.started.clone())?;
                signal_hook::flag::register(SIGUSR2, profile.stopped.clone())?;
                server = server.with_profile(profile.clone());
            }
            println!(
                "pg_spd_io: shared-memory service ready {} (max_clients={})",
                ipc_directory.display(),
                options.max_clients,
            );
            let outcome = server.run_async(stop).await;
            if let Some((profile, mut output, capture_file)) = profiling {
                if outcome.is_ok()
                    && let Some(file) = capture_file
                {
                    if !profile.stopped.load(std::sync::atomic::Ordering::Relaxed) {
                        return Err(io::Error::other("request capture window was not closed"));
                    }
                    profile
                        .capture
                        .as_ref()
                        .expect("capture enabled")
                        .write(file)?;
                }
                let mut report = profile.report()?;
                report["status"] = serde_json::json!(if outcome.is_ok() { "ok" } else { "failed" });
                if let Err(error) = serde_json::to_writer_pretty(&mut output, &report) {
                    if let Err(service_error) = &outcome {
                        eprintln!(
                            "pg_spd_io: service failed before profile output: {service_error}"
                        );
                    }
                    return Err(io::Error::other(error));
                }
            }
            outcome
        }
    }
}
