use std::{
    env, fs, io,
    os::{
        fd::AsRawFd,
        unix::fs::{OpenOptionsExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
};

use pg_spd_protocol::shm;
use pg_spd_service_file::{
    ReactorDepth, ReactorIpc, ReactorOwner, ServerOptions,
    profile::{capture::Capture, reactor::ReactorProfile},
    store_config, with_reactor_service,
};
use pg_spd_service_spdk::{
    APP_MEM_MIB, DEFAULT_OCF_CACHE_MIB, Mount, cache_device_with_size, with_bdev,
};
use pg_spd_storage::store::PageStore;
use serde_json::json;
use signal_hook::consts::{SIGINT, SIGTERM, SIGUSR1, SIGUSR2};
use spdk_io::SpdkApp;

// Register the file bdev's configuration method in the SPDK app.
#[link(name = "spdk_bdev_aio", kind = "static", modifiers = "+whole-archive")]
unsafe extern "C" {}

const DEVICE: &str = "PgSpdAio";
const IMAGE_BYTES: u64 = 256 << 20;

fn usage() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "usage: pg_spd_service_spdk init PRIVATE_STORE_DIR CLUSTER_ID | serve PRIVATE_STORE_DIR IPC_DIR CLUSTER_ID [--max-clients N] [--read-depth N | --io-depth N | --queue-writes] [--ocf-wt [--ocf-cache-mib N]] [--poll-ipc | --poll-ipc-yield] [--profile-every N --profile-output NEW_FILE [--capture-requests NEW_FILE]] (depth: 1, 2 or 4; OCF device: 64..80 MiB, default 64)",
    )
}

fn image(root: &Path, mode: Mount) -> io::Result<fs::File> {
    let meta = fs::metadata(root)?;
    if !meta.is_dir() || meta.permissions().mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "SPDK store requires an existing owner-only directory",
        ));
    }
    let image = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(mode == Mount::FormatNew)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(root.join("store.aio"))?;
    if !image.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular AIO image",
        ));
    }
    image.try_lock()?;
    if mode == Mount::FormatNew {
        image.set_len(IMAGE_BYTES)?;
        image.sync_all()?;
        fs::File::open(root)?.sync_all()?;
    } else if image.metadata()?.len() != IMAGE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected AIO image size",
        ));
    }
    Ok(image)
}

fn run() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let mode = match args.next().as_deref().and_then(|s| s.to_str()) {
        Some("init") => Mount::FormatNew,
        Some("serve") => Mount::Open,
        _ => return Err(usage()),
    };
    let root = PathBuf::from(args.next().ok_or_else(usage)?).canonicalize()?;
    let ipc = if mode == Mount::Open {
        Some(PathBuf::from(args.next().ok_or_else(usage)?))
    } else {
        None
    };
    let cluster_id = args
        .next()
        .and_then(|v| v.to_str()?.parse().ok())
        .filter(|id| *id != 0)
        .ok_or_else(usage)?;
    let mut max_clients = None;
    let mut depth = None;
    let mut cached = false;
    let mut cache_mib = None;
    let mut ipc_mode = ReactorIpc::Threaded;
    let mut every = None;
    let mut output = None;
    let mut capture_output = None;
    while let Some(flag) = args.next() {
        if ipc.is_none() {
            return Err(usage());
        }
        match flag.to_str() {
            Some("--max-clients") if max_clients.is_none() => {
                max_clients = Some(
                    args.next()
                        .and_then(|v| v.to_str()?.parse().ok())
                        .filter(|n| (1..=shm::MAX_CLIENTS).contains(n))
                        .ok_or_else(usage)?,
                );
            }
            Some(kind @ ("--read-depth" | "--io-depth")) if depth.is_none() => {
                let n = args
                    .next()
                    .and_then(|v| v.to_str()?.parse().ok())
                    .ok_or_else(usage)?;
                depth = Some(if kind == "--read-depth" {
                    ReactorDepth::Reads(n)
                } else {
                    ReactorDepth::Pages(n)
                });
            }
            Some("--ocf-wt") if !cached => cached = true,
            Some("--ocf-cache-mib") if cache_mib.is_none() => {
                cache_mib = Some(
                    args.next()
                        .and_then(|v| v.to_str()?.parse().ok())
                        .ok_or_else(usage)?,
                );
            }
            Some("--queue-writes") if depth.is_none() => depth = Some(ReactorDepth::QueuedWrites),
            Some("--poll-ipc") if ipc_mode == ReactorIpc::Threaded => ipc_mode = ReactorIpc::Poll,
            Some("--poll-ipc-yield") if ipc_mode == ReactorIpc::Threaded => {
                ipc_mode = ReactorIpc::PollYield
            }
            Some("--profile-every") if every.is_none() => {
                every = Some(
                    args.next()
                        .and_then(|v| v.to_str()?.parse().ok())
                        .ok_or_else(usage)?,
                );
            }
            Some("--profile-output") if output.is_none() => {
                output = Some(PathBuf::from(args.next().ok_or_else(usage)?));
            }
            Some("--capture-requests") if capture_output.is_none() => {
                capture_output = Some(PathBuf::from(args.next().ok_or_else(usage)?));
            }
            _ => return Err(usage()),
        }
    }
    if cache_mib.is_some() && !cached {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--ocf-cache-mib requires --ocf-wt",
        ));
    }
    let options = ServerOptions {
        max_clients: max_clients.unwrap_or(shm::DEFAULT_MAX_CLIENTS),
    };
    let stop = Arc::new(AtomicBool::new(false));
    signal_hook::flag::register(SIGINT, Arc::clone(&stop))?;
    signal_hook::flag::register(SIGTERM, Arc::clone(&stop))?;
    let config = store_config(cluster_id);
    let image = image(&root, mode)?;
    let mut commands = vec![json!({
        "method":"bdev_aio_create","params":{"name":DEVICE,"filename":format!("/proc/self/fd/{}", image.as_raw_fd()),"block_size":4096}
    })];
    let device = cache_device_with_size(
        &mut commands,
        DEVICE,
        cached.then_some(cache_mib.unwrap_or(DEFAULT_OCF_CACHE_MIB)),
    )?;
    #[cfg(feature = "telemetry")]
    let _telemetry = if ipc.is_some() {
        pg_spd_service_file::telemetry::Telemetry::start("pg_spd_service_spdk")?
    } else {
        None
    };
    let profiling = match (every, output) {
        (None, None) if capture_output.is_none() => None,
        (Some(every), Some(path)) => {
            let mut profile = ReactorProfile::new(every)?;
            let capture_file = capture_output.map(Capture::create_file).transpose()?;
            if capture_file.is_some() {
                profile.capture = Some(Capture::default());
            }
            signal_hook::flag::register(SIGUSR1, profile.started.clone())?;
            signal_hook::flag::register(SIGUSR2, profile.stopped.clone())?;
            Some((Arc::new(profile), fs::File::create_new(path)?, capture_file))
        }
        _ => return Err(usage()),
    };
    let rpc = root.join("spdk.sock");
    let devices = json!({"subsystems":[{"subsystem":"bdev","config":commands}]});
    let app =
        SpdkApp::builder()
            .name("pg_spd_service_spdk")
            .rpc_addr(rpc.to_str().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "non-UTF8 SPDK RPC path")
            })?)
            .json_data(&devices.to_string())
            .no_pci(true)
            .no_huge(true)
            .mem_size_mb(APP_MEM_MIB);
    let start = |owner: Option<ReactorOwner>| -> io::Result<()> {
        let (result_tx, result_rx) = mpsc::channel();
        app.run_async(move || async move {
            let result = with_bdev(
                device,
                mode,
                config.max_relations + 1,
                async move |backend| {
                    if let Some(owner) = owner {
                        let mut store = PageStore::open(backend, config).await?;
                        owner.run(&mut store).await
                    } else {
                        PageStore::initialize(backend, config).await?;
                        Ok(())
                    }
                },
            )
            .await;
            result_tx.send(result).expect("service owner awaits result");
        })?;
        result_rx.try_recv().map_err(io::Error::other)?
    };
    if let Some(ipc) = ipc {
        let outcome = with_reactor_service(
            ipc,
            options,
            depth.unwrap_or(ReactorDepth::Reads(1)),
            ipc_mode,
            profiling.as_ref().map(|(profile, _, _)| profile.clone()),
            move || stop.load(Ordering::Acquire),
            |owner| start(Some(owner)),
        );
        if let Some((profile, output, capture_file)) = profiling {
            if outcome.is_ok()
                && let Some(file) = capture_file
            {
                if !profile.stopped.load(Ordering::Relaxed) {
                    return Err(io::Error::other("request capture window was not closed"));
                }
                profile
                    .capture
                    .as_ref()
                    .expect("capture enabled")
                    .write(file)?;
            }
            let mut report = profile.report()?;
            report["status"] = json!(if outcome.is_ok() { "ok" } else { "failed" });
            if let Err(error) = serde_json::to_writer_pretty(output, &report) {
                if let Err(service_error) = &outcome {
                    eprintln!(
                        "pg_spd_service_spdk: service failed before profile output: {service_error}"
                    );
                }
                return Err(error.into());
            }
        }
        outcome?;
    } else {
        start(None)?;
        println!("pg_spd_service_spdk: initialized cluster {cluster_id}");
    }
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("pg_spd_service_spdk: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_never_formats_and_mounts_require_exclusive_ownership() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
        assert_eq!(
            image(dir.path(), Mount::Open).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let owner = image(dir.path(), Mount::FormatNew)?;
        assert_eq!(
            image(dir.path(), Mount::FormatNew).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            image(dir.path(), Mount::Open).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(owner);
        assert_eq!(
            image(dir.path(), Mount::Open)?.metadata()?.len(),
            IMAGE_BYTES
        );
        Ok(())
    }
}
