use super::*;
use pg_spd_protocol::client::ReadPipeline;
use serde_json::{Value, json};

const PAGES: usize = 16;
const REQUESTS: usize = 16_384;

#[test]
#[ignore = "Linux, release OCF-enabled PG_SPD_TEST_SPDK_SERVICE and disk-backed TMPDIR"]
fn single_port_pipeline() -> io::Result<()> {
    run_pipeline(None)
}

#[test]
#[ignore = "Linux, release OCF-enabled service and PG_SPD_SCAN_READS from scan_capture"]
fn scan_replay() -> io::Result<()> {
    let path = env::var_os("PG_SPD_SCAN_READS")
        .ok_or_else(|| io::Error::other("set PG_SPD_SCAN_READS"))?;
    let requests: Vec<(usize, usize)> =
        serde_json::from_reader(io::BufReader::new(File::open(path)?))?;
    assert!((1..=pg_spd_service_file::profile::capture::LIMIT).contains(&requests.len()));
    for &(block, count) in &requests {
        assert!((1..=PAGES).contains(&count) && block <= 2048 - count);
    }
    run_pipeline(Some(&requests))
}

fn run_pipeline(scan: Option<&[(usize, usize)]>) -> io::Result<()> {
    let binary = PathBuf::from(
        env::var_os("PG_SPD_TEST_SPDK_SERVICE")
            .ok_or_else(|| io::Error::other("set PG_SPD_TEST_SPDK_SERVICE"))?,
    )
    .canonicalize()?;
    let mut data = vec![0; 2048 * PAGE];
    for (block, page) in data.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
        for word in page.as_chunks_mut::<4>().0 {
            word.copy_from_slice(&(block as u32).to_le_bytes());
        }
    }
    for cached in [false, true] {
        let mut args = if scan.is_some() {
            vec!["--queue-writes", "--poll-ipc"]
        } else {
            vec!["--read-depth", "4", "--poll-ipc-yield"]
        };
        if cached {
            args.push("--ocf-wt");
        }
        let mut service = Service::with_args(1, 0, &binary, &args)?;
        if scan.is_some() {
            assert!(
                service
                    .log()
                    .contains("poll_ipc=true, yield_idle=false, write_queue_depth=4)")
            );
            let pid = service.child.as_ref().unwrap().id().to_string();
            assert!(
                Command::new("taskset")
                    .args(["-apc", "0", &pid])
                    .status()?
                    .success()
            );
            for task in fs::read_dir(format!("/proc/{pid}/task"))? {
                assert!(
                    fs::read_to_string(task?.path().join("status"))?
                        .lines()
                        .any(|s| s == "Cpus_allowed_list:\t0")
                );
            }
            assert!(
                fs::read_to_string("/proc/thread-self/status")?
                    .lines()
                    .any(|s| s == "Cpus_allowed_list:\t2")
            );
        } else {
            assert!(
                service
                    .log()
                    .contains("poll_ipc=true, yield_idle=true, read_depth=4)")
            );
        }
        {
            let mut client = service.client(2)?;
            client.create(MAIN, OperationMode::Normal)?;
            let chunks = data.as_chunks::<{ PAGES * PAGE }>().0;
            for (i, chunk) in chunks.iter().enumerate() {
                client.extend(MAIN, (i * PAGES) as u32, chunk)?;
            }
            let mut warm = vec![0; PAGES * PAGE];
            for (i, chunk) in chunks.iter().enumerate() {
                client.read_pages(MAIN, (i * PAGES) as u32, &mut warm)?;
                assert!(warm.as_slice() == chunk);
            }
        }
        let synthetic;
        let plans = if let Some(requests) = scan {
            vec![requests]
        } else {
            synthetic = [
                (0..1024).map(|i| ((i * 977) % 2048, 1)).collect::<Vec<_>>(),
                (0..1024).map(|i| ((i * PAGES) % 2048, PAGES)).collect(),
            ];
            synthetic.iter().map(Vec::as_slice).collect()
        };
        let mut order = [0, 1, 2, 4];
        for repetition in 1..=order.len() {
            for requests in &plans {
                for depth in order {
                    let mut row = pipeline_window(&service, &data, requests, depth)?;
                    if scan.is_none() {
                        row["pages"] = json!(requests[0].1);
                    }
                    row["ocf_wt"] = json!(cached);
                    row["repetition"] = json!(repetition);
                    println!("pipeline {row}");
                }
            }
            order.rotate_left(1);
        }
        service.stop(false)?;
    }
    Ok(())
}

fn runtime_ns(task: &str) -> io::Result<u64> {
    fs::read_to_string(format!("/proc/{task}/schedstat"))?
        .split_whitespace()
        .next()
        .ok_or_else(|| io::Error::other("missing task runtime"))?
        .parse()
        .map_err(io::Error::other)
}

fn pipeline_window(
    service: &Service,
    data: &[u8],
    requests: &[(usize, usize)],
    depth: usize,
) -> io::Result<Value> {
    let n = requests.len();
    let mut buffer = vec![0; PAGES * PAGE];
    let mut latency = Vec::with_capacity(n);
    let mut pending = Vec::with_capacity(depth);
    let mut pipeline = (depth > 0)
        .then(|| ReadPipeline::connect(&service.ipc, IDENTITY, 3, TIMEOUT, depth))
        .transpose()?;
    let mut sync = (depth == 0).then(|| service.client(3)).transpose()?;
    let pid = service.child.as_ref().unwrap().id().to_string();
    let client_cpu = runtime_ns("thread-self")?;
    let reactor_cpu = runtime_ns(&pid)?;
    let start = Instant::now();
    let mut submitted = 0;
    for &(block, count) in requests {
        let (offset, pages, sent) = if let Some(client) = &mut pipeline {
            while pending.len() < depth && submitted < n {
                let (offset, pages) = requests[submitted];
                let sent = Instant::now();
                let id = client.submit(MAIN, offset as u32, pages as u32)?;
                pending.push((id, offset, pages, sent));
                submitted += 1;
            }
            let id = client.wait_next(|request, result| -> io::Result<_> {
                buffer[..request.count as usize * PAGE].copy_from_slice(result?);
                Ok(request.request_id)
            })??;
            let index = pending
                .iter()
                .position(|entry| entry.0 == id)
                .expect("unknown reply");
            let (_, offset, pages, sent) = pending.swap_remove(index);
            (offset, pages, sent)
        } else {
            let sent = Instant::now();
            sync.as_mut()
                .unwrap()
                .read_pages(MAIN, block as u32, &mut buffer[..count * PAGE])?;
            (block, count, sent)
        };
        latency.push(sent.elapsed().as_nanos() as u64);
        assert!(
            buffer[..pages * PAGE] == data[offset * PAGE..(offset + pages) * PAGE],
            "wrong block at {offset}"
        );
    }
    let elapsed = start.elapsed();
    let reactor_ns = runtime_ns(&pid)? - reactor_cpu;
    let client_ns = runtime_ns("thread-self")? - client_cpu;
    assert!(pending.is_empty());
    latency.sort_unstable();
    Ok(
        json!({"depth":depth, "requests":n, "total_pages":requests.iter().map(|r|r.1).sum::<usize>(),
        "seconds":elapsed.as_secs_f64(), "reads_per_second":n as f64 / elapsed.as_secs_f64(),
        "p99_ns":latency[(n*99).div_ceil(100)-1], "reactor_ns":reactor_ns, "client_ns":client_ns}),
    )
}

fn measure(clients: usize, same_fork: bool, binary: &Path) -> io::Result<Value> {
    let mut service = Service::with_binary(3, 64, binary)?;
    let ranges = [
        (MAIN, 0),
        if same_fork {
            (MAIN, PAGES as u32)
        } else {
            (OTHER, 0)
        },
    ];
    let expected = [vec![19; PAGES * PAGE], vec![37; PAGES * PAGE]];
    let mut control = service.client(10)?;
    for (i, &(relation, block)) in ranges.iter().enumerate() {
        if block == 0 {
            control.create(relation, OperationMode::Normal)?;
        }
        control.extend(relation, block, &expected[i])?;
        let mut warm = vec![0; PAGES * PAGE];
        control.read_pages(relation, block, &mut warm)?;
        assert!(warm == expected[i], "warmup returned incorrect contents");
    }

    let ipc = &service.ipc;
    let elapsed = thread::scope(|scope| -> io::Result<Duration> {
        let mut workers = Vec::new();
        let mut starters = Vec::new();
        for lane in 0..clients {
            let (initialized, ready) = mpsc::channel();
            let (go, start) = mpsc::channel();
            let expected = &expected;
            workers.push(scope.spawn(move || -> io::Result<Instant> {
                let mut client = Client::connect(ipc, IDENTITY, 20 + lane as u64, TIMEOUT)?;
                let mut buffer = vec![0; PAGES * PAGE];
                initialized.send(()).map_err(io::Error::other)?;
                start.recv_timeout(TIMEOUT * 3).map_err(io::Error::other)?;
                let deadline = Instant::now() + Duration::from_secs(30);
                for i in (lane..REQUESTS).step_by(clients) {
                    if Instant::now() >= deadline {
                        return Err(io::Error::new(ErrorKind::TimedOut, "read overlap run"));
                    }
                    let (relation, block) = ranges[i % 2];
                    client.read_pages(relation, block, &mut buffer)?;
                    if buffer != expected[i % 2] {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "incorrect range contents",
                        ));
                    }
                }
                Ok(Instant::now())
            }));
            if ready.recv_timeout(TIMEOUT * 2).is_err() {
                drop(go);
                // Preserve the worker's setup error rather than just a disconnected channel.
                workers
                    .pop()
                    .expect("current worker")
                    .join()
                    .expect("worker panicked")?;
                return Err(io::Error::new(ErrorKind::TimedOut, "read client setup"));
            }
            starters.push(go);
        }
        service.signal(libc::SIGUSR1)?;
        control.ping()?;
        let start = Instant::now();
        for go in starters {
            go.send(()).map_err(io::Error::other)?;
        }
        let mut last = start;
        for worker in workers {
            last = last.max(worker.join().expect("read client panicked")?);
        }
        Ok(last - start)
    })?;
    service.signal(libc::SIGUSR2)?;
    drop(control);
    service.stop(false)?;
    let report: Value =
        serde_json::from_slice(&fs::read(service.directory.path().join("profile.json"))?)?;
    assert_eq!(report["status"], "ok");
    assert_eq!(report["started"], true);
    assert_eq!(report["stopped"], true);
    let reads = &report["reads"];
    assert_eq!(reads["requests"], REQUESTS);
    assert_eq!(
        reads["requests_by_page_count"],
        json!({PAGES.to_string(): REQUESTS})
    );
    let read = &report["operations"]["read"];
    let submit = &read["stages"]["worker_queue"];
    let reap = &report["successful_read_replies"]["exact_128k"]["worker_to_coordinator"];
    assert_eq!(read["failed"], 0);
    assert_eq!(read["unfinished"], 0);
    assert!(read["attempted"].as_u64().expect("sampled reads") > 0);
    assert_eq!(submit["samples"], read["attempted"]);
    assert_eq!(reap["samples"], read["attempted"]);
    let mib = (REQUESTS * PAGES * PAGE) as f64 / (1024.0 * 1024.0);
    Ok(json!({
        "clients": clients, "same_fork": same_fork, "reads": reads,
        "service": binary, "handoff_samples": read["attempted"],
        "submit_to_worker_ns": submit["total_ns"].as_u64().expect("dispatch total"),
        "worker_to_coordinator_ns": reap["total_ns"].as_u64().expect("completion total"),
        "seconds": elapsed.as_secs_f64(), "payload_mib_per_second": mib / elapsed.as_secs_f64(),
    }))
}

#[test]
#[ignore = "opt-in fixed-work release read-overlap benchmark; see benchmark-infrastructure.md"]
fn fixed_work_16_page_reads() -> io::Result<()> {
    let mut cases = [(1, true), (2, true), (1, false), (2, false)];
    let mut binaries = vec![Path::new(env!("CARGO_BIN_EXE_pg_spd_service_file")).canonicalize()?];
    if let Some(comparison) = env::var_os("PG_SPD_COMPARE_SERVICE") {
        let comparison = Path::new(&comparison).canonicalize()?;
        assert_ne!(
            comparison, binaries[0],
            "comparison must be a different service"
        );
        binaries.push(comparison);
    }
    for repetition in 1..=3 {
        for (clients, same_fork) in cases {
            for binary in &binaries {
                let mut row = measure(clients, same_fork, binary)?;
                row["repetition"] = json!(repetition);
                println!("read_overlap {row}");
            }
        }
        cases.reverse();
        binaries.reverse();
    }
    Ok(())
}
