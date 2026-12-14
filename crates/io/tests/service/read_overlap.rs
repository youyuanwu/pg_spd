use super::*;
use serde_json::{Value, json};

const PAGES: usize = 16;
const REQUESTS: usize = 16_384;

fn signal(service: &Service, signal: libc::c_int) -> io::Result<()> {
    let pid = service.child.as_ref().expect("owned service").id();
    if unsafe { libc::kill(pid as libc::pid_t, signal) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn measure(clients: usize, same_fork: bool, binary: &Path) -> io::Result<Value> {
    let mut service = Service::with_binary(3, true, binary)?;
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
        signal(&service, libc::SIGUSR1)?;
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
    signal(&service, libc::SIGUSR2)?;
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
    let mut binaries = vec![Path::new(env!("CARGO_BIN_EXE_pg_spd_io")).canonicalize()?];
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
