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

fn measure(clients: usize, same_fork: bool) -> io::Result<Value> {
    let mut service = Service::configured(3, true)?;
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
    let mib = (REQUESTS * PAGES * PAGE) as f64 / (1024.0 * 1024.0);
    Ok(json!({
        "clients": clients, "same_fork": same_fork, "reads": reads,
        "seconds": elapsed.as_secs_f64(), "payload_mib_per_second": mib / elapsed.as_secs_f64(),
    }))
}

#[test]
#[ignore = "opt-in fixed-work release read-overlap benchmark; see benchmark-infrastructure.md"]
fn fixed_work_16_page_reads() -> io::Result<()> {
    let mut cases = [(1, true), (2, true), (1, false), (2, false)];
    for repetition in 1..=3 {
        for (clients, same_fork) in cases {
            let mut row = measure(clients, same_fork)?;
            row["repetition"] = json!(repetition);
            println!("read_overlap {row}");
        }
        cases.reverse();
    }
    Ok(())
}
