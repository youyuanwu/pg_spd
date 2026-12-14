//! Fixed-work transport comparison. This entire module is compiled only into libtest.
use super::*;
use crate::{
    file_runtime,
    profile::capture::{LIMIT, Stream},
    store_options,
};
use pg_spd_protocol::{RelationId, StoreIdentity};
use pg_spd_storage::store::OperationMode;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    io::{BufReader, ErrorKind},
    path::{Path, PathBuf},
    process::Command,
    sync::mpsc,
    thread,
};

pub(super) mod transport;
use super::tests::support::{TestDirectory, private_dir};
use transport::{Depths, LocalClient, channel};

const TIMEOUT: Duration = Duration::from_secs(10);
const PAGE: usize = 8192;
const STORE_MIB: u32 = 448;
type Image = BTreeMap<RelationId, Vec<u64>>;

fn invalid(msg: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, msg)
}
fn index(h: Header) -> io::Result<usize> {
    usize::try_from(h.request_id)
        .ok()
        .and_then(|i| i.checked_sub(1))
        .ok_or_else(|| invalid("invalid replay ordinal"))
}
fn path_var(name: &str) -> io::Result<PathBuf> {
    env::var_os(name)
        .map(PathBuf::from)
        .ok_or_else(|| invalid(&format!("set {name}")))
}

struct Step {
    h: Header,
    outstanding: Vec<usize>,
    batch_end: usize,
    value: u32,
    read: Vec<u64>,
}
struct Plan {
    setup: Vec<Header>,
    steps: Vec<Step>,
    final_image: Image,
    lanes: BTreeSet<u64>,
    identity: StoreIdentity,
}

fn pattern(ordinal: usize, page: usize) -> u64 {
    ((ordinal as u64 + 1) << 16) | page as u64
}

// Model only the operations in the permanent update fixture. Setup payloads are all zero;
// each timed write gets a unique pattern per ordinal/page, independent of transport.
fn apply(image: &mut Image, h: Header, ordinal: Option<usize>) -> io::Result<(u32, Vec<u64>)> {
    if matches!(
        h.operation,
        Operation::Hello | Operation::Ping | Operation::Sync | Operation::CheckpointSyncWithReads
    ) {
        return Ok((0, vec![]));
    }
    let rel = h.relation.ok_or_else(|| invalid("missing replay fork"))?;
    let start = h.block as usize;
    let end = start + h.count as usize;
    let mut read = vec![];
    let value = match h.operation {
        Operation::Exists => u32::from(image.contains_key(&rel)),
        Operation::Create => {
            if image.contains_key(&rel) && h.mode == OperationMode::Normal {
                return Err(invalid("duplicate replay create"));
            }
            image.entry(rel).or_default();
            0
        }
        Operation::Drop => {
            image.remove(&rel);
            0
        }
        op => {
            let pages = image
                .get_mut(&rel)
                .ok_or_else(|| invalid("replay refers to missing fork"))?;
            match op {
                Operation::Nblocks => pages.len() as u32,
                Operation::Extend | Operation::ZeroExtend => {
                    if start < pages.len() || end > 8192 {
                        return Err(invalid("invalid or over-budget growth"));
                    }
                    pages.resize(end, 0);
                    if op == Operation::Extend
                        && let Some(i) = ordinal
                    {
                        for (p, token) in pages[start..end].iter_mut().enumerate() {
                            *token = pattern(i, p);
                        }
                    }
                    0
                }
                Operation::Truncate => {
                    if start > pages.len() {
                        return Err(invalid("truncate beyond EOF"));
                    }
                    pages.truncate(start);
                    0
                }
                Operation::Read => {
                    read = pages
                        .get(start..end)
                        .ok_or_else(|| invalid("read beyond EOF"))?
                        .to_vec();
                    h.count
                }
                Operation::Write | Operation::BufferedWrite => {
                    let i = ordinal.ok_or_else(|| invalid("unexpected setup overwrite"))?;
                    for (p, t) in pages
                        .get_mut(start..end)
                        .ok_or_else(|| invalid("write beyond EOF"))?
                        .iter_mut()
                        .enumerate()
                    {
                        *t = pattern(i, p);
                    }
                    0
                }
                _ => unreachable!(),
            }
        }
    };
    if image.len() > 128 || image.values().map(Vec::len).sum::<usize>() > 8192 {
        return Err(invalid("replay image exceeds fixture bounds"));
    }
    Ok((value, read))
}

impl Plan {
    fn load(path: &Path) -> io::Result<Self> {
        let file = fs::File::open(path)?;
        if file.metadata()?.len() > 64 << 20 {
            return Err(invalid("capture exceeds file budget"));
        }
        let stream: Stream = serde_json::from_reader(BufReader::new(file))?;
        if stream.setup.len() + stream.requests.len() > LIMIT || stream.requests.is_empty() {
            return Err(invalid("invalid capture size"));
        }
        let setup = stream
            .setup
            .iter()
            .map(|b| Header::decode(b))
            .collect::<io::Result<Vec<_>>>()?;
        let identity = setup
            .first()
            .ok_or_else(|| invalid("missing geometry"))?
            .identity;
        if identity.page_size != PAGE as u32 {
            return Err(invalid("expected 8 KiB pages"));
        }
        let mut image = Image::new();
        for &h in &setup {
            h.validate_request()?;
            if h.identity != identity
                || !matches!(
                    h.operation,
                    Operation::Create
                        | Operation::Drop
                        | Operation::Extend
                        | Operation::ZeroExtend
                        | Operation::Truncate
                )
            {
                return Err(invalid("invalid setup record"));
            }
            apply(&mut image, h, None)?;
        }
        let mut lanes = BTreeSet::new();
        let mut steps = Vec::<Step>::new();
        for (i, e) in stream.requests.into_iter().enumerate() {
            let mut h = Header::decode(&e.header)?;
            h.validate_request()?;
            if h.identity != identity
                || e.outstanding.len() >= shm::DEFAULT_MAX_CLIENTS
                || e.outstanding.iter().enumerate().any(|(j, &p)| {
                    p >= i
                        || steps[p].h.client_id == h.client_id
                        || e.outstanding[..j].contains(&p)
                        || (p + 1 < i && !steps[i - 1].outstanding.contains(&p))
                })
            {
                return Err(invalid("invalid captured concurrency or identity"));
            }
            let (value, read) = apply(&mut image, h, Some(i))?;
            if e.reply_count != Some(value) {
                return Err(invalid("capture reply differs from replay model"));
            }
            lanes.insert(h.client_id);
            h.request_id = (i + 1) as u64;
            steps.push(Step {
                h,
                outstanding: e.outstanding,
                batch_end: 0,
                value,
                read,
            });
        }
        if !(4..=shm::DEFAULT_MAX_CLIENTS).contains(&lanes.len()) {
            return Err(invalid("expected bounded four-client update capture"));
        }
        let mut h = Header::request(Operation::Sync, identity, *lanes.first().unwrap());
        h.request_id = (steps.len() + 1) as u64;
        steps.push(Step {
            h,
            outstanding: vec![],
            batch_end: 0,
            value: 0,
            read: vec![],
        });
        set_batches(&mut steps);
        Ok(Self {
            setup,
            identity,
            steps,
            lanes,
            final_image: image,
        })
    }

    fn seed(&self, path: &Path) -> io::Result<()> {
        let (cfg, opts) = store_options(self.identity.cluster_id, STORE_MIB)?;
        file_runtime()?.block_on(async {
            let mut store = PageStore::initialize(FileBackend::open(path, opts)?, cfg).await?;
            for &h in &self.setup {
                let f = dispatch(
                    &mut store,
                    Frame {
                        header: h,
                        payload: vec![0; h.payload_len as usize],
                    },
                )
                .await;
                if f.header.status != Status::Ok {
                    return Err(invalid("seed lifecycle failed"));
                }
            }
            store.sync().await
        })
    }
    fn verify(&self, path: &Path) -> io::Result<()> {
        let (cfg, opts) = store_options(self.identity.cluster_id, STORE_MIB)?;
        file_runtime()?.block_on(async {
            let mut store = PageStore::open(FileBackend::open(path, opts)?, cfg).await?;
            let mut buf = vec![0; PAGE * 32];
            for (&fork, tokens) in &self.final_image {
                if store.nblocks(fork)? as usize != tokens.len() {
                    return Err(invalid("reopened EOF differs"));
                }
                for (i, chunk) in tokens.chunks(32).enumerate() {
                    let bytes = &mut buf[..chunk.len() * PAGE];
                    store.read_pages(fork, (i * 32) as u32, bytes).await?;
                    check_pages(bytes, chunk)?;
                }
            }
            Ok(())
        })
    }
}

// A batch contains only consecutive admissions that actually overlapped in the capture.
fn set_batches(steps: &mut [Step]) {
    let mut start = 0;
    while start < steps.len() {
        let mut end = start + 1;
        while end < steps.len() && (start..end).all(|i| steps[end].outstanding.contains(&i)) {
            end += 1;
        }
        for step in &mut steps[start..end] {
            step.batch_end = end;
        }
        start = end;
    }
}

fn check_pages(bytes: &[u8], tokens: &[u64]) -> io::Result<()> {
    if bytes.len() != tokens.len() * PAGE
        || bytes
            .as_chunks::<PAGE>()
            .0
            .iter()
            .zip(tokens)
            .any(|(page, t)| {
                page.as_chunks::<8>()
                    .0
                    .iter()
                    .any(|v| *v != t.to_le_bytes())
            })
    {
        return Err(invalid("replayed page contents differ"));
    }
    Ok(())
}

#[test]
fn matched_batches_do_not_chain_nonoverlapping_requests() {
    let h = Header::request(
        Operation::Ping,
        StoreIdentity {
            cluster_id: 1,
            page_size: 8192,
        },
        1,
    );
    let mut steps =
        [vec![], vec![0], vec![1], vec![1, 2], vec![], vec![4]].map(|outstanding| Step {
            h,
            outstanding,
            batch_end: 0,
            value: 0,
            read: vec![],
        });
    set_batches(&mut steps);
    assert_eq!(steps.map(|s| s.batch_end), [2, 2, 4, 4, 6, 6]);
}

enum Client {
    Ipc(Box<shm::Client>),
    Local(LocalClient),
}
impl Client {
    fn execute(&self, s: &Step) -> io::Result<Duration> {
        let mut payload = vec![0; s.h.payload_len as usize];
        for (p, page) in payload.as_chunks_mut::<PAGE>().0.iter_mut().enumerate() {
            page.as_chunks_mut::<8>()
                .0
                .fill(pattern(index(s.h)?, p).to_le_bytes());
        }
        let start = Instant::now();
        let f = match self {
            Self::Ipc(c) => c.exchange(s.h, &payload, start + TIMEOUT)?,
            Self::Local(c) => c.exchange(s.h, &payload)?,
        };
        let elapsed = start.elapsed();
        if f.header != s.h.response(Status::Ok, s.value, s.read.len() * PAGE) {
            return Err(invalid("replay reply header differs"));
        }
        check_pages(&f.payload, &s.read)?;
        Ok(elapsed)
    }
}

fn drive(plan: &Plan, ipc: &Path, local: Option<LocalClient>) -> io::Result<Value> {
    thread::scope(|scope| {
        let (done, completed) = mpsc::channel();
        let mut lanes = BTreeMap::new();
        let mut workers = vec![];
        for &pid in &plan.lanes {
            let (send, recv) = mpsc::sync_channel::<usize>(1);
            let (ready, started) = mpsc::channel();
            let local = local.clone();
            let done = done.clone();
            workers.push(scope.spawn(move || -> io::Result<()> {
                let client = match local {
                    Some(l) => Client::Local(l),
                    None => Client::Ipc(Box::new(shm::Client::open(ipc)?)),
                };
                ready.send(()).map_err(io::Error::other)?;
                while let Ok(i) = recv.recv() {
                    done.send((i, client.execute(&plan.steps[i])))
                        .map_err(io::Error::other)?;
                }
                Ok(())
            }));
            if let Err(e) = started.recv_timeout(TIMEOUT) {
                drop(send);
                workers
                    .pop()
                    .expect("starting client")
                    .join()
                    .map_err(|_| invalid("client setup panicked"))??;
                return Err(io::Error::other(e));
            }
            lanes.insert(pid, send);
        }
        drop(done);
        let n = plan.steps.len() - 1;
        let mut next = 0;
        let mut active = BTreeSet::new();
        let mut by_op = BTreeMap::new();
        let start = Instant::now();
        while next < n {
            let end = plan.steps[next].batch_end;
            while next < end {
                let h = plan.steps[next].h;
                lanes[&h.client_id].send(next).map_err(io::Error::other)?;
                active.insert(next);
                next += 1;
            }
            while !active.is_empty() {
                let (i, t) = completed.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
                if !active.remove(&i) {
                    return Err(invalid("unmatched driver completion"));
                }
                by_op
                    .entry(format!("{:?}", plan.steps[i].h.operation))
                    .or_insert_with(Vec::new)
                    .push(t?.as_secs_f64() * 1e6);
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        lanes[&plan.steps[n].h.client_id]
            .send(n)
            .map_err(io::Error::other)?;
        let (i, t) = completed.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
        let final_sync = t?;
        if i != n {
            return Err(invalid("missing final barrier"));
        }
        let inclusive = start.elapsed().as_secs_f64();
        drop(lanes);
        for w in workers {
            w.join().map_err(|_| invalid("replay client panicked"))??;
        }
        let operations:BTreeMap<_,_>=by_op.into_iter().map(|(op,mut times)|{
            times.sort_unstable_by(f64::total_cmp);let n=times.len();
            (op,json!({"count":n,"mean_us":times.iter().sum::<f64>()/n as f64,"p95_us":times[(95*n).div_ceil(100)-1],"p99_us":times[(99*n).div_ceil(100)-1]}))
        }).collect();
        Ok(
            json!({"requests":n,"lanes":plan.lanes.len(),"driver_pid":std::process::id(),"seconds":seconds,"requests_per_second":n as f64/seconds,
            "final_sync_seconds":final_sync.as_secs_f64(),"inclusive_seconds":inclusive,"operations":operations}),
        )
    })
}

#[test]
#[ignore = "child of the isolated transport replay"]
fn ipc_driver_child() -> io::Result<()> {
    let plan = Plan::load(&path_var("PG_SPD_REPLAY_INPUT")?)?;
    let row = drive(&plan, &path_var("PG_SPD_REPLAY_IPC")?, None)?;
    serde_json::to_writer(
        fs::File::create_new(path_var("PG_SPD_REPLAY_CHILD_RESULT")?)?,
        &row,
    )?;
    Ok(())
}

fn ipc_driver(ipc: &Path, output: &Path) -> io::Result<Value> {
    let mut child = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "coordinator::replay::ipc_driver_child",
            "--ignored",
        ])
        .env("PG_SPD_REPLAY_IPC", ipc)
        .env("PG_SPD_REPLAY_CHILD_RESULT", output)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        if let Some(status) = child.try_wait()? {
            if !status.success() {
                return Err(invalid("IPC replay driver failed"));
            }
            return Ok(serde_json::from_reader(fs::File::open(output)?)?);
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            return Err(io::Error::new(ErrorKind::TimedOut, "IPC replay timed out"));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Arm {
    Ipc,
    Local,
    Scoped,
    Prezero,
}

impl Arm {
    fn name(self) -> &'static str {
        match self {
            Self::Ipc => "iceoryx2",
            Self::Local => "in-process",
            Self::Scoped => "scoped",
            Self::Prezero => "prezero",
        }
    }
}

fn measure(plan: Arc<Plan>, seed: &Path, out: &Path, arm: Arm) -> io::Result<Value> {
    let local = arm == Arm::Local;
    let tmp = TestDirectory::new()?;
    let store = private_dir(tmp.path(), "store")?;
    for entry in fs::read_dir(seed)? {
        let e = entry?;
        fs::copy(e.path(), store.join(e.file_name()))?;
    }
    let (client, port) = if local {
        let (c, p) = channel()?;
        (Some(c), Some(p))
    } else {
        (None, None)
    };
    let stop = Arc::new(AtomicBool::new(false));
    let (ready, rx) = mpsc::channel();
    let (mut row, depths) = thread::scope(|scope| -> io::Result<_> {
        let path = &store;
        let ipc = tmp.ipc();
        let p = plan.clone();
        let flag = stop.clone();
        let server = scope.spawn(move || -> io::Result<Depths> {
            let (cfg, opts) = store_options(p.identity.cluster_id, STORE_MIB)?;
            file_runtime()?.block_on(async {
                let backend = FileBackend::open(path, opts)?;
                let backend = match arm {
                    Arm::Ipc | Arm::Local => backend,
                    Arm::Scoped => backend.with_scoped_growth_sync(),
                    Arm::Prezero => backend.with_scoped_growth_sync().with_prezero_growth(),
                };
                let store = PageStore::open(backend, cfg).await?;
                let t = shm::Server::create(ipc, shm::DEFAULT_MAX_CLIENTS)?;
                let mut owner = Coordinator::new(store, t, shm::DEFAULT_MAX_CLIENTS);
                let result = owner.transport.replay(port, p);
                ready.send(()).map_err(io::Error::other)?;
                owner.run(flag).await?;
                result
                    .get()
                    .copied()
                    .ok_or_else(|| invalid("missing replay admission counts"))
            })
        });
        struct StopOnDrop<'a>(&'a AtomicBool);
        impl Drop for StopOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let guard = StopOnDrop(&stop);
        let run = rx
            .recv_timeout(TIMEOUT)
            .map_err(io::Error::other)
            .and_then(|()| {
                if let Some(c) = client {
                    drive(&plan, ipc, Some(c))
                } else {
                    ipc_driver(ipc, &out.join("driver.json"))
                }
            });
        drop(guard);
        let server_result = server.join().map_err(|_| invalid("coordinator panicked"))?;
        if let Err(e) = &server_result {
            eprintln!("coordinator failed: {e}");
        }
        Ok((run?, server_result?))
    })?;
    plan.verify(&store)?;
    if (row["driver_pid"] == std::process::id()) != local
        || depths.iter().sum::<usize>() + 1 != plan.steps.len()
    {
        return Err(invalid("incorrect process placement or request counts"));
    }
    row["server_pid"] = json!(std::process::id());
    row["admissions_by_depth"] = json!(depths);
    row["transport"] = json!(if local { "in-process" } else { "iceoryx2" });
    row["arm"] = json!(arm.name());
    serde_json::to_writer_pretty(fs::File::create_new(out.join("result.json"))?, &row)?;
    Ok(row)
}

#[test]
#[ignore = "requires an update capture and disk-backed TMPDIR; see benchmark-infrastructure.md"]
fn compare_transports() -> io::Result<()> {
    compare([Arm::Ipc, Arm::Local])
}

#[test]
#[ignore = "requires an update capture and disk-backed TMPDIR; see benchmark-infrastructure.md"]
fn compare_service_zero_growth() -> io::Result<()> {
    compare([Arm::Scoped, Arm::Prezero])
}

fn compare(arms: [Arm; 2]) -> io::Result<()> {
    let input = path_var("PG_SPD_REPLAY_INPUT")?;
    let output = path_var("PG_SPD_REPLAY_OUTPUT")?;
    let plan = Arc::new(Plan::load(&input)?);
    if arms.contains(&Arm::Prezero) {
        let mut grows = plan
            .steps
            .iter()
            .filter(|s| matches!(s.h.operation, Operation::Extend | Operation::ZeroExtend))
            .peekable();
        if grows.peek().is_none()
            || !grows.all(|s| s.h.operation == Operation::ZeroExtend && s.h.count == 1)
        {
            return Err(invalid("expected captured single-page zero growth"));
        }
    }
    let tmp = tempfile::tempdir()?;
    let stat = Command::new("stat")
        .args(["-f", "--format=%T %a %S", "--"])
        .arg(tmp.path())
        .output()?;
    let text = std::str::from_utf8(&stat.stdout).map_err(io::Error::other)?;
    let fields: Vec<_> = text.split_whitespace().collect();
    if !stat.status.success()
        || fields.len() != 3
        || matches!(fields[0], "tmpfs" | "ramfs")
        || fields[1].parse::<u128>().map_err(io::Error::other)?
            * fields[2].parse::<u128>().map_err(io::Error::other)?
            < 1 << 30
    {
        return Err(invalid(
            "replay requires disk-backed TMPDIR with 1 GiB free",
        ));
    }
    fs::create_dir(&output)?;
    let seed = private_dir(tmp.path(), "seed")?;
    plan.seed(&seed)?;
    let mut rows = vec![];
    for rep in 1..=6 {
        for i in 0..arms.len() {
            let arm = arms[(i + rep - 1) % arms.len()];
            let name = arm.name();
            let dir = output.join(format!("{name}-{rep}"));
            fs::create_dir(&dir)?;
            let row = measure(plan.clone(), &seed, &dir, arm)?;
            eprintln!("{name}-{rep}: {} s", row["seconds"]);
            rows.push(row);
        }
    }
    let mut captured: Depths = Default::default();
    let mut scheduled: Depths = Default::default();
    let mut batch_start = 0;
    for (i, step) in plan.steps[..plan.steps.len() - 1].iter().enumerate() {
        captured[step.outstanding.len() + 1] += 1;
        scheduled[i - batch_start + 1] += 1;
        if i + 1 == step.batch_end {
            batch_start = i + 1;
        }
    }
    if rows
        .iter()
        .any(|r| r["admissions_by_depth"] != json!(scheduled))
    {
        return Err(invalid("actual admissions differ from matched schedule"));
    }
    let hash = |path: &Path| -> io::Result<String> {
        let result = Command::new("sha256sum").arg("--").arg(path).output()?;
        if !result.status.success() {
            return Err(invalid("could not hash replay input/binary"));
        }
        Ok(std::str::from_utf8(&result.stdout)
            .map_err(io::Error::other)?
            .split_whitespace()
            .next()
            .ok_or_else(|| invalid("missing SHA-256"))?
            .to_owned())
    };
    serde_json::to_writer_pretty(
        fs::File::create_new(output.join("summary.json"))?,
        &json!({"input":input,"input_sha256":hash(&input)?,"binary_sha256":hash(&env::current_exe()?)?,"filesystem":fields[0],
        "captured_admissions_by_depth":captured,"scheduled_admissions_by_depth":scheduled,"runs":rows}),
    )?;
    Ok(())
}
