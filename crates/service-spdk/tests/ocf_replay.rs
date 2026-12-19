use std::{
    collections::BTreeMap,
    env, fs,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::Command,
    time::Instant,
};

use anyhow::{Context, Result, ensure};
use pg_spd_service_spdk::{APP_MEM_MIB, cache_device};
use serde_json::{Value, json};
use spdk_io::{Bdev, DmaBuf, SpdkApp};

#[path = "support/rpc.rs"]
mod rpc;

#[link(name = "spdk_bdev_aio", kind = "static", modifiers = "+whole-archive")]
unsafe extern "C" {}

const BLOCK: usize = 4096;
const IMAGE: usize = 256 << 20;
const MISS_BYTES: usize = 32 << 20;
const ARM: &str = "PG_SPD_OCF_REPLAY_CHILD";
const RPC: &str = "replay.sock";

fn pattern(offset: u64) -> [u8; 8] {
    (1 + offset / BLOCK as u64)
        .wrapping_mul(0x9e3779b97f4a7c15)
        .to_le_bytes()
}

fn image(work: &Path) -> Result<()> {
    let mut image = fs::File::create_new(work.join("image"))?;
    let mut chunk = vec![0; 1 << 20];
    for offset in (0..IMAGE).step_by(chunk.len()) {
        for (i, page) in chunk.as_chunks_mut::<BLOCK>().0.iter_mut().enumerate() {
            let word = pattern((offset + i * BLOCK) as u64);
            for dest in page.as_chunks_mut::<8>().0 {
                *dest = word;
            }
        }
        image.write_all(&chunk)?;
    }
    image.sync_all()?;
    Ok(())
}

fn sequence() -> Result<Vec<(u64, usize)>> {
    let path = env::var_os("PG_SPD_OCF_TRACE")
        .context("set PG_SPD_OCF_TRACE to the captured offset/length TSV")?;
    let mut reads = Vec::new();
    for line in BufReader::new(fs::File::open(path)?).lines() {
        let line = line?;
        let (off, len) = line
            .split_once('\t')
            .context("expected offset<TAB>length")?;
        let (off, len): (u64, usize) = (off.parse()?, len.parse()?);
        ensure!(
            reads.len() < 1_000_000
                && off.is_multiple_of(BLOCK as u64)
                && len.is_multiple_of(BLOCK)
                && (BLOCK..=128 * 1024).contains(&len)
                && off
                    .checked_add(len as u64)
                    .is_some_and(|end| end <= (IMAGE - MISS_BYTES) as u64),
            "invalid or excessive replay request"
        );
        reads.push((off, len));
    }
    ensure!(!reads.is_empty(), "empty trace");
    Ok(reads)
}

fn storage_bytes() -> Result<u64> {
    let io = fs::read_to_string("/proc/self/io")?;
    Ok(io
        .lines()
        .find_map(|s| s.strip_prefix("read_bytes: "))
        .context("missing read_bytes")?
        .parse()?)
}

async fn replay(reads: &[(u64, usize)], device: &str, cached: bool) -> Result<Value> {
    let bdev = Bdev::get_by_name(device).context("missing replay bdev")?;
    let desc = bdev.open(false)?;
    let ch = desc.get_io_channel()?;
    let mut buffers = BTreeMap::new();
    let cold: Vec<_> = (0..1024)
        .map(|i| {
            (
                ((IMAGE - MISS_BYTES) + ((i * 757) % 1024) * 32768) as u64,
                32768,
            )
        })
        .collect();
    for &(_, len) in reads.iter().chain(&cold) {
        if let std::collections::btree_map::Entry::Vacant(slot) = buffers.entry(len) {
            slot.insert(DmaBuf::alloc_zeroed(len, BLOCK)?);
        }
    }
    let mut rows = vec![];
    for (phase, sequence) in [
        ("first", reads),
        ("warm", reads),
        ("verify", reads),
        ("cold-misses", cold.as_slice()),
    ] {
        let stats = || rpc::call(RPC, "bdev_ocf_get_stats", json!({"name":device}));
        let before = if cached { Some(stats().await?) } else { None };
        let bytes = storage_bytes()?;
        let mut latency = Vec::with_capacity(sequence.len());
        let start = Instant::now();
        for &(off, len) in sequence {
            let buf = buffers.get_mut(&len).context("missing buffer")?;
            let submitted = Instant::now();
            desc.read(&ch, buf, off).await?;
            latency.push(submitted.elapsed());
            if phase == "verify" {
                for (i, page) in buf.as_slice().as_chunks::<BLOCK>().0.iter().enumerate() {
                    let word = pattern(off + (i * BLOCK) as u64);
                    ensure!(
                        page.as_chunks::<8>().0.iter().all(|s| *s == word),
                        "incorrect data at {off}+{}",
                        i * BLOCK
                    );
                }
            }
        }
        let elapsed = start.elapsed();
        let physical = storage_bytes()?
            .checked_sub(bytes)
            .context("decreasing read_bytes")?;
        let after = if cached { Some(stats().await?) } else { None };
        latency.sort_unstable();
        let status = fs::read_to_string("/proc/self/status")?;
        let rss = status
            .lines()
            .find_map(|s| s.strip_prefix("VmRSS:"))
            .context("missing RSS")?
            .trim();
        rows.push(
            json!({"phase":phase,"read_bytes":physical,"requests":sequence.len(),"rss":rss,
            "payload_bytes":sequence.iter().map(|r|r.1).sum::<usize>(),
            "timed_s":(phase!="verify").then_some(elapsed.as_secs_f64()),
            "p99_us":latency[(latency.len()*99).div_ceil(100)-1].as_secs_f64()*1e6,
            "ocf_before":before,"ocf_after":after}),
        );
    }
    Ok(json!(rows))
}

fn child(cached: bool) -> Result<()> {
    let reads = sequence()?;
    let mut ops = vec![
        json!({"method":"bdev_aio_create","params":{"name":"Core","filename":"image","block_size":BLOCK}}),
    ];
    let device = cache_device(&mut ops, "Core", cached)?;
    let (tx, rx) = std::sync::mpsc::channel();
    SpdkApp::builder()
        .name("ocf_replay")
        .no_huge(true)
        .no_pci(true)
        .mem_size_mb(APP_MEM_MIB)
        .reactor_mask("0x1")
        .rpc_addr(RPC)
        .json_data(&json!({"subsystems":[{"subsystem":"bdev","config":ops}]}).to_string())
        .run_async(move || async move {
            tx.send(replay(&reads, device, cached).await)
                .expect("replay receiver");
        })?;
    fs::write("result.json", serde_json::to_vec_pretty(&rx.try_recv()??)?)?;
    Ok(())
}

#[test]
#[ignore = "requires an OCF SDK, captured scan trace and a disk-backed /var/tmp"]
fn ocf_bdev_replay() -> Result<()> {
    if let Some(arm) = env::var_os(ARM) {
        return match arm.to_str() {
            Some("wt") => child(true),
            Some("plain") => child(false),
            _ => anyhow::bail!("unknown replay arm"),
        };
    }
    let trace = PathBuf::from(env::var_os("PG_SPD_OCF_TRACE").context("set PG_SPD_OCF_TRACE")?)
        .canonicalize()?;
    let out = PathBuf::from(
        env::var_os("PG_SPD_OCF_OUTPUT")
            .context("set PG_SPD_OCF_OUTPUT to a new result directory")?,
    );
    fs::create_dir(&out)?;
    let work = tempfile::Builder::new()
        .prefix("ocf-replay.")
        .tempdir_in("/var/tmp")?;
    image(work.path())?;
    for rep in 1..=3 {
        for arm in if rep % 2 == 1 {
            ["plain", "wt"]
        } else {
            ["wt", "plain"]
        } {
            let result = Command::new("timeout")
                .arg("240s")
                .arg(env::current_exe()?)
                .args(["--ignored", "--exact", "ocf_bdev_replay", "--nocapture"])
                .current_dir(work.path())
                .env(ARM, arm)
                .env("PG_SPD_OCF_TRACE", &trace)
                .output()?;
            fs::write(out.join(format!("{rep}-{arm}.log")), &result.stderr)?;
            ensure!(
                result.status.success(),
                "replay {rep}/{arm} failed: {}\n{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            fs::copy(
                work.path().join("result.json"),
                out.join(format!("{rep}-{arm}.json")),
            )?;
        }
    }
    Ok(())
}
