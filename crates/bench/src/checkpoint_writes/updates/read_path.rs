use super::*;
use pg_spd_io::profile::trace::{LifecycleSpan, ReadTrace, TracedRead};
use std::collections::{BTreeMap, BTreeSet};

mod growth_cost;

const STAGES: [&str; 6] = [
    "queue",
    "prepare",
    "worker_queue",
    "file_job",
    "worker_to_coordinator",
    "coordinator_reply",
];
const HOLDS: [&str; 4] = ["growth", "checkpoint_sync", "other_sync", "other_lifecycle"];
const GROWTH: [&str; 3] = [
    "different_fork",
    "same_fork_below_growth_start",
    "same_fork_other",
];

fn stages(r: &TracedRead) -> Result<[u64; 6]> {
    let stamps = [
        r.admitted_ns,
        r.selected_ns,
        r.submitted_ns,
        r.started_ns,
        r.finished_ns,
        r.reaped_ns,
        r.replied_ns,
    ];
    ensure!(stamps.is_sorted(), "out-of-order service read timestamps");
    Ok(std::array::from_fn(|i| stamps[i + 1] - stamps[i]))
}

fn kind(l: &LifecycleSpan, checkpointer: u64) -> usize {
    match l.operation.as_str() {
        "Extend" | "ZeroExtend" => 0,
        "Sync" | "CheckpointSyncWithReads" if l.client_id == checkpointer => 1,
        "Sync" | "CheckpointSyncWithReads" => 2,
        _ => 3,
    }
}

pub(super) fn overlaps(
    queue: Range<u64>,
    fork: [u32; 4],
    read_end: u64,
    lifecycle: &[LifecycleSpan],
    checkpointer: u64,
) -> ([u64; 4], [u64; 3]) {
    let mut ns = [0; 4];
    let mut growth = [0; 3];
    let first = lifecycle.partition_point(|l| l.released_ns <= queue.start);
    for l in lifecycle[first..]
        .iter()
        .take_while(|l| l.selected_ns < queue.end)
    {
        let overlap = queue
            .end
            .min(l.released_ns)
            .saturating_sub(queue.start.max(l.selected_ns));
        let k = kind(l, checkpointer);
        ns[k] += overlap;
        if k == 0 {
            let group = if Some(fork) != l.fork {
                0
            } else if read_end <= u64::from(l.block) {
                1
            } else {
                2
            };
            growth[group] += overlap;
        }
    }
    (ns, growth)
}

pub(super) fn summarize(
    out: &Path,
    pids: &BTreeSet<u64>,
    checkpointer: u64,
    tx: usize,
    policy: Policy,
) -> Result<ReadTrace> {
    let growth_reads = policy == Policy::BufferedGrowthReads;
    let checkpoint_reads = policy == Policy::BufferedCheckpointReads;
    let mut service: Value = serde_json::from_slice(&fs::read(out.join("service-profile.json"))?)?;
    let trace: ReadTrace = serde_json::from_value(service["read_trace"].take())
        .context("missing service read trace")?;
    let samples = trace.reads.len() as u64;
    let read = &service["operations"]["read"];
    ensure!(
        trace.omitted == 0
            && service["sample_every"] == 1
            && samples > 0
            && read["failed"] == 0
            && read["unfinished"] == 0
            && read["attempted"] == samples
            && service["reads"]["requests"] == samples,
        "incomplete all-read trace"
    );
    let client: Value = serde_json::from_slice(&fs::read(out.join("client-profile.json"))?)?;
    let client = &client["operations"]["read"];
    ensure!(
        client["attempted"] == samples
            && client["returned"] == samples
            && client["failed_transport_or_service_status"] == 0
            && client["unreturned_before"] == 0
            && client["unreturned_after"] == 0,
        "client and service read populations do not match"
    );

    let mut operations = [0u64; 4];
    let mut last = 0;
    for l in &trace.lifecycle {
        ensure!(
            l.ok && [
                last,
                l.selected_ns,
                l.worker_started_ns,
                l.worker_finished_ns,
                l.released_ns
            ]
            .is_sorted(),
            "failed, reversed or overlapping exclusive lifecycle span"
        );
        last = l.released_ns;
        operations[kind(l, checkpointer)] += 1;
        ensure!(
            (l.operation == "CheckpointSyncWithReads")
                == (checkpoint_reads && kind(l, checkpointer) == 1),
            "unexpected read-permitting checkpoint barrier"
        );
        ensure!(
            kind(l, checkpointer) != 0 || l.fork.is_some(),
            "missing fork for growth span"
        );
    }
    ensure!(
        operations[0] > 0 && operations[1] == CHECKPOINTS as u64,
        "did not capture growth and the three checkpointer syncs"
    );
    write_json(
        &out.join("growth-cost.json"),
        &growth_cost::summarize(&trace.lifecycle, tx, checkpointer, policy.scoped_growth())?,
    )?;
    let mut all = [0; 6];
    let mut foreground = [0; 6];
    let mut held = [0; 4];
    let mut affected = [0; 4];
    let mut growth_by_fork = [0u64; 3];
    let mut by_pid = BTreeMap::<u64, usize>::new();
    let mut pages = 0u64;
    let mut queue_ms = Vec::new();
    let mut replies_during_growth = 0;
    let mut replies_during_checkpoint = 0;
    for r in &trace.reads {
        let ns = stages(r)?;
        for (sum, t) in all.iter_mut().zip(ns) {
            *sum += t;
        }
        if !pids.contains(&r.client_id) {
            continue;
        }
        *by_pid.entry(r.client_id).or_default() += 1;
        if let Some(l) = trace
            .lifecycle
            .iter()
            .find(|l| l.selected_ns <= r.selected_ns && r.selected_ns < l.released_ns)
        {
            ensure!(
                (growth_reads && kind(l, checkpointer) == 0 && Some(r.fork) != l.fork)
                    || (checkpoint_reads && l.operation == "CheckpointSyncWithReads"),
                "read selected across a forbidden lifecycle boundary"
            );
            if l.worker_started_ns <= r.selected_ns && r.replied_ns < l.worker_finished_ns {
                if l.operation == "CheckpointSyncWithReads" {
                    replies_during_checkpoint += 1;
                } else {
                    replies_during_growth += 1;
                }
            }
        }
        pages += u64::from(r.pages);
        for (sum, t) in foreground.iter_mut().zip(ns) {
            *sum += t;
        }
        let (overlap, growth) = overlaps(
            r.admitted_ns..r.selected_ns,
            r.fork,
            u64::from(r.block) + u64::from(r.pages),
            &trace.lifecycle,
            checkpointer,
        );
        ensure!(
            overlap.iter().sum::<u64>() <= ns[0],
            "exclusive hold exceeds read queue time"
        );
        for (i, t) in overlap.into_iter().enumerate() {
            held[i] += t;
            affected[i] += usize::from(t != 0);
        }
        for (sum, t) in growth_by_fork.iter_mut().zip(growth) {
            *sum += t;
        }
        queue_ms.push(ns[0] as f64 / 1e6);
    }
    for (name, ns) in [
        ("queue", all[0]),
        ("prepare", all[1]),
        ("worker_queue", all[2]),
        ("file_job", all[3]),
        ("completion_and_reply", all[4] + all[5]),
        ("total", all.iter().sum()),
    ] {
        ensure!(
            read["stages"][name]["total_ns"] == ns,
            "trace differs from aggregate {name} timing"
        );
    }
    ensure!(
        by_pid.len() == pids.len(),
        "missing foreground reads for a pgbench backend"
    );
    let count = queue_ms.len();
    ensure!(
        !growth_reads || replies_during_growth > 0,
        "no foreground read completed while a growth worker ran"
    );
    ensure!(
        !checkpoint_reads || replies_during_checkpoint > 0,
        "no foreground read completed while a checkpoint sync worker ran"
    );
    let metrics = |ns: u64| {
        json!({"total_ns":ns, "us_per_read":ns as f64 / (1000. * count as f64),
        "ms_per_transaction":ns as f64 / (1e6 * tx as f64)})
    };
    let stages: BTreeMap<_, _> = STAGES.into_iter().zip(foreground.map(metrics)).collect();
    let holds: BTreeMap<_,_> = HOLDS.into_iter().enumerate().map(|(i,k)|
        (k,json!({"operations":operations[i], "affected_reads":affected[i], "time":metrics(held[i])}))).collect();
    let [p50, p95, p99] = results::percentiles_ms(&mut queue_ms)?;
    let growth: BTreeMap<_, _> = GROWTH
        .into_iter()
        .zip(growth_by_fork.map(metrics))
        .collect();
    write_json(
        &out.join("read-path.json"),
        &json!({
            "foreground_reads":count,"other_reads":samples-count as u64,"foreground_pages":pages,
            "replies_during_growth_worker":replies_during_growth,
            "replies_during_checkpoint_worker":replies_during_checkpoint,
            "reads_by_pgbench_pid":by_pid,"checkpointer_pid":checkpointer,"stages":stages,
            "total":metrics(foreground.iter().sum()),"queue_overlap":holds,
            "growth_overlap_by_read_fork":growth,
            "queue_outside_exclusive_holds":metrics(foreground[0]-held.iter().sum::<u64>()),
            "queue_percentiles_ms":{"p50":p50,"p95":p95,"p99":p99}
        }),
    )?;
    Ok(trace)
}

#[test]
fn queue_overlap_clips_each_exclusive_hold_to_admission_and_selection() {
    let span = |operation: &str, pid, a, b| LifecycleSpan {
        operation: operation.into(),
        client_id: pid,
        request_id: 1,
        fork: (operation == "ZeroExtend").then_some([1; 4]),
        block: 5,
        ok: true,
        selected_ns: a,
        worker_started_ns: a,
        worker_finished_ns: b,
        released_ns: b,
        growth: None,
        sync_dirty_objects: None,
    };
    let spans = [
        span("ZeroExtend", 11, 10, 20),
        span("Sync", 42, 22, 30),
        span("Sync", 11, 30, 40),
    ];
    assert_eq!(
        overlaps(15..35, [2; 4], 10, &spans, 42),
        ([5, 8, 5, 0], [5, 0, 0])
    );
    assert_eq!(overlaps(15..20, [1; 4], 5, &spans, 42).1, [0, 5, 0]);
    assert_eq!(overlaps(15..20, [1; 4], 6, &spans, 42).1, [0, 0, 5]);
    assert_eq!(overlaps(20..22, [1; 4], 1, &spans, 42).0, [0; 4]);
}
