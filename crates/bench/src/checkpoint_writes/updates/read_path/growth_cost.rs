use super::*;
use pg_spd_service_file::profile::trace::TimedCalls;

pub(super) fn summarize(
    spans: &[LifecycleSpan],
    tx: usize,
    checkpointer: u64,
    scoped: bool,
) -> Result<Value> {
    let mut stages = BTreeMap::<&str, TimedCalls>::new();
    let mut syncs = BTreeMap::<(&str, &str), TimedCalls>::new();
    let mut bytes = BTreeMap::<&str, u64>::new();
    let mut worker_ns = 0;
    let mut grows = 0;
    let mut allocations = 0;
    let mut with_unrelated_syncs = 0;
    let mut checkpoint_dirty_objects = Vec::new();
    for l in spans {
        if kind(l, checkpointer) == 1 {
            checkpoint_dirty_objects.push(
                l.sync_dirty_objects
                    .context("missing Sync dirty-file count")?,
            );
        }
        if !matches!(l.operation.as_str(), "Extend" | "ZeroExtend") {
            ensure!(l.growth.is_none(), "growth timings on non-growth lifecycle");
            continue;
        }
        let t = l
            .growth
            .as_ref()
            .context("missing growth timings; use a matching tracing service")?;
        ensure!(
            l.ok && t.allocate.calls <= 1
                && (t.allocate.calls == 0) == (t.allocated_bytes == 0)
                && t.journal_write.calls == 1
                && t.journal_bytes == 128
                && (t.zero_write.calls == 0) == (t.zero_bytes == 0)
                && (t.payload_write.calls == 0) == (t.payload_bytes == 0)
                && if l.operation == "ZeroExtend" {
                    t.zero_bytes > 0 && t.payload_write.calls == 0
                } else {
                    t.payload_write.calls == 1
                },
            "inconsistent allocation, initialization or length-record trace"
        );
        let mut measured = 0;
        for (stage, cost) in [
            ("allocation", &t.allocate),
            ("zero_fill", &t.zero_write),
            ("payload_write", &t.payload_write),
            ("journal_write", &t.journal_write),
            ("data_barrier", &t.data_barrier.total),
            ("journal_barrier", &t.journal_barrier.total),
        ] {
            measured += cost.ns;
            let sum = stages.entry(stage).or_default();
            sum.calls += cost.calls;
            sum.ns += cost.ns;
        }
        let elapsed = l.worker_finished_ns - l.worker_started_ns;
        ensure!(measured <= elapsed, "growth stages exceed worker time");
        worker_ns += elapsed;
        for (phase, b) in [("data", &t.data_barrier), ("journal", &t.journal_barrier)] {
            let mut sync_ns = 0;
            for (role, cost) in [
                ("target", &b.target),
                ("journal", &b.journal),
                ("other_objects", &b.other_objects),
                ("directory", &b.directory),
            ] {
                sync_ns += cost.ns;
                let sum = syncs.entry((phase, role)).or_default();
                sum.calls += cost.calls;
                sum.ns += cost.ns;
            }
            ensure!(
                b.total.calls == 1 && sync_ns <= b.total.ns,
                "invalid {phase} barrier accounting"
            );
        }
        ensure!(
            t.data_barrier.target.calls == 1 && t.journal_barrier.journal.calls == 1,
            "missing growing-object or journal sync"
        );
        if scoped {
            ensure!(
                t.data_barrier.other_objects.calls == 0
                    && t.data_barrier.journal.calls == 0
                    && t.journal_barrier.other_objects.calls == 0
                    && t.journal_barrier.target.calls == 0
                    && t.data_barrier.directory.calls + t.journal_barrier.directory.calls == 0,
                "scoped growth synced more than its data and journal"
            );
        }
        for (name, n) in [
            ("allocated", t.allocated_bytes),
            ("zeroed", t.zero_bytes),
            ("payload", t.payload_bytes),
            ("journal", t.journal_bytes),
        ] {
            *bytes.entry(name).or_default() += n;
        }
        grows += 1;
        allocations += t.allocate.calls;
        with_unrelated_syncs += u64::from(t.data_barrier.other_objects.calls > 0);
    }
    ensure!(
        grows > 0 && tx > 0 && worker_ns > 0,
        "empty growth measurement"
    );
    let metrics = |t: &TimedCalls| {
        json!({"calls":t.calls,"total_ns":t.ns,
        "ms_per_growth":t.ns as f64 / (grows as f64 * 1e6), "percent_of_worker":100. * t.ns as f64 / worker_ns as f64})
    };
    let remainder = worker_ns - stages.values().map(|t| t.ns).sum::<u64>();
    let stages: BTreeMap<_, _> = stages.iter().map(|(k, t)| (k, metrics(t))).collect();
    let mut fsync = BTreeMap::<_, BTreeMap<_, _>>::new();
    for ((phase, role), t) in syncs {
        fsync.entry(phase).or_default().insert(role, metrics(&t));
    }
    Ok(
        json!({"growths":grows,"growths_extending_allocation":allocations,"growths_syncing_other_objects":with_unrelated_syncs,
        "checkpoint_dirty_objects":checkpoint_dirty_objects,
        "bytes":bytes, "worker_ns":worker_ns, "worker_ms_per_transaction":worker_ns as f64 / (tx as f64*1e6),
        "unmeasured_ns":remainder,"stages":stages,"fsync_within_barrier":fsync}),
    )
}
