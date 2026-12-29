use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    io::ErrorKind,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use pg_spd_protocol::profile::{BUCKETS, CLIENT_STAGES, Histogram, READ_COPY_STAGES};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct ProfileRow {
    operation: String,
    stage: String,
    attempted: u64,
    failed: u64,
    samples: u64,
    total_ns: u64,
    buckets: Vec<u64>,
    check_calls: Option<u64>,
}

fn bucket_count(buckets: &[u64]) -> Result<u64> {
    buckets.iter().try_fold(0u64, |sum, count| {
        sum.checked_add(*count).context("histogram count overflow")
    })
}

fn client_stages(operation: &str) -> impl Iterator<Item = &'static str> {
    CLIENT_STAGES.into_iter().chain(
        READ_COPY_STAGES
            .into_iter()
            .filter(move |_| operation == "read"),
    )
}

fn profile_rows(snapshot: &Value) -> Result<BTreeMap<(String, String), ProfileRow>> {
    let rows: Vec<ProfileRow> = serde_json::from_value(snapshot["io_profile"].clone())
        .context("missing PostgreSQL I/O profile snapshot")?;
    ensure!(
        rows.len() == CLIENT_STAGES.len() * 2 + READ_COPY_STAGES.len(),
        "unexpected profile row count"
    );
    let mut result = BTreeMap::new();
    for row in rows {
        ensure!(
            ["read", "write"].contains(&row.operation.as_str())
                && client_stages(&row.operation).any(|s| s == row.stage),
            "unknown profile operation/stage"
        );
        ensure!(row.buckets.len() == BUCKETS, "unexpected histogram size");
        ensure!(
            row.check_calls.is_some()
                == pg_spd_protocol::profile::OWNER_STAGES.contains(&row.stage.as_str()),
            "unexpected owner-check count shape"
        );
        ensure!(
            bucket_count(&row.buckets)? == row.samples
                && row.samples <= row.attempted
                && row.failed <= row.attempted,
            "invalid cumulative profile counts"
        );
        let key = (row.operation.clone(), row.stage.clone());
        ensure!(result.insert(key, row).is_none(), "duplicate profile stage");
    }
    Ok(result)
}

pub fn client_window(before: &Value, after: &Value) -> Result<Value> {
    let before = profile_rows(before)?;
    let after = profile_rows(after)?;
    let mut operations = serde_json::Map::new();
    for operation in ["read", "write"] {
        let mut stages = serde_json::Map::new();
        let mut counts = None;
        let mut returned = 0;
        let mut unreturned_before = 0;
        let mut unreturned_after = 0;
        for stage in client_stages(operation) {
            let key = (operation.to_owned(), stage.to_owned());
            let before = before.get(&key).context("missing before stage")?;
            let after = after.get(&key).context("missing after stage")?;
            let attempted = after
                .attempted
                .checked_sub(before.attempted)
                .context("profile attempts decreased")?;
            let failed = after
                .failed
                .checked_sub(before.failed)
                .context("profile failures decreased")?;
            if let Some(counts) = counts {
                ensure!(
                    counts == (attempted, failed),
                    "inconsistent profile snapshot"
                );
            }
            counts = Some((attempted, failed));
            let mut histogram = Histogram {
                samples: after
                    .samples
                    .checked_sub(before.samples)
                    .context("profile samples decreased")?,
                total_ns: after
                    .total_ns
                    .checked_sub(before.total_ns)
                    .context("profile time decreased")?,
                buckets: [0; BUCKETS],
            };
            for ((count, before), after) in histogram
                .buckets
                .iter_mut()
                .zip(&before.buckets)
                .zip(&after.buckets)
            {
                *count = after
                    .checked_sub(*before)
                    .context("profile histogram decreased")?;
            }
            ensure!(
                bucket_count(&histogram.buckets)? == histogram.samples,
                "profile count mismatch"
            );
            ensure!(
                histogram.samples != 0 || histogram.total_ns == 0,
                "empty profile has elapsed time"
            );
            if stage == "exchange_total" {
                returned = histogram.samples;
                unreturned_before = before.attempted - before.samples;
                unreturned_after = after.attempted - after.samples;
            }
            let mut output = json!({
                "samples": histogram.samples, "total_ns": histogram.total_ns,
                "mean_us": (histogram.samples > 0).then_some(histogram.total_ns as f64 / histogram.samples as f64 / 1000.0),
                "p50_upper_us": histogram.percentile_upper_us(50),
                "p95_upper_us": histogram.percentile_upper_us(95),
                "p99_upper_us": histogram.percentile_upper_us(99),
                "buckets": histogram.buckets.to_vec(),
            });
            if let Some((before_calls, after_calls)) = before.check_calls.zip(after.check_calls) {
                let calls = after_calls
                    .checked_sub(before_calls)
                    .context("profile check calls decreased")?;
                ensure!(
                    calls > 0 || histogram.total_ns == 0,
                    "time without an owner check"
                );
                ensure!(
                    calls == 0 || histogram.samples > 0,
                    "checks without a returned sample"
                );
                output["check_calls"] = json!(calls);
                output["mean_per_call_us"] =
                    json!((calls > 0).then_some(histogram.total_ns as f64 / calls as f64 / 1000.0));
            }
            stages.insert(stage.into(), output);
        }
        let (attempted, failed) = counts.context("missing profile counts")?;
        let unreturned_change = i64::try_from(unreturned_after)?
            .checked_sub(i64::try_from(unreturned_before)?)
            .context("profile outstanding count overflow")?;
        operations.insert(
            operation.into(),
            json!({
                "attempted": attempted, "failed_transport_or_service_status": failed,
                "returned": returned, "unreturned_before": unreturned_before,
                "unreturned_after": unreturned_after, "unreturned_change": unreturned_change,
                "stages": stages,
            }),
        );
    }
    Ok(json!({
        "schema_version": 4, "operations": operations,
        "scope": "shared PostgreSQL completion-counter deltas between measurement snapshots; full durations of exchanges started before the first snapshot can be included, as can concurrent background page I/O",
        "timing": "exchange_total includes PgWait, decoding, typed validation and scoped copy. read_128k stages cover only successful sampled 128 KiB adapter chunks; direct_scatter is nested in response_poll and typed_exchange, which is nested in chunk. Chunk ends before PostgreSQL buffer completion.",
        "percentiles": "power-of-two microsecond histogram upper bounds; do not subtract percentile values",
    }))
}

struct ProcStat {
    parent: u32,
    ticks: u64,
    started: u64,
    rss_pages: u64,
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn main_thread_cpu(pid: u32) -> Result<f64> {
    let stat = proc_stat(&fs::read_to_string(format!("/proc/{pid}/task/{pid}/stat"))?)?;
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    ensure!(hz > 0, "missing CPU clock rate");
    Ok(stat.ticks as f64 / hz as f64)
}

fn proc_stat(text: &str) -> Result<ProcStat> {
    let (_, fields) = text
        .rsplit_once(')')
        .context("process stat has no command terminator")?;
    let fields: Vec<_> = fields.split_whitespace().collect();
    ensure!(fields.len() >= 22, "truncated process stat");
    let user: u64 = fields[11].parse()?;
    let system: u64 = fields[12].parse()?;
    Ok(ProcStat {
        parent: fields[1].parse()?,
        ticks: user.checked_add(system).context("process CPU overflow")?,
        started: fields[19].parse()?,
        rss_pages: fields[21].parse()?,
    })
}

struct Tracked {
    group: &'static str,
    baseline: u64,
    last: u64,
    rss: u64,
}

pub struct Resources {
    postgres: u32,
    service: Option<u32>,
    started: Instant,
    next: Instant,
    ticks_per_second: f64,
    page_bytes: u64,
    tracked: HashMap<(u32, u64), Tracked>,
    snapshots: Vec<Value>,
    peaks: HashMap<&'static str, u64>,
    transient_exits: u64,
    lineage_changes: u64,
}

impl Resources {
    pub fn new(postgres: u32, service: Option<u32>) -> Result<Self> {
        let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let pages = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        ensure!(
            ticks > 0 && pages > 0,
            "cannot determine process CPU/RSS units"
        );
        let started = Instant::now();
        let mut resources = Self {
            postgres,
            service,
            started,
            next: started,
            ticks_per_second: ticks as f64,
            page_bytes: u64::try_from(pages)?,
            tracked: HashMap::new(),
            snapshots: Vec::new(),
            peaks: HashMap::new(),
            transient_exits: 0,
            lineage_changes: 0,
        };
        resources.sample(None, true)?;
        Ok(resources)
    }

    fn collect(
        &mut self,
        pid: u32,
        group: &'static str,
        parent: Option<u32>,
        baseline: bool,
        live: &mut HashSet<(u32, u64)>,
    ) -> Result<()> {
        let text = match fs::read_to_string(format!("/proc/{pid}/stat")) {
            Ok(text) => text,
            Err(error)
                if parent.is_some()
                    && (error.kind() == ErrorKind::NotFound
                        || error.raw_os_error() == Some(libc::ESRCH)) =>
            {
                self.transient_exits += 1;
                return Ok(());
            }
            Err(error) => return Err(error).with_context(|| format!("read {group} process {pid}")),
        };
        let stat = proc_stat(&text)?;
        if parent.is_some_and(|parent| parent != stat.parent) {
            self.lineage_changes += 1;
            return Ok(());
        }
        ensure!(
            self.tracked.len() < 1024 || self.tracked.contains_key(&(pid, stat.started)),
            "resource process limit exceeded"
        );
        let rss = stat
            .rss_pages
            .checked_mul(self.page_bytes)
            .context("process RSS overflow")?;
        let tracked = self.tracked.entry((pid, stat.started)).or_insert(Tracked {
            group,
            baseline: if baseline { stat.ticks } else { 0 },
            last: stat.ticks,
            rss,
        });
        ensure!(
            tracked.group == group && stat.ticks >= tracked.last,
            "process identity/CPU changed"
        );
        tracked.last = stat.ticks;
        tracked.rss = rss;
        live.insert((pid, stat.started));
        if group == "postgres" {
            let children = match fs::read_to_string(format!("/proc/{pid}/task/{pid}/children")) {
                Ok(children) => children,
                Err(error)
                    if parent.is_some()
                        && (error.kind() == ErrorKind::NotFound
                            || error.raw_os_error() == Some(libc::ESRCH)) =>
                {
                    self.transient_exits += 1;
                    return Ok(());
                }
                Err(error) => return Err(error).context("read owned PostgreSQL descendants"),
            };
            for child in children.split_whitespace() {
                self.collect(child.parse()?, group, Some(pid), baseline, live)?;
            }
        }
        Ok(())
    }

    fn groups(&self, live: &HashSet<(u32, u64)>) -> Result<Value> {
        let mut groups = serde_json::Map::new();
        for group in ["postgres", "service", "pgbench", "runner"] {
            if group == "service" && self.service.is_none() {
                continue;
            }
            let mut ticks = 0u64;
            let mut rss = 0u64;
            let mut observed = 0;
            for (id, tracked) in &self.tracked {
                if tracked.group == group {
                    observed += 1;
                    ticks = ticks
                        .checked_add(tracked.last - tracked.baseline)
                        .context("group CPU overflow")?;
                    if live.contains(id) {
                        rss = rss.checked_add(tracked.rss).context("group RSS overflow")?;
                    }
                }
            }
            groups.insert(
                group.into(),
                json!({
                    "cpu_seconds": (observed > 0).then_some(ticks as f64 / self.ticks_per_second),
                    "processes_observed": observed, "rss_sum_bytes": rss,
                }),
            );
        }
        Ok(Value::Object(groups))
    }

    fn sample(&mut self, pgbench: Option<u32>, baseline: bool) -> Result<()> {
        ensure!(self.snapshots.len() < 512, "resource sample limit exceeded");
        let mut live = HashSet::new();
        self.collect(self.postgres, "postgres", None, baseline, &mut live)?;
        if let Some(pid) = self.service {
            self.collect(pid, "service", None, baseline, &mut live)?;
        }
        if let Some(pid) = pgbench {
            self.collect(pid, "pgbench", None, false, &mut live)?;
        }
        self.collect(std::process::id(), "runner", None, baseline, &mut live)?;
        let groups = self.groups(&live)?;
        for (group, data) in groups.as_object().context("resource groups")? {
            let rss = data["rss_sum_bytes"].as_u64().context("RSS value")?;
            let name = match group.as_str() {
                "postgres" => "postgres",
                "service" => "service",
                "pgbench" => "pgbench",
                "runner" => "runner",
                _ => unreachable!("resource group"),
            };
            let peak = self.peaks.entry(name).or_default();
            *peak = (*peak).max(rss);
        }
        self.snapshots.push(
            json!({"elapsed_seconds": self.started.elapsed().as_secs_f64(), "groups": groups}),
        );
        self.next = Instant::now() + Duration::from_millis(250);
        Ok(())
    }

    pub fn observe(&mut self, pgbench: u32) -> Result<()> {
        if Instant::now() >= self.next {
            self.sample(Some(pgbench), false)?;
        }
        Ok(())
    }

    pub fn finish(mut self, successful: bool) -> Result<Value> {
        self.sample(None, false)?;
        let wall = self.started.elapsed().as_secs_f64();
        let mut groups = serde_json::Map::new();
        for group in ["postgres", "service", "pgbench", "runner"] {
            if group == "service" && self.service.is_none() {
                continue;
            }
            let ticks: u64 = self
                .tracked
                .values()
                .filter(|p| p.group == group)
                .map(|p| p.last - p.baseline)
                .sum();
            let seconds = ticks as f64 / self.ticks_per_second;
            let observed = self.tracked.values().filter(|p| p.group == group).count();
            groups.insert(
                group.into(),
                json!({
                    "cpu_seconds": (observed > 0).then_some(seconds),
                    "cpu_percent_one_core": (observed > 0).then_some(seconds / wall * 100.0),
                    "peak_rss_sum_bytes": (observed > 0).then(|| self.peaks.get(group)).flatten(),
                    "processes_observed": observed,
                }),
            );
        }
        Ok(json!({
            "schema_version": 1, "status": if successful { "ok" } else { "failed" },
            "wall_seconds": wall, "sample_interval_ms": 250,
            "cpu_policy": "sampled user+system ticks; 100% is one core; short-lived processes and final CPU between last sample and exit can be missed",
            "rss_policy": "summed process RSS, not unique memory; shared mappings are double-counted",
            "scope": "measurement child startup/exit supervision; PostgreSQL descendants, service threads via process stat, pgbench, and runner",
            "transient_process_exits": self.transient_exits, "lineage_changes": self.lineage_changes,
            "groups": groups, "samples": self.snapshots,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(attempted: u64, returned: u64) -> Value {
        let mut rows = Vec::new();
        for operation in ["read", "write"] {
            for stage in client_stages(operation) {
                let (nanos, bucket) = match stage {
                    "exchange_total" => (17000, 5),
                    "host_wait" => (7000, 3),
                    _ => (1000, 0),
                };
                let mut buckets = vec![0; BUCKETS];
                buckets[bucket] = returned;
                rows.push(json!({"operation": operation, "stage": stage, "attempted": attempted, "failed": 0,
                    "samples": returned, "total_ns": returned * nanos, "buckets": buckets,
                    "check_calls": pg_spd_protocol::profile::OWNER_STAGES.contains(&stage).then_some(
                        if stage.starts_with("pending_") { 2 * returned } else { returned }
                    )}));
            }
        }
        json!({"io_profile": rows})
    }

    #[test]
    fn counter_deltas_use_histograms_not_subtracted_percentiles() -> Result<()> {
        let report = client_window(&snapshot(2, 2), &snapshot(5, 5))?;
        assert_eq!(
            report["operations"]["read"]["stages"]["host_wait"]["samples"],
            3
        );
        assert_eq!(
            report["operations"]["read"]["stages"]["host_wait"]["mean_us"],
            7.0
        );
        assert_eq!(
            report["operations"]["read"]["stages"]["host_wait"]["p95_upper_us"],
            8
        );
        assert!(client_window(&snapshot(5, 5), &snapshot(2, 2)).is_err());
        let pending = &report["operations"]["read"]["stages"]["pending_owner_token"];
        assert_eq!(pending["check_calls"], 6);
        assert_eq!(pending["mean_us"], 1.0);
        assert_eq!(pending["mean_per_call_us"], 0.5);
        Ok(())
    }

    #[test]
    fn exchanges_crossing_the_first_snapshot_are_not_rejected_or_hidden() -> Result<()> {
        let report = client_window(&snapshot(2, 1), &snapshot(2, 2))?;
        let read = &report["operations"]["read"];
        assert_eq!(read["attempted"], 0);
        assert_eq!(read["returned"], 1);
        assert_eq!(read["unreturned_before"], 1);
        assert_eq!(read["unreturned_after"], 0);
        assert_eq!(read["unreturned_change"], -1);
        assert_eq!(read["stages"]["host_wait"]["samples"], 1);
        Ok(())
    }

    #[test]
    fn process_stat_handles_command_parentheses_and_rejects_truncation() -> Result<()> {
        let mut fields = vec!["0"; 22];
        fields[0] = "S";
        fields[1] = "123";
        fields[11] = "11";
        fields[12] = "7";
        fields[19] = "99";
        fields[21] = "4";
        let stat = proc_stat(&format!("456 (a tricky) name) {}", fields.join(" ")))?;
        assert_eq!(
            (stat.parent, stat.ticks, stat.started, stat.rss_pages),
            (123, 18, 99, 4)
        );
        assert!(proc_stat("456 (name) S 123").is_err());
        fields[21] = "-1";
        assert!(proc_stat(&format!("456 (name) {}", fields.join(" "))).is_err());
        Ok(())
    }
}
