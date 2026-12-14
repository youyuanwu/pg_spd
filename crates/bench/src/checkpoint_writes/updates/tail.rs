use super::*;
use pg_spd_io::profile::trace::{ReadTrace, TracedRead};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, BufReader, BufWriter},
};

const COMMANDS: [&str; 5] = ["BEGIN", "UPDATE", "SELECT", "INSERT", "END"];
const COSTS: [&str; 10] = [
    "client_exchange",
    "client_host_wait",
    "queue_growth",
    "queue_checkpoint",
    "queue_other",
    "prepare",
    "worker_queue",
    "file_read",
    "worker_to_reap",
    "reap_to_reply",
];

#[derive(Clone, Copy, Serialize)]
pub(super) struct Tx {
    pub client: u32,
    pub ordinal: usize,
    pub end_us: u64,
    pub latency_us: u64,
}

#[derive(Serialize)]
struct Statement {
    command: &'static str,
    log_end_us_floor_ms: u64,
    execute_us: u64,
    exchanges: Vec<Exchange>,
    parse_bind_us: u64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    parse_bind_exchanges: Vec<Exchange>,
}

#[derive(Serialize)]
struct Exchange {
    op: String,
    id: u64,
    elapsed_ns: u64,
    host_wait_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    growth_worker_ns: Option<u64>,
    #[serde(skip)]
    read_ns: Option<[u64; COSTS.len()]>,
}

#[derive(Default)]
struct Backend {
    steps: Vec<Statement>,
    pending: Vec<Exchange>,
    parse_bind_us: u64,
    parse_bind_exchanges: Vec<Exchange>,
    last_request: Option<u64>,
    non_execute_exchanges: usize,
}

fn thousand(text: &str) -> Result<u64> {
    let (whole, frac) = text
        .split_once('.')
        .context("missing millisecond fraction")?;
    ensure!(
        frac.len() == 3 && frac.bytes().all(|c| c.is_ascii_digit()),
        "bad duration/timestamp {text}"
    );
    let frac = frac.parse()?;
    whole
        .parse::<u64>()?
        .checked_mul(1000)
        .and_then(|n| n.checked_add(frac))
        .context("timestamp overflow")
}

type Trace<'a> = Option<(&'a ReadTrace, u64)>;

fn service_cost(
    r: &TracedRead,
    trace: &ReadTrace,
    checkpointer: u64,
    exchange: u64,
    wait: u64,
) -> Result<[u64; COSTS.len()]> {
    ensure!(wait <= exchange, "client wait exceeds read exchange");
    let (held, _) = read_path::overlaps(
        r.admitted_ns..r.selected_ns,
        r.fork,
        u64::from(r.block) + u64::from(r.pages),
        &trace.lifecycle,
        checkpointer,
    );
    let other = (r.selected_ns - r.admitted_ns)
        .checked_sub(held[0] + held[1])
        .context("overlapping service holds")?;
    Ok([
        exchange,
        wait,
        held[0],
        held[1],
        other,
        r.submitted_ns - r.selected_ns,
        r.started_ns - r.submitted_ns,
        r.finished_ns - r.started_ns,
        r.reaped_ns - r.finished_ns,
        r.replied_ns - r.reaped_ns,
    ])
}

fn executions(
    out: &Path,
    pids: &BTreeSet<u64>,
    trace: Trace<'_>,
) -> Result<BTreeMap<u64, Backend>> {
    let mut backends: BTreeMap<_, _> = pids.iter().map(|&pid| (pid, Backend::default())).collect();
    let mut reads = BTreeMap::new();
    let mut grows = BTreeMap::new();
    if let Some((trace, _)) = trace {
        for r in trace.reads.iter().filter(|r| pids.contains(&r.client_id)) {
            ensure!(
                r.request_id != 0 && reads.insert((r.client_id, r.request_id), r).is_none(),
                "missing/duplicate service read ID"
            );
        }
        for l in trace
            .lifecycle
            .iter()
            .filter(|l| pids.contains(&l.client_id) && l.growth.is_some())
        {
            ensure!(
                l.request_id > 0 && grows.insert((l.client_id, l.request_id), l).is_none(),
                "missing/duplicate service growth ID"
            );
        }
    }
    for line in BufReader::new(File::open(out.join("postgres.log"))?).lines() {
        let line = line?;
        let Some(prefix) = line.strip_prefix("spd_tail ") else {
            continue;
        };
        let mut fields = prefix.splitn(3, ' ');
        let epoch = fields.next().context("missing log timestamp")?;
        let pid = fields.next().context("missing log PID")?.parse()?;
        let Some(b) = backends.get_mut(&pid) else {
            continue;
        };
        let Some(message) = fields.next().and_then(|s| s.strip_prefix("LOG:")) else {
            continue;
        };
        let message = message.trim_start();
        if let Some(data) = message.strip_prefix("spd_rpc_return ") {
            let fields: Vec<_> = data.split_whitespace().collect();
            let [op, id, elapsed, wait] = fields[..] else {
                bail!("invalid client exchange log")
            };
            let (id, elapsed, wait) = (id.parse::<u64>()?, elapsed.parse()?, wait.parse()?);
            ensure!(
                wait <= elapsed
                    && b.last_request
                        .is_none_or(|last| last.checked_add(1) == Some(id)),
                "missing/invalid foreground request on PID {pid}"
            );
            b.last_request = Some(id);
            let (trace, checkpointer) =
                trace.context("unexpected storage exchange on native backend")?;
            let read_ns = if op == "Read" {
                let r = reads
                    .remove(&(pid, id))
                    .context("client read absent from service trace or already consumed")?;
                Some(service_cost(r, trace, checkpointer, elapsed, wait)?)
            } else {
                None
            };
            let growth_worker_ns = if matches!(op, "Extend" | "ZeroExtend") {
                let l = grows
                    .remove(&(pid, id))
                    .context("client growth absent from service trace or already consumed")?;
                ensure!(l.operation == op && l.ok, "mismatched growth completion");
                Some(l.worker_finished_ns - l.worker_started_ns)
            } else {
                None
            };
            b.pending.push(Exchange {
                op: op.to_owned(),
                id,
                elapsed_ns: elapsed,
                host_wait_ns: wait,
                read_ns,
                growth_worker_ns,
            });
        } else if let Some(duration) = message.strip_prefix("duration: ") {
            let (ms, phase) = duration
                .split_once(" ms  ")
                .context("expected prepared protocol duration")?;
            let (action, rest) = phase.split_once(' ').context("missing protocol phase")?;
            let (_, sql) = rest
                .split_once(": ")
                .context("missing prepared statement")?;
            let cmd = COMMANDS[b.steps.len() % COMMANDS.len()];
            ensure!(
                sql.split_whitespace()
                    .next()
                    .map(|s| s.trim_end_matches(';'))
                    == Some(cmd),
                "PID {pid}: expected {cmd}, got {sql}"
            );
            let us = thousand(ms)?;
            if matches!(action, "parse" | "bind") {
                b.parse_bind_us += us;
                b.non_execute_exchanges += b.pending.len();
                b.parse_bind_exchanges.append(&mut b.pending);
                continue;
            }
            ensure!(action == "execute", "unexpected protocol phase: {action}");
            let step = Statement {
                command: cmd,
                log_end_us_floor_ms: thousand(epoch)?
                    .checked_mul(1000)
                    .context("epoch overflow")?,
                execute_us: us,
                exchanges: std::mem::take(&mut b.pending),
                parse_bind_us: std::mem::take(&mut b.parse_bind_us),
                parse_bind_exchanges: std::mem::take(&mut b.parse_bind_exchanges),
            };
            ensure!(
                step.exchanges.iter().map(|r| r.elapsed_ns).sum::<u64>()
                    <= step.execute_us * 1000 + 1000,
                "foreground exchanges exceed statement execution"
            );
            b.steps.push(step);
        }
    }
    ensure!(
        reads.is_empty()
            && grows.is_empty()
            && backends.values().all(|b| b.pending.is_empty()
                && b.parse_bind_exchanges.is_empty()
                && b.parse_bind_us == 0),
        "unmatched service/client returns"
    );
    Ok(backends)
}

// The server log truncates epoch timestamps to milliseconds. Require a *unique*
// lane consistent with every command in every transaction, not a nearest-time match.
fn lane_matches(lane: &[Tx], steps: &[Statement]) -> bool {
    steps.len() == lane.len() * COMMANDS.len()
        && lane
            .iter()
            .zip(steps.as_chunks::<5>().0)
            .all(|(tx, steps)| {
                steps.iter().all(|s| {
                    s.log_end_us_floor_ms <= tx.end_us
                        && s.log_end_us_floor_ms + 1000 > tx.end_us - tx.latency_us
                }) && steps
                    .iter()
                    .map(|s| s.execute_us + s.parse_bind_us)
                    .sum::<u64>()
                    <= tx.latency_us
            })
}

fn unique_lane(lanes: &BTreeMap<u32, Vec<Tx>>, steps: &[Statement], pid: u64) -> Result<u32> {
    let mut matches = lanes
        .iter()
        .filter(|(_, l)| lane_matches(l, steps))
        .map(|(&id, _)| id);
    let client = matches
        .next()
        .with_context(|| format!("PID {pid} matched no complete pgbench lane"))?;
    ensure!(
        matches.next().is_none(),
        "PID {pid} matched multiple pgbench lanes"
    );
    Ok(client)
}

#[derive(Default)]
struct Group {
    count: u64,
    latency: u64,
    sql: [u64; 5],
    parse_bind: u64,
    update_reads: usize,
    update_costs: [u64; COSTS.len()],
    rpc: [BTreeMap<String, u64>; 5],
    growth_worker: [u64; 5],
    waits: BTreeMap<String, usize>,
}

impl Group {
    fn add(&mut self, tx: &Tx, steps: &[Statement], polls: &[foreground::Poll], pid: u64) {
        self.count += 1;
        self.latency += tx.latency_us;
        for (i, stmt) in steps.iter().enumerate() {
            self.sql[i] += stmt.execute_us;
            self.parse_bind += stmt.parse_bind_us;
            for r in &stmt.exchanges {
                *self.rpc[i].entry(r.op.clone()).or_default() += r.elapsed_ns;
                if let Some(ns) = r.growth_worker_ns {
                    self.growth_worker[i] += ns;
                }
                if stmt.command == "UPDATE"
                    && let Some(costs) = r.read_ns
                {
                    self.update_reads += 1;
                    for (sum, cost) in self.update_costs.iter_mut().zip(costs) {
                        *sum += cost;
                    }
                }
            }
        }
        let first = polls.partition_point(|p| p.start_us < tx.end_us - tx.latency_us);
        for p in polls[first..].iter().take_while(|p| p.end_us <= tx.end_us) {
            if let Some(i) = p.pids.iter().position(|&n| n as u64 == pid) {
                *self
                    .waits
                    .entry(format!("{}/{}", p.commands[i], p.events[i]))
                    .or_default() += 1;
            }
        }
    }

    fn report(&self) -> Result<Value> {
        ensure!(self.count > 0, "empty tail/control population");
        let ms = |us: u64| us as f64 / (1000. * self.count as f64);
        let ms_ns = |ns: u64| ns as f64 / (1e6 * self.count as f64);
        let details: BTreeMap<_,_> = COMMANDS.iter().enumerate().map(|(i,cmd)| (cmd, json!({
            "rpc_ms":self.rpc[i].iter().map(|(k,&v)| (k,ms_ns(v))).collect::<BTreeMap<_,_>>(),
            "within_growth_worker_ms":ms_ns(self.growth_worker[i]),
            "outside_logged_rpc_ms":ms(self.sql[i]) - ms_ns(self.rpc[i].values().sum()),
        }))).collect();
        Ok(json!({
            "transactions":self.count, "mean_latency_ms":ms(self.latency),
            "mean_execute_ms":COMMANDS.into_iter().zip(self.sql.map(ms)).collect::<BTreeMap<_,_>>(),
            "mean_execute_breakdown":details,
            "mean_outside_execute_ms":ms(self.latency - self.sql.iter().sum::<u64>()),
            "mean_parse_bind_ms":ms(self.parse_bind),
            "mean_outside_logged_pg_phases_ms":ms(self.latency - self.sql.iter().sum::<u64>() - self.parse_bind),
            "update_read_count":self.update_reads,
            "update_read_ms_per_transaction":COSTS.into_iter().zip(self.update_costs.map(|ns| ns as f64 / (1e6 * self.count as f64))).collect::<BTreeMap<_,_>>(),
            "mean_update_outside_read_exchange_ms":ms(self.sql[1]) - self.update_costs[0] as f64 / (1e6 * self.count as f64),
            "backend_wait_observations":self.waits,
        }))
    }
}

pub(super) fn report(
    out: &Path,
    txs: Vec<Tx>,
    pids: &BTreeSet<u64>,
    windows: &[Window],
    polls: &[foreground::Poll],
    trace: Trace<'_>,
) -> Result<()> {
    let backends = executions(out, pids, trace)?;
    let touches = |t: &Tx| {
        windows
            .iter()
            .any(|w| t.end_us >= w.start_us && t.end_us - t.latency_us < w.end_us)
    };
    let mut outside: Vec<_> = txs.iter().filter(|t| !touches(t)).collect();
    outside.sort_by_key(|t| (std::cmp::Reverse(t.latency_us), t.client, t.ordinal));
    let n = outside.len().div_ceil(100);
    ensure!(n > 0, "no transactions outside checkpoints");
    let cutoff = outside[n - 1].latency_us;
    let slow: BTreeSet<_> = outside[..n].iter().map(|t| (t.client, t.ordinal)).collect();
    let mut lanes = BTreeMap::<_, Vec<Tx>>::new();
    for tx in txs {
        lanes.entry(tx.client).or_default().push(tx);
    }
    for lane in lanes.values_mut() {
        lane.sort_by_key(|t| t.ordinal);
        ensure!(
            lane.len() == TRANSACTIONS / pids.len()
                && lane.iter().enumerate().all(|(i, t)| t.ordinal == i + 1),
            "incomplete pgbench transaction lane"
        );
    }
    let mut groups = [Group::default(), Group::default()];
    let mut mapping = BTreeMap::new();
    let mut non_execute_exchanges = 0;
    let mut timeline = BufWriter::new(File::create(out.join("statement-timeline.jsonl"))?);
    for (pid, b) in backends {
        let client = unique_lane(&lanes, &b.steps, pid)?;
        ensure!(
            mapping.insert(client, pid).is_none(),
            "two PIDs matched the same client"
        );
        non_execute_exchanges += b.non_execute_exchanges;
        for (tx, steps) in lanes[&client].iter().zip(b.steps.as_chunks::<5>().0) {
            let overlap = touches(tx);
            let tail = slow.contains(&(client, tx.ordinal));
            if !overlap {
                groups[usize::from(tail)].add(tx, steps, polls, pid);
            }
            serde_json::to_writer(
                &mut timeline,
                &json!({"backend_pid":pid,"tx":tx,"checkpoint_overlap":overlap,"outside_tail":tail,"statements":steps}),
            )?;
            writeln!(timeline)?;
        }
    }
    timeline.flush()?;
    ensure!(
        mapping.len() == lanes.len() && groups[1].count as usize == n,
        "incomplete transaction attribution"
    );
    write_json(
        &out.join("transaction-tail.json"),
        &json!({"backend_by_client":mapping,"outside_tail_cutoff_us":cutoff,
        "non_execute_exchanges":non_execute_exchanges,"outside_slowest_1pct":groups[1].report()?,"outside_other":groups[0].report()?}),
    )
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_join_uses_pid_and_request_and_keeps_bind_work_out_of_execute() -> Result<()> {
        let out = tempfile::tempdir()?;
        fs::write(
            out.path().join("postgres.log"),
            concat!(
                "spd_tail 123.000 42 LOG:  spd_rpc_return Read 11 8000 7000\n",
                "spd_tail 123.000 42 LOG:  duration: 0.020 ms  bind P_0: BEGIN;\n",
                "spd_tail 123.000 42 LOG:  duration: 0.010 ms  execute P_0: BEGIN;\n",
            ),
        )?;
        let pids = BTreeSet::from([42]);
        let mut trace = ReadTrace::default();
        trace.reads.push(TracedRead {
            client_id: 42,
            request_id: 11,
            fork: [1; 4],
            block: 0,
            pages: 1,
            admitted_ns: 0,
            selected_ns: 3000,
            submitted_ns: 3200,
            started_ns: 3400,
            finished_ns: 4000,
            reaped_ns: 4200,
            replied_ns: 4300,
        });
        let backends = executions(out.path(), &pids, Some((&trace, 7)))?;
        let stmt = &backends[&42].steps[0];
        assert!(stmt.exchanges.is_empty());
        assert_eq!(stmt.parse_bind_exchanges[0].id, 11);
        trace.reads[0].client_id = 43;
        assert!(executions(out.path(), &pids, Some((&trace, 7))).is_err());
        Ok(())
    }

    #[test]
    fn identity_requires_one_complete_lane_despite_coarse_timestamps() -> Result<()> {
        let tx = |end_us| Tx {
            client: 0,
            ordinal: 1,
            end_us,
            latency_us: 900,
        };
        let mut lanes =
            BTreeMap::from([(0, vec![tx(1800), tx(3800)]), (1, vec![tx(1900), tx(5900)])]);
        let steps: Vec<_> = [1000, 3000]
            .into_iter()
            .flat_map(|end| {
                COMMANDS.map(|command| Statement {
                    command,
                    log_end_us_floor_ms: end,
                    execute_us: 10,
                    exchanges: vec![],
                    parse_bind_us: 0,
                    parse_bind_exchanges: vec![],
                })
            })
            .collect();
        assert_eq!(unique_lane(&lanes, &steps, 123)?, 0);
        assert!(unique_lane(&lanes, &steps[..5], 123).is_err());
        lanes.get_mut(&1).unwrap()[1] = tx(3900);
        assert!(unique_lane(&lanes, &steps, 123).is_err());
        Ok(())
    }

    #[test]
    fn nested_read_wait_is_not_subtracted_twice_from_statement_residual() -> Result<()> {
        let mut steps = COMMANDS.map(|command| Statement {
            command,
            log_end_us_floor_ms: 0,
            execute_us: 0,
            exchanges: vec![],
            parse_bind_us: 0,
            parse_bind_exchanges: vec![],
        });
        steps[1].execute_us = 10_000;
        steps[1].exchanges.push(Exchange {
            op: "Read".into(),
            id: 3,
            elapsed_ns: 8_000_000,
            host_wait_ns: 7_000_000,
            read_ns: Some([8_000_000, 7_000_000, 6_000_000, 0, 0, 0, 0, 1000, 0, 0]),
            growth_worker_ns: None,
        });
        steps[4].execute_us = 12_000;
        let mut group = Group::default();
        group.add(
            &Tx {
                client: 0,
                ordinal: 1,
                end_us: 30_000,
                latency_us: 24_000,
            },
            &steps,
            &[],
            4,
        );
        let result = group.report()?;
        assert_eq!(
            result["mean_execute_breakdown"]["UPDATE"]["outside_logged_rpc_ms"],
            2.
        );
        assert_eq!(result["mean_outside_execute_ms"], 2.);
        assert_eq!(result["update_read_ms_per_transaction"]["queue_growth"], 6.);
        Ok(())
    }
}
