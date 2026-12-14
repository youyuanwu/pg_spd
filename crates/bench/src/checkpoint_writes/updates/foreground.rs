use super::*;
use std::{collections::BTreeMap, sync::mpsc, thread};

pub(super) fn dbname(tail: bool, service: bool) -> String {
    let durations = if tail {
        " -c log_min_duration_statement=0 -c log_parameter_max_length=0"
    } else {
        ""
    };
    let exchanges = if tail && service {
        " -c pg_spd.log_sampled_exchanges=on"
    } else {
        ""
    };
    format!(
        "dbname=postgres application_name=spd_update_profile options='-c track_io_timing=on -c track_wal_io_timing=on{durations}{exchanges}'"
    )
}
const INTERVAL: Duration = Duration::from_millis(10);

#[derive(Serialize)]
pub(super) struct Poll {
    pub(super) start_us: u64,
    pub(super) end_us: u64,
    pub(super) events: Vec<String>,
    pub(super) pids: Vec<i32>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) commands: Vec<String>,
}

pub(super) fn measured_pids(
    polls: &[Poll],
    span: &Range<u64>,
    clients: u32,
) -> Result<std::collections::BTreeSet<u64>> {
    let ids = polls
        .iter()
        .filter(|p| p.start_us >= span.start && p.end_us < span.end)
        .flat_map(|p| &p.pids)
        .map(|&pid| u64::try_from(pid))
        .collect::<Result<std::collections::BTreeSet<_>, _>>()?;
    ensure!(
        ids.len() == clients as usize,
        "did not identify exactly the measured pgbench backends: {ids:?}"
    );
    Ok(ids)
}

pub(super) fn observe<T>(
    mut client: Client,
    trace_commands: bool,
    run: impl FnOnce() -> Result<T>,
) -> Result<(T, Vec<Poll>)> {
    ensure!(client.query_one("SELECT NOT current_setting('track_io_timing')::bool AND NOT current_setting('track_wal_io_timing')::bool", &[])?.try_get::<_,bool>(0)?,
        "only pgbench connections should enable I/O timing");
    let command = if trace_commands {
        ", CASE WHEN state = 'active' THEN upper(trim(trailing ';' from split_part(query,' ',1))) ELSE 'idle' END"
    } else {
        ""
    };
    let activity = client.prepare(&format!(
        "SELECT coalesce(wait_event_type || ':' || wait_event, 'no reported wait'), pid{command}
         FROM pg_stat_activity WHERE backend_type = 'client backend'
         AND datname = current_database() AND application_name = 'spd_update_profile'",
    ))?;
    thread::scope(|scope| {
        let (end, done) = mpsc::channel::<()>();
        let observer = scope.spawn(move || -> Result<Vec<Poll>> {
            let mut polls = Vec::new();
            loop {
                let start_us = epoch_us()?;
                let rows = client.query(&activity, &[])?;
                let end_us = epoch_us()?;
                let events = rows
                    .iter()
                    .map(|r| r.try_get(0))
                    .collect::<Result<_, _>>()?;
                polls.push(Poll {
                    start_us,
                    end_us,
                    events,
                    commands: if trace_commands {
                        rows.iter()
                            .map(|r| r.try_get(2))
                            .collect::<Result<_, _>>()?
                    } else {
                        vec![]
                    },
                    pids: rows
                        .iter()
                        .map(|r| r.try_get(1))
                        .collect::<Result<_, _>>()?,
                });
                if done.recv_timeout(INTERVAL) != Err(mpsc::RecvTimeoutError::Timeout) {
                    break;
                }
            }
            // pgbench can exit just before PostgreSQL flushes backend stats at disconnect.
            let deadline = Instant::now() + Duration::from_secs(3);
            while !client.query(&activity, &[])?.is_empty() {
                ensure!(
                    Instant::now() < deadline,
                    "pgbench backends have not disconnected"
                );
                thread::sleep(INTERVAL);
            }
            Ok(polls)
        });
        let result = run();
        drop(end);
        let polls = observer
            .join()
            .map_err(|_| anyhow::anyhow!("wait observer panicked"))??;
        Ok((result?, polls))
    })
}

#[derive(Default, Serialize)]
struct Waits {
    polls: usize,
    backend_observations: usize,
    events: BTreeMap<String, usize>,
}

pub(super) fn wait_phases(
    polls: &[Poll],
    windows: &[Window],
    span: &Range<u64>,
    clients: u32,
    policy: Policy,
) -> Result<Value> {
    let (mut during, mut between) = (Waits::default(), Waits::default());
    let mut boundary_polls = 0;
    for poll in polls {
        ensure!(
            poll.start_us <= poll.end_us && poll.events.len() <= clients as usize,
            "invalid wait poll timestamps or unexpected application connections"
        );
        if poll.start_us < span.start || poll.end_us >= span.end || poll.events.is_empty() {
            continue;
        }
        let phase = match windows
            .iter()
            .find(|w| poll.start_us < w.end_us && poll.end_us >= w.start_us)
        {
            None => &mut between,
            Some(w) if poll.start_us >= w.start_us && poll.end_us < w.end_us => &mut during,
            Some(_) => {
                boundary_polls += 1;
                continue;
            }
        };
        phase.polls += 1;
        phase.backend_observations += poll.events.len();
        for event in &poll.events {
            *phase.events.entry(event.clone()).or_default() += 1;
        }
    }
    ensure!(
        during.polls > 0 && between.polls > 0,
        "missing foreground wait observations for a phase"
    );
    let saw_ipc = [&during, &between]
        .iter()
        .any(|phase| phase.events.contains_key("Extension:PgSpdIpc"));
    ensure!(
        saw_ipc == policy.buffered(),
        "IPC wait samples do not match selected policy"
    );
    Ok(json!({"during":during,"between":between,"boundary_polls_discarded":boundary_polls}))
}

fn io_row<'a>(snapshot: &'a Value, object: &str) -> Result<&'a Value> {
    let mut rows = snapshot["io"]
        .as_array()
        .context("missing pg_stat_io snapshot")?
        .iter()
        .filter(|r| {
            r["backend_type"] == "client backend"
                && r["object"] == object
                && r["context"] == "normal"
        });
    let row = rows
        .next()
        .with_context(|| format!("missing client backend {object} row"))?;
    ensure!(
        rows.next().is_none(),
        "duplicate client backend {object} row"
    );
    Ok(row)
}

pub(super) fn io_deltas(before: &Value, after: &Value, transactions: usize) -> Result<Value> {
    ensure!(
        transactions > 0,
        "cannot normalize I/O without transactions"
    );
    let mut io = serde_json::Map::new();
    for (object, ops) in [
        (
            "relation",
            &[
                ("reads", "read_time"),
                ("writes", "write_time"),
                ("extends", "extend_time"),
            ][..],
        ),
        (
            "wal",
            &[("writes", "write_time"), ("fsyncs", "fsync_time")][..],
        ),
    ] {
        let (a, b) = (io_row(before, object)?, io_row(after, object)?);
        ensure!(
            a["stats_reset"].is_string() && a["stats_reset"] == b["stats_reset"],
            "pg_stat_io reset during workload"
        );
        let mut section = serde_json::Map::new();
        for &(op, timer) in ops {
            let count = |row: &Value| {
                row[op]
                    .as_u64()
                    .with_context(|| format!("invalid {object}.{op}"))
            };
            let time = |row: &Value| {
                row[timer]
                    .as_f64()
                    .with_context(|| format!("invalid {object}.{timer}"))
            };
            let count = count(b)?
                .checked_sub(count(a)?)
                .context("I/O counter decreased")?;
            let ms = time(b)? - time(a)?;
            ensure!(
                !matches!(op, "reads" | "writes") || count > 0,
                "fixed update workload recorded no {object}.{op}"
            );
            ensure!(
                ms >= 0. && (count == 0 || ms > 0.),
                "missing/decreasing timing for {object}.{op}"
            );
            section.insert(
                op.into(),
                json!({"calls":count,"total_ms":ms,"ms_per_transaction":ms / transactions as f64}),
            );
        }
        io.insert(object.into(), Value::Object(section));
    }
    Ok(Value::Object(io))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_attribution_uses_timed_deltas_and_rejects_missing_timing() -> Result<()> {
        let snapshot = |n: u64| {
            json!({"io":[
                {"backend_type":"client backend","context":"normal","object":"relation","stats_reset":"start",
                 "reads":n,"read_time":n*3,"writes":n,"write_time":n*2,"extends":0,"extend_time":0},
                {"backend_type":"client backend","context":"normal","object":"wal","stats_reset":"start",
                 "writes":n,"write_time":n,"fsyncs":n,"fsync_time":n*4}
            ]})
        };
        let before = snapshot(10);
        let mut after = snapshot(12);
        let result = io_deltas(&before, &after, 4)?;
        assert_eq!(result["relation"]["reads"]["ms_per_transaction"], 1.5);
        assert_eq!(result["wal"]["fsyncs"]["ms_per_transaction"], 2.);
        after["io"][1]["fsync_time"] = before["io"][1]["fsync_time"].clone();
        assert!(io_deltas(&before, &after, 4).is_err());
        Ok(())
    }

    #[test]
    fn wait_polls_exclude_ambiguous_boundaries_and_keep_nonwaiting_clients() -> Result<()> {
        let w = Window {
            start_us: 20,
            end_us: 30,
            observed_completions_before: 10,
            checkpoint_buffers: 1,
            checkpointer_calls: 1,
            service_barriers: Some(1),
        };
        let poll = |a, b, event: &str| Poll {
            start_us: a,
            end_us: b,
            events: vec![event.into(), "no reported wait".into()],
            pids: vec![1, 2],
            commands: vec![],
        };
        let result = wait_phases(
            &[
                poll(0, 5, "out"),
                poll(10, 11, "IO:WalSync"),
                poll(19, 20, "straddled"),
                poll(20, 21, "Extension:PgSpdIpc"),
                poll(29, 30, "straddled"),
                poll(30, 31, "LWLock:WALWrite"),
            ],
            &[w],
            &(10..40),
            2,
            Policy::Buffered,
        )?;
        assert_eq!(
            result["between"]["events"],
            json!({"IO:WalSync":1,"LWLock:WALWrite":1,"no reported wait":2})
        );
        assert_eq!(result["during"]["backend_observations"], 2);
        assert_eq!(result["boundary_polls_discarded"], 2);
        Ok(())
    }
}
