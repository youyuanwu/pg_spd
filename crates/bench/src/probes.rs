use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use pg_spd_protocol::{Fork, RelationId, StoreIdentity, client::Client};
use serde_json::{Value, json};

use crate::{
    fixture::Fixture,
    results::{percentiles_ms, write_json},
};

pub fn run(fixture: &Fixture, output: &Path, samples: u32, stop: &AtomicBool) -> Result<()> {
    let path = output.join("attribution.json");
    let mut report = json!({
        "schema_version": 2, "status": "incomplete",
        "samples_per_phase": samples,
        "client": "standalone EventWait; not PostgreSQL PgWait",
        "policy": "one outstanding request; no storage or durability changes",
        "read_policy": "same 8 KiB page after an untimed read; not device-cold",
        "timing": "client wall-clock; includes encoding, checks, scheduling, and response copies",
        "phases": {},
        "connection_stages": {},
        "connection_details": {},
        "connection_stage_policy": "separate instrumented reused-node connections; stages include admission retries; Hello includes first-use IPC and EventWait preparation, not PostgreSQL PgWait",
    });
    write_json(&path, &report)?;
    let outcome = (|| {
        let mut pg = fixture.connect()?;
        let identity: String = pg
            .query_one(
                "SELECT system_identifier::text FROM pg_control_system()",
                &[],
            )?
            .get(0);
        let identity = StoreIdentity {
            cluster_id: identity.parse()?,
            page_size: 8192,
        };
        let row = pg.query_one(
            "SELECT reltablespace::bigint, \
             (SELECT oid::bigint FROM pg_database WHERE datname=current_database()), \
             pg_relation_filenode(oid)::bigint FROM pg_class WHERE oid='pgbench_accounts'::regclass",
            &[],
        )?;
        let relation = RelationId {
            tablespace: u32::try_from(row.get::<_, i64>(0))?,
            database: u32::try_from(row.get::<_, i64>(1))?,
            relfilenumber: u32::try_from(row.get::<_, i64>(2))?,
            fork: Fork::Main,
        };
        drop(pg);
        let endpoint = fixture.ipc_path();
        let connect = || {
            Client::connect(
                &endpoint,
                identity,
                u64::from(std::process::id()),
                Duration::from_secs(5),
            )
            .map_err(anyhow::Error::from)
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut setup = Vec::new();
        let mut teardown = Vec::new();
        for _ in 0..samples {
            check(stop, deadline)?;
            let started = Instant::now();
            let client = connect()?;
            setup.push(started.elapsed().as_secs_f64() * 1000.0);
            let started = Instant::now();
            drop(client);
            teardown.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        report["phases"]["connect_hello"] = distribution(setup)?;
        report["phases"]["teardown"] = distribution(teardown)?;
        write_json(&path, &report)?;

        let node = pg_spd_protocol::shm::ClientNode::new(&endpoint)?;
        let mut setup = Vec::new();
        let mut teardown = Vec::new();
        for _ in 0..samples {
            check(stop, deadline)?;
            let started = Instant::now();
            let client = Client::connect_with_node(
                &node,
                identity,
                u64::from(std::process::id()),
                Duration::from_secs(5),
            )?;
            setup.push(started.elapsed().as_secs_f64() * 1000.0);
            let started = Instant::now();
            drop(client);
            teardown.push(started.elapsed().as_secs_f64() * 1000.0);
        }
        report["phases"]["reused_node_connect_hello"] = distribution(setup)?;
        report["phases"]["reused_node_teardown"] = distribution(teardown)?;
        write_json(&path, &report)?;

        let mut stages: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
        let mut details: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
        for sample in 0..samples {
            check(stop, deadline)?;
            let started = Instant::now();
            let (client, timings) = Client::connect_with_node_profiled(
                &node,
                identity,
                u64::from(std::process::id()),
                Duration::from_secs(5),
            )
            .with_context(|| format!("connection-stage sample {sample} failed; not retried"))?;
            let total = started.elapsed();
            for (name, elapsed) in [
                (
                    "namespace_validation",
                    timings.transport.namespace_validation,
                ),
                (
                    "request_service_open",
                    timings.transport.request_service_open,
                ),
                ("owner_binding", timings.transport.owner_binding),
                (
                    "client_port_creation",
                    timings.transport.client_port_creation,
                ),
                ("notification_setup", timings.transport.notification_setup),
                ("admission_cleanup", timings.transport.admission_cleanup),
                ("hello", timings.hello),
                ("total", total),
            ] {
                stages
                    .entry(name)
                    .or_default()
                    .push(elapsed.as_secs_f64() * 1000.0);
            }
            for (name, elapsed) in [
                (
                    "event_service_open",
                    timings.transport.notifications.service_open,
                ),
                (
                    "listener_creation",
                    timings.transport.notifications.listener_creation,
                ),
                (
                    "notifier_creation",
                    timings.transport.notifications.notifier_creation,
                ),
                ("hello_wait_preparation", timings.exchange.wait_preparation),
                ("hello_encoding", timings.exchange.encoding),
                ("hello_owner_check", timings.exchange.owner_check_time()),
                ("hello_request_loan", timings.exchange.request_loan),
                ("hello_request_send", timings.exchange.request_send),
                ("hello_notification", timings.exchange.notification),
                ("hello_response_poll", timings.exchange.response_poll),
                ("hello_response_wait", timings.exchange.response_wait),
            ] {
                details
                    .entry(name)
                    .or_default()
                    .push(elapsed.as_secs_f64() * 1000.0);
            }
            drop(client);
        }
        for (name, samples) in stages {
            report["connection_stages"][name] = distribution(samples)?;
        }
        for (name, samples) in details {
            report["connection_details"][name] = distribution(samples)?;
        }
        write_json(&path, &report)?;
        drop(node);

        let mut client = connect()?;
        client.ping()?;
        report["phases"]["persistent_ping"] = measure(samples, stop, deadline, || {
            client.ping().map_err(Into::into)
        })?;
        write_json(&path, &report)?;
        let expected_blocks = client.nblocks(relation)?;
        ensure!(expected_blocks > 0, "probe relation has no pages");
        report["phases"]["persistent_nblocks"] = measure(samples, stop, deadline, || {
            ensure!(
                client.nblocks(relation)? == expected_blocks,
                "probe EOF changed"
            );
            Ok(())
        })?;
        write_json(&path, &report)?;
        let mut expected = vec![0; identity.page_size as usize];
        client.read_pages(relation, 0, &mut expected)?;
        ensure!(
            expected.iter().any(|byte| *byte != 0),
            "probe page is uninitialized"
        );
        let mut page = vec![0; expected.len()];
        report["phases"]["persistent_read_8k"] = measure(samples, stop, deadline, || {
            client.read_pages(relation, 0, &mut page)?;
            ensure!(page == expected, "probe page contents changed");
            Ok(())
        })?;
        Ok(())
    })();
    report["status"] = json!(if outcome.is_ok() { "ok" } else { "failed" });
    if let Err(error) = &outcome {
        report["error"] = json!(format!("{error:#}"));
    }
    write_json(&path, &report)?;
    outcome
}

fn check(stop: &AtomicBool, deadline: Instant) -> Result<()> {
    ensure!(!stop.load(Ordering::Relaxed), "attribution interrupted");
    ensure!(
        Instant::now() < deadline,
        "attribution exceeded its 60-second budget"
    );
    Ok(())
}

fn measure(
    samples: u32,
    stop: &AtomicBool,
    deadline: Instant,
    mut operation: impl FnMut() -> Result<()>,
) -> Result<Value> {
    let mut values = Vec::new();
    for sample in 0..samples {
        check(stop, deadline)?;
        let started = Instant::now();
        operation().with_context(|| format!("attribution sample {sample} failed; not retried"))?;
        values.push(started.elapsed().as_secs_f64() * 1000.0);
    }
    distribution(values)
}

fn distribution(samples_ms: Vec<f64>) -> Result<Value> {
    let mut sorted = samples_ms.clone();
    let [p50_ms, p95_ms, p99_ms] = percentiles_ms(&mut sorted)?;
    Ok(json!({
        "count": samples_ms.len(),
        "mean_ms": samples_ms.iter().sum::<f64>() / samples_ms.len() as f64,
        "p50_ms": p50_ms, "p95_ms": p95_ms, "p99_ms": p99_ms,
        "samples_ms": samples_ms,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_probe_is_not_retried_or_reported_as_success() {
        let mut calls = 0;
        let result = measure(
            3,
            &AtomicBool::new(false),
            Instant::now() + Duration::from_secs(1),
            || {
                calls += 1;
                ensure!(calls < 2, "injected probe failure");
                Ok(())
            },
        );
        assert!(result.unwrap_err().to_string().contains("not retried"));
        assert_eq!(calls, 2);
    }

    #[test]
    fn distribution_preserves_sample_order_and_rejects_missing_values() -> Result<()> {
        let summary = distribution(vec![4.0, 1.0, 3.0, 2.0])?;
        assert_eq!(summary["samples_ms"], json!([4.0, 1.0, 3.0, 2.0]));
        assert_eq!(summary["p50_ms"], 2.0);
        assert!(distribution(vec![]).is_err());
        Ok(())
    }
}
