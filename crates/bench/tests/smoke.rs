use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use iceoryx2::{
    node::Node,
    prelude::{CallbackProgression, ipc},
};
use pg_spd_protocol::shm;
use serde_json::Value;
use tempfile::TempDir;

struct Run {
    child: Child,
    root: Option<TempDir>,
}

impl Run {
    fn new(modes: &str, seconds: &str, service: &Path, extra: &[&str]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        let log = fs::File::create(root.path().join("runner.log"))?;
        let child = Command::new(env!("CARGO_BIN_EXE_pg_spd_bench"))
            .arg("--pg-config")
            .arg(
                env::var_os("PG_SPD_BENCH_TEST_PG_CONFIG")
                    .context("select the installed patched pg_config")?,
            )
            .arg("--service")
            .arg(service)
            .arg("--output")
            .arg(root.path().join("results"))
            .arg("--work-root")
            .arg(root.path().join("work"))
            .arg("--ipc-root")
            .arg(root.path().join("ipc-parent"))
            .args([
                "--modes",
                modes,
                "--seconds",
                seconds,
                "--warmup",
                "1",
                "--clients",
                "2",
                "--attribution-samples",
                "2",
                "--profile-io-every",
                "32",
            ])
            .args(extra)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;
        Ok(Self {
            child,
            root: Some(root),
        })
    }

    fn path(&self) -> &Path {
        self.root.as_ref().expect("owned test root").path()
    }

    fn result(&self, mode: &str) -> PathBuf {
        self.path()
            .join("results")
            .join(mode)
            .join("select-only-2-1")
    }

    fn wait(&mut self) -> Result<ExitStatus> {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            ensure!(Instant::now() < deadline, "benchmark child timed out");
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn retained_fixture(&self) -> Result<()> {
        let result: Value =
            serde_json::from_slice(&fs::read(self.result("file-service").join("result.json"))?)?;
        ensure!(
            result["status"] == "failed",
            "failed case was reported as successful"
        );
        let fixture = Path::new(
            result["fixture_path"]
                .as_str()
                .context("missing retained fixture path")?,
        );
        ensure!(
            fixture.starts_with(self.path().join("work")),
            "fixture escaped test root"
        );
        ensure!(fixture.is_dir(), "failed fixture was not retained");
        ensure!(
            !fixture.join("data/postmaster.pid").exists(),
            "PostgreSQL was left running"
        );
        let ipc = Path::new(
            result["ipc_path"]
                .as_str()
                .context("missing retained IPC path")?,
        );
        ensure!(
            ipc.starts_with(self.path().join("ipc-parent")) && ipc.is_dir(),
            "separate IPC fixture was not retained"
        );
        Ok(())
    }
}

impl Drop for Run {
    fn drop(&mut self) {
        let outcome = (|| -> Result<()> {
            if self.child.try_wait()?.is_none() {
                ensure!(
                    unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) } == 0,
                    "could not interrupt runner: {}",
                    std::io::Error::last_os_error()
                );
                self.wait()?;
            }
            let work = self.path().join("work");
            if work.is_dir() {
                for entry in fs::read_dir(work)? {
                    ensure!(
                        !entry?.path().join("data/postmaster.pid").exists(),
                        "live fixture retained"
                    );
                }
            }
            let namespaces = self.path().join("ipc-parent");
            if namespaces.is_dir() {
                for namespace in fs::read_dir(namespaces)? {
                    let config = shm::endpoint_config(&namespace?.path())?;
                    let mut occupied = false;
                    Node::<ipc::Service>::list(&config, |_| {
                        occupied = true;
                        CallbackProgression::Stop
                    })
                    .map_err(std::io::Error::other)?;
                    ensure!(!occupied, "IPC users remain; retaining test root");
                }
            }
            Ok(())
        })();
        if let Err(error) = outcome {
            let path = self.root.take().expect("owned test root").keep();
            eprintln!(
                "benchmark test cleanup: {error:#}; keeping {}",
                path.display()
            );
        }
    }
}

#[test]
#[ignore = "requires installed patched PostgreSQL, extension, and pg_spd_service_file; run just bench-lifecycle-test"]
fn owned_success_setup_failure_and_interruption() -> Result<()> {
    let service =
        Path::new(env!("CARGO_BIN_EXE_pg_spd_bench")).with_file_name("pg_spd_service_file");
    let mut success = Run::new("md,file-service", "1", &service, &[])?;
    ensure!(
        success.wait()?.success(),
        "smoke benchmark failed; see {}",
        success.path().display()
    );
    for mode in ["md", "file-service"] {
        let result: Value =
            serde_json::from_slice(&fs::read(success.result(mode).join("result.json"))?)?;
        ensure!(
            result["status"] == "ok" && result["fixture_path"].is_null(),
            "success cleanup/result mismatch"
        );
        ensure!(
            result["transactions"]["successful"]
                .as_u64()
                .context("missing transaction count")?
                > 0,
            "no transactions"
        );
        let resources: Value =
            serde_json::from_slice(&fs::read(success.result(mode).join("resources.json"))?)?;
        ensure!(resources["status"] == "ok", "resource sampling failed");
        ensure!(
            resources["groups"]["postgres"]["processes_observed"]
                .as_u64()
                .context("process count")?
                > 1,
            "PostgreSQL descendants were not sampled"
        );
        for group in ["postgres", "pgbench", "runner"] {
            let cpu = resources["groups"][group]["cpu_percent_one_core"]
                .as_f64()
                .context("CPU percentage")?;
            ensure!(cpu.is_finite() && cpu >= 0.0, "invalid CPU metric");
        }
    }
    let profile: Value = serde_json::from_slice(&fs::read(
        success.result("file-service").join("client-profile.json"),
    )?)?;
    ensure!(
        profile["operations"]["read"]["stages"]["exchange_total"]["samples"]
            .as_u64()
            .context("client samples")?
            > 0,
        "PostgreSQL exchanges were not sampled"
    );
    ensure!(
        profile["operations"]["read"]["unreturned_after"] == 0,
        "client samples were lost"
    );
    let read = &profile["operations"]["read"];
    ensure!(
        read["stages"]["read_128k_chunk"]["samples"] == 0,
        "single-page point reads counted as full-size chunks"
    );
    for stage in ["pre_send_owner_token", "pre_send_server_id"] {
        ensure!(
            read["stages"][stage]["check_calls"] == read["returned"],
            "expected one {stage} check for each successful read"
        );
    }
    let profile: Value = serde_json::from_slice(&fs::read(
        success.result("file-service").join("service-profile.json"),
    )?)?;
    ensure!(
        profile["started"] == true && profile["stopped"] == true && profile["status"] == "ok",
        "service profiling window failed"
    );
    let read = &profile["operations"]["read"];
    ensure!(
        read["attempted"].as_u64().context("server samples")? > 0 && read["unfinished"] == 0,
        "service samples were lost"
    );
    for stage in read["stages"]
        .as_object()
        .context("server stages")?
        .values()
    {
        let count = stage["samples"].as_u64().context("stage count")?;
        ensure!(
            count == read["attempted"].as_u64().context("attempt count")?,
            "missing server stage"
        );
        let bins: u64 = stage["buckets"]
            .as_array()
            .context("histogram bins")?
            .iter()
            .map(|bin| bin.as_u64().expect("histogram count"))
            .sum();
        ensure!(bins == count, "histogram count mismatch");
    }
    let attribution: Value = serde_json::from_slice(&fs::read(
        success.result("file-service").join("attribution.json"),
    )?)?;
    ensure!(attribution["status"] == "ok", "attribution failed");
    for stage in [
        "namespace_validation",
        "request_service_open",
        "owner_binding",
        "client_port_creation",
        "notification_setup",
        "admission_cleanup",
        "hello",
        "total",
    ] {
        let samples = attribution["connection_stages"][stage]["samples_ms"]
            .as_array()
            .context("missing connection-stage samples")?;
        ensure!(samples.len() == 2, "wrong sample count for {stage}");
        for sample in samples {
            let value = sample.as_f64().context("non-numeric stage timing")?;
            ensure!(
                value.is_finite() && value >= 0.0,
                "invalid timing for {stage}"
            );
        }
    }
    for sample in 0..2 {
        let stages = &attribution["connection_stages"];
        let total = stages["total"]["samples_ms"][sample]
            .as_f64()
            .context("total")?;
        let measured: f64 = stages
            .as_object()
            .context("connection stages")?
            .iter()
            .filter(|(name, _)| name.as_str() != "total")
            .map(|(_, stage)| {
                stage["samples_ms"][sample]
                    .as_f64()
                    .expect("validated timing")
            })
            .sum();
        ensure!(measured <= total, "connection-stage timers overlap");
    }
    for (parent, details) in [
        (
            "notification_setup",
            &[
                "event_service_open",
                "listener_creation",
                "notifier_creation",
            ][..],
        ),
        (
            "hello",
            &[
                "hello_wait_preparation",
                "hello_encoding",
                "hello_owner_check",
                "hello_request_loan",
                "hello_request_send",
                "hello_notification",
                "hello_response_poll",
                "hello_response_wait",
            ][..],
        ),
    ] {
        let mut sums = [0.0; 2];
        for detail in details {
            let samples = attribution["connection_details"][detail]["samples_ms"]
                .as_array()
                .context("missing connection-detail samples")?;
            ensure!(samples.len() == 2, "wrong sample count for {detail}");
            for (sum, sample) in sums.iter_mut().zip(samples) {
                let value = sample.as_f64().context("non-numeric detail timing")?;
                ensure!(
                    value.is_finite() && value >= 0.0,
                    "invalid timing for {detail}"
                );
                *sum += value;
            }
        }
        for (sample, sum) in sums.into_iter().enumerate() {
            let total = attribution["connection_stages"][parent]["samples_ms"][sample]
                .as_f64()
                .context("parent timing")?;
            ensure!(sum <= total, "connection details overlap in {parent}");
        }
    }
    ensure!(
        fs::read_dir(success.path().join("work"))?.next().is_none(),
        "successful fixture leaked"
    );
    ensure!(
        fs::read_dir(success.path().join("ipc-parent"))?
            .next()
            .is_none(),
        "successful separate IPC fixture leaked"
    );

    let mut scan = Run::new(
        "file-service",
        "1",
        &service,
        &[
            "--workload",
            "seq-scan",
            "--scan-scale",
            "2",
            "--scan-buffers-mib",
            "16",
            "--scan-combine-pages",
            "16",
        ],
    )?;
    ensure!(scan.wait()?.success(), "batched scan profiling failed");
    let profile: Value = serde_json::from_slice(&fs::read(
        scan.path()
            .join("results/file-service/seq-scan-2-1/client-profile.json"),
    )?)?;
    let read = &profile["operations"]["read"];
    let stages = &read["stages"];
    let samples = stages["read_128k_chunk"]["samples"]
        .as_u64()
        .context("missing full-size samples")?;
    ensure!(
        samples > 0 && samples <= read["returned"].as_u64().context("returned reads")?,
        "invalid full-size sample count"
    );
    for label in pg_spd_protocol::profile::READ_COPY_STAGES {
        ensure!(
            stages[label]["samples"] == samples
                && stages[label]["total_ns"]
                    .as_u64()
                    .context("missing stage time")?
                    > 0,
            "missing {label} timing"
        );
    }
    let ns = |label: &str| {
        stages[label]["total_ns"]
            .as_u64()
            .expect("checked read stage")
    };
    ensure!(
        ns("read_128k_direct_scatter") <= ns("read_128k_typed_exchange")
            && ns("read_128k_typed_exchange") <= ns("read_128k_chunk"),
        "read-copy timers exceed their enclosing stages"
    );

    let mut failure = Run::new("file-service,md", "1", Path::new("/bin/false"), &[])?;
    ensure!(
        !failure.wait()?.success(),
        "service initialization failure was hidden"
    );
    failure.retained_fixture()?;
    ensure!(
        !failure.path().join("results/md").exists(),
        "suite continued provisioning after failure"
    );

    let mut interrupted = Run::new("file-service", "30", &service, &[])?;
    let deadline = Instant::now() + Duration::from_secs(60);
    while !interrupted
        .result("file-service")
        .join("stats-before.json")
        .exists()
    {
        ensure!(
            interrupted.child.try_wait()?.is_none(),
            "runner exited before measurement"
        );
        ensure!(Instant::now() < deadline, "measurement did not start");
        thread::sleep(Duration::from_millis(20));
    }
    ensure!(
        unsafe { libc::kill(interrupted.child.id() as i32, libc::SIGINT) } == 0,
        "could not interrupt runner"
    );
    ensure!(
        !interrupted.wait()?.success(),
        "interrupted run was reported as successful"
    );
    interrupted.retained_fixture()?;
    Ok(())
}
