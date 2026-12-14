use std::{
    fs::{self, File},
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};

pub const LOG_LIMIT: u64 = 64 * 1024 * 1024;

pub fn text(command: &mut Command) -> Result<String> {
    let output = command.output().with_context(|| format!("{command:?}"))?;
    ensure!(
        output.status.success(),
        "{command:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

pub fn log_size(directory: &Path) -> Result<u64> {
    let mut bytes = 0;
    for entry in fs::read_dir(directory)? {
        let metadata = entry?.metadata()?;
        if metadata.is_file() {
            bytes += metadata.len();
        }
    }
    Ok(bytes)
}

pub fn spawn(command: &mut Command, directory: &Path, name: &str) -> Result<Child> {
    command
        .env("LC_ALL", "C")
        .env_remove("PGOPTIONS")
        .stdin(Stdio::null())
        .stdout(File::create(directory.join(format!("{name}.stdout")))?)
        .stderr(File::create(directory.join(format!("{name}.stderr")))?)
        .spawn()
        .with_context(|| format!("starting {command:?}"))
}

pub fn wait(child: &mut Child, timeout: Duration) -> Result<ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }
        ensure!(
            Instant::now() < deadline,
            "child {} exit timeout",
            child.id()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

pub fn run(
    command: &mut Command,
    directory: &Path,
    name: &str,
    timeout: Duration,
    stop: &AtomicBool,
) -> Result<()> {
    run_observed(command, directory, name, timeout, stop, |_| Ok(()))
}

pub fn run_observed(
    command: &mut Command,
    directory: &Path,
    name: &str,
    timeout: Duration,
    stop: &AtomicBool,
    mut observe: impl FnMut(u32) -> Result<()>,
) -> Result<()> {
    let mut child = spawn(command, directory, name)?;
    let deadline = Instant::now() + timeout;
    let outcome = (|| {
        loop {
            ensure!(!stop.load(Ordering::Relaxed), "benchmark interrupted");
            ensure!(
                log_size(directory)? <= LOG_LIMIT,
                "case output exceeded the {} MiB limit",
                LOG_LIMIT / 1024 / 1024
            );
            observe(child.id())?;
            if let Some(status) = child.try_wait()? {
                ensure!(
                    status.success(),
                    "{name} exited with {status}; see case logs"
                );
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("{name} timed out");
            }
            thread::sleep(Duration::from_millis(20));
        }
    })();
    if outcome.is_err() && child.try_wait()?.is_none() {
        child.kill()?;
        child.wait()?;
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timed_out_child_is_reaped() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let error = run(
            Command::new("sleep").arg("30"),
            directory.path(),
            "timeout",
            Duration::from_millis(30),
            &AtomicBool::new(false),
        )
        .unwrap_err();
        assert!(error.to_string().contains("timed out"));
        Ok(())
    }

    #[test]
    fn observer_failure_is_reported_and_child_is_reaped() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let error = run_observed(
            Command::new("sleep").arg("30"),
            directory.path(),
            "observer",
            Duration::from_secs(30),
            &AtomicBool::new(false),
            |_| bail!("injected resource sampler failure"),
        )
        .unwrap_err();
        assert!(error.to_string().contains("sampler failure"));
        Ok(())
    }

    #[test]
    fn interruption_is_not_success() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let error = run(
            Command::new("sleep").arg("30"),
            directory.path(),
            "interrupt",
            Duration::from_secs(30),
            &AtomicBool::new(true),
        )
        .unwrap_err();
        assert!(error.to_string().contains("interrupted"));
        Ok(())
    }
}
