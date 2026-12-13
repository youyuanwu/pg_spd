use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
pub struct Transactions {
    pub successful: usize,
    pub failed: usize,
    pub tps: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

pub fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut file = File::create(path)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    writeln!(file)?;
    Ok(())
}

pub fn transactions(directory: &Path) -> Result<Transactions> {
    let mut samples = Vec::new();
    let mut logs = 0;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with("transactions.")
        {
            continue;
        }
        logs += 1;
        for line in BufReader::new(File::open(entry.path())?).lines() {
            let line = line?;
            let columns: Vec<_> = line.split_whitespace().collect();
            ensure!(
                columns.len() == 6,
                "unexpected pgbench transaction log: {line}"
            );
            let latency: f64 = columns[2]
                .parse()
                .with_context(|| format!("unsuccessful or malformed transaction: {line}"))?;
            ensure!(latency.is_finite() && latency >= 0.0, "invalid latency");
            ensure!(
                samples.len() < 1_000_000,
                "transaction sample budget exceeded"
            );
            samples.push(latency / 1000.0);
        }
    }
    ensure!(
        logs > 0 && !samples.is_empty(),
        "missing transaction samples"
    );
    let summary = fs::read_to_string(directory.join("pgbench.stdout"))?;
    let processed: usize =
        field(&summary, "number of transactions actually processed:")?.parse()?;
    let failed: usize = field(&summary, "number of failed transactions:")?
        .split_whitespace()
        .next()
        .context("missing failure count")?
        .parse()?;
    ensure!(failed == 0, "{failed} failed transactions");
    ensure!(
        processed == samples.len(),
        "transaction logs/summary count mismatch"
    );
    let tps: f64 = field(&summary, "tps =")?
        .split_whitespace()
        .next()
        .context("missing TPS")?
        .parse()?;
    ensure!(tps.is_finite() && tps > 0.0, "invalid TPS");
    let [p50_ms, p95_ms, p99_ms] = percentiles_ms(&mut samples)?;
    Ok(Transactions {
        successful: processed,
        failed,
        tps,
        p50_ms,
        p95_ms,
        p99_ms,
    })
}

pub fn percentiles_ms(samples: &mut [f64]) -> Result<[f64; 3]> {
    ensure!(
        !samples.is_empty()
            && samples
                .iter()
                .all(|sample| sample.is_finite() && *sample >= 0.0),
        "latency samples must be nonempty, finite, and nonnegative"
    );
    samples.sort_unstable_by(f64::total_cmp);
    Ok([0.50, 0.95, 0.99].map(|p| samples[(samples.len() as f64 * p).ceil() as usize - 1]))
}

fn field<'a>(summary: &'a str, prefix: &str) -> Result<&'a str> {
    summary
        .lines()
        .find_map(|line| line.strip_prefix(prefix))
        .map(str::trim)
        .with_context(|| format!("missing pgbench summary field {prefix}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(directory: &Path) -> Result<()> {
        fs::write(
            directory.join("pgbench.stdout"),
            "number of transactions actually processed: 4\n\
             number of failed transactions: 0 (0.000%)\n\
             tps = 2.0 (without initial connection time)\n",
        )?;
        fs::write(
            directory.join("transactions.1"),
            "0 1 4000 0 1 0\n0 2 1000 0 1 1\n",
        )?;
        fs::write(
            directory.join("transactions.2"),
            "1 1 3000 0 1 0\n1 2 2000 0 1 1\n",
        )?;
        Ok(())
    }

    #[test]
    fn percentiles_merge_worker_samples_and_validate_counts() -> Result<()> {
        let directory = tempfile::tempdir()?;
        fixture(directory.path())?;
        let result = transactions(directory.path())?;
        assert_eq!(result.successful, 4);
        assert_eq!(result.p50_ms, 2.0);
        assert_eq!(result.p95_ms, 4.0);
        fs::remove_file(directory.path().join("transactions.2"))?;
        assert!(
            transactions(directory.path())
                .unwrap_err()
                .to_string()
                .contains("mismatch")
        );
        Ok(())
    }

    #[test]
    fn failed_samples_and_missing_summary_are_errors() -> Result<()> {
        let directory = tempfile::tempdir()?;
        fixture(directory.path())?;
        fs::write(
            directory.path().join("transactions.2"),
            "1 1 failed 0 1 0\n",
        )?;
        assert!(transactions(directory.path()).is_err());
        fixture(directory.path())?;
        fs::write(directory.path().join("pgbench.stdout"), "")?;
        assert!(transactions(directory.path()).is_err());
        Ok(())
    }
}
