use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::Path,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Mode;

pub struct ScanGeometry {
    pub heap_pages: u32,
    pub block_bytes: u32,
}

#[derive(Deserialize, Serialize)]
pub struct ScanMetrics {
    heap_pages: u32,
    block_bytes: u32,
    pub logical_mib_per_second: f64,
    postgres_cpu_ms_per_logical_mib: Option<f64>,
    service_cpu_ms_per_logical_mib: Option<f64>,
    bulkread_operations: u64,
    bulkread_bytes: u64,
    readv: Option<CallbackCounts>,
    startreadv: Option<CallbackCounts>,
}

#[derive(Deserialize, Serialize)]
struct CallbackCounts {
    calls: u64,
    blocks: u64,
}

impl ScanGeometry {
    pub fn heap_bytes(&self) -> u64 {
        u64::from(self.heap_pages) * u64::from(self.block_bytes)
    }

    pub fn metrics(
        &self,
        mode: Mode,
        tx: &Transactions,
        before: &Value,
        after: &Value,
        resources: Option<&Value>,
    ) -> Result<ScanMetrics> {
        let mib_per_scan = self.heap_bytes() as f64 / (1024.0 * 1024.0);
        let cpu = |group: &str| -> Result<Option<f64>> {
            resources
                .map(|r| {
                    let seconds = r["groups"][group]["cpu_seconds"]
                        .as_f64()
                        .with_context(|| format!("missing CPU seconds for {group}"))?;
                    Ok(seconds * 1000.0 / (tx.successful as f64 * mib_per_scan))
                })
                .transpose()
        };
        let counters =
            |section: &str, filters: &[(&str, &str)], keys: [&str; 2]| -> Result<(u64, u64)> {
                let row = |snapshot: &Value| -> Result<(u64, u64)> {
                    let rows = snapshot[section]
                        .as_array()
                        .with_context(|| format!("missing {section} rows"))?;
                    let mut matches = rows
                        .iter()
                        .filter(|r| filters.iter().all(|(k, v)| r[*k] == *v));
                    let row = matches
                        .next()
                        .with_context(|| format!("missing {section} {filters:?}"))?;
                    ensure!(matches.next().is_none(), "duplicate {section} {filters:?}");
                    let get = |key: &str| {
                        row[key]
                            .as_u64()
                            .with_context(|| format!("invalid {section}.{key}"))
                    };
                    Ok((get(keys[0])?, get(keys[1])?))
                };
                let (a, b) = row(before)?;
                let (c, d) = row(after)?;
                Ok((
                    c.checked_sub(a).context("scan counter decreased")?,
                    d.checked_sub(b).context("scan counter decreased")?,
                ))
            };
        let callback = |op| -> Result<Option<CallbackCounts>> {
            if !matches!(mode, Mode::MdAdapter | Mode::FileService) {
                return Ok(None);
            }
            let (calls, blocks) = counters("smgr", &[("operation", op)], ["calls", "blocks"])?;
            Ok(Some(CallbackCounts { calls, blocks }))
        };
        let (bulkread_operations, bulkread_bytes) = counters(
            "io",
            &[
                ("backend_type", "client backend"),
                ("object", "relation"),
                ("context", "bulkread"),
            ],
            ["reads", "read_bytes"],
        )?;
        ensure!(
            bulkread_operations > 0 && bulkread_bytes > 0,
            "no PostgreSQL bulk reads observed during scan"
        );
        let readv = callback("readv")?;
        let startreadv = callback("startreadv")?;
        if let (Some(readv), Some(startreadv)) = (&readv, &startreadv) {
            ensure!(
                readv.blocks > 0 || startreadv.blocks > 0,
                "no routed blocks read during scan"
            );
        }
        Ok(ScanMetrics {
            heap_pages: self.heap_pages,
            block_bytes: self.block_bytes,
            logical_mib_per_second: mib_per_scan * tx.tps,
            postgres_cpu_ms_per_logical_mib: cpu("postgres")?,
            service_cpu_ms_per_logical_mib: if mode == Mode::FileService {
                cpu("service")?
            } else {
                None
            },
            bulkread_operations,
            bulkread_bytes,
            readv,
            startreadv,
        })
    }
}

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
    transactions_observed(directory, |_, _, _, _| Ok(()))
}

pub fn transactions_observed(
    directory: &Path,
    mut observe: impl FnMut(u32, usize, u64, u64) -> Result<()>,
) -> Result<Transactions> {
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
            let latency: u64 = columns[2]
                .parse()
                .with_context(|| format!("unsuccessful or malformed transaction: {line}"))?;
            let micros: u64 = columns[5].parse()?;
            ensure!(micros < 1_000_000, "invalid transaction timestamp");
            let end = columns[4]
                .parse::<u64>()?
                .checked_mul(1_000_000)
                .and_then(|secs| secs.checked_add(micros))
                .context("timestamp overflow")?;
            ensure!(
                samples.len() < 1_000_000,
                "transaction sample budget exceeded"
            );
            observe(columns[0].parse()?, columns[1].parse()?, end, latency)?;
            samples.push(latency as f64 / 1000.0);
        }
    }
    ensure!(
        logs > 0 && !samples.is_empty(),
        "missing transaction samples"
    );
    let summary = fs::read_to_string(directory.join("pgbench.stdout"))?;
    let count = field(&summary, "number of transactions actually processed:")?;
    let processed: usize = if let Some((actual, expected)) = count.split_once('/') {
        let actual = actual.parse()?;
        ensure!(
            actual == expected.parse::<usize>()?,
            "incomplete fixed transaction count"
        );
        actual
    } else {
        count.parse()?
    };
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
    use serde_json::json;

    #[test]
    fn scan_rates_distinguish_logical_work_from_observed_io() -> Result<()> {
        let geometry = ScanGeometry {
            heap_pages: 2048,
            block_bytes: 8192,
        };
        let tx = Transactions {
            successful: 4,
            failed: 0,
            tps: 2.0,
            p50_ms: 0.0,
            p95_ms: 0.0,
            p99_ms: 0.0,
        };
        let snapshot = |n| {
            json!({
                "io":[{"backend_type":"client backend","object":"relation","context":"bulkread","reads":n,"read_bytes":n*16384}],
                "smgr":[{"operation":"startreadv","calls":n,"blocks":n*2},{"operation":"readv","calls":0,"blocks":0}],
            })
        };
        let before = snapshot(10);
        let after = snapshot(20);
        let resources =
            json!({"groups":{"postgres":{"cpu_seconds":1.6},"service":{"cpu_seconds":0.8}}});
        let scan = geometry.metrics(Mode::FileService, &tx, &before, &after, Some(&resources))?;
        assert_eq!(scan.logical_mib_per_second, 32.0);
        assert_eq!(scan.postgres_cpu_ms_per_logical_mib, Some(25.0));
        assert_eq!(scan.service_cpu_ms_per_logical_mib, Some(12.5));
        assert_eq!(
            (scan.bulkread_operations, scan.bulkread_bytes),
            (10, 163840)
        );
        let callback = scan.startreadv.expect("routed reads");
        assert_eq!((callback.calls, callback.blocks), (10, 20));
        let md = geometry.metrics(Mode::Md, &tx, &before, &after, None)?;
        assert!(md.startreadv.is_none() && md.postgres_cpu_ms_per_logical_mib.is_none());
        assert!(
            geometry
                .metrics(Mode::Md, &tx, &after, &before, None)
                .is_err()
        );
        Ok(())
    }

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
