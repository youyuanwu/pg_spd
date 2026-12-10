use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use postgres::{Client, Config, NoTls};
use tempfile::TempDir;

const PORT: u16 = 54339;

struct Cluster {
    work: Option<TempDir>,
    bin: PathBuf,
    data: PathBuf,
    log: PathBuf,
}

impl Cluster {
    fn new() -> Result<Self> {
        let home = PathBuf::from(
            env::var_os("PGRX_HOME").context("PGRX_HOME is unset; use just smgr-test")?,
        )
        .canonicalize()
        .context("PGRX_HOME does not exist; run just init")?;
        let pg_config = env::var_os("PG_SPD_TEST_PG_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("pg19/bin/pg_config"));
        let output = run(Command::new(pg_config).arg("--bindir"))?;
        let bin = PathBuf::from(String::from_utf8(output.stdout)?.trim());
        let work = tempfile::Builder::new()
            .prefix("pg_spd-smgr.")
            .tempdir_in(home)?;
        let cluster = Self {
            bin,
            data: work.path().join("data"),
            log: work.path().join("postgres.log"),
            work: Some(work),
        };
        fs::create_dir(cluster.path().join("tablespace"))?;
        run(Command::new(cluster.bin.join("initdb"))
            .arg("-D")
            .arg(&cluster.data)
            .args([
                "-U",
                "spd_test",
                "--auth-local=trust",
                "--auth-host=reject",
                "--encoding=UTF8",
                "--locale=C",
            ]))?;
        let mut config = OpenOptions::new()
            .append(true)
            .open(cluster.data.join("postgresql.conf"))?;
        writeln!(
            config,
            "\nlisten_addresses = ''\n\
             unix_socket_directories = {}\n\
             port = {PORT}\n\
             shared_buffers = '16MB'\n\
             max_connections = 12\n\
             max_parallel_workers_per_gather = 0\n\
             autovacuum = off",
            quote_config(cluster.path().to_str().context("non-UTF8 socket path")?)
        )?;
        Ok(cluster)
    }

    fn path(&self) -> &Path {
        self.work
            .as_ref()
            .expect("cluster already cleaned up")
            .path()
    }

    fn start_output(&self, options: &str, log: &Path) -> Result<Output> {
        Command::new(self.bin.join("pg_ctl"))
            .arg("-D")
            .arg(&self.data)
            .arg("-l")
            .arg(log)
            .args(["-o", options, "-w", "-t", "30", "start"])
            .output()
            .context("could not execute pg_ctl start")
    }

    fn start(&self, method: &str, preload: bool) -> Result<()> {
        let library = if preload { "pg_spd" } else { "" };
        let output = self.start_output(
            &format!("-c io_method={method} -c shared_preload_libraries='{library}'"),
            &self.log,
        )?;
        ensure!(
            output.status.success(),
            "pg_ctl start failed: {}\n{}",
            String::from_utf8_lossy(&output.stderr),
            fs::read_to_string(&self.log).context("could not read PostgreSQL log")?,
        );
        Ok(())
    }

    fn stop(&self, mode: &str) -> Result<()> {
        if self.data.join("postmaster.pid").exists() {
            run(Command::new(self.bin.join("pg_ctl"))
                .arg("-D")
                .arg(&self.data)
                .args(["-m", mode, "-w", "-t", "30", "stop"]))?;
        }
        Ok(())
    }

    fn restart(&self, method: &str, preload: bool) -> Result<()> {
        self.stop("fast")?;
        self.start(method, preload)
    }

    fn connect(&self) -> Result<Client> {
        Config::new()
            .host_path(self.path())
            .port(PORT)
            .user("spd_test")
            .dbname("postgres")
            .connect_timeout(Duration::from_secs(10))
            .options("-c statement_timeout=15000 -c lock_timeout=15000")
            .connect(NoTls)
            .context("connect to isolated test cluster")
    }

    fn finish(mut self) -> Result<()> {
        self.stop("fast")?;
        self.work
            .take()
            .expect("cluster already cleaned up")
            .close()?;
        Ok(())
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if self.work.is_none() {
            return;
        }
        if std::thread::panicking() {
            match fs::read_to_string(&self.log) {
                Ok(log) => eprintln!("PostgreSQL log:\n{log}"),
                Err(error) => eprintln!("Could not read {}: {error}", self.log.display()),
            }
        }
        if let Err(error) = self.stop("fast") {
            let path = self.work.take().expect("cluster already cleaned up").keep();
            eprintln!(
                "Could not stop test server: {error:#}; keeping {}",
                path.display()
            );
        }
    }
}

fn run(command: &mut Command) -> Result<Output> {
    let output = command
        .output()
        .with_context(|| format!("execute {command:?}"))?;
    ensure!(
        output.status.success(),
        "{command:?} failed ({}):\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    Ok(output)
}

fn quote_config(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

fn execute(client: &mut Client, statements: &[&str]) -> Result<()> {
    // Keep top-level commands out of an implicit multi-statement transaction.
    for sql in statements {
        client
            .batch_execute(sql)
            .with_context(|| format!("SQL: {sql}"))?;
    }
    Ok(())
}

fn assert_sql(client: &mut Client, sql: &str) -> Result<()> {
    let row = client
        .query_one(sql, &[])
        .with_context(|| format!("SQL: {sql}"))?;
    ensure!(
        row.try_get::<_, Option<bool>>(0)? == Some(true),
        "SQL assertion failed: {sql}"
    );
    Ok(())
}

fn total_calls(client: &mut Client) -> Result<i64> {
    Ok(client
        .query_one("SELECT sum(calls)::bigint FROM pg_spd_smgr_stats()", &[])?
        .try_get(0)?)
}

#[test]
fn smgr_lifecycle() -> Result<()> {
    let cluster = Cluster::new()?;
    let result = scenario(&cluster);
    if let Err(error) = &result {
        eprintln!("smgr lifecycle failed: {error:#}");
        match fs::read_to_string(&cluster.log) {
            Ok(log) => eprintln!("PostgreSQL log:\n{log}"),
            Err(error) => eprintln!("Could not read {}: {error}", cluster.log.display()),
        }
    }
    cluster.finish()?;
    result
}

fn scenario(cluster: &Cluster) -> Result<()> {
    cluster.start("sync", true)?;
    let mut client = cluster.connect()?;
    client.batch_execute("CREATE EXTENSION pg_spd")?;
    let location = cluster.path().join("tablespace");
    let quoted: String = client
        .query_one(
            "SELECT quote_literal($1::text)",
            &[&location.to_str().context("non-UTF8 tablespace path")?],
        )?
        .get(0);
    client.batch_execute(&format!("CREATE TABLESPACE spd_target LOCATION {quoted}"))?;
    execute(
        &mut client,
        &[
            "CREATE TABLE disabled_route(id integer) TABLESPACE spd_target",
            "INSERT INTO disabled_route VALUES (1)",
            "CHECKPOINT",
        ],
    )?;
    assert_sql(
        &mut client,
        "SELECT sum(calls) = 0 FROM pg_spd_smgr_stats()",
    )?;
    let oid: String = client
        .query_one(
            "SELECT oid::text FROM pg_tablespace WHERE spcname = 'spd_target'",
            &[],
        )?
        .get(0);
    // ALTER SYSTEM cannot use query parameters; quote its value on the server.
    let quoted_oid: String = client
        .query_one("SELECT quote_literal($1::text)", &[&oid])?
        .get(0);
    client.batch_execute(&format!(
        "ALTER SYSTEM SET pg_spd.tablespace_oid = {quoted_oid}"
    ))?;
    drop(client);

    cluster.restart("sync", true)?;
    let mut client = cluster.connect()?;
    execute(
        &mut client,
        &[
            "CREATE TABLE routed(id integer NOT NULL, payload text) TABLESPACE spd_target",
            "INSERT INTO routed SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, 4096) g",
            "CREATE UNIQUE INDEX routed_idx ON routed(id) TABLESPACE spd_target",
            "UPDATE routed SET payload = 'updated' WHERE id <= 32",
            "BEGIN",
            "UPDATE routed SET payload = 'rolled back' WHERE id <= 32",
            "ROLLBACK",
            "CHECKPOINT",
        ],
    )?;
    assert_sql(
        &mut client,
        "SELECT count(*) = 4096 AND sum(id) = 4096::bigint * 4097 / 2 AND count(*) FILTER (WHERE payload = 'updated') = 32 FROM routed",
    )?;
    assert_sql(
        &mut client,
        "SELECT count(*) = 2 AND bool_and(reltablespace = (SELECT oid FROM pg_tablespace WHERE spcname = 'spd_target')) FROM pg_class WHERE oid IN ('routed'::regclass, 'routed_idx'::regclass)",
    )?;
    assert_sql(
        &mut client,
        "SELECT calls >= 2 FROM pg_spd_smgr_stats() WHERE operation = 'create'",
    )?;
    assert_sql(
        &mut client,
        "SELECT sum(blocks) > 0 FROM pg_spd_smgr_stats() WHERE operation IN ('extend', 'zeroextend')",
    )?;
    assert_sql(
        &mut client,
        "SELECT checkpointer_calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'writev'",
    )?;

    // Flush hint-bit writes from the verification reads before testing bypass.
    client.batch_execute("CHECKPOINT")?;
    let before = total_calls(&mut client)?;
    execute(
        &mut client,
        &[
            "CREATE TABLE ordinary(id integer PRIMARY KEY)",
            "INSERT INTO ordinary SELECT generate_series(1, 128)",
            "UPDATE ordinary SET id = id + 128",
            "SET temp_tablespaces = spd_target",
            "CREATE TEMP TABLE backend_local AS SELECT generate_series(1, 128) AS id",
        ],
    )?;
    assert_sql(&mut client, "SELECT sum(id) = 24640 FROM ordinary")?;
    assert_sql(&mut client, "SELECT sum(id) = 8256 FROM backend_local")?;
    client.batch_execute("CHECKPOINT")?;
    ensure!(
        before == total_calls(&mut client)?,
        "ordinary or temporary I/O reached the adapter"
    );
    drop(client);

    cluster.restart("sync", true)?;
    let mut client = cluster.connect()?;
    assert_sql(
        &mut client,
        "SELECT count(*) = 4096 AND count(*) FILTER (WHERE payload = 'updated') = 32 FROM routed",
    )?;
    client.batch_execute("SET enable_seqscan = off")?;
    assert_sql(&mut client, "SELECT id = 2048 FROM routed WHERE id = 2048")?;
    assert_sql(
        &mut client,
        "SELECT blocks > 0 FROM pg_spd_smgr_stats() WHERE operation = 'startreadv'",
    )?;
    client.batch_execute("INSERT INTO routed VALUES (5000, 'recover me')")?;
    drop(client);

    cluster.stop("immediate")?;
    cluster.start("worker", true)?;
    let mut client = cluster.connect()?;
    assert_sql(
        &mut client,
        "SELECT count(*) = 4097 AND count(*) FILTER (WHERE id = 5000 AND payload = 'recover me') = 1 FROM routed",
    )?;
    assert_sql(
        &mut client,
        "SELECT sum(startup_calls) > 0 FROM pg_spd_smgr_stats()",
    )?;
    assert_sql(
        &mut client,
        "SELECT blocks > 0 FROM pg_spd_smgr_stats() WHERE operation = 'startreadv'",
    )?;
    execute(
        &mut client,
        &[
            "BEGIN",
            "CREATE TABLE aborted(id integer) TABLESPACE spd_target",
            "INSERT INTO aborted VALUES (1)",
            "ROLLBACK",
            "TRUNCATE routed",
            "INSERT INTO routed VALUES (7, 'after truncate')",
            "CHECKPOINT",
        ],
    )?;
    assert_sql(&mut client, "SELECT to_regclass('aborted') IS NULL")?;
    assert_sql(
        &mut client,
        "SELECT count(*) = 1 AND min(id) = 7 FROM routed",
    )?;
    client.batch_execute("DROP TABLE routed")?;
    assert_sql(
        &mut client,
        "SELECT calls > 0 FROM pg_spd_smgr_stats() WHERE operation = 'unlink'",
    )?;
    drop(client);

    cluster.restart("sync", false)?;
    let mut client = cluster.connect()?;
    let error = client
        .query("SELECT * FROM pg_spd_smgr_stats()", &[])
        .expect_err("late loading unexpectedly succeeded");
    let db_error = error
        .as_db_error()
        .context("late loading failed without a PostgreSQL error")?;
    ensure!(
        db_error
            .message()
            .contains("must be loaded via shared_preload_libraries"),
        "unexpected late-loading error: {error}"
    );
    assert_sql(&mut client, "SELECT count(*) = 128 FROM ordinary")?;
    assert_sql(&mut client, "SELECT count(*) = 1 FROM disabled_route")?;
    drop(client);
    cluster.stop("fast")?;

    for oid in [1663, 1664] {
        let log = cluster.path().join(format!("reserved-{oid}.log"));
        let output = cluster.start_output(
            &format!("-c io_method=sync -c shared_preload_libraries=pg_spd -c pg_spd.tablespace_oid={oid}"),
            &log,
        )?;
        ensure!(
            !output.status.success(),
            "routing built-in tablespace {oid} unexpectedly succeeded"
        );
        ensure!(
            fs::read_to_string(log)?.contains("pg_spd cannot route a built-in tablespace"),
            "startup failed for an unexpected reason: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}
