use pgrx_pg_config::{PgConfig, Pgrx};

fn defines(source: &str, name: &str, value: &str) -> bool {
    source
        .lines()
        .any(|line| line.split_whitespace().take(3).eq(["#define", name, value]))
}

fn main() {
    println!("cargo:rerun-if-env-changed=PGRX_HOME");
    println!("cargo:rerun-if-env-changed=PGRX_PG_CONFIG_PATH");
    println!("cargo:rerun-if-env-changed=PGRX_PG_CONFIG_AS_ENV");
    println!("cargo:rustc-check-cfg=cfg(pg_spd_injection_points)");
    println!("cargo:rustc-check-cfg=cfg(pg_spd_checkpoint_sync)");

    let config = if PgConfig::is_in_environment() {
        PgConfig::from_env().expect("invalid pgrx PostgreSQL environment")
    } else {
        Pgrx::from_config()
            .expect("run just init to register the patched PostgreSQL build")
            .get("pg19")
            .expect("PG19 is not configured")
    };
    let headers = config
        .includedir_server()
        .expect("could not locate PostgreSQL server headers");
    let smgr = headers.join("storage/smgr.h");
    let pg_config = headers.join("pg_config.h");
    let sync = headers.join("storage/sync.h");
    println!("cargo:rerun-if-changed={}", pg_config.display());
    let config = std::fs::read_to_string(pg_config).expect("could not read pg_config.h");
    assert!(
        defines(&config, "USE_PG_SPD", "1"),
        "pg_spd requires PostgreSQL built with --enable-pg-spd; run just init",
    );
    println!("cargo:rerun-if-changed={}", sync.display());
    if defines(
        &std::fs::read_to_string(sync).expect("could not read sync.h"),
        "PG_SPD_CHECKPOINT_SYNC_CALLBACK",
        "1",
    ) {
        println!("cargo:rustc-cfg=pg_spd_checkpoint_sync");
    }
    println!("cargo:rerun-if-changed={}", smgr.display());
    assert!(
        defines(
            &std::fs::read_to_string(smgr).expect("could not read smgr.h"),
            "PG_SPD_SMGR_API_VERSION",
            "4"
        ),
        "pg_spd requires its patched PG19 smgr API; rebuild PostgreSQL with just init",
    );
    if defines(&config, "USE_INJECTION_POINTS", "1") {
        println!("cargo:rustc-cfg=pg_spd_injection_points");
    }
}
