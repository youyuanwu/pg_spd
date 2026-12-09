use pgrx_pg_config::{PgConfig, Pgrx};

fn main() {
    println!("cargo:rerun-if-env-changed=PGRX_HOME");
    println!("cargo:rerun-if-env-changed=PGRX_PG_CONFIG_PATH");
    println!("cargo:rerun-if-env-changed=PGRX_PG_CONFIG_AS_ENV");
    println!("cargo:rerun-if-changed=src/smgr_shim.c");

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
    println!(
        "cargo:rerun-if-changed={}",
        headers.join("storage/smgr.h").display()
    );

    cc::Build::new()
        .file("src/smgr_shim.c")
        .include(headers)
        .warnings(true)
        .warnings_into_errors(true)
        .compile("pg_spd_smgr");
}
