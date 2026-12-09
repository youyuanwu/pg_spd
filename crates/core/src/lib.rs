use pgrx::prelude::*;

pgrx::pg_module_magic!(name, version);

#[pg_extern(immutable, parallel_safe)]
fn pg_spd_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
