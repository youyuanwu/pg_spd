use std::{io, thread};

use serde_json::Value;

#[path = "exchange.rs"]
mod exchange;

pub async fn call(path: &str, method: &str, params: Value) -> io::Result<Value> {
    // Let the owner poll SPDK's RPC server while a separate thread waits for its reply.
    let path = path.to_owned();
    let method = method.to_owned();
    let (done, reply) = spdk_io::completion();
    thread::Builder::new()
        .name("spdk-test-rpc".into())
        .spawn(move || {
            done.success(exchange::call(path.as_ref(), &method, params));
        })?;
    reply.await?
}
