use std::{
    io::{self, BufRead, BufReader, Write},
    os::unix::net::UnixStream,
    thread,
    time::Duration,
};

use serde_json::{Value, json};

pub async fn call(path: &str, method: &str, params: Value) -> io::Result<Value> {
    // Let the owner poll SPDK's RPC server while a separate thread waits for its reply.
    let path = path.to_owned();
    let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
    let (done, reply) = spdk_io::completion();
    thread::Builder::new()
        .name("spdk-test-rpc".into())
        .spawn(move || {
            done.success(exchange(&path, &request));
        })?;
    reply.await?
}

fn exchange(path: &str, request: &Value) -> io::Result<Value> {
    let mut socket = UnixStream::connect(path)?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    socket.set_write_timeout(Some(Duration::from_secs(5)))?;
    writeln!(socket, "{request}")?;
    let mut response = Vec::new();
    BufReader::new(socket).read_until(b'\n', &mut response)?;
    let reply: Value = serde_json::from_slice(&response)?;
    if reply["jsonrpc"] == "2.0"
        && reply["id"] == 1
        && reply.get("error").is_none()
        && let Some(result) = reply.get("result")
    {
        return Ok(result.clone());
    }
    Err(io::Error::other(format!("{}: {reply}", request["method"])))
}
