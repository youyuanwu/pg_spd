use std::{
    io::{self, BufRead, BufReader, Write},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

use serde_json::{Value, json};

pub fn call(path: &Path, method: &str, params: Value) -> io::Result<Value> {
    let request = json!({"jsonrpc":"2.0","id":1,"method":method,"params":params});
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
    Err(io::Error::other(format!("{method}: {reply}")))
}
