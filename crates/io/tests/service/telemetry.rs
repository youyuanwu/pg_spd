use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
};

use super::*;

#[test]
fn shutdown_exports_requests_and_failures_independently_of_trace_sampling() -> io::Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    listener.set_nonblocking(true)?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let mut service = Service::new()?;
    let mut client = service.client(2)?;
    client.create(OTHER, OperationMode::Normal)?;
    client.extend(OTHER, 0, &[17; PAGE])?;
    drop(client);
    service.stop(false)?;
    for sampler in ["always_on", "always_off"] {
        service.start_with(0, |command| {
            command
                .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
                .env("OTEL_TRACES_SAMPLER", sampler)
                .env("OTEL_BSP_SCHEDULE_DELAY", "60000")
                .env("NO_PROXY", "127.0.0.1");
        })?;
        let mut client = service.client(2)?;
        client.read_pages(OTHER, 0, &mut [0; PAGE])?;
        assert_eq!(
            client.nblocks(MAIN).unwrap_err().kind(),
            ErrorKind::NotFound
        );
        drop(client);
        let mut exports = BTreeMap::new();
        thread::scope(|scope| -> io::Result<()> {
            let shutdown = scope.spawn(|| service.stop(false));
            while !shutdown.is_finished() {
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                stream.set_read_timeout(Some(TIMEOUT))?;
                let mut reader = BufReader::new(&stream);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut headers)? > 0);
                }
                let path = headers.split_whitespace().nth(1).unwrap().to_owned();
                let headers = headers.to_ascii_lowercase();
                assert!(headers.contains("application/x-protobuf"));
                let length = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .unwrap();
                let mut bytes = vec![0; length.parse().unwrap()];
                reader.read_exact(&mut bytes)?;
                exports.insert(path, String::from_utf8_lossy(&bytes).into_owned());
                stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )?;
            }
            shutdown.join().expect("service shutdown")
        })?;
        let metrics = &exports["/v1/metrics"];
        for name in [
            "pg_spd.storage.requests",
            "pg_spd.storage.errors",
            "pg_spd.storage.duration",
            "nblocks",
        ] {
            assert!(metrics.contains(name), "missing metric or attribute {name}");
        }
        if sampler == "always_on" {
            let traces = &exports["/v1/traces"];
            assert!(traces.contains("storage.request") && traces.contains("NotFound"));
            assert!(traces.contains("file.execute"));
        } else {
            assert!(!exports.contains_key("/v1/traces"));
        }
    }
    Ok(())
}
