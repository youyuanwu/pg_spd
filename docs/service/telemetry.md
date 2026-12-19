# Storage service telemetry

For benchmark-only timing windows rather than continuous export, see
[profiling](../benchmarks/profiling.md).

## OpenTelemetry

The `telemetry` Cargo feature adds OTLP/HTTP protobuf export to the two
standalone `serve` commands. It is **off by default**. Neither PostgreSQL
nor the shared storage engine initializes an SDK. Build just the service
you intend to use:

```sh
cargo build --release --locked -p pg_spd_service_file --features telemetry
# Alternatively, with the SPDK SDK configured:
cargo build --release --locked -p pg_spd_service_spdk --features telemetry,ocf
```

Start a collector with an OTLP HTTP receiver on loopback. Set the base URL
on the service process, not on the PostgreSQL server. For an initialized
file store, for example:

```sh
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318 \
  target/release/pg_spd_service_file serve "$store" "$ipc" 12345
```

Use the same environment with `pg_spd_service_spdk serve`. Without the endpoint,
or with `OTEL_SDK_DISABLED=true`, the service starts no exporter. The
collector is not part of the storage protocol or a durability dependency.
Use a trusted local collector for plaintext HTTP and configure any remote
forwarding and TLS there.

### Metrics and traces

For [queued writes](spdk.md#io-depth-and-queued-writes), the service can
reply before transfer completion. Request duration is not device latency.

- `pg_spd.storage.requests` counts reply attempts, `pg_spd.storage.errors`
  counts non-OK responses or failed deliveries, and
  `pg_spd.storage.duration` is a histogram of seconds from admission through
  the reply attempt. The only metric dimension is `operation`. Malformed
  frames discarded before decoding are outside this scope.
- `storage.request` server spans carry the operation, status and delivery
  result. File page jobs emit `file.execute`. SPDK page reads emit
  `blobstore.read` and `dma.copy` per chunk. Spans never contain payloads,
  SQL, relation identifiers or filenames. These are service-local traces;
  there is no trace-context field in the IPC protocol.
- By default about 1% of requests are selected before allocating a span.
  Setting `OTEL_TRACES_SAMPLER` delegates sampling to the SDK instead. Use
  `always_off` for metrics only, `always_on` for short diagnostics, or
  `parentbased_traceidratio` with `OTEL_TRACES_SAMPLER_ARG=0.05` for 5%.
  Metrics are independent of trace sampling.

The SDK aggregates metrics in process. Its periodic metric reader and
bounded batch span processor export on background threads, not on the
SPDK reactor. Defaults are a 60 s metric interval, 5 s trace delay and
2,048 queued spans. Tune `OTEL_METRIC_EXPORT_INTERVAL` and
`OTEL_BSP_SCHEDULE_DELAY` in milliseconds and `OTEL_BSP_MAX_QUEUE_SIZE`
in spans. A full queue can drop traces. Clean shutdown attempts to flush
both providers after storage stops; crashes can lose pending telemetry.
Exporter diagnostics go to stderr. The separate `--profile-every` benchmark
window does not control OTLP. See the [overhead measurement](../benchmarks/profiling.md#opentelemetry-overhead).
