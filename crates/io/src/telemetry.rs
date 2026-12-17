//! Process-wide service telemetry. Initialize before entering Tokio or pinning SPDK.
use std::{env, io, sync::OnceLock, time::Instant};

use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, MeterProvider},
    trace::{TraceContextExt, TracerProvider},
};
use opentelemetry_otlp::{MetricExporter, SpanExporter};
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider, trace::SdkTracerProvider};
use pg_spd_protocol::{Operation, Status};
use tracing::{Span, field};
use tracing_subscriber::{filter, prelude::*};

static METRICS: OnceLock<Metrics> = OnceLock::new();

struct Metrics {
    requests: Counter<u64>,
    errors: Counter<u64>,
    latency: Histogram<f64>,
}

pub struct Telemetry {
    traces: SdkTracerProvider,
    metrics: SdkMeterProvider,
}

impl Telemetry {
    pub fn start(service: &'static str) -> io::Result<Option<Self>> {
        if env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none()
            || env::var("OTEL_SDK_DISABLED").is_ok_and(|v| v.eq_ignore_ascii_case("true"))
        {
            return Ok(None);
        }
        let resource = Resource::builder().with_service_name(service).build();
        let spans = SpanExporter::builder()
            .with_http()
            .build()
            .map_err(io::Error::other)?;
        let exporter = MetricExporter::builder()
            .with_http()
            .build()
            .map_err(io::Error::other)?;
        // The SDK's bounded batch processor and periodic reader own their export threads.
        let traces = SdkTracerProvider::builder()
            .with_resource(resource.clone())
            .with_batch_exporter(spans)
            .build();
        let metrics = SdkMeterProvider::builder()
            .with_resource(resource)
            .with_periodic_exporter(exporter)
            .build();
        // Sample before constructing spans, unless the operator chose an SDK sampler.
        let sdk_sampling = env::var_os("OTEL_TRACES_SAMPLER").is_some();
        let layer = tracing_opentelemetry::layer()
            .with_tracer(traces.tracer("pg_spd"))
            .with_location(false)
            .with_threads(false)
            .with_tracked_inactivity(false)
            .with_target(false)
            // Recovery also calls the physical read path. Do not turn its
            // chunks, or an unsampled request's chunks, into new traces.
            .with_filter(filter::dynamic_filter_fn(move |m, _| {
                m.target() == "pg_spd"
                    && if m.name() == "storage.request" {
                        sdk_sampling || rand::random_bool(0.01)
                    } else {
                        opentelemetry::Context::current().span().is_recording()
                    }
            }));
        let diagnostics = tracing_subscriber::fmt::layer()
            .with_writer(io::stderr)
            .with_filter(filter::LevelFilter::WARN);
        tracing_subscriber::registry()
            .with(layer)
            .with(diagnostics)
            .try_init()
            .map_err(io::Error::other)?;
        let meter = metrics.meter("pg_spd");
        METRICS
            .set(Metrics {
                requests: meter.u64_counter("pg_spd.storage.requests").build(),
                errors: meter.u64_counter("pg_spd.storage.errors").build(),
                latency: meter
                    .f64_histogram("pg_spd.storage.duration")
                    .with_unit("s")
                    .with_boundaries(
                        (0..=22)
                            .map(|power| 2f64.powi(power) / 1_000_000.)
                            .collect(),
                    )
                    .build(),
            })
            .map_err(|_| io::Error::other("service telemetry already initialized"))?;
        Ok(Some(Self { traces, metrics }))
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Err(error) = self.traces.shutdown() {
            eprintln!("pg_spd: trace export shutdown: {error}");
        }
        if let Err(error) = self.metrics.shutdown() {
            eprintln!("pg_spd: metric export shutdown: {error}");
        }
    }
}

pub(crate) struct Request {
    operation: &'static str,
    started: Instant,
    span: Span,
}

impl Request {
    pub fn start(operation: Operation) -> Option<Self> {
        METRICS.get()?;
        let operation = match operation {
            Operation::Hello => "hello",
            Operation::Ping => "ping",
            Operation::Create => "create",
            Operation::Exists => "exists",
            Operation::Nblocks => "nblocks",
            Operation::Read => "read",
            Operation::Write => "write",
            Operation::BufferedWrite => "buffered_write",
            Operation::Extend => "extend",
            Operation::ZeroExtend => "zero_extend",
            Operation::Truncate => "truncate",
            Operation::Drop => "drop",
            Operation::Sync => "sync",
        };
        Some(Self {
            operation,
            started: Instant::now(),
            span: tracing::info_span!(target: "pg_spd", parent: None, "storage.request",
                otel.kind = "server", operation, status = field::Empty, delivered = field::Empty, otel.status_code = field::Empty),
        })
    }

    pub fn span(&self) -> Span {
        self.span.clone()
    }

    pub fn finish(&self, status: Status, delivered: bool) {
        let seconds = self.started.elapsed().as_secs_f64();
        let metrics = METRICS.get().expect("initialized request metrics");
        let labels = [KeyValue::new("operation", self.operation)];
        metrics.requests.add(1, &labels);
        metrics.latency.record(seconds, &labels);
        self.span.record("status", field::debug(status));
        self.span.record("delivered", delivered);
        if status != Status::Ok || !delivered {
            self.span.record("otel.status_code", "ERROR");
            metrics.errors.add(1, &labels);
        }
    }
}
