//! What the silos log, and showing what they do in an OpenTelemetry viewer,
//! as they do it.
//!
//! Every silo prints what the example's own crates log under their own names,
//! at info and above. What they log under teatro's, as the cloud's store does,
//! is not printed. When asked to trace, it also exports its spans and events
//! over OTLP. Messages carry the trace they are part of, so a command shows as
//! one trace, from the shell it was typed in to the unit it switched, whichever
//! silos it crossed. Events, such as a grain being activated or a message being
//! lost, show as logs.
//!
//! Any viewer that takes OTLP over gRPC will do, such as `otel-tui` or
//! `otel-desktop-viewer`. Start it first, then each silo with:
//!
//! ```sh
//! --trace http://127.0.0.1:4317
//! ```

use alloc::boxed::Box;
use alloc::string::String;
use core::error::Error;
use core::time::Duration;

use clap::Args;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::LogExporter;
use opentelemetry_otlp::SpanExporter;
use opentelemetry_otlp::WithExportConfig as _;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::BatchLogProcessor;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::trace::BatchSpanProcessor;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// What a silo shows of its work, and where.
#[derive(Debug, Args)]
pub struct TraceArgs {
    /// OTLP endpoint to export the silo's spans and events to, over gRPC,
    /// such as `http://127.0.0.1:4317`. Nothing is traced by default.
    #[arg(long, env = "HVAC_TRACE")]
    trace: Option<String>,
    /// What to trace: levels by target. By default, messages, turns and
    /// activations, and what goes wrong between silos.
    #[arg(long, default_value = "teatro=debug,teatro::cluster=info")]
    trace_filter: Targets,
    /// How long spans and events wait to be exported together, in
    /// milliseconds.
    #[arg(long, default_value_t = 200)]
    trace_every_ms: u64,
}

impl TraceArgs {
    /// Start logging for the silo called `name`, and tracing it when asked to.
    /// To be called within a tokio runtime, which the exporters run on.
    ///
    /// # Errors
    ///
    /// When the endpoint is not valid, or something else traces the process.
    pub fn start(self, name: &str) -> Result<Tracing, Box<dyn Error>> {
        let every = Duration::from_millis(self.trace_every_ms);
        let exporters = self
            .trace
            .map(|endpoint| otlp(endpoint, name, every))
            .transpose()?;
        // The example's crates, and its programs, which are crates of their
        // own, named `cloud` and `edge`.
        let own = Targets::new()
            .with_target("cloud_to_things", LevelFilter::INFO)
            .with_target("cloud", LevelFilter::INFO)
            .with_target("edge", LevelFilter::INFO);
        let print = tracing_subscriber::fmt::layer()
            .compact()
            .without_time()
            .with_target(false)
            .with_filter(own);
        tracing_subscriber::registry()
            .with(print)
            .with(exporters.as_ref().map(|(spans, _)| {
                tracing_opentelemetry::layer()
                    .with_tracer(spans.tracer("teatro"))
                    .with_filter(self.trace_filter.clone())
            }))
            .with(exporters.as_ref().map(|(_, events)| {
                OpenTelemetryTracingBridge::new(events).with_filter(self.trace_filter)
            }))
            .try_init()?;
        Ok(Tracing(exporters))
    }
}

/// The exporters of the silo called `name` to `endpoint`, which send what
/// waits `every` so often.
fn otlp(
    endpoint: String,
    name: &str,
    every: Duration,
) -> Result<(SdkTracerProvider, SdkLoggerProvider), Box<dyn Error>> {
    let silo = Resource::builder()
        .with_service_name(String::from(name))
        .build();
    let spans = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint.as_str())
        .build()?;
    let spans = BatchSpanProcessor::builder(spans)
        .with_batch_config(
            opentelemetry_sdk::trace::BatchConfigBuilder::default()
                .with_scheduled_delay(every)
                .build(),
        )
        .build();
    let spans = SdkTracerProvider::builder()
        .with_span_processor(spans)
        .with_resource(silo.clone())
        .build();
    let events = LogExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;
    let events = BatchLogProcessor::builder(events)
        .with_batch_config(
            opentelemetry_sdk::logs::BatchConfigBuilder::default()
                .with_scheduled_delay(every)
                .build(),
        )
        .build();
    let events = SdkLoggerProvider::builder()
        .with_log_processor(events)
        .with_resource(silo)
        .build();
    Ok((spans, events))
}

/// The exporters of a silo.
#[derive(Debug)]
#[must_use = "what the silo did last is only exported by `finish`"]
pub struct Tracing(Option<(SdkTracerProvider, SdkLoggerProvider)>);

impl Tracing {
    /// Export what is left and stop.
    ///
    /// # Errors
    ///
    /// When the viewer did not take it.
    pub async fn finish(self) -> Result<(), Box<dyn Error>> {
        let Some((spans, events)) = self.0 else {
            return Ok(());
        };
        // Blocks until the runtime has sent everything, so not on its thread.
        let (spans, events) =
            tokio::task::spawn_blocking(move || (spans.shutdown(), events.shutdown())).await?;
        spans?;
        events?;
        Ok(())
    }
}
