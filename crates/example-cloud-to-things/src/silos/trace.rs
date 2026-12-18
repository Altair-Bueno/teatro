//! Showing what the silos do in an OpenTelemetry viewer, as they do it.
//!
//! Every silo exports its spans and events over OTLP. Messages carry the
//! trace they are part of, so a command shows as one trace, from the shell it
//! was typed in to the unit it switched, whichever silos it crossed. Events,
//! such as a grain being activated or a message being lost, show as logs.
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
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;

use clap::Args;
use opentelemetry::Context;
use opentelemetry::trace::SpanContext;
use opentelemetry::trace::SpanId;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::TraceFlags;
use opentelemetry::trace::TraceId;
use opentelemetry::trace::TraceState;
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
use teatro::system::TraceContext;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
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
    /// Start tracing the silo called `name`, when asked to. To be called
    /// within a tokio runtime, which the exporters run on.
    ///
    /// # Errors
    ///
    /// When the endpoint is not valid, or something else traces the process.
    pub fn start(self, name: &str) -> Result<Tracing, Box<dyn Error>> {
        let Some(endpoint) = self.trace else {
            return Ok(Tracing(None));
        };
        let every = Duration::from_millis(self.trace_every_ms);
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
        tracing_subscriber::registry()
            .with(
                tracing_opentelemetry::layer()
                    .with_tracer(spans.tracer("teatro"))
                    .with_filter(self.trace_filter.clone()),
            )
            .with(OpenTelemetryTracingBridge::new(&events).with_filter(self.trace_filter))
            .try_init()?;
        Ok(Tracing(Some((spans, events))))
    }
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

/// The trace `span` is part of, for messages to carry.
pub(crate) fn context(span: &Span) -> Option<TraceContext> {
    let context = span.context();
    let context = context.span().span_context().clone();
    Some(TraceContext {
        trace: NonZeroU128::new(u128::from_be_bytes(context.trace_id().to_bytes()))?,
        span: NonZeroU64::new(u64::from_be_bytes(context.span_id().to_bytes()))?,
        flags: context.trace_flags().to_u8(),
    })
}

/// Make `span` a child of `sender`, so that messages nobody waits for show in
/// the trace of whoever sent them.
pub(crate) fn adopt(span: &Span, sender: TraceContext) {
    let sender = SpanContext::new(
        TraceId::from(sender.trace.get()),
        SpanId::from(sender.span.get()),
        TraceFlags::new(sender.flags),
        true,
        TraceState::NONE,
    );
    let _nobody_traces = span.set_parent(Context::new().with_remote_span_context(sender));
}
