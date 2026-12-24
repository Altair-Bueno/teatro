//! Linking the spans of silos through OpenTelemetry, as the `opentelemetry`
//! feature makes of
//! [`Silo::trace_context`](crate::silo::Silo::trace_context) and
//! [`Silo::continue_trace`](crate::silo::Silo::continue_trace). The
//! application sets up the exporter and a subscriber with a
//! `tracing_opentelemetry` layer; without it nothing is linked.
//!
//! ```
//! use opentelemetry::trace::TracerProvider as _;
//! use opentelemetry_sdk::trace::SdkTracerProvider;
//! use tracing_subscriber::layer::SubscriberExt as _;
//!
//! let provider = SdkTracerProvider::builder().build(); // Add an exporter.
//! let layer = tracing_opentelemetry::layer().with_tracer(provider.tracer("silo"));
//! tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))?;
//! # Ok::<(), Box<dyn core::error::Error>>(())
//! ```

use core::num::NonZeroU64;
use core::num::NonZeroU128;

use opentelemetry::Context;
use opentelemetry::trace::SpanContext;
use opentelemetry::trace::SpanId;
use opentelemetry::trace::TraceContextExt as _;
use opentelemetry::trace::TraceFlags;
use opentelemetry::trace::TraceId;
use opentelemetry::trace::TraceState;
use teatro::system::TraceContext;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// The trace `span` is part of, for messages to carry. `None` when the span is
/// disabled or no `tracing_opentelemetry` layer sees it.
#[must_use]
pub fn context(span: &Span) -> Option<TraceContext> {
    let context = span.context();
    let context = context.span().span_context().clone();
    Some(TraceContext {
        trace: NonZeroU128::new(u128::from_be_bytes(context.trace_id().to_bytes()))?,
        span: NonZeroU64::new(u64::from_be_bytes(context.span_id().to_bytes()))?,
        flags: context.trace_flags().to_u8(),
    })
}

/// Makes `span` a child of `sender`, so that messages nobody waits for show in
/// the sender's trace.
pub fn adopt(span: &Span, sender: TraceContext) {
    let sender = SpanContext::new(
        TraceId::from(sender.trace.get()),
        SpanId::from(sender.span.get()),
        TraceFlags::new(sender.flags),
        true,
        TraceState::NONE,
    );
    let _nobody_traces = span.set_parent(Context::new().with_remote_span_context(sender));
}
