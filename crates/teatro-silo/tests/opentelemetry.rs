//! What the `opentelemetry` feature makes of the trace hooks of a silo: the
//! spans of a sender and of the turn it caused, on another silo, share a
//! trace.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::trace::SpanData;
use teatro::system::TraceContext;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::trace::opentelemetry::adopt;
use teatro_silo::trace::opentelemetry::context;
use teatro_tokio::TokioLocal;
use tracing::Span;
use tracing_subscriber::layer::SubscriberExt as _;

struct Bare {
    binding: TokioLocal,
    config: SiloConfig,
}

impl Silo for Bare {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

/// Runs `scenario` with a silo that keeps the default hooks, and returns what
/// OpenTelemetry exported meanwhile.
fn exported(scenario: impl FnOnce(&Bare)) -> Vec<SpanData> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let silo = Bare {
        binding: TokioLocal::new(runtime.handle().clone()),
        config: SiloConfig::builder().build(),
    };
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    tracing::subscriber::with_default(subscriber, || scenario(&silo));
    provider.force_flush().unwrap();
    exporter.get_finished_spans().unwrap()
}

fn named<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans.iter().find(|span| span.name == name).unwrap()
}

#[test]
fn turns_on_other_silos_are_children_of_the_call_that_reached_them() {
    let spans = exported(|silo| {
        let call = tracing::info_span!(parent: None, "ask");
        let carried = silo.trace_context(&call).unwrap();
        let turn = tracing::info_span!(parent: None, "receive");
        silo.continue_trace(&turn, carried);
        drop(turn);
        drop(call);
    });
    let (call, turn) = (named(&spans, "ask"), named(&spans, "receive"));
    assert_eq!(turn.span_context.trace_id(), call.span_context.trace_id());
    assert_eq!(turn.parent_span_id, call.span_context.span_id());
}

#[test]
fn one_way_messages_continue_the_trace_of_their_sender() {
    let spans = exported(|silo| {
        let sender = tracing::info_span!(parent: None, "tell");
        let turn = tracing::info_span!(parent: None, "receive");
        silo.continue_trace(&turn, silo.trace_context(&sender).unwrap());
        turn.follows_from(&sender);
        drop(turn);
        drop(sender);
    });
    let (sent, turn) = (named(&spans, "tell"), named(&spans, "receive"));
    assert_eq!(turn.span_context.trace_id(), sent.span_context.trace_id());
    assert_eq!(turn.parent_span_id, sent.span_context.span_id());
}

#[test]
fn contexts_carry_the_identity_and_flags_of_their_span() {
    let mut carried = None;
    let spans = exported(|_| {
        let call = tracing::info_span!(parent: None, "ask");
        carried = context(&call);
    });
    let call = named(&spans, "ask");
    let carried = carried.unwrap();
    assert_eq!(
        carried.trace.get().to_be_bytes(),
        call.span_context.trace_id().to_bytes()
    );
    assert_eq!(
        carried.span.get().to_be_bytes(),
        call.span_context.span_id().to_bytes()
    );
    assert_eq!(carried.flags, call.span_context.trace_flags().to_u8());
}

#[test]
fn spans_nobody_traces_carry_no_context() {
    assert_eq!(context(&Span::none()), None);
}

#[test]
fn adopted_senders_need_no_subscriber_to_be_ignored() {
    let sender = TraceContext {
        trace: core::num::NonZeroU128::MIN,
        span: core::num::NonZeroU64::MIN,
        flags: 1,
    };
    adopt(&Span::none(), sender);
}
