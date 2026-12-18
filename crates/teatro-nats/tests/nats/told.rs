//! What the crate tells a tracing subscriber, sent to the test.

use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::sync::mpsc::channel;

use tracing::Event;
use tracing::Subscriber;
use tracing::dispatcher::DefaultGuard;
use tracing::field::Field;
use tracing::field::Visit;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// The message of a NATS request that failed.
pub(crate) const FAILED: &str = "NATS request failed";

/// Sends the fields of every event it sees to the test.
struct Told(Sender<String>);

struct Fields(Vec<String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn core::fmt::Debug) {
        self.0.push(format!("{}={value:?}", field.name()));
    }
}

impl<S: Subscriber> Layer<S> for Told {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        let _test_over = self.0.send(fields.0.join(" "));
    }
}

/// Record the events of the current thread for as long as the guard lives.
pub(crate) fn record() -> (DefaultGuard, Receiver<String>) {
    let (told, events) = channel();
    let guard = tracing_subscriber::registry()
        .with(Told(told))
        .set_default();
    (guard, events)
}
