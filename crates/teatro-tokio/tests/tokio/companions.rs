//! What every silo needs of the tasks beside it is in the conformance suite;
//! here is what only `()` and the log show.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use alloc::string::String;
use core::fmt;
use core::fmt::Write as _;
use core::pin::Pin;
use core::time::Duration;
use std::sync::mpsc as events;

use teatro_silo::Boot;
use teatro_silo::DrainConfig;
use teatro_silo::Local;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Accompanies;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::local;
use teatro_tokio::TokioLocal;
use tracing::Event;
use tracing::Level;
use tracing::Subscriber;
use tracing::field::Field;
use tracing::field::Visit;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::Layer;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

struct Node {
    binding: TokioLocal,
    config: SiloConfig,
}

impl Silo for Node {
    type Binding = TokioLocal;
    type Flavor = Local;
    type Cluster = Standalone;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

/// Fails as soon as it runs.
struct Fails;

impl<S: Silo> Companion<S, Local> for Fails {
    fn run(self, _: Accompanied<S>) -> Pin<Box<dyn Future<Output = CompanionResult>>> {
        Box::pin(async { Err("the socket is gone".into()) })
    }
}

/// Run a silo with `task` beside it for a second, and drain it.
async fn run_beside(task: impl Accompanies<Node, Local>) {
    let binding = TokioLocal::current().unwrap();
    let running = async {
        let mut boot = Boot::new();
        local::accompany(&mut boot, task);
        let node: &'static Node = Box::leak(Box::new(Node {
            binding: binding.clone(),
            config: SiloConfig::default(),
        }));
        let running = boot.start(node).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(running.drain(DrainConfig::default()).await.is_clean());
    };
    binding.run_until(running).await;
}

#[tokio::test(start_paused = true)]
async fn doing_nothing_is_a_task() {
    run_beside(()).await;
}

/// Sends the level and fields of each event to the test.
struct Record(events::Sender<(Level, String)>);

struct Fields(String);

impl Visit for Fields {
    fn record_debug(&mut self, _: &Field, value: &dyn fmt::Debug) {
        write!(self.0, "{value:?} ").unwrap();
    }
}

impl<S: Subscriber> Layer<S> for Record {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        let _test_over = self.0.send((*event.metadata().level(), fields.0));
    }
}

#[tokio::test(start_paused = true)]
async fn a_task_that_fails_before_the_drain_is_logged_as_an_error() {
    let (sender, recorded) = events::channel();
    let _guard = tracing_subscriber::registry()
        .with(Record(sender))
        .set_default();
    run_beside(Fails).await;
    let errors: Vec<_> = recorded
        .try_iter()
        .filter(|(level, _)| *level == Level::ERROR)
        .collect();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].1.contains("the socket is gone"), "{errors:?}");
}
