//! A silo shutting down, heard by a subscriber of the whole process: the
//! only test of its binary, as the subscriber hears every thread.

#![cfg(feature = "silos")]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

#[path = "../cluster/etcd.rs"]
mod etcd;

use core::fmt;
use core::time::Duration;
use std::sync::mpsc::Sender;
use std::sync::mpsc::channel;

use example_cloud_to_things::silos::Deployment;
use example_cloud_to_things::silos::cloud::CloudSilo;
use teatro_etcd::EtcdConfig;
use teatro_silo::ClusterConfig;
use tracing::Event;
use tracing::Level;
use tracing::Subscriber;
use tracing::field::Field;
use tracing::field::Visit;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::etcd::PrivateEtcd;

const PATIENCE: Duration = Duration::from_secs(15);
/// The lease watch races the shutdown on another thread and loses now and
/// then, so silos shut down several times.
const ROUNDS: usize = 32;

/// Sends the message of every warning it sees to the test.
struct Warnings(Sender<String>);

struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: Subscriber> Layer<S> for Warnings {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if *event.metadata().level() == Level::WARN {
            let mut message = Message(String::new());
            event.record(&mut message);
            let _test_over = self.0.send(message.0);
        }
    }
}

/// Silos that shut down keep running here and are told at their next
/// renewal that their lease lapsed, which is not what this test is about.
#[tokio::test(flavor = "multi_thread")]
async fn a_cloud_silo_that_shuts_down_is_not_fenced() {
    let Some(binary) = PrivateEtcd::binary() else {
        eprintln!("skipped: no etcd binary; install etcd or set TEATRO_ETCD");
        return;
    };
    let (warned, warnings) = channel();
    tracing_subscriber::registry().with(Warnings(warned)).init();
    let etcd = PrivateEtcd::start(binary, PATIENCE).await.unwrap();
    let deployment = Deployment::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![etcd.endpoint().to_owned()])
                .build(),
        )
        .cluster(
            ClusterConfig::builder()
                .lease(Duration::from_secs(2))
                .renew_every(Duration::from_millis(200))
                .build(),
        )
        .build();
    for _ in 0..ROUNDS {
        let silo = CloudSilo::start(&deployment).await.unwrap();
        silo.shut_down().await.unwrap();
    }
    let fenced: Vec<String> = warnings
        .try_iter()
        .filter(|warning| warning.contains("silo fenced: its lease ended"))
        .collect();
    assert!(fenced.is_empty(), "{fenced:?}");
}
