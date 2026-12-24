//! Grain state, a message log, topics, a directory and silo links for teatro,
//! on NATS.
//!
//! The parts are independent, and share nothing but the
//! [`async_nats::Client`] a deployment connects, with whatever credentials
//! and TLS its servers ask for.
//!
//! They work on any binding whose silo runs inside a Tokio runtime, which
//! [`async_nats`] needs.
//!
//! # Grain state
//!
//! A [`NatsStore`] keeps grains in a `JetStream` key-value bucket that all
//! silos share. It hands out one store grain per stored type, which the silo
//! pins for all keys. It needs nats-server 2.14 or later, on every server
//! that keeps the bucket: older ones may lose grains. A silo that must find
//! stored grains without knowing their keys also pins
//! [`NatsStore::scanner`], the [`ScanApi`](teatro::system::ScanApi) grain of
//! one type.
//!
//! # Message log
//!
//! A [`NatsLog`] keeps the messages of a silo's persistent channel in a
//! `JetStream` stream until they are settled, so that they outlive the silo.
//! Every silo has a stream of its own. It needs nats-server 2.14 or later, on
//! every server that keeps the stream.
//!
//! # Topics
//!
//! A [`TopicStream`] keeps the items of topics in a `JetStream` stream that
//! all silos share, so that an item outlives the silo that published it and
//! reaches each subscriber at least once. Before a silo boots it opens each
//! topic with its types of subscriber, hosts it beside the stores of the
//! subscribers, and once started hands items out with [`HandOut::serve`], or
//! [`HandOut::serve_local`]. Grains publish and subscribe as with the topics of
//! [`teatro_silo`]. [`TopicStream`] says what is promised and what an operator
//! has to do. It needs nats-server 2.14 or later.
//!
//! # Directory
//!
//! A [`NatsDirectory`] tells which silo holds each grain, so a cluster may
//! run on NATS alone. Its silo pins it, hands it to
//! [`Joining::directory`](teatro_silo::Joining) and runs its [`Upkeep`] once
//! started. A silo that also runs its [`Publisher`] takes its turn at telling
//! grains which silos join and leave. A silo shutting down drains, which
//! ends its session once its grains are gone. It needs nats-server 2.14 or
//! later, on every server that keeps the directory: older ones may lose
//! claims.
//!
//! # Links
//!
//! A silo binds a [`NatsListener`] first, which tells its own address as a
//! [`Peer`], pins a [`NatsLink`] as its links, and once started serves
//! frames with [`NatsListener::serve`], or [`NatsListener::serve_local`] when
//! its grains stay on one thread. Silos need no address of their own:
//! each only dials the NATS server. Frames travel over core NATS, without
//! `JetStream`, on subjects naming both their receiver and their sender,
//! which NATS permissions can tie to the user of each silo, as
//! [`LinkConfig::name`] says. Everything a frame says besides its payload is
//! in the headers of its message, `Teatro-Interface` and so on, and its trace
//! in the standard `traceparent`; the body is the encoded message or reply
//! alone. The answer to a frame has no body, only the header
//! `Teatro-Receipt`.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod config;
mod directory;
#[cfg(test)]
mod golden;
mod headers;
mod ledger;
mod link;
mod listener;
mod log;
mod presence;
mod server;
mod store;
mod timer;
mod topic;
mod trace;
mod upkeep;
mod wire;

pub use config::DirectoryConfig;
pub use config::LinkConfig;
pub use config::LogConfig;
pub use config::NatsTopicConfig;
pub use config::StoreConfig;
pub use config::TopicStreamConfig;
pub use directory::NatsDirectory;
pub use ledger::DirectoryError;
pub use link::NatsLink;
pub use listener::ListenError;
pub use listener::NatsListener;
pub use log::LogError;
pub use log::NatsLog;
pub use presence::Publisher;
pub use store::BucketError;
pub use store::NatsStore;
pub use store::ScanGrain;
pub use store::StoreError;
pub use store::StoreGrain;
pub use topic::HandOut;
pub use topic::HandOutTo;
pub use topic::HandsOutTypes;
pub use topic::HostsTypes;
pub use topic::NatsTopic;
pub use topic::NatsTopicBuilder;
pub use topic::NatsTopicHosts;
pub use topic::OpenTopic;
pub use topic::SubscriberType;
pub use topic::SubscriberTypes;
pub use topic::TopicError;
pub use topic::TopicStream;
pub use upkeep::Upkeep;
pub use wire::Peer;
