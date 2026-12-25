//! Grain state, message logs, topics, a directory and silo links for teatro, on
//! NATS.
//!
//! Pick this crate when your silos can all reach a NATS server: a cluster may
//! run on NATS alone, and one call, [`join`], opens all it needs. The parts are
//! also there one by one, and are independent. Each works on the
//! [`async_nats::Client`] you connect, with the credentials and TLS your
//! servers ask for, or on its `JetStream` context.
//!
//! | You want to | Open |
//! |-------------|------|
//! | keep the state of virtual grains in a bucket | [`store`] |
//! | join a cluster | [`join`] |
//! | let silos find which of them holds a grain | [`directory`] |
//! | let silos send each other frames | [`link`] |
//! | reach the grains of an interface by name, without a lookup | [`grain_link`] |
//! | keep one-way messages of a channel until they are handled | [`log`] |
//! | keep the items of topics until their subscribers heard them | [`topic`] |
//!
//! `JetStream` must be on for all but [`link`] and [`grain_link`]. The store,
//! the log, the directory and the topics need nats-server 2.14 or later.
//!
//! # A silo
//!
//! This silo joins a cluster on one NATS server, hosts a counter whose state
//! is in a bucket, and leaves when it is interrupted. Start it several times,
//! each under a name of its own, and the silos share the counters.
//!
//! ```no_run
//! use async_nats::jetstream;
//! use serde::{Deserialize, Serialize};
//! use teatro::grain::{Grain, LocalHandle, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro_nats::store::{NatsStore, StoreConfig};
//! use teatro_nats::{NatsCluster, NatsConfig};
//! use teatro_postcard::Postcard;
//! use teatro_silo::lifecycle::DrainConfig;
//! use teatro_silo::part::Stored;
//! use teatro_tokio::Tokio;
//!
//! #[teatro::interface(
//!     name = "doc.counter",
//!     version = 1,
//!     key = u32,
//!     placement = Anywhere,
//!     derive(Serialize, Deserialize),
//! )]
//! trait CounterApi {
//!     fn add(n: u32) -> u32;
//! }
//!
//! #[derive(Default, Clone, Serialize, Deserialize, teatro::LocalDispatch)]
//! struct Counter(u32);
//!
//! impl Grain for Counter {
//!     type Interface = CounterApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Counter {}
//!
//! impl<C> LocalHandle<Add, C> for Counter {
//!     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.0 += add.n;
//!         Ok(self.0)
//!     }
//! }
//!
//! teatro_silo::silo! {
//!     struct Node on Tokio in NatsCluster<Postcard> {
//!         counters: stored CounterApi => Counter in NatsStore<Postcard>,
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let name = std::env::args().nth(1).ok_or("give the silo a name")?;
//!     // Drawn once for this start of this silo.
//!     let seed = teatro_tokio::seed()?;
//!     let nats = async_nats::connect("nats://localhost").await?;
//!     let js = jetstream::new(nats.clone());
//!     let binding = Tokio::new(tokio::runtime::Handle::current());
//!     let store = NatsStore::open(&js, &binding, Postcard, &StoreConfig::default()).await?;
//!     let config = NatsConfig::builder().name(name).build();
//!     let cluster = teatro_nats::join(nats, &binding, Postcard, seed, config).await?;
//!
//!     let node = Node { cluster, counters: Stored::new(store) };
//!     let running = node.start(binding)?;
//!
//!     tokio::signal::ctrl_c().await?;
//!     // Leaves the cluster, and stops listening once the grains are gone.
//!     let drained = running.drain(DrainConfig::default()).await;
//!     if !drained.is_clean() {
//!         eprintln!("the drain was not clean: {drained:?}");
//!     }
//!     Ok(())
//! }
//! ```
//!
//! It works on any binding whose silo runs inside a Tokio runtime, which
//! [`async_nats`] needs.
//!
//! # The parts
//!
//! What [`join`] returns is a [`Membership`](teatro_silo::cluster::Membership),
//! whose fields are yours to replace: keep the NATS links and take another
//! directory, or the other way round. [`join`] does no more than this:
//!
//! ```no_run
//! use async_nats::jetstream;
//! use teatro_nats::NatsCluster;
//! use teatro_nats::directory::{DirectoryConfig, NatsDirectory};
//! use teatro_nats::link::{LinkConfig, NatsLink, NatsListener};
//! use teatro_postcard::Postcard;
//! use teatro_silo::cluster::{ClusterConfig, Membership};
//! use teatro_silo::host::HostConfig;
//! use teatro_tokio::Tokio;
//!
//! async fn parts(
//!     nats: async_nats::Client,
//!     binding: &Tokio,
//! ) -> Result<NatsCluster<Postcard>, Box<dyn std::error::Error>> {
//!     let seed = teatro_tokio::seed()?;
//!     let link = LinkConfig::default();
//!     let listener = NatsListener::bind(nats.clone(), &link, seed).await?;
//!     let me = listener.me().clone();
//!     let config = ClusterConfig::default();
//!     let settings = DirectoryConfig::default();
//!     let js = jetstream::new(nats.clone());
//!     let directory =
//!         NatsDirectory::open(js, &me, binding, Postcard, seed, &config, &settings).await?;
//!     Ok(Membership {
//!         links: NatsLink::new(nats, me.clone(), &link),
//!         upkeep: directory.upkeep(),
//!         me,
//!         codec: Postcard,
//!         seed,
//!         config,
//!         host: HostConfig::default(),
//!         directory,
//!         listener,
//!     })
//! }
//! ```
//!
//! [`shared::join`](teatro_silo::shared::join) runs the listener and the upkeep
//! [beside the silo](teatro_silo::lifecycle#tasks-beside-the-silo). To handle
//! their end yourself, leave `()` in their fields, and spawn
//! [`NatsListener::serve`](link::NatsListener::serve) and
//! [`Upkeep::run`](directory::Upkeep::run) once the silo started. To publish
//! which silos are there, take
//! [`publisher`](directory::NatsDirectory::publisher) from the directory before
//! the silo joins.
//!
//! # Features
//!
//! - `tracing`: logs through the `tracing` crate.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod config;
pub mod directory;
#[cfg(test)]
mod golden;
pub mod grain_link;
mod headers;
mod ledger;
pub mod link;
mod listener;
pub mod log;
mod membership;
mod outbound;
mod presence;
mod server;
pub mod store;
mod timer;
pub mod topic;
mod trace;
mod upkeep;
mod wire;

pub use membership::JoinError;
pub use membership::NatsCluster;
pub use membership::NatsConfig;
pub use membership::join;
