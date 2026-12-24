//! Grain state, message logs, topics, a directory and silo links for teatro, on
//! NATS.
//!
//! Pick this crate when your silos can all reach a NATS server: a cluster may
//! run on NATS alone. The parts are independent. Each works on the
//! [`async_nats::Client`] you connect, with the credentials and TLS your
//! servers ask for, or on its `JetStream` context.
//!
//! | You want to | Open |
//! |-------------|------|
//! | keep the state of virtual grains in a bucket | [`store`] |
//! | let silos find which of them holds a grain | [`directory`] |
//! | let silos send each other frames | [`link`] |
//! | keep one-way messages of a channel until they are handled | [`log`] |
//!
//! `JetStream` must be on for all but [`link`]. The store, the log and the
//! directory need nats-server 2.14 or later.
//!
//! # A silo
//!
//! This silo joins a cluster on one NATS server, hosts a counter whose state
//! is in a bucket, and leaves when it is interrupted. Start it several times,
//! and the silos share the counters.
//!
//! ```no_run
//! use async_nats::jetstream;
//! use bytes::Bytes;
//! use serde::{Deserialize, Serialize};
//! use teatro::grain::{Grain, Handle, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::directory::DirectoryApi;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_nats::directory::{DirectoryConfig, NatsDirectory};
//! use teatro_nats::link::{LinkConfig, NatsLink, NatsListener, Peer};
//! use teatro_nats::store::{NatsStore, StoreConfig};
//! use teatro_postcard::Postcard;
//! use teatro_silo::binding::SendTask;
//! use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! use teatro_silo::lifecycle::{Boot, DrainConfig};
//! use teatro_silo::silo::{Silo, SiloConfig};
//! use teatro_silo::{Cluster, ClusterConfig, Joining, Network, shared};
//! use teatro_tokio::Tokio;
//! use tokio::sync::oneshot;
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
//! #[derive(Default, Clone, Serialize, Deserialize, teatro::Dispatch)]
//! struct Counter(u32);
//!
//! impl Grain for Counter {
//!     type Interface = CounterApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Counter {}
//!
//! impl<C: Send> Handle<Add, C> for Counter {
//!     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.0 += add.n;
//!         Ok(self.0)
//!     }
//! }
//!
//! // How the silos of this cluster talk to each other.
//! enum Lan {}
//!
//! impl Cluster for Lan {
//!     type Codec = Postcard;
//!     type Buffer = Bytes;
//!     type Peer = Peer;
//! }
//!
//! struct Node {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     counters: Stored<Counter, Self>,
//!     directory: Host<DirectoryApi<Bytes, Peer>, Self>,
//!     network: Network<Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = Tokio;
//!     type Cluster = Lan;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//!
//!     fn network(&self) -> Option<&Network<Self>> {
//!         Some(&self.network)
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<SendTask> => spawner,
//!     stored CounterApi = Counter => counters,
//!     DirectoryApi<Bytes, Peer> => directory,
//! });
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Drawn once for this start of this silo.
//!     let seed = teatro_tokio::seed()?;
//!     let nats = async_nats::connect("nats://localhost").await?;
//!     let js = jetstream::new(nats.clone());
//!     let binding = Tokio::new(tokio::runtime::Handle::current());
//!
//!     let link = LinkConfig::default();
//!     let listener = NatsListener::bind(nats.clone(), &link, seed).await?;
//!     let me = listener.me().clone();
//!     let store = NatsStore::open(&js, &binding, Postcard, &StoreConfig::default()).await?;
//!     let cluster = ClusterConfig::default();
//!     let settings = DirectoryConfig::default();
//!     let directory =
//!         NatsDirectory::open(js, &me, &binding, Postcard, seed, &cluster, &settings).await?;
//!     let upkeep = directory.upkeep();
//!
//!     let mut boot: Boot<Node> = Boot::new();
//!     let host = HostConfig::default;
//!     let links = shared::pin_all(&mut boot, host(), NatsLink::new(nats, me.clone(), &link));
//!     let directory = shared::pin_all(&mut boot, host(), directory);
//!     let joining = Joining {
//!         me,
//!         codec: Postcard,
//!         seed,
//!         config: cluster,
//!         links,
//!         directory: directory.share().ok_or("the directory is not shared")?,
//!     };
//!     let network = shared::network(&mut boot, joining);
//!     let silo: &'static Node = Box::leak(Box::new(Node {
//!         binding,
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(&mut boot, host()),
//!         counters: shared::host_stored(&mut boot, StoredConfig::default(), store),
//!         directory,
//!         network,
//!     }));
//!     let running = boot.start(silo)?;
//!     tokio::spawn(upkeep.run(silo));
//!     let (stop, stopped) = oneshot::channel::<()>();
//!     let serving = tokio::spawn(listener.serve(silo, async {
//!         let _ = stopped.await;
//!     }));
//!
//!     tokio::signal::ctrl_c().await?;
//!     let drained = running.drain(DrainConfig::default()).await;
//!     if !drained.is_clean() {
//!         eprintln!("the drain was not clean: {drained:?}");
//!     }
//!     // Serve until the grains are gone: their last turns may await replies.
//!     let _ = stop.send(());
//!     serving.await?;
//!     Ok(())
//! }
//! ```
//!
//! It works on any binding whose silo runs inside a Tokio runtime, which
//! [`async_nats`] needs.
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
mod headers;
mod ledger;
pub mod link;
mod listener;
pub mod log;
mod presence;
mod server;
pub mod store;
mod timer;
mod topic;
mod trace;
mod upkeep;
mod wire;

pub use config::NatsTopicConfig;
pub use config::TopicStreamConfig;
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
