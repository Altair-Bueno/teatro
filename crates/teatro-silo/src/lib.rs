//! Run grains: a silo hosts them, starts them when a message comes, and keeps
//! to the rules of [`teatro::runtime`].
//!
//! Write grains with [`teatro`] and host them here. The silo leaves channels,
//! time and tasks to a binding: take `teatro-tokio`, or `teatro-embassy` on a
//! microcontroller.
//!
//! # A whole silo
//!
//! A lamp that remembers whether it is lit, for as long as the silo runs:
//!
//! ```
//! use teatro::grain::{Grain, GrainId, LocalHandle, LocalQuery, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro::{LocalDispatch, interface};
//! use teatro_silo::binding::LocalTask;
//! use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! use teatro_silo::lifecycle::{Boot, DrainConfig};
//! use teatro_silo::silo::{Client, Silo, SiloConfig};
//! use teatro_silo::store::MemoryStores;
//! use teatro_silo::{Standalone, local};
//! use teatro_tokio::TokioLocal;
//!
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! #[derive(Clone, Default, LocalDispatch)]
//! pub struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Lamp {}
//!
//! impl<C> LocalHandle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> LocalQuery<Lit, C> for Lamp {
//!     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//!         Ok(self.0)
//!     }
//! }
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     lamps: Stored<Lamp, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = TokioLocal;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &TokioLocal {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     stored LampApi = Lamp => lamps,
//! });
//!
//! async fn run() -> Result<(), Box<dyn core::error::Error>> {
//!     let binding = TokioLocal::current()?;
//!     let mut boot = Boot::new();
//!     let node: &'static Node = Box::leak(Box::new(Node {
//!         spawner: local::spawner(&mut boot, HostConfig::default()),
//!         lamps: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//!         config: SiloConfig::default(),
//!         binding: binding.clone(),
//!     }));
//!
//!     binding
//!         .run_until(async {
//!             let running = boot.start(node)?;
//!             let client = Client::new(node);
//!             let lamp = GrainId::<LampApi>::new(1);
//!
//!             let switched = client.request_local(&lamp, Switch { on: true }).await;
//!             switched.map_err(|undelivered| undelivered.error())?.reply().await?;
//!             let lit = client.request_local(&lamp, Lit).await;
//!             assert!(lit.map_err(|undelivered| undelivered.error())?.reply().await?);
//!
//!             assert!(running.drain(DrainConfig::default()).await.is_clean());
//!             Ok(())
//!         })
//!         .await
//! }
//!
//! fn main() -> Result<(), Box<dyn core::error::Error>> {
//!     tokio::runtime::Builder::new_current_thread()
//!         .enable_time()
//!         .build()?
//!         .block_on(run())
//! }
//! ```
//!
//! # Which module to open
//!
//! | To                                                         | Open                          |
//! | ---------------------------------------------------------- | ----------------------------- |
//! | declare a silo, call grains from outside, know what a send tells | [`silo`]                |
//! | host grains and set limits                                 | [`host`], [`local`], [`shared`] |
//! | start and stop, and know what survives a drain or a crash  | [`lifecycle`]                 |
//! | choose where grains are stored                             | [`store`]                     |
//! | run reminders                                              | [`reminder`]                  |
//! | publish to subscribers                                     | [`topic`]                     |
//! | keep messages through a crash                              | [`channel`]                   |
//! | set the clock that reminders and channels wait on          | [`clock`]                     |
//! | join silos into a cluster                                  | [`cluster`]                   |
//! | write a binding for another executor                       | [`binding`]                   |
//! | give a silo in a cluster its secret                        | [`seed`]                      |
//! | trace messages                                             | [`trace`]                     |
//!
//! # Features
//!
//! None is on by default.
//!
//! - `tracing`: spans and events of the `tracing` crate.
//! - `opentelemetry`: the spans of different silos form one trace. Turns on
//!   `tracing`, and needs `std`, so not for a microcontroller.
//! - `serde`: the messages of reminders, the states of the grains this crate
//!   brings, and values such as [`Capacity`](crate::host::Capacity) implement
//!   `Serialize` and `Deserialize`.

#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod activation;
#[doc(hidden)]
pub mod activator;
mod attempt;
mod backlog;
pub mod binding;
pub mod channel;
pub mod clock;
pub mod cluster;
mod config;
mod context;
mod crash;
mod delivery;
mod driver;
mod flavor;
mod growing;
mod held_back;
pub mod host;
mod lookout;
#[doc(hidden)]
pub mod pace;
mod placement;
#[doc(hidden)]
pub mod reexport {
    pub use teatro::GrainInterface;
    pub use teatro::Interfaces;
    pub use teatro::runtime::Also;
    pub use teatro::system::ScanApi;
    pub use teatro::system::SetReminderApi;
    pub use teatro::system::StoreApi;
    pub use teatro::system::StreamApi;
    pub use teatro::system::TopicApi;
}
pub mod reminder;
mod reminders;
mod schedule;
pub mod seed;
mod spawner;
#[cfg(test)]
mod still;
pub mod store;
mod stored;
pub mod topic;
#[cfg(feature = "tracing")]
pub mod trace;
mod tuple;

pub use activation::local;
pub use activation::shared;
#[doc(hidden)]
pub use activator::Activator;
#[doc(hidden)]
pub use activator::ActivatorApi;
#[doc(hidden)]
pub use activator::Drain;
#[doc(hidden)]
pub use activator::Evict;
#[doc(hidden)]
pub use activator::Fence;
#[doc(hidden)]
pub use activator::Handing;
#[doc(hidden)]
pub use activator::Offer;
#[doc(hidden)]
pub use activator::Overdue;
#[doc(hidden)]
pub use activator::Parked;
#[doc(hidden)]
pub use activator::Question;
#[doc(hidden)]
pub use activator::Relocated;
#[doc(hidden)]
pub use activator::Resolve;
#[doc(hidden)]
pub use activator::Retired;
#[doc(hidden)]
pub use activator::Settled;
#[doc(hidden)]
pub use activator::Settlement;
#[doc(hidden)]
pub use binding::Binding;
#[doc(hidden)]
pub use binding::Channels;
#[doc(hidden)]
pub use binding::Fatal;
#[doc(hidden)]
pub use binding::Flavor;
#[doc(hidden)]
pub use binding::Local;
#[doc(hidden)]
pub use binding::LocalDriver;
#[doc(hidden)]
pub use binding::LocalTask;
#[doc(hidden)]
pub use binding::LocalTasks;
#[doc(hidden)]
pub use binding::Recv;
#[doc(hidden)]
pub use binding::Refused;
#[doc(hidden)]
pub use binding::SendChannels;
#[doc(hidden)]
pub use binding::SendTask;
#[doc(hidden)]
pub use binding::Shared;
#[doc(hidden)]
pub use binding::Spawn;
#[doc(hidden)]
pub use binding::SpawnLocal;
#[doc(hidden)]
pub use binding::Spawner;
#[doc(hidden)]
pub use binding::fatal;
#[doc(hidden)]
pub use channel::Channel;
#[doc(hidden)]
pub use channel::ChannelApi;
#[doc(hidden)]
pub use channel::Delete;
#[doc(hidden)]
pub use channel::Keep;
#[doc(hidden)]
pub use channel::ReplayConfig;
#[doc(hidden)]
pub use channel::Through;
#[doc(hidden)]
pub use channel::Turn;
#[doc(hidden)]
pub use channel::Watch;
#[doc(hidden)]
pub use clock::Asking;
#[doc(hidden)]
pub use clock::Clock;
#[doc(hidden)]
pub use clock::ClockApi;
#[doc(hidden)]
pub use clock::ClockConfig;
#[doc(hidden)]
pub use clock::ClockFlavor;
#[doc(hidden)]
pub use clock::ClockFull;
#[doc(hidden)]
pub use clock::Ended;
#[doc(hidden)]
pub use clock::Flush;
#[doc(hidden)]
pub use clock::Flushed;
#[doc(hidden)]
pub use clock::Missed;
#[doc(hidden)]
pub use clock::Settle;
#[doc(hidden)]
pub use clock::Sleeping;
#[doc(hidden)]
pub use clock::Slots;
#[doc(hidden)]
pub use clock::Tick;
#[doc(hidden)]
pub use clock::Told;
#[doc(hidden)]
pub use clock::Wake;
#[doc(hidden)]
pub use clock::WakeAt;
#[doc(hidden)]
pub use cluster::Abandoned;
#[doc(hidden)]
pub use cluster::Answer;
#[doc(hidden)]
pub use cluster::Awaits;
#[doc(hidden)]
pub use cluster::Board;
#[doc(hidden)]
pub use cluster::BufferOf;
#[doc(hidden)]
pub use cluster::Callee;
#[doc(hidden)]
pub use cluster::Calls;
#[doc(hidden)]
pub use cluster::CallsApi;
#[doc(hidden)]
pub use cluster::Cluster;
#[doc(hidden)]
pub use cluster::ClusterConfig;
#[doc(hidden)]
pub use cluster::CodecOf;
#[doc(hidden)]
pub use cluster::Connects;
#[doc(hidden)]
pub use cluster::Decoder;
#[doc(hidden)]
pub use cluster::Directory;
#[doc(hidden)]
pub use cluster::Expect;
#[doc(hidden)]
pub use cluster::Forget;
#[doc(hidden)]
pub use cluster::FrameSize;
#[doc(hidden)]
pub use cluster::GivenBack;
#[doc(hidden)]
pub use cluster::Ingress;
#[doc(hidden)]
pub use cluster::Ingresses;
#[doc(hidden)]
pub use cluster::Joining;
#[doc(hidden)]
pub use cluster::Landed;
#[doc(hidden)]
pub use cluster::Links;
#[doc(hidden)]
pub use cluster::Load;
#[doc(hidden)]
pub use cluster::Network;
#[doc(hidden)]
pub use cluster::PeerOf;
#[doc(hidden)]
pub use cluster::Replies;
#[doc(hidden)]
pub use cluster::Seeks;
#[doc(hidden)]
pub use cluster::Sends;
#[doc(hidden)]
pub use cluster::Serves;
#[doc(hidden)]
pub use cluster::SharedRoute;
#[doc(hidden)]
pub use cluster::SharedSilo;
#[doc(hidden)]
pub use cluster::Sort;
#[doc(hidden)]
pub use cluster::Sound;
#[doc(hidden)]
pub use cluster::Standalone;
#[doc(hidden)]
pub use cluster::TimeOut;
#[doc(hidden)]
pub use cluster::Unencodable;
#[doc(hidden)]
pub use cluster::encode_growing;
#[doc(hidden)]
pub use cluster::pick_advertiser;
#[doc(hidden)]
pub use host::Append;
#[doc(hidden)]
pub use host::Ask;
#[doc(hidden)]
pub use host::Asker;
#[doc(hidden)]
pub use host::Asks;
#[doc(hidden)]
pub use host::Capacity;
#[doc(hidden)]
pub use host::DeadlineReceiver;
#[doc(hidden)]
pub use host::DeadlineSender;
#[doc(hidden)]
pub use host::Done;
#[doc(hidden)]
pub use host::Envelope;
#[doc(hidden)]
pub use host::Finished;
#[doc(hidden)]
pub use host::Host;
#[doc(hidden)]
pub use host::HostConfig;
#[doc(hidden)]
pub use host::HostRemote;
#[doc(hidden)]
pub use host::HostsStateless;
#[doc(hidden)]
pub use host::HostsVirtual;
#[doc(hidden)]
pub use host::Inbox;
#[doc(hidden)]
pub use host::Mail;
#[doc(hidden)]
pub use host::Mailbox;
#[doc(hidden)]
pub use host::Pins;
#[doc(hidden)]
pub use host::PinsAll;
#[doc(hidden)]
pub use host::Placed;
#[doc(hidden)]
pub use host::PoolConfig;
#[doc(hidden)]
pub use host::Pools;
#[doc(hidden)]
pub use host::Prepend;
#[doc(hidden)]
pub use host::Reply;
#[doc(hidden)]
pub use host::ReplyReceiver;
#[doc(hidden)]
pub use host::ReplySender;
#[doc(hidden)]
pub use host::Resolution;
#[doc(hidden)]
pub use host::Resolved;
#[doc(hidden)]
pub use host::Resolver;
#[doc(hidden)]
pub use host::Sight;
#[doc(hidden)]
pub use host::Standing;
#[doc(hidden)]
pub use host::StandingReceiver;
#[doc(hidden)]
pub use host::StandingSender;
#[doc(hidden)]
pub use host::Stop;
#[doc(hidden)]
pub use host::Stopper;
#[doc(hidden)]
pub use host::Stored;
#[doc(hidden)]
pub use host::StoredConfig;
#[doc(hidden)]
pub use host::Teller;
#[doc(hidden)]
pub use host::Viewer;
#[doc(hidden)]
pub use lifecycle::Boot;
#[doc(hidden)]
pub use lifecycle::DrainConfig;
#[doc(hidden)]
pub use lifecycle::Drained;
#[doc(hidden)]
pub use lifecycle::Fencer;
#[doc(hidden)]
pub use lifecycle::NotStarted;
#[doc(hidden)]
pub use lifecycle::Running;
#[doc(hidden)]
pub use reminder::Arm;
#[doc(hidden)]
pub use reminder::ArmEncoded;
#[doc(hidden)]
pub use reminder::Delivery;
#[doc(hidden)]
pub use reminder::Disarm;
#[doc(hidden)]
pub use reminder::Due;
#[doc(hidden)]
pub use reminder::Fired;
#[doc(hidden)]
pub use reminder::Firing;
#[doc(hidden)]
pub use reminder::FiringConfig;
#[doc(hidden)]
pub use reminder::Look;
#[doc(hidden)]
pub use reminder::Lookout;
#[doc(hidden)]
pub use reminder::LookoutApi;
#[doc(hidden)]
pub use reminder::NotArmed;
#[doc(hidden)]
pub use reminder::Pacing;
#[doc(hidden)]
pub use reminder::Paged;
#[doc(hidden)]
pub use reminder::ReminderFront;
#[doc(hidden)]
pub use reminder::ReminderHosts;
#[doc(hidden)]
pub use reminder::Reminders;
#[doc(hidden)]
pub use reminder::RemindersApi;
#[doc(hidden)]
pub use reminder::RemindersConfig;
#[doc(hidden)]
pub use reminder::Rest;
#[doc(hidden)]
pub use reminder::ScanConfig;
#[doc(hidden)]
pub use reminder::Woken;
#[doc(hidden)]
pub use seed::Domain;
#[doc(hidden)]
pub use seed::Draws;
#[doc(hidden)]
pub use seed::Seed;
#[doc(hidden)]
pub use silo::Awaiting;
#[doc(hidden)]
pub use silo::Client;
#[doc(hidden)]
pub use silo::Cx;
#[doc(hidden)]
pub use silo::Declined;
#[doc(hidden)]
pub use silo::LocalPending;
#[doc(hidden)]
pub use silo::Responder;
#[doc(hidden)]
pub use silo::Route;
#[doc(hidden)]
pub use silo::SendPending;
#[doc(hidden)]
pub use silo::Silo;
#[doc(hidden)]
pub use silo::SiloConfig;
#[doc(hidden)]
pub use store::MemoryScanner;
#[doc(hidden)]
pub use store::MemoryStore;
#[doc(hidden)]
pub use store::MemoryStores;
#[doc(hidden)]
pub use store::Scans;
#[doc(hidden)]
pub use store::Stores;
#[doc(hidden)]
pub use teatro::runtime::activated;
#[doc(hidden)]
pub use teatro::system::Loss;
#[doc(hidden)]
pub use teatro::system::Undeliverable;
#[doc(hidden)]
pub use topic::Enlists;
#[doc(hidden)]
pub use topic::Fanout;
#[doc(hidden)]
pub use topic::FanoutApi;
#[doc(hidden)]
pub use topic::Forwards;
#[doc(hidden)]
pub use topic::HandedOut;
#[doc(hidden)]
pub use topic::HandsOut;
#[doc(hidden)]
pub use topic::HostsTopic;
pub use topic::Publisher;
#[doc(hidden)]
pub use topic::Reaches;
#[doc(hidden)]
pub use topic::Sourced;
#[doc(hidden)]
pub use topic::SourcedBuilder;
#[doc(hidden)]
pub use topic::SourcedHosts;
#[doc(hidden)]
pub use topic::Spread;
#[doc(hidden)]
pub use topic::Stream;
#[doc(hidden)]
pub use topic::Subscribers;
#[doc(hidden)]
pub use topic::TopicBuilder;
#[doc(hidden)]
pub use topic::TopicConfig;
#[doc(hidden)]
pub use topic::TopicHosts;
#[doc(hidden)]
pub use topic::given_up;
pub mod lifecycle;
pub mod silo;
