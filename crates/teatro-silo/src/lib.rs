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
//! use teatro::grain::{Grain, Handle, Query, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro::{Dispatch, interface};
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
//! #[derive(Clone, Default, Dispatch)]
//! pub struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Lamp {}
//!
//! impl<C> Handle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> Query<Lit, C> for Lamp {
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
//!     type Flavor = teatro_silo::binding::Local;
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
//!             let mut lamp = client.grain::<LampApi>(1_u8);
//!
//!             lamp.switch(true).await?;
//!             assert!(lamp.lit().await?);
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
//! | declare a silo, call grains from outside, know what a send tells | [`silo`](mod@silo)      |
//! | make the tasks of grains on a silo of several threads written by hand | [`tasks!`] |
//! | host grains and set limits                                 | [`host`], [`local`], [`shared`] |
//! | start and stop, and know what survives a drain or a crash  | [`lifecycle`]                 |
//! | choose where grains are stored                             | [`store`]                     |
//! | run reminders                                              | [`reminder`]                  |
//! | publish to subscribers                                     | [`topic`]                     |
//! | keep messages through a crash                              | [`channel`]                   |
//! | set the clock that reminders wait on                       | [`clock`]                     |
//! | join silos into a cluster                                  | [`cluster`]                   |
//! | share out grains between two silos for good              | [`fixed`]                     |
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
//!   brings, and values such as [`Capacity`] implement `Serialize` and
//!   `Deserialize`.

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
mod blocking;
pub mod channel;
pub mod clock;
pub mod cluster;
mod config;
mod context;
mod crash;
mod delivery;
mod driver;
pub mod fixed;
mod flavor;
mod growing;
mod held_back;
pub mod host;
mod lookout;
#[doc(hidden)]
pub mod pace;
pub mod part;
mod placement;
#[doc(hidden)]
pub mod reexport {
    pub use alloc::boxed::Box;

    pub use teatro::GrainInterface;
    pub use teatro::Interfaces;
    pub use teatro::runtime::Also;
    pub use teatro::system::BlockingApi;
    pub use teatro::system::DirectoryApi;
    pub use teatro::system::LinkApi;
    pub use teatro::system::ScanApi;
    pub use teatro::system::SetReminderApi;
    pub use teatro::system::SpawnApi;
    pub use teatro::system::StoreApi;
    pub use teatro::system::StreamApi;
    pub use teatro::system::SubscribersApi;
    pub use teatro::system::TopicApi;
    #[cfg(feature = "tracing")]
    pub use teatro::system::TraceContext;
    #[cfg(feature = "tracing")]
    pub use tracing::Span;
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
mod unrun;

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
pub use binding::Blocker;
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
pub use cluster::Accompanied;
#[doc(hidden)]
pub use cluster::Accompanies;
#[doc(hidden)]
pub use cluster::Answer;
#[doc(hidden)]
pub use cluster::Awaits;
#[doc(hidden)]
pub use cluster::Backend;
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
pub use cluster::Companion;
#[doc(hidden)]
pub use cluster::CompanionResult;
#[doc(hidden)]
pub use cluster::Connects;
#[doc(hidden)]
pub use cluster::Decoder;
#[doc(hidden)]
pub use cluster::Directory;
#[doc(hidden)]
pub use cluster::Enters;
#[doc(hidden)]
pub use cluster::Expect;
#[doc(hidden)]
pub use cluster::Forget;
#[doc(hidden)]
pub use cluster::FrameSize;
#[doc(hidden)]
pub use cluster::Framed;
#[doc(hidden)]
pub use cluster::GivenBack;
#[doc(hidden)]
pub use cluster::Ingress;
#[doc(hidden)]
pub use cluster::Ingresses;
#[doc(hidden)]
pub use cluster::InterfaceKey;
#[doc(hidden)]
pub use cluster::Joined;
#[doc(hidden)]
pub use cluster::Joining;
#[doc(hidden)]
pub use cluster::Landed;
#[doc(hidden)]
pub use cluster::Linked;
#[doc(hidden)]
pub use cluster::Links;
#[doc(hidden)]
pub use cluster::Load;
#[doc(hidden)]
pub use cluster::Membership;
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
pub use cluster::Toward;
#[doc(hidden)]
pub use cluster::Unencodable;
#[doc(hidden)]
pub use cluster::Unencoded;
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
pub use host::Receipt;
#[doc(hidden)]
pub use host::ReceiptReceiver;
#[doc(hidden)]
pub use host::ReceiptSender;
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
pub use silo::Answering;
#[doc(hidden)]
pub use silo::Awaiting;
#[doc(hidden)]
pub use silo::Client;
#[doc(hidden)]
pub use silo::Cx;
#[doc(hidden)]
pub use silo::Declined;
#[doc(hidden)]
pub use silo::Pending;
#[doc(hidden)]
pub use silo::Replying;
#[doc(hidden)]
pub use silo::Responder;
#[doc(hidden)]
pub use silo::Route;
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
/// A silo written as the list of the grains it hosts.
///
/// You write a struct with a field for each kind of grain. The macro writes the
/// silo, which holds their hosts, and a method that starts it:
///
/// ```
/// use teatro::grain::{Grain, Handle, Virtual};
/// use teatro::messaging::NoReply;
/// use teatro::placement::Anywhere;
/// use teatro_silo::lifecycle::DrainConfig;
/// use teatro_silo::part::Stored;
/// use teatro_silo::store::MemoryStores;
/// use teatro_tokio::TokioLocal;
///
/// #[teatro::interface(name = "doc.counter", version = 1, key = u8, placement = Anywhere)]
/// pub trait CounterApi {
///     fn add(number: u32) -> u32;
/// }
///
/// #[derive(Clone, Default, teatro::Dispatch)]
/// pub struct Counter(u32);
///
/// impl Grain for Counter {
///     type Interface = CounterApi;
///     type Error = NoReply;
/// }
///
/// impl Virtual for Counter {}
///
/// impl<C> Handle<Add, C> for Counter {
///     async fn handle(&mut self, Add { number }: Add, _: &mut C) -> Result<u32, NoReply> {
///         self.0 += number;
///         Ok(self.0)
///     }
/// }
///
/// teatro_silo::silo! {
///     /// Counts.
///     pub struct Node on TokioLocal {
///         counters: stored CounterApi => Counter in MemoryStores,
///     }
/// }
///
/// async fn run() -> Result<(), Box<dyn core::error::Error>> {
///     let binding = TokioLocal::current()?;
///     let node = Node { counters: Stored::new(MemoryStores) };
///     let running = node.start(binding.clone())?;
///
///     let serving = async {
///         let mut counter = running.client().grain::<CounterApi>(1_u8);
///         assert_eq!(counter.add(2).await?, 2);
///
///         assert!(running.drain(DrainConfig::default()).await.is_clean());
///         Ok(())
///     };
///     binding.run_until(serving).await
/// }
/// # fn main() -> Result<(), Box<dyn core::error::Error>> {
/// #     let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build()?;
/// #     runtime.block_on(run())
/// # }
/// ```
///
/// [`SiloOf<Node>`](part::SiloOf) names the silo that `Node` becomes, as in
/// `Client<SiloOf<Node>>`. The silo stands alone unless it says
/// [which cluster it is in](#a-cluster). What the macro does not write, such as
/// a silo in a `static` cell, is for [a silo written by
/// hand](part#on-a-silo-written-by-hand).
///
/// # Fields
///
/// After its name, a field says how the grain is hosted, its interface, and the
/// grain. You fill it with a [part], which holds the settings:
///
/// | Field                             | Hosts                                                    | Filled with         |
/// | --------------------------------- | -------------------------------------------------------- | ------------------- |
/// | `stored Api => Grain in Stores`   | a virtual grain, and its store beside it                 | [`part::Stored`]    |
/// | `virtual Api => Grain`            | a virtual grain; another field hosts `StoreApi<Grain>`   | [`part::Virtual`]   |
/// | `stateless Api => Grain`          | a stateless grain                                        | [`part::Stateless`] |
/// | `pinned Api => Grain`             | one grain for every key                                  | [`part::Pinned`]    |
/// | `pool Api => Grain`               | several equal grains for a key                           | [`part::Pool`]      |
/// | `remote Api`                      | nothing: it only sends to grains of other silos          | [`part::Remote`]    |
/// | `hosted Api by Part`              | whatever `Part` does                                     | `Part`              |
/// | `topic T to [Api with Message] in Stores` | a [topic], and who subscribes to it              | [`part::Topic`]     |
/// | `sourced T => Grain to [Api with Message] in Stores` | a topic that a [source](topic#keep-the-items-outside-the-cluster) outside the cluster keeps, which `Grain` publishes to | [`part::Sourced`] |
/// | `reminders Api in Stores`         | the [reminders](reminder) of the grains of `Api`         | [`part::Reminders`] |
/// | `clock`                           | the [clock] that reminders wait on                       | [`part::Clock`]     |
/// | `channel in Codec`                | the [persistent channel](channel) of the silo            | [`part::Channel`]   |
/// | `blocking`                        | the pool for [work that holds its thread](shared::blocking) | [`part::Blocking`] |
/// | `undelivered`                     | nothing: it hears of the one-way messages the silo gives up | [`part::Undelivered`] |
/// | `traces in MyTraces`              | nothing: it keeps the distributed traces, with the `tracing` feature | a `MyTraces`, which implements [`part::Traces`] |
///
/// - `as` in place of `=>` is for a grain with interfaces besides its own: its
///   mailbox takes the messages of them all, as `stored Api as Grain` does in
///   [`routes!`]. A `pinned` or `pool` grain serves its own interface alone, so
///   it takes `=>`. `remote Api as Grain` is for a grain that other silos host
///   so.
/// - `by Part` at the end fills the field with another type: `pinned Api =>
///   Grain by Keyed<Grain>` with [`part::Keyed`], a grain for each key. It can
///   be a type of your own that implements [`Part`](part::Part). It hosts the
///   grain that the field names, or the silo does not compile. On a shared silo
///   the compiler refuses a part of another kind too, unless the part makes the
///   task itself, as with [`shared::pin_all_by`]. A silo of one thread makes
///   the task of any grain, so the kind is not checked there. In a `stored`
///   field, `by Part` takes the place of `in Stores`, as the part brings the
///   store itself. Of `remote` and the kinds below it in the table, only
///   `hosted` and `clock` take `by`: the latter for a clock of your own. The
///   macro makes no task for that grain, so on a shared silo its part hosts it
///   as [Handlers](#handlers) says. The part also calls [`local::drain_clock`]
///   or [`shared::drain_clock`], or a silo with reminders does not start: see
///   [a clock of your own](clock#a-clock-of-your-own).
/// - `hosted` is for a part that hosts no grain, `hosted Api by Part`, or that
///   makes the task of its grain itself, `hosted Api => Grain by Part`. The
///   grains of this crate go there too, such as `hosted StoreApi<Lamp> =>
///   MemoryStore<Lamp> by Pinned<MemoryStore<Lamp>>`. In a `pinned` or `pool`
///   field of a shared silo the compiler reports conflicting implementations of
///   `MakesTask` for them (E0119).
/// - `on local` after the grain and its store keeps the grain on one thread
///   although the silo is `shared`, as `pinned Api => Grain on local` does. The
///   binding must spawn both ways, and the grain must be one that runs beside
///   `Send` ones: pinned or pooled, and placed
///   [`SiloOnly`](teatro::placement::SiloOnly). The kinds from `topic` to
///   `traces` run as the silo does, and take no `on local`.
/// - `to [..]` lists each type of grain that subscribes, with the message that
///   brings it an item: `to [LampApi with Heard, LogApi with Line]`. There may
///   be up to eight. Leave it out for a topic without subscribers.
/// - `through field` at the end sends the one-way messages for the interface
///   through the persistent channel in `field`, as `through` in [`routes!`]
///   does. The channel needs a field for
///   [`LogApi`](teatro::system::log::LogApi). `in Codec` says how it encodes
///   what it keeps, and becomes [`Silo::codec`]. In a silo of a cluster write
///   `channel` alone: it uses the codec of the cluster.
/// - `over field` at the end of a `stored`, `virtual`, `remote` or `hosted`
///   field finds its grains [by their names](cluster#finding-grains-by-name),
///   over the link in `field`, as `over` in [`routes!`] does: `pinned
///   GrainLinkApi<Buffer, Peer> => MyLink`, filled with `Pinned::new(link)`. It
///   may come before or after `through`.
/// - `traces in MyTraces` replaces [`Silo::trace_context`] and
///   [`Silo::continue_trace`] with the methods of [`part::Traces`].
/// - Without an `undelivered` field no code of yours hears of the messages the
///   silo gives up, as [`Silo::undelivered`] says.
/// - An interface has one field. Attributes and documentation of the struct and
///   its fields stay on them, and `#[cfg(..)]` removes a field from the silo
///   too.
///
/// A silo that stands alone has no other silo to send to, so a call to a
/// `remote` field ends in [`Refused`](teatro::messaging::CallError::Refused). There, the field is for
/// a grain that asks for a route its silo has no use for.
///
/// # The binding
///
/// What comes after `on` is the [binding] that `start` takes. It says
/// whether grains may move between threads, through
/// [`Threading`](binding::Threading). Say it yourself where the binding does not,
/// because it is a type parameter or runs both kinds: `on local B` keeps grains
/// on their thread, and `on shared B` lets them move.
///
/// ```
/// use teatro_silo::binding::SpawnLocal;
/// # use teatro::grain::{Grain, Virtual};
/// # use teatro::messaging::NoReply;
/// # use teatro::placement::Anywhere;
/// # use teatro_silo::store::MemoryStores;
/// # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
/// # pub trait LampApi {}
/// # #[derive(Clone, Default, teatro::Dispatch)]
/// # pub struct Lamp;
/// # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
/// # impl Virtual for Lamp {}
///
/// teatro_silo::silo! {
///     pub struct Lamps<B> where B: SpawnLocal, on local B {
///         lamps: stored LampApi => Lamp in MemoryStores,
///     }
/// }
/// ```
///
/// A bound of such a silo can't name the silo itself. So a store that is a
/// parameter says which grain it makes, as in
/// `P: Stores<Lamp, Grain = MemoryStore<Lamp>>`.
///
/// On a shared silo the compiler must also see that every task is `Send`. A
/// type that the grains keep or send can be a parameter that is
/// `Send + 'static`, and `Sync` too if a grain keeps it. The binding, or a
/// grain, can't be one: that their futures are `Send` is no bound that Rust
/// has.
///
/// # Handlers
///
/// Grains need [`Handle`](teatro::grain::Handle) and
/// [`Query`](teatro::grain::Query), whatever the threads: the silo
/// makes their tasks, through [`MakesTask`](part::MakesTask). On a shared silo
/// the grain must be `Send` and `Sync`, and what a handler holds while it waits
/// `Send`. The compiler names the grain and the value where it is not.
///
/// The macro does not know the grain of a `hosted` field, that of a `clock`
/// with `by`, nor the store of a `stored` field with `by`. On a shared silo, a
/// part of yours that hosts one with [`shared::pin_all`] needs its task from
/// the silo: write
/// `tasks!(SiloOf<Node> { pinned Clock })` beside the macro, or host the grain
/// with [`shared::pin_all_by`], which takes the task from the part.
///
/// A `sourced` field with subscribers takes only a store that
/// [outlives its silo](Stores::outlives_silo), which [`MemoryStores`] do not.
///
/// # A cluster
///
/// `in` after the binding names what joins the silo to a cluster, a
/// [`Backend`] such as the `NatsCluster` of `teatro-nats` or
/// a [`Membership`] of parts of your own:
///
/// ```ignore
/// teatro_silo::silo! {
///     pub struct Node on Tokio in NatsCluster<Postcard> {
///         lamps: stored LampApi => Lamp in NatsStore<Postcard>,
///     }
/// }
///
/// let cluster = teatro_nats::join(nats, &binding, Postcard, seed, config).await?;
/// let running = Node { cluster, lamps: Stored::new(store) }.start(binding)?;
/// ```
///
/// The struct then has one more field, `cluster`, for a value of that type, and
/// no other field may have that name. The silo returns its network, and
/// routes the links and the directory, so that its grains can ask them too. Its
/// drain also ends the [tasks of the backend](lifecycle#tasks-beside-the-silo).
///
/// # Starting it
///
/// The struct gets two methods, as visible as it is:
///
/// - `start(binding)`, with the default settings;
/// - `start_with(binding, config)`, with those of a
///   [`StartConfig`](part::StartConfig).
///
/// Both give back the [`Running`] silo, or what
/// [`Boot::start`](lifecycle::Boot::start) refuses.
///
/// `#[silo(crate = path)]` on the struct names this crate where it is not
/// `::teatro_silo`.
#[doc(inline)]
pub use teatro_macros::silo;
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
