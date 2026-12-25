//! The silo's clock: what wakes a grain at a deadline, also after it retired.
//!
//! A silo whose grains have [reminders](crate::reminder) hosts one clock,
//! besides their reminder hosts and a spawner.
//!
//! # Host the clock
//!
//! In [`silo!`](crate::silo!), it is the field `clock: clock`, filled with a
//! [`part::Clock`](crate::part::Clock). It stands for what follows, which you
//! write for a silo of your own.
//!
//! Host it with [`local::clock`] or
//! [`shared::clock`], and route
//! [`ClockApi<Local>`](crate::clock::ClockApi) or `ClockApi<Shared>`, after the
//! flavour of the silo's grains.
//!
//! ```
//! use teatro::system::spawn::SpawnApi;
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::clock::ClockApi;
//! use teatro_silo::clock::ClockConfig;
//! use teatro_silo::lifecycle::DrainConfig;
//! use teatro_silo::host::Host;
//! use teatro_silo::host::HostConfig;
//! use teatro_silo::binding::Local;
//! use teatro_silo::binding::LocalTask;
//! use teatro_silo::silo::Silo;
//! use teatro_silo::silo::SiloConfig;
//! use teatro_silo::cluster::Standalone;
//! use teatro_silo::local;
//! use teatro_tokio::TokioLocal;
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     clock: Host<ClockApi<Local>, Self>,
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
//!     ClockApi<Local> => clock,
//! });
//!
//! fn main() -> Result<(), Box<dyn core::error::Error>> {
//!     tokio::runtime::Builder::new_current_thread()
//!         .enable_time()
//!         .build()?
//!         .block_on(run())
//! }
//!
//! async fn run() -> Result<(), Box<dyn core::error::Error>> {
//!     let binding = TokioLocal::current()?;
//!     let mut boot = Boot::new();
//!     let node: &'static Node = Box::leak(Box::new(Node {
//!         spawner: local::spawner(&mut boot, HostConfig::default()),
//!         clock: local::clock(&mut boot, ClockConfig::default()),
//!         config: SiloConfig::default(),
//!         binding: binding.clone(),
//!     }));
//!     binding
//!         .run_until(async {
//!             let running = boot.start(node)?;
//!             assert!(running.drain(DrainConfig::default()).await.is_clean());
//!             Ok(())
//!         })
//!         .await
//! }
//! ```
//!
//! # What it does
//!
//! The clock holds one entry for each grain it wakes, of any interface, and
//! keeps one task, its sleeper, that sleeps until the earliest deadline. Its
//! turns never wait, so a grain asking it is answered at once.
//!
//! A grain that does not answer that it is due is told again after
//! [`ClockConfig::retry`](crate::clock::ClockConfig::retry). So a grain may be told
//! more often than needed: once per `retry` while it takes the message and its
//! answer does not come back.
//!
//! A clock whose bounded mailbox stays full wakes its grains late. A wake-up is
//! lost with the silo of its clock.
//!
//! # Limits
//!
//! [`ClockConfig::entries`](crate::clock::ClockConfig::entries) bounds the grains
//! it wakes, unbounded by default. A deadline beyond it is refused with
//! [`ClockFull`], as is one that finds no sleeper running
//! and no room in the silo's spawner to start one. A reminder lookout of a
//! store that outlives the silo takes an entry too.
//!
//! # Drain
//!
//! A draining silo's clock tells every grain it holds, whose state
//! [outlives the silo](crate::store::Stores::outlives_silo), that it is due.
//! Each is activated where it lives next and gives its deadline to that silo's
//! clock. Such a grain that asks the draining clock from then on is told at
//! once. The drain waits until no grain is being told, a later drain also for
//! those an earlier one left, or until its window passed. Without a window it
//! waits for as long as the clock takes no message.
//!
//! The clock goes on telling such a grain for as long as some silo may take it:
//! one with no room, one that is fenced, or one that a silent directory might
//! name. It gives the grain up only once every answer of the directory during a
//! whole response timeout named no silo that could host it, and at once without
//! a network. A silo that comes up in that time takes it. Nothing is lost with
//! it, as its state stays.
//!
//! A grain whose state ends with the silo is not told, as no other silo can
//! have it: the drain counts it at once, see
//! [`Drained::unwoken`](crate::lifecycle::Drained::unwoken).
//!
//! Tasks telling grains keep running after a window cuts the drain short. Those
//! still unanswered are lost when the silo stops. A clock that is gone cuts the
//! drain short.
//!
//! # A clock of your own
//!
//! Any pinned grain that serves [`ClockApi`] can be the clock of a silo. Host
//! it with `pin_all`, and have the drains ask it with [`local::drain_clock`] or
//! [`shared::drain_clock`]:
//!
//! ```ignore
//! local::drain_clock(&mut boot, retry);
//! let clock = local::pin_all(&mut boot, HostConfig::default(), MyClock::new(retry));
//! ```
//!
//! In [`silo!`](crate::silo!), a [`Part`](crate::part::Part) of yours does both
//! for the field `clock: clock by MyPart`. A silo with reminders whose drains
//! ask no clock [does not start](crate::lifecycle::NotStarted::UndrainedClock).
//!
//! Until a drain, the clock runs [`Wake::due`] when a deadline comes, in a task
//! of its own, and again some time after a [`Missed`], unless the grain asked
//! for another deadline or forgot its own since. As its silo drains:
//!
//! - [`Flush`]: call [`hand_over`](Flush::hand_over) within the turn, with a
//!   task for each grain held, due or not. The task tells the grain with
//!   [`Wake::tell`], again after a wait for as long as that is [`Told::Missed`]
//!   and the clock is not gone. Then it sends the clock [`Ended`], again after
//!   a wait for as long as the clock has no room for it and is not gone:
//!   without it, the drain goes on waiting for the grain.
//!   [`sleeper`](Flushed::sleeper) is what the drain waits for besides, such as
//!   the end of the tasks that slept until a deadline: end them now, as the
//!   clock keeps no deadline any more.
//! - A [`WakeAt`] with a deadline that comes after a `Flush` is told at once in
//!   the same way, unless the grain is being told or is lost already:
//!   activations that retire still ask, and nobody would keep the deadline. One
//!   without a deadline forgets the grain, as before, also a lost one.
//! - [`Ended`]: let go of the grain, or keep it as lost when it was
//!   [`Told::Lost`]. Ignore one whose [`Asking`] is not that of the entry held.
//! - [`Settle`]: keep [`told`](Settle::told) until no grain is being told, and
//!   then call it with the number of lost grains. When it returns `true`,
//!   forget those. When it returns `false`, nobody listened, and the next drain
//!   has to count them. Dropped without a call, it reports the drain as cut
//!   short.
//! - A second `Flush` hands over again the grains still being told, each with
//!   the `Asking` it had, but not the lost ones.

mod grain;
mod messages;
mod tasks;

use alloc::boxed::Box;
use core::any::Any;
use core::hash::Hasher;
use core::time::Duration;

pub use self::grain::Clock;
pub use self::messages::Asking;
pub use self::messages::ClockApi;
pub use self::messages::ClockFull;
pub use self::messages::ClockRef;
pub use self::messages::Ended;
pub use self::messages::Flush;
pub use self::messages::Flushed;
pub use self::messages::Missed;
pub use self::messages::Settle;
pub use self::messages::Sleeping;
pub use self::messages::Slots;
use self::messages::Steer;
pub use self::messages::Tick;
pub use self::messages::WakeAt;
pub(crate) use self::tasks::Posts;
pub(crate) use self::tasks::local;
pub(crate) use self::tasks::missed;
pub(crate) use self::tasks::shared;
use crate::binding::Capacity;
use crate::config::HostConfig;
pub use crate::flavor::ClockFlavor;
pub(crate) use crate::flavor::Local;
pub(crate) use crate::flavor::Shared;

/// What a clock holds for a grain: how to tell it that it is due, and what
/// tells it apart from other grains.
pub trait Wake<K: ClockFlavor>: Any {
    /// The task that tells the grain it is due. Without an answer it sends the
    /// clock `Missed`, again after each `retry` until taken.
    fn due(&self, retry: Duration) -> K::Boxed<()>;

    /// The task that tells the grain at a drain and waits until it answered,
    /// no silo can host it, or that is in doubt. A grain whose state ends with
    /// the silo is not told, but [lost](Told::Lost) at once. It sends the clock
    /// nothing.
    fn tell(&self) -> K::Boxed<Told>;

    /// Another [`Wake`] of the same grain.
    fn another(&self) -> Box<K::Wake>;

    /// Feed what tells the grain apart into `state`.
    fn hash_into(&self, state: &mut dyn Hasher);

    /// Whether `other` wakes the same grain.
    fn same(&self, other: &dyn Any) -> bool;

    /// This, as [`Any`], for [`same`](Self::same).
    fn as_any(&self) -> &dyn Any;
}

/// How telling a grain that it is due went, during a drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Told {
    /// The grain answered.
    Answered,
    /// No answer, but some silo may still take it, or that is in doubt.
    Missed,
    /// No silo can host the grain: every directory answer during a response
    /// timeout named none, or there is no network. Its state outlives this
    /// silo, so nothing is lost.
    Nowhere,
    /// It was not told, as its state
    /// [ends with this silo](crate::store::Stores::outlives_silo).
    Lost,
}

/// Settings of a silo's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ClockConfig {
    /// Most grains the clock holds an entry for. A grain keeps its entry from
    /// its first deadline until it forgets it, also while being told. Each
    /// reminder lookout of a durable store keeps one too. Default unbounded.
    #[builder(default = Capacity::Unbounded)]
    pub entries: Capacity,
    /// Wait before telling a grain again that did not answer. Also the wait
    /// before the sleeper or a task retries when the clock's mailbox had no
    /// room for a whole response timeout, so a wake-up or a drain ends up to
    /// that much later each time. Default 1 s.
    #[builder(default = Duration::from_secs(1))]
    pub retry: Duration,
    /// Host of the clock.
    #[builder(default = HostConfig::builder().build())]
    pub host: HostConfig,
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}
