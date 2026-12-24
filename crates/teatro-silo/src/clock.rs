//! The clock of a silo: one pinned grain that wakes the grains asking it
//! when their deadline comes, and the only thing on the silo that sleeps
//! for them.
//!
//! A draining clock hands its grains over: see [`Clock`].

mod grain;
mod messages;
mod tasks;

use alloc::boxed::Box;
use core::any::Any;
use core::hash::Hasher;
use core::time::Duration;

pub use self::grain::Clock;
#[doc(hidden)]
pub use self::messages::Asking;
pub use self::messages::ClockApi;
#[doc(hidden)]
pub use self::messages::ClockFull;
#[doc(hidden)]
pub use self::messages::Ended;
pub use self::messages::Flush;
pub use self::messages::Flushed;
pub use self::messages::Missed;
#[doc(hidden)]
pub use self::messages::Settle;
pub use self::messages::Sleeping;
pub use self::messages::Slots;
use self::messages::Steer;
#[doc(hidden)]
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

/// What a [`Clock`] holds for one grain it wakes: how to tell that grain it
/// is due, and what tells it apart from every other grain the clock wakes,
/// of whatever interface.
///
/// `K` is the clock's flavor: [`Local`] on silos running local grains,
/// [`Shared`] on silos running `Send` grains.
pub trait Wake<K: ClockFlavor>: Any {
    /// The task telling the grain it is due, and waiting until the grain
    /// answered. When the grain did not answer, because the message was
    /// given up or refused, or no answer came within the response timeout,
    /// the task sends the clock [`Missed`] with a [`Wake`] of the same
    /// grain, again after each `retry` until the clock took it, so that the
    /// clock tells the grain again. The clock drops the task as it ends.
    fn due(&self, retry: Duration) -> K::Boxed<()>;

    /// The task telling the grain, as its silo drains, that it is due once
    /// some silo hosts it, and waiting until the grain answered, or no silo
    /// can host it, or that is in doubt. A grain whose state ends with the silo
    /// is not told, but [lost](Told::Lost) at once. It sends the clock nothing.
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

/// How telling a grain that it is due went, while its clock's silo drains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Told {
    /// The grain answered.
    Answered,
    /// It did not, but some silo may still take it, or whether one may is in
    /// doubt, as when the directory did not answer once.
    Missed,
    /// Every answer of the directory during a whole response timeout named no
    /// silo that could host it; or the silo has no network, and so no other
    /// to host the grain. Its state outlives the silo, so nothing is lost.
    Nowhere,
    /// It was not told, as its state
    /// [ends with this silo](crate::Stores::outlives_silo): no other silo can
    /// have it.
    Lost,
}

/// Settings of a silo's [`Clock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ClockConfig {
    /// How many grains the clock holds an entry for at once. A grain keeps
    /// its entry from its first [`WakeAt`] until it forgets it, also while
    /// it is being told it is due; one more is refused with [`ClockFull`], as
    /// is any whose deadline finds no sleeper running and no room in the
    /// silo's spawner to start one.
    /// The [`Lookout`](crate::Lookout) of each type of reminder whose store
    /// outlives the silo keeps one too, from when the silo starts.
    #[builder(default = Capacity::Unbounded)]
    pub entries: Capacity,
    /// How long after a grain did not answer that it was told it is due the
    /// clock tells it again, for as long as the grain neither asks for a
    /// deadline nor forgets its entry. A grain is told again only when it
    /// did not answer, so it is told once more than it needed only when it
    /// took the message but its answer was lost or came after the response
    /// timeout: at most once per `retry` while that lasts.
    ///
    /// Also how long the clock's sleeper waits before it asks again what is
    /// due, and a task telling a grain before it says again that the grain did
    /// not answer, when the clock's mailbox had no room for that during a
    /// whole response timeout. A grain is then told that it is due up to that
    /// much later still, unless the clock wakes the sleeper before. A drain
    /// waits as long before it sends the clock again what had no room, so it
    /// ends up to that much later each time one had none.
    #[builder(default = Duration::from_secs(1))]
    pub retry: Duration,
    /// Settings of the clock's host.
    #[builder(default = HostConfig::builder().build())]
    pub host: HostConfig,
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}
