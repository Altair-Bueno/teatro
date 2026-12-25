//! Reminders: a message delivered to a grain later, once or periodically.
//!
//! A reminder belongs to a grain and has a name ([`ReminderName`]). It does
//! not live in the activation: the grain may retire, and the reminder
//! activates it again. A [`Schedule`] says when it fires. What fires is one
//! of the grain's own messages.
//!
//! # Setting a reminder
//!
//! Derive `Interfaces` for the grain, with a bare `#[interfaces]` if it has
//! one interface. Bound the context of a handler by
//! [`LocalSetReminder<Self>`], then call
//! [`remind`](LocalSetReminder::remind) and
//! [`forget`](LocalSetReminder::forget) on it. The message arrives in an
//! ordinary handler. Setting a name again replaces that reminder; for a grain
//! that moved, see [where they are kept](#where-they-are-kept).
//!
//! ```
//! use core::time::Duration;
//!
//! use teatro::{Interfaces, LocalDispatch};
//! use teatro::grain::{Grain, LocalHandle, Virtual};
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::reminder::{LocalSetReminder, ReminderName, Schedule};
//!
//! const WATERING: ReminderName = ReminderName::new("watering");
//!
//! #[interface(name = "doc.pot", version = 1, key = u8, placement = Anywhere)]
//! pub trait PotApi {
//!     fn plant();
//!     fn harvest();
//!     fn water();
//! }
//!
//! #[derive(Default, LocalDispatch, Interfaces)]
//! #[interfaces]
//! pub struct Pot {
//!     watered: u32,
//! }
//!
//! impl Grain for Pot {
//!     type Interface = PotApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Pot {}
//!
//! impl<C: LocalSetReminder<Self>> LocalHandle<Plant, C> for Pot {
//!     async fn handle(&mut self, _: Plant, cx: &mut C) -> Result<(), NoReply> {
//!         let hourly = Schedule::every(Duration::from_hours(1));
//!         cx.remind(WATERING, hourly, Water).await?;
//!         Ok(())
//!     }
//! }
//!
//! impl<C: LocalSetReminder<Self>> LocalHandle<Harvest, C> for Pot {
//!     async fn handle(&mut self, _: Harvest, cx: &mut C) -> Result<(), NoReply> {
//!         cx.forget(WATERING).await?;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> LocalHandle<Water, C> for Pot {
//!     async fn handle(&mut self, _: Water, _: &mut C) -> Result<(), NoReply> {
//!         self.watered += 1;
//!         Ok(())
//!     }
//! }
//! ```
//!
//! Only an `Ok` answer to `remind` means the reminder is kept, and that it
//! comes before your later calls about it.
//!
//! # Several threads
//!
//! A grain with `Send` futures bounds its context by [`SetReminder<Self>`]
//! instead, and derives `Dispatch` and implements `Handle`. The methods are
//! the same.
//!
//! ```
//! # use core::time::Duration;
//! # use teatro::Dispatch;
//! # use teatro::grain::{Grain, Handle};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::reminder::{ReminderName, Schedule};
//! use teatro::system::reminder::SetReminder;
//!
//! # #[teatro::interface(name = "doc.pot", version = 1, key = u8, placement = Anywhere)]
//! # pub trait PotApi {
//! #     fn plant();
//! #     fn water();
//! # }
//! # #[derive(Default, Dispatch, teatro::Interfaces)]
//! # #[interfaces]
//! # pub struct Pot;
//! # impl Grain for Pot {
//! #     type Interface = PotApi;
//! #     type Error = NoReply;
//! # }
//! # impl<C: Send> Handle<Water, C> for Pot {
//! #     async fn handle(&mut self, _: Water, _: &mut C) -> Result<(), NoReply> {
//! #         Ok(())
//! #     }
//! # }
//! impl<C: SetReminder<Self>> Handle<Plant, C> for Pot {
//!     async fn handle(&mut self, _: Plant, cx: &mut C) -> Result<(), NoReply> {
//!         let soon = Schedule::once(Duration::from_secs(5));
//!         cx.remind(ReminderName::new("first"), soon, Water).await?;
//!         Ok(())
//!     }
//! }
//! ```
//!
//! # Stopping
//!
//! [`forget`](LocalSetReminder::forget) does not catch everything:
//!
//! - A delivery already on its way may still arrive.
//! - A `remind` still on its way may take effect after it, so the reminder runs
//!   on. This happens to one sent one way, or without waiting for its reply.
//!   Wait for its `Ok`, then forget.
//! - A `remind` or `forget` that got no reply may still take effect later, even
//!   some response timeouts later and after later calls answered `Ok`. A
//!   `forget` answered `Ok` does not settle such a `remind`: if the reminder
//!   still fires, forget it again.
//! - With a store of each silo's own, a `forget` from a grain that has moved
//!   may miss a reminder kept on its old silo, which then runs on.
//!
//! # Delivery
//!
//! A message arrives as a one-way message, where the grain is. If no silo
//! holds the grain, it is activated where the directory places it.
//!
//! - A one-shot reminder is sent again until a turn of the grain handled it,
//!   until the silo's limit of attempts, if it sets one, is reached, or until
//!   the message expired.
//! - A periodic reminder that was lost, or whose turn failed, is not sent
//!   again: the next period's is.
//! - A grain may see a message twice.
//! - Deliveries that come due while nobody can make them may collapse into a
//!   single late one.
//! - While no silo can hold the grain, each firing fails to leave and is tried
//!   again.
//!
//! # Where they are kept
//!
//! The [`SetReminderApi`] grain of each silo hands every `remind` and `forget`
//! to the reminder grain of the target grain: a stored virtual grain, placed
//! wherever the directory says, first on the silo that asks. So, while it is
//! active or the silos share its store, a grain that moved to another silo
//! replaces or stops the same reminder. A `remind` is answered `Ok` once the
//! reminder is kept, whether or not a silo can hold the target grain.
//!
//! # When the silo is down
//!
//! **Whether reminders are durable is the choice of store** the silo makes
//! for them.
//!
//! - With a store of the silo's own, such as a memory store, its reminders end
//!   when it drains, is fenced, crashes or stops. Nothing sets them again until
//!   the grain does.
//! - A store that outlives the silo keeps them, with deadlines in time since
//!   the Unix epoch. After a crash or a restart, a silo that looks through the
//!   store finds them, and they fire late rather than never, unless their
//!   message expired meanwhile. With `teatro-silo`, how often it looks is
//!   `ScanConfig::every`, five minutes by default, after the claims of the
//!   crashed silo lapsed.
//!
//! # Timing
//!
//! A reminder fires once it is due, not at an exact instant: the delivery
//! waits in the grain's mailbox like any message.
//!
//! A message with a [`Message::TTL`] expires that long after its reminder was
//! due, however often it was sent since, and no turn takes it after that, but
//! for what [`Message::TTL`] says of time in transit and of silos whose clocks
//! disagree. A one-shot reminder is then given up, and its silo reports it
//! like one that reached its limit of attempts. While a delivery is on its
//! way, that happens only once it is known not to have been handled. A
//! periodic reminder skips that period and goes on with the next, which nobody
//! is told of. Missed deliveries that collapse into one count from the latest
//! of them. A message without a TTL is delivered however late.
//!
//! In a store that outlives the silo, these times are read on the wall clock
//! of the silo that holds the reminder:
//!
//! - A clock ahead delivers early by that much. Ahead by the TTL or more, it
//!   finds a one-shot expired that is not due yet, and gives it up.
//! - A clock behind may deliver an expired message, late by as much as it is
//!   behind.
//! - A reminder of a crashed silo waits until another silo looks for it, so one
//!   with a shorter TTL than that takes is given up instead of delivered late.
//!
//! # Hosting
//!
//! The silo must host reminders for a grain's bound to be met: with
//! `teatro-silo`, through `host_reminders`.
//!
//! A reminder may run on another silo than the grain, so its message must be
//! decodable from frames. A private message is only if `#[message(name)]`
//! names it, and a `#[silo_only]` one never is: it is refused at compile time,
//! since the interface does not [`Decodes`] it. A silo without a network
//! delivers it as it is, and one with a network keeps in a store that outlives
//! it only messages its codec encodes.

use core::future::Future;
use core::time::Duration;

use teatro_core::grain::Activation;
use teatro_core::grain::GrainInterface;
use teatro_core::grain::Interfaces;
use teatro_core::grain::Message;
use teatro_core::messaging::CallError;
use teatro_core::placement::LocalOnSilo;
use teatro_core::placement::OnSilo;
use teatro_core::runtime::Decodes;
use teatro_core::runtime::Embed;
use teatro_core::runtime::Pick;
use xxhash_rust::const_xxh64::xxh64;

pub use crate::set_reminder::SetReminderApi;
pub use crate::set_reminder::SetReminderRef;
pub use crate::set_reminder::Start;
pub use crate::set_reminder::Stop;

/// The name of a reminder, unique per grain: a 64-bit hash of its text,
/// computed at compile time.
///
/// Its fixed size lets it be stored and read back after a restart. See
/// [the module](crate::reminder#setting-a-reminder).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct ReminderName(u64);

impl ReminderName {
    /// The reminder called `name`.
    #[must_use]
    pub const fn new(name: &str) -> Self {
        Self(xxh64(name.as_bytes(), 0))
    }

    /// The raw hash, as stored.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for ReminderName {
    fn from(hash: u64) -> Self {
        Self(hash)
    }
}

/// When a reminder fires.
///
/// ```
/// use core::time::Duration;
/// use teatro::system::reminder::Schedule;
///
/// let second = Duration::from_secs(1);
/// let hour = Duration::from_hours(1);
/// let once = Schedule::once(hour);
/// let hourly = Schedule::every(hour).starting_after(second);
/// assert_eq!((once.period, hourly.due), (None, second));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Schedule {
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries; `None` delivers once.
    pub period: Option<Duration>,
}

impl Schedule {
    /// Once, after `due`.
    #[must_use]
    pub const fn once(due: Duration) -> Self {
        Self { due, period: None }
    }

    /// Again and again, `period` apart, the first time one period from now.
    #[must_use]
    pub const fn every(period: Duration) -> Self {
        Self {
            due: period,
            period: Some(period),
        }
    }

    /// The same schedule with the first delivery after `due` instead.
    #[must_use]
    pub const fn starting_after(self, due: Duration) -> Self {
        Self { due, ..self }
    }
}

/// The `SetReminderApi` of grain `G`, which holds its own
/// mailbox.
type RemindersOf<G> =
    SetReminderApi<<G as teatro_core::grain::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// The reminder start of grain `G`.
type StartOf<G> = Start<<G as teatro_core::grain::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// Capability: remind the running grain of messages of grain `G`'s own
/// interfaces, and forget such reminders.
///
/// That includes messages of interfaces only `G` implements, which no other
/// grain can send. Every context that reaches the reminders of `G`'s mailbox
/// has it. [`SetReminder`] is the same for `Send` futures. See
/// [setting a reminder](crate::reminder#setting-a-reminder).
pub trait LocalSetReminder<G: Interfaces>:
    Activation<Interface = G::Interface>
    + LocalOnSilo<RemindersOf<G>, StartOf<G>>
    + LocalOnSilo<RemindersOf<G>, Stop>
{
    /// Deliver `msg` to this grain on `schedule`, replacing any reminder of
    /// this grain with the same name.
    ///
    /// Only an `Ok` answer means the reminder is kept, and that it comes
    /// before later calls about it: one that got no reply may still take
    /// effect later (see [stopping](crate::reminder#stopping)).
    fn remind<M, N>(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), CallError>>
    where
        M: Message,
        G::Implements: Pick<M, N, Interface: Decodes<M>>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        let reminder = (self.id().clone(), name);
        let start = StartOf::<G>::new(schedule, G::mail(msg)).with_ttl(M::TTL);
        async move { LocalOnSilo::<RemindersOf<G>, _>::call_on_silo(self, &reminder, start).await }
    }

    /// Forget the reminder of this grain called `name`, if there is one.
    ///
    /// A delivery already on its way may still arrive, and a reminder still
    /// being set may be kept after it: see
    /// [stopping](crate::reminder#stopping).
    fn forget(&mut self, name: ReminderName) -> impl Future<Output = Result<(), CallError>> {
        let reminder = (self.id().clone(), name);
        async move { LocalOnSilo::<RemindersOf<G>, _>::call_on_silo(self, &reminder, Stop).await }
    }
}

impl<G, C> LocalSetReminder<G> for C
where
    G: Interfaces,
    C: Activation<Interface = G::Interface>
        + LocalOnSilo<RemindersOf<G>, StartOf<G>>
        + LocalOnSilo<RemindersOf<G>, Stop>,
{
}

/// [`LocalSetReminder`] for work-stealing executors.
///
/// See [several threads](crate::reminder#several-threads).
pub trait SetReminder<G: Interfaces<Mailbox: Send, Interface: GrainInterface<Key: Send>>>:
    Activation<Interface = G::Interface>
    + OnSilo<RemindersOf<G>, StartOf<G>>
    + OnSilo<RemindersOf<G>, Stop>
    + Send
{
    /// Deliver `msg` to this grain on `schedule`, replacing any reminder of
    /// this grain with the same name.
    ///
    /// Only an `Ok` answer means the reminder is kept, and that it comes
    /// before later calls about it: one that got no reply may still take
    /// effect later (see [stopping](crate::reminder#stopping)).
    fn remind<M, N>(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), CallError>> + Send
    where
        M: Message,
        G::Implements: Pick<M, N, Interface: Decodes<M>>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        let reminder = (self.id().clone(), name);
        let start = StartOf::<G>::new(schedule, G::mail(msg)).with_ttl(M::TTL);
        async move { OnSilo::<RemindersOf<G>, _>::call_on_silo(self, &reminder, start).await }
    }

    /// Forget the reminder of this grain called `name`, if there is one.
    ///
    /// A delivery already on its way may still arrive, and a reminder still
    /// being set may be kept after it: see
    /// [stopping](crate::reminder#stopping).
    fn forget(&mut self, name: ReminderName) -> impl Future<Output = Result<(), CallError>> + Send {
        let reminder = (self.id().clone(), name);
        async move { OnSilo::<RemindersOf<G>, _>::call_on_silo(self, &reminder, Stop).await }
    }
}

impl<G, C> SetReminder<G> for C
where
    G: Interfaces<Mailbox: Send, Interface: GrainInterface<Key: Send>>,
    C: Activation<Interface = G::Interface>
        + OnSilo<RemindersOf<G>, StartOf<G>>
        + OnSilo<RemindersOf<G>, Stop>
        + Send,
{
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use super::ReminderName;
    use super::Schedule;

    /// Names are stored with their reminders: changing how they are hashed
    /// orphans every reminder registered before the change.
    #[test]
    fn reminder_names_are_stable_across_releases() {
        const WAKE: ReminderName = ReminderName::new("wake");
        assert_eq!(WAKE.get(), 3_232_808_315_644_247_772);
    }

    #[test]
    fn schedules_say_when_to_deliver_first_and_then() {
        const SECOND: Duration = Duration::from_secs(1);
        const HOUR: Duration = Duration::from_hours(1);
        let once = Schedule::once(HOUR);
        assert_eq!((once.due, once.period), (HOUR, None));
        let every = Schedule::every(HOUR);
        assert_eq!((every.due, every.period), (HOUR, Some(HOUR)));
        let soon = every.starting_after(SECOND);
        assert_eq!((soon.due, soon.period), (SECOND, Some(HOUR)));
    }
}
