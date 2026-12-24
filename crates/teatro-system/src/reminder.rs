//! Reminders: requests delivered to a grain later, once or periodically.

use core::future::Future;
use core::time::Duration;

use teatro_core::Activation;
use teatro_core::CallError;
use teatro_core::GrainInterface;
use teatro_core::Interfaces;
use teatro_core::LocalOnSilo;
use teatro_core::Message;
use teatro_core::OnSilo;
use teatro_core::runtime::Decodes;
use teatro_core::runtime::Embed;
use teatro_core::runtime::Pick;
use xxhash_rust::const_xxh64::xxh64;

pub use crate::set_reminder::SetReminderApi;
pub use crate::set_reminder::Start;
pub use crate::set_reminder::Stop;

/// The name of a reminder, unique per grain: a 64-bit hash of its text,
/// computed at compile time, so it is fixed-size and can be stored and read
/// back after a restart.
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
    SetReminderApi<<G as teatro_core::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// The reminder start of grain `G`.
type StartOf<G> = Start<<G as teatro_core::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// Capability: remind the running grain of messages of grain `G`'s own
/// interfaces, including those of interfaces only `G` implements, which no
/// other grain can send, and forget such reminders.
///
/// A reminder is kept by the [`SetReminderApi`] grains of the silo, over the
/// store it chose for them. **Whether reminders are durable is that choice**:
/// with a store of the silo's own, such as a memory store, its reminders end
/// with it when it drains, is fenced, crashes or stops, and nothing sets them
/// again until the grain does. A store that outlives the silo keeps them;
/// see [`SetReminderApi`] for what a silo keeps and who finds it.
///
/// The message of a one-shot reminder is sent until a turn of the grain
/// handled it, the silo's limit of attempts, if it sets one, is reached, or
/// the message expired. That of a periodic reminder that was lost, or whose
/// turn failed, is not sent again: the next period's is. A grain may see a
/// message twice. Deliveries that come due while nobody can make them may
/// collapse into a single late one.
///
/// A message with a [`Message::TTL`] expires that long after its reminder was
/// due, however often it was sent since, and no turn takes it after that, but
/// for what [`Message::TTL`] says of time in transit and for silos whose clocks
/// disagree. A one-shot reminder is then given up, and its silo reports it like
/// one that reached its limit of attempts; while a delivery is on its way, only
/// once it is known not to have been handled. A periodic reminder skips that
/// period and goes on with the next, which nobody is told of. Missed deliveries
/// that collapse into one count from the latest of them. A message without a
/// TTL is delivered however late.
///
/// In a store that outlives the silo, these times are read on the wall clock
/// of the silo that holds the reminder. One whose clock is ahead delivers early
/// by that much; if it is ahead by the TTL or more, it finds a one-shot expired
/// that is not due yet, and gives it up. One whose clock is behind may deliver
/// an expired message, late by as much as it is behind. A reminder of a crashed
/// silo waits until another silo looks for it, so one with a shorter TTL than
/// that takes is given up instead of delivered late.
///
/// A reminder may run on another silo than the grain and reach it there, so
/// its message must be decoded from frames: a private message only if
/// `#[message(name)]` names it, and never a `#[silo_only]` one, refused at
/// compile time since the interface does not [`Decodes`] it. A silo without
/// a network delivers it as it is.
///
/// Every context that reaches the reminders of `G`'s mailbox has it.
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
    /// effect later (see [`Stop`]).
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
    /// being set when this is called, one way or without waiting for its
    /// reply, may be kept after it: see [`Stop`].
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
    /// effect later (see [`Stop`]).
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
    /// being set when this is called, one way or without waiting for its
    /// reply, may be kept after it: see [`Stop`].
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
