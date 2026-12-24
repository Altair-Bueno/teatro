//! Reminders of grains, made of ordinary grains.
//!
//! - [`ReminderFront`] serves [`SetReminderApi`] on every silo: grains start
//!   and stop their reminders through it, and it hands each start or stop to
//!   the reminder grain of the target grain.
//! - [`Reminders`] is the stored virtual grain behind [`RemindersApi`], one per
//!   target grain, placed wherever the directory says: its state is the table
//!   of every reminder of its grain, whichever silo started it.
//! - The silo's [`Clock`](crate::Clock) tells a reminder grain with [`Due`]
//!   when its earliest reminder is due, and the reminder grain then fires what
//!   is due: it sends each firing to its grain as a one-way message whose
//!   outcome comes back to the reminder grain as a message of its own,
//!   [`Fired`].

use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;
use teatro::system::Schedule;
#[cfg(doc)]
use teatro::system::SetReminderApi;

#[cfg(doc)]
use crate::binding::Silo;
use crate::config::FiringConfig;
use crate::config::Pacing;
#[cfg(doc)]
use crate::host::Host;

/// Hands `$stamp` the parameters of each flavor, once for `local` and once
/// for `shared`: the children of this module stamp out their flavors with it.
macro_rules! each_flavor {
    ($stamp:ident) => {
        $stamp!(
            local,
            LocalHandle,
            LocalQuery,
            crate::binding::LocalTask,
            crate::clock::Local,
            request_local,
            send_local,
            [],
            [],
            [],
            [],
            SpawnLocal,
            []
        );

        $stamp!(
            shared,
            Handle,
            Query,
            crate::binding::SendTask,
            crate::clock::Shared,
            request,
            send_shared,
            [+ Send],
            [
                S: crate::SharedRoute<ClockApi<crate::clock::Shared>>,
                J::Key: Send + Sync,
                <S::Binding as crate::binding::Binding>::Sleep: Send,
                <S::Binding as crate::binding::Binding>::Channels: crate::binding::SendChannels,
                crate::host::Envelope<J, S, crate::host::Mail<J, S>>: Send,
                crate::host::Envelope<crate::ActivatorApi<J, S, crate::host::Mail<J, S>>, S>: Send,
                crate::host::Mailbox<J, S, crate::host::Mail<J, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<J, S, crate::host::Mail<J, S>>, S>: Send,
                crate::host::Resolution<J, S, crate::host::Mail<J, S>>: Send,
                crate::host::Resolver<J, S, crate::host::Mail<J, S>>: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
                crate::host::Envelope<crate::CallsApi<S>, S>: Send,
                crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                crate::host::Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
            ],
            [
                S: Sync,
                I::Key: Send + Sync,
                Q: Send + Sync,
                Implemented<I, S>: Send,
                <S::Binding as crate::binding::Binding>::Sleep: Send,
                <S::Binding as crate::binding::Binding>::Channels: crate::binding::SendChannels,
                crate::host::Envelope<I, S, crate::host::Mail<I, S>>: Send,
                crate::host::Envelope<crate::ActivatorApi<I, S, crate::host::Mail<I, S>>, S>: Send,
                crate::host::Mailbox<I, S, crate::host::Mail<I, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<I, S, crate::host::Mail<I, S>>, S>: Send,
                crate::host::Resolution<I, S, crate::host::Mail<I, S>>: Send,
                crate::host::Resolver<I, S, crate::host::Mail<I, S>>: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
                crate::host::Envelope<crate::CallsApi<S>, S>: Send,
                crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                crate::host::Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                crate::host::Envelope<ClockApi<crate::clock::Shared>, S>: Send,
                crate::host::Envelope<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
                crate::host::Envelope<crate::ActivatorApi<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>, S>: Send,
                crate::host::Mailbox<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>, S>: Send,
                crate::host::Resolution<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
                crate::host::Resolver<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
                crate::host::Mailbox<ClockApi<crate::clock::Shared>, S>: Send,
                crate::host::Envelope<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::Envelope<crate::ActivatorApi<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>, S>: Send,
                crate::host::Mailbox<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>, S>: Send,
                crate::host::Resolution<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::Resolver<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
            ],
            [
                S: Sync,
                I::Key: Send + Sync,
                Q: Send,
                <S::Binding as crate::binding::Binding>::Sleep: Send,
                <S::Binding as crate::binding::Binding>::Channels: crate::binding::SendChannels,
                crate::host::Envelope<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::Envelope<crate::ActivatorApi<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>, S>: Send,
                crate::host::Mailbox<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>, S>: Send,
                crate::host::Resolution<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::Resolver<RemindersApi<I, Q>, S, crate::host::Mail<RemindersApi<I, Q>, S>>: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
                crate::host::Envelope<crate::CallsApi<S>, S>: Send,
                crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                crate::host::Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
            ],
            Spawn,
            [S: crate::flavor::SharedRoute<LookoutApi<I, Q>>,]
        );
    };
}

/// What the lists of `each_flavor` name, for the flavor modules of the
/// children.
mod prelude {
    pub(super) use teatro::GrainInterface;
    pub(super) use teatro::system::SetReminderApi;

    pub(super) use super::Delivery;
    pub(super) use super::RemindersApi;
    pub(super) use crate::binding::Route;
    pub(super) use crate::binding::Silo;
    pub(super) use crate::clock::ClockApi;
    pub(super) use crate::host::Implemented;
    pub(super) use crate::lookout::LookoutApi;
}

/// A [`Reminders`] grain as a store that encodes its grains keeps it: the
/// reminders of its table by name, so that the same table has the same bytes,
/// and the last number it gave. Neither is what the activation told the
/// clock kept, nor a periodic reminder's firing on its way, as its
/// [`Clone`] forgets them too.
#[cfg(feature = "serde")]
mod encoding;
mod firing;
mod front;
mod handles;
mod instant;
mod messages;
#[cfg(test)]
mod model;
mod table;
#[cfg(test)]
mod tests;
mod waking;

pub(crate) use firing::table_now;
pub(crate) use firing::undated;
pub use front::ReminderFront;
pub use front::ReminderHosts;
pub(crate) use instant::TableTime;
pub use messages::Arm;
pub use messages::ArmEncoded;
pub use messages::Delivery;
pub use messages::Disarm;
pub use messages::Due;
pub use messages::Fired;
pub use messages::Firing;
pub use messages::NotArmed;
pub use messages::RemindersApi;
pub(crate) use messages::is_due;
pub(crate) use messages::is_fired;

pub(crate) mod local {
    pub use super::front::local::host_reminders;
}

pub(crate) mod shared {
    pub use super::front::shared::host_reminders;
}

/// What a reminder delivers: the request as its silo started it, or the
/// message it crossed as, decoded again for each delivery.
#[derive(Clone)]
enum Request<Q> {
    Typed(Q),
    Encoded(Fingerprint, Vec<u8>),
}

/// A firing on its way to the grain: its number, and until when the
/// reminder grain waits to hear whether it was delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
struct Flight {
    firing: u64,
    until: TableTime,
}

/// One reminder of a reminder grain's table.
#[derive(Clone)]
struct Entry<Q> {
    /// When it is next due; `None` when that is too far away to represent,
    /// and it never fires. A one-shot whose firing was not delivered is due
    /// again when it is to be delivered again.
    due: Option<TableTime>,
    /// When what the reminder delivers expires: `ttl` after a one-shot was due
    /// by its schedule, however often it was sent since, or after the period
    /// that a periodic reminder's last firing stands for. `None` when it never
    /// does.
    expires: Option<TableTime>,
    ttl: Option<Duration>,
    period: Option<Duration>,
    pacing: Pacing,
    firings: FiringConfig,
    request: Request<Q>,
    /// When a periodic reminder's firing that could not leave is delivered
    /// again, unless the next one is due first.
    again: Option<TableTime>,
    /// The number the reminder grain gave the start that set this reminder:
    /// firings of any other start belong to a reminder this one replaced.
    armed: u64,
    /// The firing on its way. A one-shot's is kept with the table, so that
    /// a reminder grain that retires while it waits for it neither sends it
    /// again at once nor forgets its attempts; a periodic reminder's only by
    /// the activation that sent it, so that a copy never holds a periodic
    /// reminder back.
    flight: Option<Flight>,
    /// When this activation counted the firing on its way, if it did not send
    /// it yet: the turn that counts a firing saves the count, and the next one
    /// sends it. A copy forgets it, so that whoever loads the count takes the
    /// firing as one that may have been sent.
    counted: Option<TableTime>,
    /// How many times the reminder was fired since a firing of it was last
    /// delivered.
    attempts: usize,
    /// Whether a firing of the reminder may have run, as far as is known.
    ran: bool,
    /// How many of a one-shot's firings in a row were lost, or taken by a
    /// turn that failed. Those that could not leave do not count. One
    /// delivered ends the reminder, so nothing starts this over.
    failures: u32,
}

/// When and how a reminder delivers its message, and until when: the fields of
/// [`Arm`] between its name and its request.
type Timing = (Schedule, Option<Duration>, Pacing, FiringConfig);

/// Which reminder of a [`Table`] the reminder grain is to look at first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Earliest {
    /// Not known until the table is scanned.
    #[default]
    Unknown,
    /// The reminder with the earliest [`wake`](Entry::wake), and that wake;
    /// `None` when none has one.
    Known(Option<(ReminderName, TableTime)>),
}

/// The reminders of a reminder grain by name, and which of them it is to look
/// at first, kept as they change: the table is scanned for it only once
/// that reminder is gone or wakes later, or every reminder changed.
#[derive_where(Default)]
struct Table<Q> {
    entries: HashMap<ReminderName, Entry<Q>>,
    earliest: Earliest,
}

/// What this activation of a reminder grain last told the silo's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Told {
    /// Nothing yet: the clock may hold any deadline for the grain, or none.
    #[default]
    Unknown,
    /// The clock holds no entry for the grain.
    Nothing,
    /// The clock wakes the grain at this deadline.
    At(TableTime),
}

/// The grain behind [`RemindersApi`]: the reminders of one grain of interface
/// `I`, as a table from each reminder's name to when it is next due, how it
/// repeats and the request it delivers. It is an ordinary stored virtual
/// grain, saved by the store its host was given before it answers a turn
/// that starts, stops or ends a reminder, or counts a firing of a one-shot that
/// has a [limit](FiringConfig::attempts) or whose message
/// [expires](teatro::Message::TTL). Any other firing only moves its reminder to
/// the next deadline, or notes the one-shot's firing on its way, and defers its
/// save as the host allows, so that the table is saved once as the grain
/// retires, drains or is fenced, or within the host's `defer_for`. With a
/// durable store, a crash before that save loses it, and after the reload the
/// firings made since the last save repeat once, collapsed into one late
/// firing: periodic reminders are at least once.
///
/// A start defers its save in the same way when the store of the silo that
/// hosts the reminder grain does not outlive that silo, as
/// [`Host::store_outlives_silo`] tells, since saving it first would not
/// protect it from the end of the silo, a panic of any grain included. While
/// the silo lives, one thing loses the reminders started since the last save,
/// although their starts were answered: a save the store refuses or does not
/// answer, be it that of a later start, stop or firing, which ends the
/// activation. A reminder started again since the last save falls back to
/// the one it replaced. A stop, and the end of a one-shot reminder, are always
/// saved at once, so that no reminder that was stopped or fired comes back.
///
/// It tells the silo's [`Clock`](crate::Clock) its earliest deadline, and
/// only that: the clock wakes it with [`Due`], which activates it again if
/// it retired meanwhile, and it then fires each reminder that is due. Periodic
/// deliveries are spaced as each reminder's [`Pacing`] says. Requests are
/// cloned for each delivery, or decoded again when they are kept encoded.
///
/// A firing is an event in its grain's mailbox, not a call the reminder
/// grain makes: the turn that fires sends it one way, into the mailbox of
/// the grain when it lives on this silo, or encoded through the silo's
/// ingress to the silo that holds it, with where its outcome goes, as
/// [`CallInto`](teatro::CallInto) does; once a turn of the grain handled it,
/// or failed, or the firing was lost on its way, that comes back to the
/// reminder grain as [`Fired`], a message like any other. It asks for no
/// reply, which is dropped where the turn ran, whatever its size. The reminder
/// grain waits neither for its grain nor for room in its mailbox, so it takes a
/// stop, or a start from the grain's own turn, while a firing is on its
/// way. Its reminders' settings, their [`FiringConfig`], decide the rest:
///
/// - A one-shot reminder stays in the table until its firing was delivered,
///   that is until a turn of its grain handled it. One that could not leave, as
///   when its grain's mailbox had no room for it, is delivered again after
///   `retry_every`. One that was lost, or whose turn failed, is too, and after
///   twice as long each further time, up to `retry_max`. There is no limit to
///   how often unless `attempts` sets one or the message
///   [expires](teatro::Message::TTL); past either, the reminder is dropped and
///   the silo [hears](Silo::undelivered) of the firing: as
///   [refused](crate::Loss::Refused) if none of its firings can have run, and
///   as [lost](crate::Loss::Lost) otherwise. A firing whose outcome did not
///   come within `ack_wait`, or of which nobody could tell whether it ran,
///   counts as lost once that time passed, and may still run, so a firing may
///   arrive more than once: firings are at least once. In a store that outlives
///   the silo, a firing of a one-shot with a limit or a message that expires is
///   counted and saved before it leaves, in a turn of its own, so that not even
///   a firing that ends the silo goes uncounted, nor is told as refused.
///   Whoever loads such a count takes the firing as one that may still run,
///   also when it never left because the silo ended or drained right then.
/// - A reminder given up is told of before the table is saved without it, as
///   telling after the save could lose the report. If the store refuses that
///   save, or the silo crashes right then, the reminder is still in the store,
///   and whoever loads it gives it up and tells of it again.
/// - A firing holds no place in line for a full mailbox, as it could not be
///   taken back from there, and a stop must win over it. A grain on the
///   reminder grain's silo whose mailbox is full whenever the reminder grain
///   looks for room may so wait long for a firing, which is not dropped for
///   that unless `attempts` sets a limit or its message expires. A grain on
///   another silo is only heard to have not handled the firing, so one with no
///   room for it there until the response timeout counts as lost.
/// - A periodic reminder moves on to its next deadline as it fires, and sends
///   no firing while one is on its way, so firings for a grain that cannot take
///   them do not pile up: once it can, it takes one, then the reminder's pace.
///   A periodic firing its grain had no room for is delivered again after
///   `retry_every`, unless the next period's is due first; one that was lost,
///   or whose turn failed, is not: the next period's is. A periodic firing
///   nobody knows the fate of holds the reminder's later firings back for its
///   `ack_wait`.
/// - A message with a [`TTL`](teatro::Message::TTL) expires that long after its
///   reminder was due by its schedule: a one-shot keeps that instant however
///   often it is sent, and a periodic firing counts from the period it stands
///   for, the latest one missed if it stands for several. A firing leaves with
///   the time left as its deadline, so the silo of its grain drops it if it is
///   still waiting there then. A one-shot is given up as soon as its message
///   expired, unless a firing of it is on its way: that one may have run in
///   time, so the reminder ends as its outcome says, or is given up when that
///   is a failure or `ack_wait` passed. A periodic reminder skips a period
///   whose message expired, which only a trace tells of. A TTL of zero so
///   delivers nothing. A dropped firing is not reported beside the reminder
///   given up for it, but one sent to another silo that found no place there in
///   time is: that silo hears of it as of any one-way message.
/// - A stop or a new start of a reminder wins over its firing on its way: the
///   firing may still arrive, but is never delivered again, and its outcome
///   changes nothing.
/// - A silo that cannot decode what a reminder delivers, as one of an older
///   version may not, neither fires it nor uses up any of its attempts. It
///   traces an error and looks at it again after `retry_every`, until the
///   reminder grain lives on a silo that can. It does give up and report a
///   reminder that reached its limit or whose message expired.
/// - Firings of different reminders keep no order.
///
/// Once its table is empty it ends its turn by clearing its stored value
/// and forgetting its entry in the clock, so a grain without reminders leaves
/// no stored value, no clock entry, and, once it idles out, no activation
/// nor claim.
///
/// Its table belongs to the store its host was given. With a store of each
/// silo's own, such as [`MemoryStores`](crate::MemoryStores), a reminder
/// grain that is next activated on another silo starts with an empty table
/// there, and its table waits in the store of the silo that saved it. That
/// happens after a drain, a fence or a crash, and also after an ordinary
/// idle retirement: a retired reminder grain releases its claim, and the
/// next start or stop of one of its reminders may activate it on another
/// silo. A stop taken there then misses the reminder, which still fires from
/// the first silo, woken by that silo's clock, and a reminder started again
/// there fires from both silos. A single silo is not affected. A cluster
/// that needs every stop to win hands the reminder grains a store that all
/// silos share, such as the `NatsStore` of `teatro-nats`.
///
/// It lives only on silos where its grain may live too, as
/// [`SameAs`](teatro::SameAs) places it: a silo that hosts `I`, for a key that
/// the placement of `I` allows there. Such a silo knows the messages of the
/// grain, and so can keep and deliver them. A silo that only reaches the
/// grain, with [`host_remote`](crate::local::host_remote), never holds its
/// reminder grain, but starts and stops its reminders all the same; where no
/// silo can host the grain, a start is answered with an error.
///
/// When its silo drains, the silo's clock tells it that it is due, until it
/// answers, and that `Due` reaches it on the silo where it lives next, whose
/// clock it then tells its deadline: with a store all silos share, its
/// reminders keep firing there on schedule, a firing that fell due during the
/// move late by at most the move, and with a store of each silo's own they are
/// lost with the table. A silo that is fenced keeps its clock: its
/// `Due`s wait out the fence, up to the silo's response timeout, and reach the
/// grain where it lives next. A `Due` is a call, and one the grain did not
/// answer, given up on its way or answered too late, is sent again after the
/// clock's [`retry`](crate::ClockConfig::retry), unless the grain told its
/// deadline meanwhile; the grain may so take a `Due` more than once, and a
/// `Due` with nothing due delivers nothing. A reminder grain whose own
/// silo's clock refuses its deadline in a `Due` turn, because that clock
/// wakes as many grains as it may, does not answer that `Due`: the clock
/// that sent it, such as that of the silo it was handed over from, tells it
/// again after its retry, and keeps its reminders firing, each late by at most
/// that retry, for as long as that silo runs; a drain of that silo waits
/// for it until its reminders are spent, no silo can host it any more, or the
/// drain's window passes. A `Due` left unanswered for another reason, as by a
/// silo that does not know the time since the Unix epoch, holds up that drain
/// in the same way.
///
/// No clock wakes a reminder grain whose silo crashed, or stays cut off from
/// the directory, nor one that no silo could host for a whole response
/// timeout while its silo drained, as when the last silo that hosts its grain
/// drains, whichever others reach the grain, or a silo has no network. With a
/// store that ends with the silo its reminders are lost, and a drain counts the
/// grain as [`unwoken`](crate::Drained::unwoken). With one that outlives it they stay
/// in the store, and the drain is clean. The [`Lookout`](crate::Lookout) of
/// any silo that hosts the grain and reads that store finds them there, as
/// it starts and at each later look, and they fire, those that fell due
/// meanwhile late: a periodic reminder once for all the periods it missed. See
/// [`Lookout`](crate::Lookout#how-late-a-reminder-fires) for how late. A one-shot
/// whose message expired before that is given up instead.
///
/// Which clock the deadlines are on follows the store, as
/// [`Host::store_outlives_silo`] tells. In a store that outlives the silo
/// they are time since the Unix epoch, as
/// [`Binding::since_epoch`](crate::Binding::since_epoch) tells it, so another
/// silo or process reads them as the same instants, as far as their wall
/// clocks agreed when their bindings were built. A silo whose clock is ahead
/// fires early by that much, and if it is ahead by a message's TTL or more, it
/// finds a one-shot expired that is not due yet, and gives it up; one whose
/// clock is behind may deliver an expired message, late by as much as it is
/// behind. A silo whose binding does
/// not know that time refuses every start with [`NotArmed`] and traces an
/// error; it still takes stops, and fires nothing of a table it holds,
/// leaving a [`Due`] unanswered. Such a store holds bytes, so a silo with a
/// network keeps each request encoded with its codec, and refuses one it
/// cannot encode, such as a message never decoded from a frame. A silo
/// without a network keeps the request as it is, which a store that encodes
/// its grains, such as that of `teatro-turso`, refuses to save: such a silo
/// cannot keep reminders there. A store that ends with the silo keeps the
/// deadlines on the binding's monotonic clock, which needs no wall clock.
///
/// A copy of the grain, such as a store keeps, forgets what the activation
/// told the clock, and the firings of periodic reminders on their way. A
/// store that encodes its grains keeps the same, through the `serde`
/// feature, of requests kept encoded alone.
///
/// Hosted with [`local::host_reminders`](crate::local::host_reminders) or
/// [`shared::host_reminders`](crate::shared::host_reminders).
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct Reminders<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    table: Table<Q>,
    /// The last number given to a start or a firing.
    numbered: u64,
    told: Told,
    interface: PhantomData<fn() -> I>,
}

impl<I: GrainInterface, Q: Clone> Clone for Reminders<I, Q> {
    fn clone(&self) -> Self {
        let entries = self
            .table
            .entries
            .iter()
            .map(|(name, entry)| {
                let entry = Entry {
                    flight: entry.lasting_flight(),
                    counted: None,
                    ..entry.clone()
                };
                (*name, entry)
            })
            .collect();
        Self {
            table: Table {
                entries,
                earliest: Earliest::Unknown,
            },
            numbered: self.numbered,
            told: Told::Unknown,
            interface: PhantomData,
        }
    }
}

impl<I: GrainInterface, Q> fmt::Debug for Reminders<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reminders")
            .field("reminders", &self.table.entries.len())
            .field("numbered", &self.numbered)
            .field("told", &self.told)
            .finish()
    }
}

impl<I: GrainInterface, Q: 'static> Grain for Reminders<I, Q> {
    type Interface = RemindersApi<I, Q>;
    type Error = NoReply;
}

impl<I: GrainInterface, Q: 'static> Virtual for Reminders<I, Q> {}

/// What firing the reminders due did to a reminder grain's table.
struct Fire<Q, T> {
    firings: Vec<Sending<T>>,
    /// The one-shots given up, as they expired or after their last attempt.
    given_up: Vec<Entry<Q>>,
    /// The periodic reminders that skipped a period, as it expired first.
    skipped: Vec<ReminderName>,
    change: Change,
}

/// A firing to send, delivering a `T`.
struct Sending<T> {
    firing: Firing,
    request: T,
    /// Until when, on the binding's monotonic clock, the turn may wait to
    /// learn where the grain lives.
    until: Duration,
    /// When the request expires, on the same clock.
    deadline: Option<Duration>,
    /// Whether to ask afresh where the grain lives, as the reminder's last
    /// firing was not delivered.
    fresh: bool,
}

/// What a turn changed in a reminder grain's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    /// Nothing.
    Nothing,
    /// What may be lost with the grain's task: the next deadlines of reminders
    /// that fired, or a reminder started when the store does not outlive the
    /// silo.
    Deferrable,
    /// Which reminders exist, what they deliver and when, or that one that may
    /// be given up fired.
    Reminders,
}

/// How the silo's clock tells the reminder grain of interface `J` and key
/// `key` that it is due.
struct Waking<S: 'static, J: GrainInterface> {
    silo: &'static S,
    key: J::Key,
}
