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
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;
use teatro::system::Schedule;
#[cfg(doc)]
use teatro::system::SetReminderApi;

use crate::binding::Silo;
use crate::config::FiringConfig;
use crate::config::Pacing;
use crate::handle::Waiting;
#[cfg(doc)]
use crate::host::Host;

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
pub(crate) use front::reminders_by;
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
pub use messages::RemindersRef;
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

/// The grain that keeps the reminders of one grain of `I`, in the store given
/// to `host_reminders`. It fires what is due and has the silo's clock wake it
/// for the rest. See [`reminder`](crate::reminder) for delivery, saving and
/// drains.
#[derive_where(Default)]
#[derive(Dispatch)]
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
#[derive_where(Clone)]
struct Waking<S: Silo, J: GrainInterface> {
    key: J::Key,
    silo: Waiting<S>,
}
