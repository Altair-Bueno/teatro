//! Timers of grains, made of ordinary grains.
//!
//! - [`Timers`] serves [`TimerApi`] on every silo: grains start and stop their
//!   timers through it, and it hands each start or stop to the reminder grain
//!   of the target grain.
//! - [`Reminders`] is the stored virtual grain behind [`RemindersApi`], one per
//!   target grain, placed wherever the directory says: its state is the table
//!   of every timer of its grain, whichever silo started it.
//! - The silo's [`Clock`](crate::Clock) tells a reminder grain with [`Due`]
//!   when its earliest timer is due, and the reminder grain then fires what is
//!   due: it sends each firing to its grain as a one-way message whose outcome
//!   comes back to the reminder grain as a message of its own, [`Fired`].

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::cmp::Reverse;
use core::fmt;
use core::hash::Hash;
use core::hash::Hasher;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::LocalDispatch;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::SameAs;
use teatro::Virtual;
use teatro::runtime::Acknowledgement;
use teatro::runtime::DecodeMail;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::ReminderName;
use teatro::system::ScanApi;
use teatro::system::Schedule;
use teatro::system::Start;
use teatro::system::TimerApi;

use crate::binding::Route;
use crate::binding::Silo;
use crate::clock::ClockApi;
use crate::cluster::CodecOf;
use crate::cluster::encode_mail;
use crate::config::FiringConfig;
use crate::config::Pacing;
use crate::config::TimersConfig;
use crate::delivery::Whereabouts;
use crate::host::Host;
use crate::host::Implemented;
use crate::lookout::LookoutApi;
use crate::stored::Stored;

/// The reminder grain of one grain of interface `I`, delivering requests
/// `Q`: it keeps every timer of that grain, which [`Timers`] hands it from
/// whichever silo, so that a timer is one timer across the cluster.
///
/// A reminder grain is keyed by its grain's key and placed where that grain
/// may live too, though not always on the same silo: wherever the directory
/// says, first on the silo that asks for it. So its silo hosts `I`, and knows
/// the messages its timers deliver.
#[teatro::interface(
    name = "_teatro.reminders",
    version = 1,
    key = I::Key,
    placement = SameAs<I>,
    params = &[InterfaceId::of::<I>()],
)]
pub trait RemindersApi<I: GrainInterface, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[local]
    fn arm(_: Arm<Q>);
    #[accepts]
    fn arm_encoded(_: ArmEncoded);
    #[accepts]
    fn disarm(_: Disarm);
    #[accepts]
    fn due(_: Due);
    #[accepts]
    #[outcome(Delivery, acknowledged)]
    fn fired(_: Fired);
}

/// The reminder grain did not keep the timer: the silo's clock wakes as
/// many grains as it may, or the request came encoded and this silo cannot
/// decode it. Also, in a store that outlives the silo, a start on a silo
/// whose binding does not know the time since the Unix epoch, or of a
/// request its codec cannot encode. The grain keeps the timers it had.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NotArmed;

/// Start or replace the timer `name`: deliver `request` to the reminder
/// grain's grain on `schedule`, later deliveries spaced as `pacing` says.
/// A reminder grain on the silo that started the timer takes it as it is;
/// one on another silo takes it as an [`ArmEncoded`].
pub struct Arm<Q> {
    /// The timer.
    pub name: ReminderName,
    /// When to deliver the message.
    pub schedule: Schedule,
    /// How long after it came due the message is still worth delivering, as
    /// [`Message::TTL`]; `None` for ever.
    pub ttl: Option<Duration>,
    /// How later deliveries are spaced.
    pub pacing: Pacing,
    /// How each delivery is made, and made again.
    pub firings: FiringConfig,
    /// Request delivered to the grain.
    pub request: Q,
}

impl<Q> fmt::Debug for Arm<Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Arm")
            .field("name", &self.name)
            .field("schedule", &self.schedule)
            .field("ttl", &self.ttl)
            .field("pacing", &self.pacing)
            .field("firings", &self.firings)
            .finish_non_exhaustive()
    }
}

impl<Q: 'static> Message for Arm<Q> {
    const NAME: &'static str = "_teatro.reminders.arm";
    type Reply = Result<(), NotArmed>;
}

/// [`Arm`], crossing to the silo that holds the reminder grain: its request
/// travels as the message whose fingerprint is `message`, encoded as
/// `payload`, and that silo decodes it with its route of the grain's
/// interface.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ArmEncoded {
    /// The timer.
    pub name: ReminderName,
    /// When to deliver the message.
    pub schedule: Schedule,
    /// How long after it came due the message is still worth delivering, as
    /// [`Message::TTL`]; `None` for ever.
    pub ttl: Option<Duration>,
    /// How later deliveries are spaced.
    pub pacing: Pacing,
    /// How each delivery is made, and made again.
    pub firings: FiringConfig,
    /// Fingerprint of the message delivered, as [`Fingerprint::get`] gives
    /// it.
    pub message: u64,
    /// The message, encoded with the cluster's codec.
    pub payload: Vec<u8>,
}

impl Message for ArmEncoded {
    const NAME: &'static str = "_teatro.reminders.arm_encoded";
    type Reply = Result<(), NotArmed>;
}

/// Stop the timer `name`, if it is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Disarm {
    /// The timer.
    pub name: ReminderName,
}

impl Message for Disarm {
    const NAME: &'static str = "_teatro.reminders.disarm";
    type Reply = ();
}

/// Deliver the timers that are due: what the silo's clock sends a reminder
/// grain when its earliest timer comes due. It carries nothing: the grain
/// looks at its own table, so a `Due` with nothing due, sent twice, late or
/// by another silo's clock, delivers nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Due;

impl Message for Due {
    const NAME: &'static str = "_teatro.reminders.due";
    type Reply = ();
}

/// Whether `message` is [`Due`], which a clock that hears nothing of it sends
/// again.
pub(crate) fn is_due(message: Fingerprint) -> bool {
    message == Fingerprint::message::<Due>()
}

/// Whether `header` is that of a firing's outcome, which its reminder grain
/// does without: it fires again.
pub(crate) fn is_fired(header: &Header) -> bool {
    matches!(header.kind, Kind::Outcome | Kind::NoOutcome(_))
        && header.message == Fingerprint::message::<Fired>()
}

/// The message a timer delivers, whichever it is, as the call whose outcome
/// is [`Fired`]. Nothing sends it: the timer's grain takes the request the
/// timer was started with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivery;

impl Message for Delivery {
    const NAME: &'static str = "_teatro.reminders.delivery";
    type Reply = Acknowledgement;
}

/// One firing of a timer: what travels with it, and comes back in its
/// [`Fired`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Firing {
    /// The timer.
    pub name: ReminderName,
    /// Which start of the timer it belongs to, as the reminder grain
    /// numbered it.
    pub armed: u64,
    /// The firing, numbered by the reminder grain as it sent it.
    pub number: u64,
}

/// The outcome of a timer's firing, which comes back to the reminder grain
/// that sent it: what became of it at the timer's grain, whatever its turn
/// replied.
///
/// A `Fired` of an earlier start of the timer, or of a timer that is gone,
/// changes nothing, so one that comes late, twice, or after the timer was
/// stopped or started again is harmless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fired {
    /// The firing.
    pub firing: Firing,
    /// How the turn that took it ended. [`CallError::Refused`] when none
    /// did, nor will; [`CallError::NoReply`] when nobody knows: it may still
    /// run.
    pub outcome: Result<Acknowledgement, CallError>,
}

impl Message for Fired {
    const NAME: &'static str = "_teatro.reminders.fired";
    type Reply = ();
}

impl Outcome<Delivery> for Fired {
    type Context = Firing;
}

impl From<(Firing, Result<Acknowledgement, CallError>)> for Fired {
    fn from((firing, outcome): (Firing, Result<Acknowledgement, CallError>)) -> Self {
        Self { firing, outcome }
    }
}

/// What a timer delivers: the request as its silo started it, or the
/// message it crossed as, decoded again for each delivery.
#[derive(Clone)]
enum Request<Q> {
    Typed(Q),
    Encoded(Fingerprint, Vec<u8>),
}

impl<Q: Clone> Request<Q> {
    /// The request for grains of `I` on `silo`; `None` when it came
    /// encoded and `silo` cannot decode it.
    fn of<S, I>(&self, silo: &S) -> Option<Implemented<I, S>>
    where
        S: Route<I, Implements: DecodeMail<CodecOf<S>>>,
        I: GrainInterface,
        Implemented<I, S>: From<Q>,
    {
        match self {
            Self::Typed(request) => Some(request.clone().into()),
            Self::Encoded(message, payload) => {
                let network = silo.network()?;
                <S as Route<I>>::Implements::decode_mail(&network.codec, *message, payload).ok()
            }
        }
    }
}

mod instant {
    use core::time::Duration;

    use crate::binding::Binding;

    /// An instant on the clock a reminder grain's table is kept on: the time
    /// since the Unix epoch when its store outlives the silo, and the
    /// binding's monotonic clock otherwise. The silo's clock sleeps on the
    /// monotonic one, so the two are not to be mixed.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    #[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
    #[cfg_attr(feature = "serde", serde(transparent))]
    pub(crate) struct TableTime(Duration);

    impl TableTime {
        /// Now, for a table whose store `outlives_silo` or not; `None` when
        /// it does and `binding` does not know the time since the epoch.
        pub(crate) fn now(binding: &impl Binding, outlives_silo: bool) -> Option<Self> {
            if outlives_silo {
                binding.since_epoch().map(Self)
            } else {
                Some(Self(binding.now()))
            }
        }

        pub(super) fn after(self, wait: Duration) -> Option<Self> {
            self.0.checked_add(wait).map(Self)
        }

        pub(crate) fn saturating_after(self, wait: Duration) -> Self {
            Self(self.0.saturating_add(wait))
        }

        pub(super) fn before(self, wait: Duration) -> Self {
            Self(self.0.saturating_sub(wait))
        }

        /// How long after `earlier` this is; zero when it is not after it.
        pub(super) fn since(self, earlier: Self) -> Duration {
            self.0.saturating_sub(earlier.0)
        }

        pub(super) fn nanos(self) -> u64 {
            u64::try_from(self.0.as_nanos()).unwrap_or(u64::MAX)
        }

        /// The instant `since_start` after the start of a test's clock.
        #[cfg(test)]
        pub(crate) const fn at(since_start: Duration) -> Self {
            Self(since_start)
        }
    }
}

pub(crate) use instant::TableTime;

/// The [`TableTime`] of the reminder grains of `I` on `silo`: every turn
/// takes its `now` from here.
pub(crate) fn table_now<S, I, Q>(silo: &S) -> Option<TableTime>
where
    S: Route<RemindersApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
    RemindersApi<I, Q>: GrainInterface,
{
    let outlives_silo = Route::<RemindersApi<I, Q>>::host(silo).store_outlives_silo();
    TableTime::now(silo.binding(), outlives_silo)
}

/// Note that the binding of this silo does not tell the time the deadlines
/// in the tables of the reminder grains of `I` are kept on.
pub(crate) fn undated<I: GrainInterface>() {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: crate::trace::GRAIN,
        grain = I::NAME,
        "the binding does not know the time since the epoch, which timers in a store that \
         outlives the silo need"
    );
}

/// Note that this silo cannot decode `request`, which a timer of the grain
/// `key` is to deliver, so that the timer waits for a silo that can.
fn undecodable<I: GrainInterface, Q>(key: &I::Key, request: &Request<Q>) {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: crate::trace::GRAIN,
        grain = I::NAME,
        ?key,
        message = match request {
            Request::Typed(_) => None,
            Request::Encoded(message, _) => Some(message.get()),
        },
        "this silo cannot decode what a timer delivers: it is kept for one that can"
    );
    #[cfg(not(feature = "tracing"))]
    let _ = (key, request);
}

/// Note that the periodic timer `name` of the grain `key` did not deliver its
/// message for a period, as that was no longer worth it when the reminder
/// grain looked.
fn expired<I: GrainInterface>(key: &I::Key, name: ReminderName) {
    #[cfg(feature = "tracing")]
    tracing::debug!(
        target: crate::trace::GRAIN,
        grain = I::NAME,
        ?key,
        ?name,
        "a periodic timer's message expired before it could be sent: its next period goes on"
    );
    #[cfg(not(feature = "tracing"))]
    let _ = (key, name);
}

/// A firing on its way to the grain: its number, and until when the
/// reminder grain waits to hear whether it was delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
struct Flight {
    firing: u64,
    until: TableTime,
}

/// One timer of a reminder grain's table.
#[derive(Clone)]
struct Entry<Q> {
    /// When it is next due; `None` when that is too far away to represent,
    /// and it never fires. A one-shot whose firing was not delivered is due
    /// again when it is to be delivered again.
    due: Option<TableTime>,
    /// When what the timer delivers expires: `ttl` after a one-shot was due by
    /// its schedule, however often it was sent since, or after the period that
    /// a periodic timer's last firing stands for. `None` when it never does.
    expires: Option<TableTime>,
    ttl: Option<Duration>,
    period: Option<Duration>,
    pacing: Pacing,
    firings: FiringConfig,
    request: Request<Q>,
    /// When a periodic timer's firing that could not leave is delivered
    /// again, unless the next one is due first.
    again: Option<TableTime>,
    /// The number the reminder grain gave the start that set this timer:
    /// firings of any other start belong to a timer this one replaced.
    armed: u64,
    /// The firing on its way. A one-shot's is kept with the table, so that
    /// a reminder grain that retires while it waits for it neither sends it
    /// again at once nor forgets its attempts; a periodic timer's only by
    /// the activation that sent it, so that a copy never holds a periodic
    /// timer back.
    flight: Option<Flight>,
    /// When this activation counted the firing on its way, if it did not send
    /// it yet: the turn that counts a firing saves the count, and the next one
    /// sends it. A copy forgets it, so that whoever loads the count takes the
    /// firing as one that may have been sent.
    counted: Option<TableTime>,
    /// How many times the timer was fired since a firing of it was last
    /// delivered.
    attempts: usize,
    /// Whether a firing of the timer may have run, as far as is known.
    ran: bool,
    /// How many of a one-shot's firings in a row were lost, or taken by a
    /// turn that failed. Those that could not leave do not count. One
    /// delivered ends the timer, so nothing starts this over.
    failures: u32,
}

/// When and how a timer delivers its message, and until when: the fields of
/// [`Arm`] between its name and its request.
type Timing = (Schedule, Option<Duration>, Pacing, FiringConfig);

impl<Q> Entry<Q> {
    /// The timer that the start numbered `armed` sets at `now`.
    fn started(
        armed: u64,
        now: TableTime,
        (schedule, ttl, pacing, firings): Timing,
        request: Request<Q>,
    ) -> Self {
        let due = now.after(schedule.due);
        let expires = due.zip(ttl).and_then(|(due, ttl)| due.after(ttl));
        Self {
            due,
            expires: expires.filter(|_| schedule.period.is_none()),
            ttl,
            period: schedule.period,
            pacing,
            firings,
            request,
            again: None,
            armed,
            flight: None,
            counted: None,
            attempts: 0,
            ran: false,
            failures: 0,
        }
    }

    /// When the reminder grain is to look at this timer again: when it is
    /// due, or when its last firing is to be delivered again, if sooner. A
    /// one-shot is also looked at when it expires, to be given up, and one
    /// whose firing is on its way waits for that alone, or to send it, once
    /// counted.
    fn wake(&self) -> Option<TableTime> {
        if self.counted.is_some() {
            return self.counted;
        }
        let until = self.flight.map(|flight| flight.until);
        let due = self
            .due
            .filter(|_| until.is_none() || self.period.is_some());
        let expires = self
            .expires
            .filter(|_| until.is_none() && self.period.is_none());
        [due, expires, self.again, until]
            .into_iter()
            .flatten()
            .min()
    }

    /// Whether what the timer delivers is no longer worth it at `now`.
    fn expired(&self, now: TableTime) -> bool {
        self.expires.is_some_and(|expires| expires <= now)
    }

    /// Whether the timer is to fire at `now`: a periodic timer that is due
    /// moves on to its next deadline, and expires by the period it was due for.
    fn ripe(&mut self, now: TableTime) -> bool {
        let again = self.again.take_if(|again| *again <= now).is_some();
        let Some(due) = self.due.filter(|due| *due <= now) else {
            return again;
        };
        if let Some(period) = self.period {
            self.due = next_due(self.pacing, due, now, period);
            let stands_for = period_due(self.pacing, due, now, period);
            self.expires = self.ttl.and_then(|ttl| stands_for.after(ttl));
            self.again = None;
        }
        true
    }

    /// Have the timer's firing delivered again after its `retry_every`, as
    /// it could not leave at `now`: a periodic timer's only until its next
    /// one is due.
    fn unsent(&mut self, now: TableTime) {
        let again = now.after(self.firings.retry_after(0));
        if self.period.is_some() {
            self.again = again;
        } else {
            self.due = again;
        }
    }

    /// Note that the timer's firing was lost, or its turn failed, which was
    /// known at `at`, and whether it may have `ran`: a one-shot's is delivered
    /// again, after a longer wait each time, and a periodic timer's is not.
    fn failed(&mut self, at: TableTime, ran: bool) {
        self.ran |= ran;
        if self.period.is_none() {
            self.failures = self.failures.saturating_add(1);
            self.due = at.after(self.firings.retry_after(self.failures));
        }
    }

    /// The firing on its way that a copy of the table keeps: a one-shot's
    /// alone.
    fn lasting_flight(&self) -> Option<Flight> {
        self.flight.filter(|_| self.period.is_none())
    }

    /// How often the timer may fire; `None` for as often as it takes, as any
    /// periodic one.
    fn limit(&self) -> Option<usize> {
        let limit = self.firings.attempts.limit();
        limit.filter(|_| self.period.is_none())
    }

    /// Whether the timer is given up once it fired often enough or its message
    /// expired, as a one-shot with either bound is. How that is told depends
    /// on whether a firing left.
    fn may_be_given_up(&self) -> bool {
        self.limit().is_some() || (self.period.is_none() && self.expires.is_some())
    }

    /// Whether the timer fired as often as it may.
    fn spent(&self) -> bool {
        self.limit().is_some_and(|limit| self.attempts >= limit)
    }
}

/// Which timer of a [`Table`] the reminder grain is to look at first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Earliest {
    /// Not known until the table is scanned.
    #[default]
    Unknown,
    /// The timer with the earliest [`wake`](Entry::wake), and that wake;
    /// `None` when none has one.
    Known(Option<(ReminderName, TableTime)>),
}

/// The timers of a reminder grain by name, and which of them it is to look
/// at first, kept as they change: the table is scanned for it only once
/// that timer is gone or wakes later, or every timer changed.
#[derive_where(Default)]
struct Table<Q> {
    entries: HashMap<ReminderName, Entry<Q>>,
    earliest: Earliest,
}

impl<Q> Table<Q> {
    /// Put `entry` under `name`, returning the one it replaces.
    fn insert(&mut self, name: ReminderName, entry: Entry<Q>) -> Option<Entry<Q>> {
        let before = self.entries.insert(name, entry);
        self.changed(name);
        before
    }

    fn remove(&mut self, name: ReminderName) -> Option<Entry<Q>> {
        let removed = self.entries.remove(&name);
        self.changed(name);
        removed
    }

    /// Change the timer `name`, if there is one, with `change`.
    fn change<R>(
        &mut self,
        name: ReminderName,
        change: impl FnOnce(&mut Entry<Q>) -> R,
    ) -> Option<R> {
        let changed = self.entries.get_mut(&name).map(change);
        self.changed(name);
        changed
    }

    /// Change every timer with `change`, removing and returning those it
    /// returns `true` for.
    fn extract(
        &mut self,
        mut change: impl FnMut(ReminderName, &mut Entry<Q>) -> bool,
    ) -> Vec<Entry<Q>> {
        self.earliest = Earliest::Unknown;
        self.entries
            .extract_if(|name, entry| change(*name, entry))
            .map(|(_, entry)| entry)
            .collect()
    }

    /// Keep [`earliest`](Self::earliest) right after the timer `name` alone
    /// changed, came or went.
    fn changed(&mut self, name: ReminderName) {
        let Earliest::Known(earliest) = self.earliest else {
            return;
        };
        let wake = self.entries.get(&name).and_then(Entry::wake);
        self.earliest = match (earliest, wake) {
            (None, wake) => Earliest::Known(wake.map(|wake| (name, wake))),
            (Some((_, at)), Some(wake)) if wake <= at => Earliest::Known(Some((name, wake))),
            (Some((earliest, _)), _) if earliest == name => Earliest::Unknown,
            (Some(_), _) => return,
        };
    }

    /// When the earliest timer wakes. Of several that wake at once the last
    /// one in the table's order is kept: the timers of one
    /// [`fire`](Reminders::fire) do, and end in that order, so that only the
    /// end of the last one has the table scanned again.
    fn earliest(&mut self) -> Option<TableTime> {
        let earliest = match self.earliest {
            Earliest::Known(earliest) => earliest,
            Earliest::Unknown => self
                .entries
                .iter()
                .filter_map(|(name, entry)| Some((*name, entry.wake()?)))
                .max_by_key(|(_, wake)| Reverse(*wake)),
        };
        self.earliest = Earliest::Known(earliest);
        earliest.map(|(_, wake)| wake)
    }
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

/// The grain behind [`RemindersApi`]: the timers of one grain of interface
/// `I`, as a table from each timer's name to when it is next due, how it
/// repeats and the request it delivers. It is an ordinary stored virtual
/// grain, saved by the store its host was given before it answers a turn
/// that starts, stops or ends a timer, or counts a firing of a one-shot that
/// has a [limit](FiringConfig::attempts) or whose message
/// [expires](teatro::Message::TTL). Any other firing only moves its timer to
/// the next deadline, or notes the one-shot's firing on its way, and defers its
/// save as the host allows, so that the table is saved once as the grain
/// retires, drains or is fenced, or within the host's `defer_for`. With a
/// durable store, a crash before that save loses it, and after the reload the
/// firings made since the last save repeat once, collapsed into one late
/// firing: periodic timers are at least once.
///
/// A start defers its save in the same way when the store of the silo that
/// hosts the reminder grain does not outlive that silo, as
/// [`Host::store_outlives_silo`] tells, since saving it first would not
/// protect it from the end of the silo, a panic of any grain included. While
/// the silo lives, one thing loses the timers started since the last save,
/// although their starts were answered: a save the store refuses or does not
/// answer, be it that of a later start, stop or firing, which ends the
/// activation. A timer started again since the last save falls back to
/// the one it replaced. A stop, and the end of a one-shot timer, are always
/// saved at once, so that no timer that was stopped or fired comes back.
///
/// It tells the silo's [`Clock`](crate::Clock) its earliest deadline, and
/// only that: the clock wakes it with [`Due`], which activates it again if
/// it retired meanwhile, and it then fires each timer that is due. Periodic
/// deliveries are spaced as each timer's [`Pacing`] says. Requests are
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
/// way. Its timers' settings, their [`FiringConfig`], decide the rest:
///
/// - A one-shot timer stays in the table until its firing was delivered, that
///   is until a turn of its grain handled it. One that could not leave, as when
///   its grain's mailbox had no room for it, is delivered again after
///   `retry_every`. One that was lost, or whose turn failed, is too, and after
///   twice as long each further time, up to `retry_max`. There is no limit to
///   how often unless `attempts` sets one or the message
///   [expires](teatro::Message::TTL); past either, the timer is dropped and the
///   silo [hears](Silo::undelivered) of the firing: as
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
/// - A timer given up is told of before the table is saved without it, as
///   telling after the save could lose the report. If the store refuses that
///   save, or the silo crashes right then, the timer is still in the store, and
///   whoever loads it gives it up and tells of it again.
/// - A firing holds no place in line for a full mailbox, as it could not be
///   taken back from there, and a stop must win over it. A grain on the
///   reminder grain's silo whose mailbox is full whenever the reminder grain
///   looks for room may so wait long for a firing, which is not dropped for
///   that unless `attempts` sets a limit or its message expires. A grain on
///   another silo is only heard to have not handled the firing, so one with no
///   room for it there until the response timeout counts as lost.
/// - A periodic timer moves on to its next deadline as it fires, and sends no
///   firing while one is on its way, so firings for a grain that cannot take
///   them do not pile up: once it can, it takes one, then the timer's pace. A
///   periodic firing its grain had no room for is delivered again after
///   `retry_every`, unless the next period's is due first; one that was lost,
///   or whose turn failed, is not: the next period's is. A periodic firing
///   nobody knows the fate of holds the timer's later firings back for its
///   `ack_wait`.
/// - A message with a [`TTL`](teatro::Message::TTL) expires that long after its
///   timer was due by its schedule: a one-shot keeps that instant however often
///   it is sent, and a periodic firing counts from the period it stands for,
///   the latest one missed if it stands for several. A firing leaves with the
///   time left as its deadline, so the silo of its grain drops it if it is
///   still waiting there then. A one-shot is given up as soon as its message
///   expired, unless a firing of it is on its way: that one may have run in
///   time, so the timer ends as its outcome says, or is given up when that is a
///   failure or `ack_wait` passed. A periodic timer skips a period whose
///   message expired, which only a trace tells of. A TTL of zero so delivers
///   nothing. A dropped firing is not reported beside the timer given up for
///   it, but one sent to another silo that found no place there in time is:
///   that silo hears of it as of any one-way message.
/// - A stop or a new start of a timer wins over its firing on its way: the
///   firing may still arrive, but is never delivered again, and its outcome
///   changes nothing.
/// - A silo that cannot decode what a timer delivers, as one of an older
///   version may not, neither fires it nor uses up any of its attempts. It
///   traces an error and looks at it again after `retry_every`, until the
///   reminder grain lives on a silo that can. It does give up and report a
///   timer that reached its limit or whose message expired.
/// - Firings of different timers keep no order.
///
/// Once its table is empty it ends its turn by clearing its stored value
/// and forgetting its entry in the clock, so a grain without timers leaves
/// no stored value, no clock entry, and, once it idles out, no activation
/// nor claim.
///
/// Its table belongs to the store its host was given. With a store of each
/// silo's own, such as [`MemoryStores`](crate::MemoryStores), a reminder
/// grain that is next activated on another silo starts with an empty table
/// there, and its table waits in the store of the silo that saved it. That
/// happens after a drain, a fence or a crash, and also after an ordinary
/// idle retirement: a retired reminder grain releases its claim, and the
/// next start or stop of one of its timers may activate it on another
/// silo. A stop taken there then misses the timer, which still fires from
/// the first silo, woken by that silo's clock, and a timer started again
/// there fires from both silos. A single silo is not affected. A cluster
/// that needs every stop to win hands the reminder grains a store that all
/// silos share, such as the `NatsStore` of `teatro-nats`.
///
/// It lives only on silos where its grain may live too, as
/// [`SameAs`](teatro::SameAs) places it: a silo that hosts `I`, for a key that
/// the placement of `I` allows there. Such a silo knows the messages of the
/// grain, and so can keep and deliver them. A silo that only reaches the
/// grain, with [`host_remote`](crate::local::host_remote), never holds its
/// reminder grain, but starts and stops its timers all the same; where no silo
/// can host the grain, a start is answered with an error.
///
/// When its silo drains, the silo's clock tells it that it is due, until it
/// answers, and that `Due` reaches it on the silo where it lives next, whose
/// clock it then tells its deadline: with a store all silos share, its timers
/// keep firing there on schedule, a firing that fell due during the move late
/// by at most the move, and with a store of each silo's own they are lost
/// with the table. A silo that is fenced keeps its clock: its
/// `Due`s wait out the fence, up to the silo's response timeout, and reach the
/// grain where it lives next. A `Due` is a call, and one the grain did not
/// answer, given up on its way or answered too late, is sent again after the
/// clock's [`retry`](crate::ClockConfig::retry), unless the grain told its
/// deadline meanwhile; the grain may so take a `Due` more than once, and a
/// `Due` with nothing due delivers nothing. A reminder grain whose own
/// silo's clock refuses its deadline in a `Due` turn, because that clock
/// wakes as many grains as it may, does not answer that `Due`: the clock
/// that sent it, such as that of the silo it was handed over from, tells it
/// again after its retry, and keeps its timers firing, each late by at most
/// that retry, for as long as that silo runs; a drain of that silo waits
/// for it until its timers are spent, no silo can host it any more, or the
/// drain's window passes. A `Due` left unanswered for another reason, as by a
/// silo that does not know the time since the Unix epoch, holds up that drain
/// in the same way.
///
/// No clock wakes a reminder grain whose silo crashed, or stays cut off from
/// the directory, nor one that no silo could host for a whole response
/// timeout while its silo drained, as when the last silo that hosts its grain
/// drains, whichever others reach the grain, or a silo has no network. With a
/// store that ends with the silo its timers are lost, and a drain counts the
/// grain as [`unwoken`](crate::Drained::unwoken). With one that outlives it they stay
/// in the store, and the drain is clean. The [`Lookout`](crate::Lookout) of
/// any silo that hosts the grain and reads that store finds them there, as
/// it starts and at each later look, and they fire, those that fell due
/// meanwhile late: a periodic timer once for all the periods it missed. See
/// [`Lookout`](crate::Lookout#how-late-a-timer-fires) for how late. A one-shot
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
/// cannot keep timers there. A store that ends with the silo keeps the
/// deadlines on the binding's monotonic clock, which needs no wall clock.
///
/// A copy of the grain, such as a store keeps, forgets what the activation
/// told the clock, and the firings of periodic timers on their way. A
/// store that encodes its grains keeps the same, through the `serde`
/// feature, of requests kept encoded alone.
///
/// Hosted with [`local::host_timers`](crate::local::host_timers) or
/// [`shared::host_timers`](crate::shared::host_timers).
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

/// A [`Reminders`] grain as a store that encodes its grains keeps it: the
/// timers of its table by name, so that the same table has the same bytes,
/// and the last number it gave. Neither is what the activation told the
/// clock kept, nor a periodic timer's firing on its way, as its
/// [`Clone`] forgets them too.
#[cfg(feature = "serde")]
mod encoding {
    use alloc::borrow::Cow;
    use alloc::vec::Vec;
    use core::marker::PhantomData;
    use core::time::Duration;

    use serde::Deserialize;
    use serde::Serialize;
    use serde::ser::Error as _;
    use teatro::GrainInterface;
    use teatro::runtime::Fingerprint;
    use teatro::system::ReminderName;

    use super::Entry;
    use super::Flight;
    use super::Reminders;
    use super::Request;
    use super::Table;
    use super::TableTime;
    use super::Told;
    use crate::config::FiringConfig;
    use crate::config::Pacing;

    #[derive(Serialize, Deserialize)]
    #[serde(rename = "Reminders")]
    struct Kept<T> {
        timers: Vec<T>,
        numbered: u64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(rename = "Timer")]
    struct Timer<'a> {
        name: ReminderName,
        due: Option<TableTime>,
        expires: Option<TableTime>,
        ttl: Option<Duration>,
        period: Option<Duration>,
        pacing: Pacing,
        firings: FiringConfig,
        message: u64,
        payload: Cow<'a, [u8]>,
        again: Option<TableTime>,
        armed: u64,
        flight: Option<Flight>,
        attempts: usize,
        ran: bool,
        failures: u32,
    }

    impl<I: GrainInterface, Q> Serialize for Reminders<I, Q> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut entries: Vec<_> = self.table.entries.iter().collect();
            entries.sort_unstable_by_key(|(name, _)| name.get());
            let timers = entries
                .into_iter()
                .map(|(&name, entry)| {
                    let Request::Encoded(message, payload) = &entry.request else {
                        return Err(S::Error::custom(
                            "a silo without a network keeps requests that cannot be encoded",
                        ));
                    };
                    Ok(Timer {
                        name,
                        due: entry.due,
                        expires: entry.expires,
                        ttl: entry.ttl,
                        period: entry.period,
                        pacing: entry.pacing,
                        firings: entry.firings,
                        message: message.get(),
                        payload: Cow::Borrowed(payload),
                        again: entry.again,
                        armed: entry.armed,
                        flight: entry.lasting_flight(),
                        attempts: entry.attempts,
                        ran: entry.ran,
                        failures: entry.failures,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let numbered = self.numbered;
            Kept { timers, numbered }.serialize(serializer)
        }
    }

    impl<'de, I: GrainInterface, Q> Deserialize<'de> for Reminders<I, Q> {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let Kept::<Timer<'static>> { timers, numbered } = Kept::deserialize(deserializer)?;
            let entries = timers
                .into_iter()
                .map(|timer| {
                    let message = Fingerprint::from(timer.message);
                    let entry = Entry {
                        due: timer.due,
                        expires: timer.expires,
                        ttl: timer.ttl,
                        period: timer.period,
                        pacing: timer.pacing,
                        firings: timer.firings,
                        request: Request::Encoded(message, timer.payload.into_owned()),
                        again: timer.again,
                        armed: timer.armed,
                        flight: timer.flight,
                        counted: None,
                        attempts: timer.attempts,
                        ran: timer.ran,
                        failures: timer.failures,
                    };
                    (timer.name, entry)
                })
                .collect();
            Ok(Self {
                table: Table {
                    entries,
                    earliest: super::Earliest::Unknown,
                },
                numbered,
                told: Told::Unknown,
                interface: PhantomData,
            })
        }
    }
}

impl<I: GrainInterface, Q> fmt::Debug for Reminders<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reminders")
            .field("timers", &self.table.entries.len())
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

fn next_due(pacing: Pacing, due: TableTime, now: TableTime, period: Duration) -> Option<TableTime> {
    match pacing {
        Pacing::FixedDelay => now.after(period),
        Pacing::FixedRate => due
            .after(period)
            .filter(|at| *at > now)
            .or_else(|| now.after(period)),
    }
}

/// When the period was due that a firing at `now` stands for, of a timer due
/// since `due`: the latest of those missed, which one firing stands for at a
/// fixed rate, or the only one there is with a fixed delay.
fn period_due(pacing: Pacing, due: TableTime, now: TableTime, period: Duration) -> TableTime {
    match pacing {
        Pacing::FixedDelay => due,
        Pacing::FixedRate => {
            let late = now.since(due).as_nanos().checked_rem(period.as_nanos());
            now.before(Duration::from_nanos_u128(late.unwrap_or(0)))
        }
    }
}

/// The number of a start or a firing at `now`, after `last`: no earlier one
/// of a timer of this grain had it, not even one that the grain no longer
/// knows of, as it was cleared once its table was empty, or its last save
/// never happened.
fn number_after(last: u64, now: TableTime) -> u64 {
    last.wrapping_add(1).max(now.nanos())
}

impl<I: GrainInterface, Q> Reminders<I, Q> {
    /// Whether the table has a timer that is to be looked at by `by`.
    pub(crate) fn wakes_by(&self, by: TableTime) -> bool {
        let mut wakes = self.table.entries.values().filter_map(Entry::wake);
        wakes.any(|wake| wake <= by)
    }
}

impl<I: GrainInterface, Q: Clone> Reminders<I, Q> {
    /// The number for a start at `now`, as [`number_after`] gives it.
    fn number(&mut self, now: TableTime) -> u64 {
        self.numbered = number_after(self.numbered, now);
        self.numbered
    }

    /// What the clock should hold for this grain, when it does not know it
    /// yet.
    fn untold(&mut self) -> Option<Told> {
        let wanted = self.table.earliest().map_or(Told::Nothing, Told::At);
        (self.told != wanted).then_some(wanted)
    }

    /// Put back what a start replaced under `name`.
    fn restore(&mut self, name: ReminderName, before: Option<Entry<Q>>) {
        match before {
            Some(before) => self.table.insert(name, before),
            None => self.table.remove(name),
        };
    }

    /// Fire the timers due at `now` that have no firing on their way: the
    /// firings to send, each with its timer, its number and what `open` makes
    /// of its request; the one-shots given up, removed from the table, with
    /// what they delivered; and what changed. A timer whose request `open`
    /// cannot read, as this silo cannot decode it, uses up no attempt and
    /// loses nothing: it is looked at again after its `retry_every`. A periodic
    /// timer moves on to its next deadline whether it fires or still has a
    /// firing on its way, so firings never pile up; a firing whose outcome did
    /// not come within its `ack_wait` counts as lost.
    ///
    /// What expired by `now` is not sent: a one-shot is given up, unless a
    /// firing of it is on its way, whose outcome it waits for, and a periodic
    /// timer skips the period. `clock` is the binding's monotonic time, read no
    /// later than `now`, so that no firing outlives its message.
    ///
    /// In a table that `outlives_silo`, a firing of a timer that may be given
    /// up is only counted, to be saved with this turn: the next call sends it.
    /// That it may have run so outlasts the silo even when the firing ends
    /// that.
    fn fire<T>(
        &mut self,
        now: TableTime,
        clock: Duration,
        outlives_silo: bool,
        open: impl Fn(&Request<Q>) -> Option<T>,
    ) -> Fire<Q, T> {
        let mut firings = Vec::new();
        let mut skipped = Vec::new();
        let mut change = Change::Nothing;
        let mut numbered = self.numbered;
        let given_up = self.table.extract(|name, entry| {
            let worthless = entry.period.is_none() && entry.expired(now);
            let counted = entry.counted.take().is_some();
            if counted && worthless {
                entry.flight = None;
            } else if counted
                && let Some(flight) = &mut entry.flight
                && let Some(request) = open(&entry.request)
            {
                flight.until = now.saturating_after(entry.firings.ack_wait);
                let number = flight.firing;
                change = change.max(Change::Deferrable);
                firings.push(Sending::of((name, entry, number), request, (now, clock)));
                return false;
            }
            if let Some(overdue) = entry.flight.take_if(|flight| flight.until <= now) {
                entry.failed(overdue.until, true);
                change = change.max(Change::Deferrable);
            }
            if worthless && entry.flight.is_none() {
                change = Change::Timers;
                return true;
            }
            if !entry.ripe(now) {
                return false;
            }
            if entry.period.is_some() {
                change = change.max(Change::Deferrable);
            }
            if entry.flight.is_some() {
                return false;
            }
            if entry.expired(now) {
                skipped.push(name);
                return false;
            }
            if entry.spent() {
                change = Change::Timers;
                return true;
            }
            let Some(request) = open(&entry.request) else {
                entry.unsent(now);
                return false;
            };
            numbered = number_after(numbered, now);
            entry.flight = Some(Flight {
                firing: numbered,
                until: now.saturating_after(entry.firings.ack_wait),
            });
            entry.attempts = entry.attempts.saturating_add(1);
            if outlives_silo && entry.may_be_given_up() {
                entry.counted = Some(now);
                change = Change::Timers;
                return false;
            }
            change = change.max(Change::Deferrable);
            firings.push(Sending::of((name, entry, numbered), request, (now, clock)));
            false
        });
        self.numbered = numbered;
        Fire {
            firings,
            given_up,
            skipped,
            change,
        }
    }

    /// Take the firing `firing`, which could not leave at `now`.
    fn unsent(&mut self, firing: Firing, now: TableTime) {
        self.table.change(firing.name, |entry| {
            let current = entry
                .flight
                .take_if(|flight| flight.firing == firing.number);
            if current.is_some() {
                entry.unsent(now);
            }
        });
    }

    /// Take the outcome of a firing, learnt at `now`: a one-shot handled is
    /// removed, one whose turn failed or that never ran is due again later,
    /// and a periodic timer only waits no more. A firing nobody knows the fate
    /// of may still run, and stays on its way until its `ack_wait` ends. What
    /// changed in the table. Without the time, a one-shot not handled keeps
    /// its firing on its way, to be counted as lost once the time is known.
    fn fired(&mut self, Fired { firing, outcome }: Fired, now: Option<TableTime>) -> Change {
        let (delivered, ran) = match outcome {
            Ok(Acknowledgement::Handled) => (true, true),
            Ok(Acknowledgement::Failed) => (false, true),
            Err(CallError::Refused) => (false, false),
            Err(CallError::NoReply) => return Change::Nothing,
        };
        let Some(entry) = self
            .table
            .entries
            .get(&firing.name)
            .filter(|entry| entry.armed == firing.armed)
        else {
            return Change::Nothing;
        };
        if delivered && entry.period.is_none() {
            self.table.remove(firing.name);
            return Change::Timers;
        }
        if !delivered && entry.period.is_none() && now.is_none() {
            return Change::Nothing;
        }
        let changed = self.table.change(firing.name, |entry| {
            let current = entry
                .flight
                .take_if(|flight| flight.firing == firing.number)
                .is_some();
            if delivered {
                entry.attempts = 0;
            }
            if let Some(now) = now.filter(|_| current && !delivered && entry.period.is_none()) {
                entry.failed(now, ran);
                return Change::Deferrable;
            }
            Change::Nothing
        });
        changed.unwrap_or(Change::Nothing)
    }

    /// How the turn that left this table ends: cleared once empty, saved
    /// at once or deferred as the host allows, depending on what it
    /// changed, and skipped when it changed nothing.
    fn persistence(&self, change: Change) -> teatro::Persistence {
        match change {
            _ if self.table.entries.is_empty() => teatro::Persistence::Clear,
            Change::Timers => teatro::Persistence::Save,
            Change::Deferrable => teatro::Persistence::Defer,
            Change::Nothing => teatro::Persistence::Skip,
        }
    }
}

/// What firing the timers due did to a reminder grain's table.
struct Fire<Q, T> {
    firings: Vec<Sending<T>>,
    /// The one-shots given up, as they expired or after their last attempt.
    given_up: Vec<Entry<Q>>,
    /// The periodic timers that skipped a period, as it expired first.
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
    /// Whether to ask afresh where the grain lives, as the timer's last
    /// firing was not delivered.
    fresh: bool,
}

impl<T> Sending<T> {
    /// The firing `number` of the timer `name`, which `entry` counted
    /// already, delivering `request` and leaving `now`, which the binding's
    /// monotonic clock tells as `clock`.
    fn of<Q>(
        (name, entry, number): (ReminderName, &Entry<Q>, u64),
        request: T,
        (now, clock): (TableTime, Duration),
    ) -> Self {
        let deadline = entry
            .expires
            .map(|expires| clock.saturating_add(expires.since(now)));
        let until = clock.saturating_add(entry.firings.retry_every);
        Self {
            firing: Firing {
                name,
                armed: entry.armed,
                number,
            },
            request,
            until: deadline.map_or(until, |deadline| until.min(deadline)),
            deadline,
            fresh: entry.attempts > 1,
        }
    }
}

/// What a turn changed in a reminder grain's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    /// Nothing.
    Nothing,
    /// What may be lost with the grain's task: the next deadlines of timers
    /// that fired, or a timer started when the store does not outlive the
    /// silo.
    Deferrable,
    /// Which timers exist, what they deliver and when, or that one that may be
    /// given up fired.
    Timers,
}

impl From<bool> for Change {
    fn from(changed: bool) -> Self {
        if changed { Self::Timers } else { Self::Nothing }
    }
}

/// How the silo's clock tells the reminder grain of interface `J` and key
/// `key` that it is due.
struct Waking<S: 'static, J: GrainInterface> {
    silo: &'static S,
    key: J::Key,
}

/// [`Arm`] with its request encoded for the silo that holds the reminder
/// grain; `None` when this silo cannot encode it.
fn encoded<S, I, Q>(silo: &S, arm: Arm<Q>) -> Option<ArmEncoded>
where
    S: Route<I, Implements: EncodeMail<CodecOf<S>>>,
    I: GrainInterface,
    Implemented<I, S>: From<Q>,
{
    let Arm {
        name,
        schedule,
        ttl,
        pacing,
        firings,
        request,
    } = arm;
    let mail = Implemented::<I, S>::from(request);
    let (message, payload) = encode_mail::<S, <S as Route<I>>::Implements>(silo, &mail)?;
    Some(ArmEncoded {
        name,
        schedule,
        ttl,
        pacing,
        firings,
        message: message.get(),
        payload: payload.as_ref().to_vec(),
    })
}

/// The grain behind [`TimerApi`] on one silo, the way grains of interface
/// `I` start and stop their timers: it hands each to the [`Reminders`]
/// grain of the target grain, wherever the directory places it, and answers
/// once that grain did, so a grain that started a timer and then stops it,
/// or moved to another silo since, reaches the same timer. A start for a
/// grain no silo can host, or that the reminder grain did not keep, or whose
/// request this silo cannot encode for another silo holding the reminder grain,
/// is answered with no reply.
///
/// It takes starts and stops in read turns, side by side, so none waits
/// until the reminder grain of another target answered. They keep no order
/// among themselves: only a start or stop answered `Ok` comes before the
/// later ones of its timer. A stop sent while the start is on its way may
/// be taken first, as it is when the reminder grain lives on another silo,
/// to which a start takes one step more, and the timer then stays.
///
/// A sender that got no reply knows no order either. It stops waiting after
/// one response timeout, while its start may still be on its way, and may
/// take effect after a later stop, or replace the timer of a later start.
/// No single response timeout bounds that: finding the reminder grain and
/// then handing the start to its silo may take one each, and a link may
/// deliver it later still. Nor does an `Ok` for a later start or stop settle
/// it: the older start may still land after that one.
///
/// It stays because grains reach their timers through
/// [`LocalSetReminder`](teatro::system::LocalSetReminder), a capability of their
/// context that calls a grain pinned on their silo, and because a typed
/// request crosses to a reminder grain on another silo only encoded with
/// the starting silo's codec.
///
/// One instance serves every timer of `I` on its silo: hosted by
/// [`local::host_timers`](crate::local::host_timers) or
/// [`shared::host_timers`](crate::shared::host_timers) for all keys.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
#[dispatch(reads)]
pub struct Timers<I: GrainInterface, Q> {
    config: TimersConfig,
    requests: PhantomData<fn() -> (I, Q)>,
}

impl<I: GrainInterface, Q> Timers<I, Q> {
    /// Timers configured by `config`.
    #[must_use]
    pub fn new(config: TimersConfig) -> Self {
        Self {
            config,
            requests: PhantomData,
        }
    }

    /// The [`Arm`] of the timer `name` that `start` starts.
    fn arm(&self, name: ReminderName, start: Start<I, Q>) -> Arm<Q> {
        Arm {
            name,
            schedule: start.schedule,
            ttl: start.ttl,
            pacing: self.config.pacing,
            firings: self.config.firings,
            request: start.request,
        }
    }
}

impl<I: GrainInterface, Q> fmt::Debug for Timers<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timers")
            .field("config", &self.config)
            .finish()
    }
}

impl<I: GrainInterface, Q: 'static> Grain for Timers<I, Q> {
    type Interface = TimerApi<I, Q>;
    type Error = NoReply;
}

impl<I: GrainInterface, Q: 'static> Pinned for Timers<I, Q> {}

/// The hosts of the timers of grains of interface `I` that deliver
/// requests `Q`, as returned by
/// [`local::host_timers`](crate::local::host_timers) and
/// [`shared::host_timers`](crate::shared::host_timers).
///
/// A silo holds one as a field and routes its hosts in one line, next to the
/// route of the silo's clock. By default `Q` is what the silo's route of `I`
/// carries, [`Mail`](crate::Mail), as `TimerApi<I, _>` routes them: `TimerHosts<LampApi,
/// Self>` is right however the lamps are routed. A silo routing a grain `as
/// Grain` but its timers `TimerApi<LampApi>`, delivering the requests of
/// `LampApi` alone, names those: `TimerHosts<LampApi, Self, <LampApi as
/// GrainInterface>::Request>`. So does code generic over a silo without a
/// route of `I`.
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     ClockApi<Local> => clock,
///     TimerApi<LampApi, _> => lamp_timers,
/// });
/// ```
pub struct TimerHosts<I: GrainInterface, S: Silo, Q: 'static = crate::host::Mail<I, S>> {
    /// The host of [`TimerApi`].
    pub front: Host<TimerApi<I, Q>, S>,
    /// The hosts of [`RemindersApi`] and of its store.
    pub reminders: Stored<Reminders<I, Q>, S, <RemindersApi<I, Q> as GrainInterface>::Request>,
    /// The host of the grain that finds the reminder grains in their store.
    pub scanner: Host<ScanApi<Reminders<I, Q>>, S>,
    /// The host of the [`Lookout`](crate::Lookout), which wakes those whose
    /// timers are due.
    pub lookout: Host<LookoutApi<I, Q>, S>,
}

impl<I: GrainInterface, S: Silo, Q: 'static> TimerHosts<I, S, Q> {
    /// Hosts that reach no timers, for a silo that never starts any.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            front: Host::nothing(),
            reminders: Stored {
                grains: Host::nothing(),
                store: Host::nothing(),
            },
            scanner: Host::nothing(),
            lookout: Host::nothing(),
        }
    }
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for TimerHosts<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerHosts")
            .field("front", &self.front)
            .field("reminders", &self.reminders)
            .field("scanner", &self.scanner)
            .field("lookout", &self.lookout)
            .finish()
    }
}

macro_rules! flavor {
    (
        $flavor:ident,
        $handle:ident,
        $query:ident,
        $task:ty,
        $kind:ty,
        $request:ident,
        $outcome:ident,
        [$($send:tt)*],
        [$($wake:tt)*],
        [$($reminders:tt)*],
        [$($front:tt)*],
        $spawn:ident,
        [$($lookout:tt)*]
    ) => {
        impl<S, J> crate::clock::Wake<$kind> for Waking<S, J>
        where
            S: Route<J> + Route<ClockApi<$kind>>,
            J: teatro::Receives<Due>
                + GrainInterface<
                    Key: Hash,
                    Placement: crate::cluster::Sends<S, J, Due> + crate::cluster::Awaits<S, J, Due>,
                >,
            $($wake)*
        {
            fn tell(&self) -> <$kind as crate::clock::ClockFlavor>::Telling {
                let silo = self.silo;
                let key = self.key.clone();
                Box::pin(async move {
                    match crate::delivery::$flavor::await_host::<J, S>(silo, key.clone()).await {
                        Whereabouts::Somewhere => {}
                        Whereabouts::Doubtful => return crate::clock::Told::Missed,
                        Whereabouts::Nowhere => {
                            let kept = Route::<J>::host(silo).store_outlives_silo();
                            return crate::clock::Told::Nowhere { kept };
                        }
                    }
                    let grain = GrainId::<J>::new(key);
                    let answered = match crate::context::Client::new(silo).$request::<J, Due>(&grain, Due).await {
                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                        Err(_) => false,
                    };
                    if answered {
                        crate::clock::Told::Answered
                    } else {
                        crate::clock::Told::Missed
                    }
                })
            }

            fn another(&self) -> Box<<$kind as crate::clock::ClockFlavor>::Wake> {
                Box::new(Self { silo: self.silo, key: self.key.clone() })
            }

            fn due(&self, retry: Duration) -> $task {
                let silo = self.silo;
                let key = self.key.clone();
                Box::pin(async move {
                    let grain = GrainId::<J>::new(key.clone());
                    let told = match crate::context::Client::new(silo).$request::<J, Due>(&grain, Due).await {
                        Ok(awaiting) => awaiting.reply().await,
                        Err(undelivered) => Err(undelivered.error()),
                    };
                    if told.is_ok() {
                        return;
                    }
                    let wake: Box<<$kind as crate::clock::ClockFlavor>::Wake> = Box::new(Self { silo, key });
                    crate::clock::$flavor::missed(silo, wake, retry).await;
                })
            }

            fn hash_into(&self, mut state: &mut dyn Hasher) {
                self.key.hash(&mut state);
            }

            fn same(&self, other: &dyn Any) -> bool {
                other.downcast_ref::<Self>().is_some_and(|other| other.key == self.key)
            }

            fn as_any(&self) -> &dyn Any {
                self
            }
        }

        impl<I: GrainInterface, Q: Clone> Reminders<I, Q> {
            /// Tell the silo's clock what it does not know yet of this
            /// grain's earliest deadline.
            async fn $flavor<S>(&mut self, silo: &'static S, key: &I::Key) -> Result<(), NotArmed>
            where
                S: Route<crate::clock::ClockApi<$kind>> + Route<RemindersApi<I, Q>> + Route<I>,
                I::Key: Hash,
                Q: 'static,
                RemindersApi<I, Q>: GrainInterface<Key = I::Key>,
                Waking<S, RemindersApi<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                use crate::binding::Binding as _;

                let Some(wanted) = self.untold() else {
                    return Ok(());
                };
                // The silo's clock sleeps on the monotonic one. The table's
                // time is read first, so that the clock is never early.
                let at = match wanted {
                    Told::At(at) => {
                        let now = table_now::<S, I, Q>(silo).ok_or(NotArmed)?;
                        Some(silo.binding().now().saturating_add(at.since(now)))
                    }
                    Told::Nothing | Told::Unknown => None,
                };
                let wake: Box<<$kind as crate::clock::ClockFlavor>::Wake> =
                    Box::new(Waking::<S, RemindersApi<I, Q>> { silo, key: key.clone() });
                let clock = GrainId::<crate::clock::ClockApi<$kind>>::new(());
                let asked = crate::context::Client::new(silo)
                    .$request::<ClockApi<$kind>, _>(&clock, crate::clock::WakeAt::<$kind> { at, wake })
                    .await;
                let told = match asked {
                    Ok(awaiting) => awaiting.reply().await,
                    Err(undelivered) => Err(undelivered.error()),
                };
                match told {
                    Ok(Ok(())) => {
                        self.told = wanted;
                        Ok(())
                    }
                    Ok(Err(crate::clock::ClockFull)) | Err(_) => Err(NotArmed),
                }
            }
        }

        pub(crate) mod $flavor {
            use core::future::Future;
            use core::hash::Hash;
            use teatro::{Activation as _, GrainInterface, NoReply, Persist as _, Persistence};
            use teatro::system::{ReminderName, ScanApi, SpawnApi, Start, Stop, StoreApi, TimerApi};
            use teatro::runtime::{DecodeMail, Encode, EncodeMail, Fingerprint};

            use super::{
                Arm, ArmEncoded, Change, Delivery, Disarm, Due, Entry, Fired, Firing, NotArmed,
                Reminders, RemindersApi, Request, Sending, TimerHosts, Timers, Timing, Waking, encoded,
                expired, table_now, undated, undecodable,
            };
            use crate::activation::$flavor::{HostVirtual, PinAll, host_stored};
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo};
            use crate::clock::ClockApi;
            use crate::cluster::{CodecOf, encode_mail};
            use crate::config::TimersConfig;
            use crate::context::{Awaiting, Cx};
            use crate::delivery::$flavor::Refusal;
            use crate::host::{Boot, ChannelsOf, Host, Implemented, Sink};
            use crate::lookout::{Lookout, LookoutApi};
            use crate::stored::{Scans, StoredConfig};

            type Api<I, Q> = RemindersApi<I, Q>;


            /// Put the timer `name` that delivers `request`, telling the
            /// clock; on refusal, keep the table as it was. In a store that
            /// outlives the silo the request of a silo with a network is kept
            /// encoded, as that store holds bytes.
            async fn keep<S, I, Q>(
                reminders: &mut Reminders<I, Q>,
                cx: &mut Cx<S, Api<I, Q>>,
                name: ReminderName,
                timing: Timing,
                request: Request<Q>,
            ) -> Result<(), NotArmed>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                let silo = cx.silo();
                let outlives_silo = Route::<Api<I, Q>>::host(silo).store_outlives_silo();
                let Some(now) = table_now::<S, I, Q>(silo) else {
                    undated::<I>();
                    cx.persist(Persistence::Skip);
                    return Err(NotArmed);
                };
                let request = match request {
                    Request::Typed(request) if outlives_silo && silo.network().is_some() => {
                        let mail = Implemented::<I, S>::from(request);
                        let encoded = encode_mail::<S, <S as Route<I>>::Implements>(silo, &mail);
                        let Some((message, payload)) = encoded else {
                            cx.persist(Persistence::Skip);
                            return Err(NotArmed);
                        };
                        Request::Encoded(message, payload.as_ref().to_vec())
                    }
                    request => request,
                };
                let armed = reminders.number(now);
                let entry = Entry::started(armed, now, timing, request);
                let before = reminders.table.insert(name, entry);
                let key = cx.id().key().clone();
                let told = reminders.$flavor(silo, &key).await;
                if told.is_err() {
                    reminders.restore(name, before);
                }
                let change = match told {
                    Err(NotArmed) => Change::Nothing,
                    Ok(()) if outlives_silo => Change::Timers,
                    Ok(()) => Change::Deferrable,
                };
                cx.persist(reminders.persistence(change));
                told
            }

            /// Send a firing to the grain `key`, its outcome coming back to
            /// the grain's reminder grain as [`Fired`]; `false` when it did
            /// not leave.
            async fn send<S, I, Q>(
                silo: &'static S,
                key: &I::Key,
                Sending { firing, request, until, deadline, fresh }: Sending<Implemented<I, S>>,
            ) -> bool
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>
                    + Route<SpawnApi<$task>>,
                I: GrainInterface<Key: Hash + Send>,
                Q: Clone + 'static,
                CodecOf<S>: Encode<I::Key> + Encode<Firing>,
                Implemented<I, S>: From<Q>,
                $($reminders)*
            {
                let then = crate::context::acknowledged_into::<S, Delivery, Api<I, Q>, Fired, $task>(
                    key.clone(),
                    firing,
                    crate::context::$outcome::<S, Delivery, Api<I, Q>, Fired>,
                );
                let sink = Sink::then(silo, then);
                crate::delivery::$flavor::send_into::<I, S>(silo, key.clone(), request, sink, (until, deadline, fresh)).await
            }

            /// Tell the silo of the one-shot timer `timer` of the grain `key`,
            /// given up: as refused only if none of its firings can have run.
            fn give_up<S, I, Q>(silo: &'static S, key: &I::Key, timer: Entry<Q>)
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>>,
                I: GrainInterface,
                Implemented<I, S>: From<Q>,
            {
                use crate::cluster::Loss;

                let message = match timer.request {
                    Request::Typed(request) => {
                        let mail = Implemented::<I, S>::from(request);
                        silo.network().and_then(|network| {
                            let encoded = <S as Route<I>>::Implements::encode_mail(&network.codec, &mail, &mut []);
                            encoded.map(|(message, _)| message)
                        })
                    }
                    Request::Encoded(message, _) => Some(message),
                };
                let loss = if timer.ran { Loss::Lost } else { Loss::Refused };
                let interface = Fingerprint::interface::<I>();
                let to = (interface, I::VERSION, message.unwrap_or(interface));
                crate::delivery::report(silo, to, loss, Some((I::NAME, key)));
            }

            impl<S, I, Q> teatro::$handle<Arm<Q>, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    Arm { name, schedule, ttl, pacing, firings, request }: Arm<Q>,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<Result<(), NotArmed>, NoReply> {
                    let timing = (schedule, ttl, pacing, firings);
                    Ok(keep(self, cx, name, timing, Request::Typed(request)).await)
                }
            }

            impl<S, I, Q> teatro::$handle<ArmEncoded, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    armed: ArmEncoded,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<Result<(), NotArmed>, NoReply> {
                    let ArmEncoded { name, schedule, ttl, pacing, firings, message, payload } = armed;
                    let request = Request::Encoded(Fingerprint::from(message), payload);
                    if request.of::<S, I>(cx.silo()).is_none() {
                        cx.persist(Persistence::Skip);
                        return Ok(Err(NotArmed));
                    }
                    Ok(keep(self, cx, name, (schedule, ttl, pacing, firings), request).await)
                }
            }

            impl<S, I, Q> teatro::$handle<Disarm, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    Disarm { name }: Disarm,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<(), NoReply> {
                    let removed = self.table.remove(name).is_some();
                    let key = cx.id().key().clone();
                    let _kept_for_its_deadline = self.$flavor(cx.silo(), &key).await;
                    cx.persist(self.persistence(removed.into()));
                    Ok(())
                }
            }

            impl<S, I, Q> teatro::$handle<Due, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>
                    + Route<SpawnApi<$task>>,
                I: GrainInterface<Key: Hash + Send>,
                Q: Clone + 'static,
                CodecOf<S>: Encode<I::Key> + Encode<Firing>,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(&mut self, Due: Due, cx: &mut Cx<S, Api<I, Q>>) -> Result<(), NoReply> {
                    let silo = cx.silo();
                    let key = cx.id().key().clone();
                    let clock = silo.binding().now();
                    let Some(now) = table_now::<S, I, Q>(silo) else {
                        if self.table.entries.is_empty() {
                            cx.persist(Persistence::Skip);
                            return Ok(());
                        }
                        // Unanswered, so that the clock that sent it keeps it.
                        undated::<I>();
                        return Err(NoReply);
                    };
                    let outlives_silo = Route::<Api<I, Q>>::host(silo).store_outlives_silo();
                    let super::Fire { firings, given_up, skipped, change } =
                        self.fire(now, clock, outlives_silo, |request| {
                            let opened = request.of::<S, I>(silo);
                            if opened.is_none() {
                                undecodable::<I, Q>(&key, request);
                            }
                            opened
                        });
                    for timer in given_up {
                        give_up::<S, I, Q>(silo, &key, timer);
                    }
                    for name in skipped {
                        expired::<I>(&key, name);
                    }
                    for sending in firings {
                        let firing = sending.firing;
                        if !send::<S, I, Q>(silo, &key, sending).await {
                            self.unsent(firing, table_now::<S, I, Q>(silo).unwrap_or(now));
                        }
                    }
                    self.told = super::Told::Unknown;
                    let told = self.$flavor(silo, &key).await;
                    cx.persist(self.persistence(change));
                    if told.is_err() && !self.table.entries.is_empty() {
                        return Err(NoReply);
                    }
                    Ok(())
                }
            }

            impl<S, I, Q> teatro::$handle<Fired, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(&mut self, fired: Fired, cx: &mut Cx<S, Api<I, Q>>) -> Result<(), NoReply> {
                    let change = self.fired(fired, table_now::<S, I, Q>(cx.silo()));
                    let key = cx.id().key().clone();
                    let _kept_for_its_deadline = self.$flavor(cx.silo(), &key).await;
                    cx.persist(self.persistence(change));
                    Ok(())
                }
            }

            impl<S, I, Q> teatro::$query<Start<I, Q>, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<Api<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Encode<Disarm>
                    + teatro::runtime::Decode<Result<(), NotArmed>>
                    + teatro::runtime::Decode<()>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                fn query(
                    &self,
                    start: Start<I, Q>,
                    cx: &mut Cx<S, TimerApi<I, Q>>,
                ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                    let (target, name) = cx.id().key().clone();
                    arm::<S, I, Q>(cx.silo(), target.key().clone(), self.arm(name, start))
                }
            }

            impl<S, I, Q> teatro::$query<Stop, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<Api<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Encode<Disarm>
                    + teatro::runtime::Decode<Result<(), NotArmed>>
                    + teatro::runtime::Decode<()>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                fn query(
                    &self,
                    Stop: Stop,
                    cx: &mut Cx<S, TimerApi<I, Q>>,
                ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                    let (target, name) = cx.id().key().clone();
                    let disarm = Disarm { name };
                    let called = crate::delivery::$flavor::call::<S, Api<I, Q>, Disarm>(
                        cx.silo(),
                        None,
                        target.key().clone(),
                        disarm,
                    );
                    async move { Ok(called.await.map_err(|_undelivered| NoReply)?.reply().await?) }
                }
            }

            /// Start the timer `arm` on the reminder grain of the grain
            /// `key`: as it is on this silo, or encoded for the silo that
            /// holds the reminder grain, and wait until that grain kept
            /// it.
            pub(crate) async fn arm<S, I, Q>(silo: &'static S, key: I::Key, arm: Arm<Q>) -> Result<(), NoReply>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<Api<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Decode<Result<(), NotArmed>>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let forwarded = crate::delivery::$flavor::forward_to::<Api<I, Q>, S, _>(
                    silo,
                    key,
                    (arm, Sink::awaiting(sender)),
                    crate::delivery::Need::Needed,
                    |key, (arm, sink)| crate::host::Envelope::message(key, arm, sink, None),
                )
                .await;
                let (key, arm) = match forwarded {
                    Ok(()) => {
                        let kept = Awaiting::<S, Result<(), NotArmed>>::new(silo, receiver).reply().await;
                        return kept?.map_err(|NotArmed| NoReply);
                    }
                    Err(Refusal::Refused(_) | Refusal::Full(_) | Refusal::Ended(_) | Refusal::Fenced(..)) => return Err(NoReply),
                    Err(Refusal::Remote(_, key, (arm, _sink))) => (key, arm),
                };
                let encoded = encoded::<S, I, Q>(silo, arm).ok_or(NoReply)?;
                crate::delivery::$flavor::call::<S, Api<I, Q>, ArmEncoded>(silo, None, key, encoded)
                    .await
                    .map_err(|_undelivered| NoReply)?
                    .reply()
                    .await?
                    .map_err(|NotArmed| NoReply)
            }

            /// Host the timers of grains of interface `I` that deliver
            /// requests `Q`: the [`Timers`] grain grains reach them
            /// through, configured by `config`, pinned for every key, and
            /// the [`Reminders`] grains keeping them, stored virtual
            /// grains activated on demand on a silo where their grain may
            /// live too, first on this one if it hosts `I`, together with the store `stores`
            /// hands out for them, such as
            /// [`MemoryStores`](crate::MemoryStores).
            ///
            /// The store decides whether timers are one per grain and name
            /// across a cluster. With a store of each silo's own, a
            /// reminder grain next activated on another silo, after a
            /// drain, a fence, a crash or an ordinary idle retirement,
            /// starts there with an empty table: a stop taken there misses
            /// a timer the first silo still keeps, and that timer fires. A
            /// single silo is not affected. A cluster that needs every stop
            /// to win passes a store that all silos share, such as the
            /// `NatsStore` of `teatro-nats`. That is why `stores` has no
            /// default: the silo decides whether stops and firings follow a
            /// reminder grain to another silo.
            ///
            /// A start is saved before it is answered if `stores` hands out
            /// a store that outlives the silo, and otherwise deferred like
            /// a firing: see [its source](crate::Stores::outlives_silo) and [`Reminders`].
            ///
            /// A store that outlives the silo also asks for a binding that
            /// tells the time since the Unix epoch, and keeps the requests
            /// encoded: a silo without a network cannot keep timers in a
            /// store that encodes them. See [`Reminders`].
            ///
            /// A firing defers its save as `config.reminders` allows, so a
            /// reminder grain saves once as it retires rather than at every
            /// firing. With a durable store, a crash before that save makes
            /// the firings since the last save repeat once after the reload.
            /// Firings are one-way messages whose outcome comes back to the
            /// reminder grain as [`Fired`]: a one-shot's firing is
            /// delivered again, as `config.firings` says, until a turn of
            /// its grain handled it, and any firing whose outcome comes
            /// late may be delivered twice. Timers are at least once.
            ///
            /// The reminder grains are woken by the silo's clock, which the
            /// silo hosts with [`clock`](super::super::$flavor::clock) and
            /// routes as `ClockApi`. The silo routes [`TimerApi`],
            /// [`RemindersApi`] and its [`StoreApi`] through the hosts
            /// returned, in one line of [`routes!`](crate::routes).
            pub fn host_timers<I, S, Q, P>(
                boot: &mut Boot<S>,
                config: TimersConfig,
                stores: P,
            ) -> TimerHosts<I, S, Q>
            where
                I: GrainInterface,
                S: Silo
                    + Route<Api<I, Q>, Mail = <Api<I, Q> as GrainInterface>::Request>
                    + Route<LookoutApi<I, Q>>,
                S::Binding: crate::binding::$spawn,
                $($lookout)*
                Q: Clone + 'static,
                Timers<I, Q>: PinAll<S, Interface = TimerApi<I, Q>>,
                Reminders<I, Q>: HostVirtual<S, Interface = Api<I, Q>, Mail = crate::host::Mail<Api<I, Q>, S>>,
                Lookout<I, Q>: PinAll<S, Interface = LookoutApi<I, Q>>,
                P: Scans<
                    Reminders<I, Q>,
                    Grain: PinAll<S, Interface = StoreApi<Reminders<I, Q>>>,
                    Scanner: PinAll<S, Interface = ScanApi<Reminders<I, Q>>>,
                >,
            {
                let front = Timers::<I, Q>::new(config).hosted(boot, config.front);
                let stored = StoredConfig { grains: config.reminders, store: config.store };
                let lookout = Lookout::new(config.scan).filter(|_| stores.outlives_silo());
                let (scanner, lookout) = lookout.map_or_else(
                    || (Host::nothing(), Host::nothing()),
                    |lookout| {
                        let scanner = stores.scanner().hosted(boot, config.store);
                        let lookout = lookout.hosted(boot, config.scan.host);
                        crate::lookout::$flavor::begin::<S, I, Q>(boot, config.scan);
                        (scanner, lookout)
                    },
                );
                let reminders = host_stored::<Reminders<I, Q>, S, P>(boot, stored, stores);
                TimerHosts { front, reminders, scanner, lookout }
            }
        }
    };
}

flavor!(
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

flavor!(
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

#[cfg(test)]
mod model;

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use rstest::rstest;
    use siphasher::sip::SipHasher24;
    use teatro::Anywhere;
    use teatro::CallError;
    use teatro::runtime::Acknowledgement;
    #[cfg(feature = "serde")]
    use teatro::runtime::Fingerprint;
    use teatro::system::ReminderName;
    use teatro::system::Schedule;

    use super::Entry;
    use super::Fired;
    use super::Firing;
    #[cfg(feature = "serde")]
    use super::Flight;
    use super::Reminders;
    use super::Request;
    use super::TableTime;
    use crate::binding::Capacity;
    use crate::config::FiringConfig;
    use crate::config::Pacing;

    #[teatro::interface(
        name = "test.timed",
        version = 1,
        key = u32,
        placement = Anywhere,
        derive(Debug, Clone, Copy, PartialEq, Eq),
        mailbox(derive(Debug, Clone)),
    )]
    trait TimedApi {
        fn tick();
    }

    type Timed = Reminders<TimedApi, ()>;

    /// Numbers that differ from step to step and not from run to run.
    struct Dice {
        hasher: SipHasher24,
        thrown: u64,
    }

    impl Dice {
        fn below(&mut self, sides: u64) -> u64 {
            self.thrown += 1;
            self.hasher.hash(&self.thrown.to_le_bytes()) % sides
        }

        fn millis(&mut self, most: u64) -> Duration {
            Duration::from_millis(1 + self.below(most))
        }

        fn name(&mut self) -> ReminderName {
            ReminderName::new(&alloc::format!("timer-{}", self.below(12)))
        }

        fn entry(&mut self, armed: u64, now: TableTime) -> Entry<()> {
            let firings = FiringConfig::builder()
                .retry_every(self.millis(20))
                .ack_wait(self.millis(40))
                .attempts(match self.below(3) {
                    0 => Capacity::Unbounded,
                    1 => Capacity::ONE,
                    _ => Capacity::from_const(3),
                })
                .build();
            Entry {
                due: (self.below(8) > 0).then(|| now.saturating_after(self.millis(60))),
                expires: None,
                ttl: None,
                period: (self.below(2) > 0).then(|| self.millis(30)),
                pacing: Pacing::FixedRate,
                firings,
                request: Request::Typed(()),
                again: None,
                armed,
                flight: None,
                counted: None,
                attempts: 0,
                ran: false,
                failures: 0,
            }
        }
    }

    /// What the timers of these tests deliver, which any silo knows.
    fn typed(request: &Request<()>) -> Option<()> {
        matches!(request, Request::Typed(())).then_some(())
    }

    fn check(reminders: &mut Timed, step: usize, done: &str) {
        let scanned = reminders.table.entries.values();
        let scanned = scanned.filter_map(Entry::wake).min();
        assert_eq!(
            reminders.table.earliest(),
            scanned,
            "the kept deadline is not the earliest after step {step}, {done}"
        );
    }

    #[cfg(feature = "serde")]
    #[test]
    fn a_table_is_encoded_in_the_order_of_its_names() {
        let table = |names: [u64; 9]| {
            let mut reminders = Timed::default();
            for hash in names {
                reminders
                    .table
                    .insert(ReminderName::from(hash), kept(hash, None));
            }
            postcard::to_allocvec(&reminders).unwrap()
        };
        assert_eq!(
            table([5, 9, 1, 7, 3, 8, 2, 6, 4]),
            table([1, 2, 3, 4, 5, 6, 7, 8, 9])
        );
    }

    /// The bytes a store keeps a table as, which a silo of another version of
    /// teatro must read: a one-shot timer with its firing on its way, and a
    /// periodic one whose flight is not kept.
    #[cfg(feature = "serde")]
    #[test]
    fn a_stored_table_keeps_its_encoding() {
        let flight = Flight {
            firing: 9,
            until: TableTime::at(Duration::new(1_700_000_030, 0)),
        };
        let mut reminders = Timed::default();
        for (name, period) in [(1, None), (2, Some(Duration::from_secs(60)))] {
            let entry = Entry {
                flight: Some(flight),
                ..kept(name, period)
            };
            reminders.table.insert(ReminderName::from(name), entry);
        }
        reminders.numbered = 9;
        let encoded = postcard::to_allocvec(&reminders).unwrap();
        assert_eq!(encoded, STORED);
        let read: Timed = postcard::from_bytes(STORED).unwrap();
        assert_eq!(postcard::to_allocvec(&read).unwrap(), STORED);
    }

    #[cfg(feature = "serde")]
    const STORED: &[u8] = &[
        2, 1, 1, 128, 226, 207, 170, 6, 5, 1, 138, 226, 207, 170, 6, 5, 1, 10, 0, 0, 0, 1, 0, 172,
        2, 0, 30, 0, 0, 3, 239, 155, 175, 205, 248, 172, 209, 145, 1, 8, 1, 0, 0, 0, 0, 0, 0, 0, 0,
        1, 1, 9, 158, 226, 207, 170, 6, 0, 1, 1, 0, 2, 1, 128, 226, 207, 170, 6, 5, 1, 138, 226,
        207, 170, 6, 5, 1, 10, 0, 1, 60, 0, 0, 1, 0, 172, 2, 0, 30, 0, 0, 3, 239, 155, 175, 205,
        248, 172, 209, 145, 1, 8, 2, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 1, 0, 9,
    ];

    /// The entry of the timer `name` as a store keeps it.
    #[cfg(feature = "serde")]
    fn kept(name: u64, period: Option<Duration>) -> Entry<()> {
        let firings = FiringConfig::builder()
            .retry_every(Duration::from_secs(1))
            .retry_max(Duration::from_secs(300))
            .ack_wait(Duration::from_secs(30))
            .attempts(Capacity::from_const(3))
            .build();
        Entry {
            due: Some(TableTime::at(Duration::new(1_700_000_000, 5))),
            expires: Some(TableTime::at(Duration::new(1_700_000_010, 5))),
            ttl: Some(Duration::from_secs(10)),
            period,
            pacing: Pacing::FixedRate,
            firings,
            request: Request::Encoded(
                Fingerprint::from(0x0123_4567_89ab_cdef),
                name.to_le_bytes().to_vec(),
            ),
            again: None,
            armed: name,
            flight: None,
            counted: None,
            attempts: 1,
            ran: true,
            failures: 0,
        }
    }

    #[test]
    fn the_kept_deadline_is_the_earliest_of_the_table() {
        let mut dice = Dice {
            hasher: SipHasher24::new(),
            thrown: 0,
        };
        let mut reminders = Timed::default();
        let mut sent: alloc::vec::Vec<Firing> = alloc::vec![];
        let mut given_up = 0;
        let mut now = TableTime::at(Duration::ZERO);
        for step in 0..20_000 {
            now = now.saturating_after(Duration::from_millis(dice.below(8)));
            let done = match dice.below(10) {
                0..=2 => {
                    let armed = reminders.number(now);
                    let entry = dice.entry(armed, now);
                    reminders.table.insert(dice.name(), entry);
                    "a start"
                }
                3 => {
                    let name = dice.name();
                    let entry = dice.entry(reminders.numbered, now);
                    let before = reminders.table.insert(name, entry);
                    check(&mut reminders, step, "a start still to be refused");
                    reminders.restore(name, before);
                    "a refused start"
                }
                4 => {
                    reminders.table.remove(dice.name());
                    "a stop"
                }
                5 | 6 => {
                    let outlives_silo = dice.below(2) > 0;
                    let fire = reminders.fire(now, Duration::ZERO, outlives_silo, typed);
                    given_up += fire.given_up.len();
                    check(&mut reminders, step, "a firing");
                    for sending in fire.firings {
                        if dice.below(3) == 0 {
                            reminders.unsent(sending.firing, now);
                        } else {
                            sent.push(sending.firing);
                        }
                    }
                    "firings that could not leave"
                }
                7 | 8 if !sent.is_empty() => {
                    let firing =
                        sent.swap_remove(usize::try_from(dice.below(8)).unwrap() % sent.len());
                    let outcome = match dice.below(4) {
                        0 => Ok(Acknowledgement::Handled),
                        1 => Ok(Acknowledgement::Failed),
                        2 => Err(CallError::Refused),
                        _ => Err(CallError::NoReply),
                    };
                    reminders.fired(Fired { firing, outcome }, Some(now));
                    "an outcome"
                }
                _ => {
                    reminders = reminders.clone();
                    "a copy"
                }
            };
            check(&mut reminders, step, done);
        }
        assert!(given_up > 0, "no one-shot was given up");
    }

    /// A one-shot due at once that waits ten milliseconds to be sent again
    /// and a hundred for its outcome.
    fn due_at_once() -> Timed {
        let ms = Duration::from_millis;
        let mut dice = Dice {
            hasher: SipHasher24::new(),
            thrown: 0,
        };
        let mut reminders = Timed::default();
        let entry = Entry {
            due: Some(TableTime::at(Duration::ZERO)),
            period: None,
            firings: FiringConfig::builder()
                .retry_every(ms(10))
                .ack_wait(ms(100))
                .build(),
            ..dice.entry(0, TableTime::at(Duration::ZERO))
        };
        reminders.table.insert(dice.name(), entry);
        reminders
    }

    #[test]
    fn a_one_shot_that_may_still_run_is_not_sent_again_before_its_ack_wait() {
        let at = |ms| TableTime::at(Duration::from_millis(ms));
        for (outcome, again) in [
            (Err(CallError::Refused), 11),
            (Ok(Acknowledgement::Failed), 11),
            (Err(CallError::NoReply), 110),
        ] {
            let mut reminders = due_at_once();
            let [sent] = &reminders.fire(at(0), Duration::ZERO, true, typed).firings[..] else {
                unreachable!("the timer is due");
            };
            let firing = sent.firing;
            reminders.fired(Fired { firing, outcome }, Some(at(1)));
            let mut now = at(1);
            while reminders
                .fire(now, Duration::ZERO, true, typed)
                .firings
                .is_empty()
            {
                now = reminders.table.earliest().unwrap();
            }
            assert_eq!(now, at(again), "{outcome:?}");
        }
    }

    #[test]
    fn a_firing_that_may_still_run_ends_its_one_shot_once_handled() {
        let at = |ms| TableTime::at(Duration::from_millis(ms));
        let mut reminders = due_at_once();
        let [sent] = &reminders.fire(at(0), Duration::ZERO, true, typed).firings[..] else {
            unreachable!("the timer is due");
        };
        let firing = sent.firing;
        for outcome in [Err(CallError::NoReply), Ok(Acknowledgement::Handled)] {
            reminders.fired(Fired { firing, outcome }, Some(at(1)));
        }
        assert!(reminders.table.entries.is_empty(), "the timer goes on");
    }

    /// A timer set at `set`, whose message is worth `ttl` milliseconds.
    fn expiring(set: u64, schedule: Schedule, ttl: u64, pacing: Pacing) -> Timed {
        let ms = Duration::from_millis;
        let now = TableTime::at(ms(set));
        let mut reminders = Timed::default();
        let armed = reminders.number(now);
        let timing = (schedule, Some(ms(ttl)), pacing, FiringConfig::default());
        let entry = Entry::started(armed, now, timing, Request::Typed(()));
        reminders.table.insert(ReminderName::new("expiring"), entry);
        reminders
    }

    /// How long what `reminders` fires `at` this time is still worth, by the
    /// deadline it leaves with; `None` when nothing leaves.
    fn left(reminders: &mut Timed, at: u64) -> Option<u64> {
        const CLOCK: Duration = Duration::from_secs(9);
        let now = TableTime::at(Duration::from_millis(at));
        let fire = reminders.fire(now, CLOCK, false, typed);
        let sending = fire.firings.first()?;
        let left = sending.deadline.unwrap().checked_sub(CLOCK).unwrap();
        Some(u64::try_from(left.as_millis()).unwrap())
    }

    #[rstest]
    #[case::the_latest_missed_period(Pacing::FixedRate, 160, 30, Some(20))]
    #[case::a_period_missed_just_now(Pacing::FixedRate, 150, 30, Some(30))]
    #[case::none_of_the_periods_missed(Pacing::FixedRate, 180, 30, None)]
    #[case::the_only_one_due(Pacing::FixedDelay, 160, 30, None)]
    #[case::the_only_one_due_in_time(Pacing::FixedDelay, 160, 120, Some(10))]
    fn a_late_periodic_firing_expires_by_the_period_it_stands_for(
        #[case] pacing: Pacing,
        #[case] now: u64,
        #[case] ttl: u64,
        #[case] worth: Option<u64>,
    ) {
        let schedule = Schedule::every(Duration::from_millis(50));
        let mut reminders = expiring(0, schedule, ttl, pacing);
        assert_eq!(left(&mut reminders, now), worth);
    }

    #[rstest]
    #[case::in_time(5_000, Some(100))]
    #[case::behind(4_990, None)]
    #[case::ahead_by_less_than_it_is_worth(5_060, Some(40))]
    #[case::ahead_by_more(5_100, None)]
    fn a_silo_judges_a_message_by_its_own_clock(#[case] now: u64, #[case] worth: Option<u64>) {
        let schedule = Schedule::once(Duration::from_secs(4));
        let mut reminders = expiring(1_000, schedule, 100, Pacing::FixedRate).clone();
        assert_eq!(left(&mut reminders, now), worth);
        let given_up = now >= 5_100;
        assert_eq!(reminders.table.entries.is_empty(), given_up);
    }

    #[test]
    fn a_message_that_expires_too_far_away_never_does() {
        let schedule = Schedule::once(Duration::ZERO);
        let mut reminders = expiring(1, schedule, 0, Pacing::FixedRate);
        let ttl = Some(Duration::MAX);
        let timing = (schedule, ttl, Pacing::FixedRate, FiringConfig::default());
        let now = TableTime::at(Duration::from_millis(1));
        let entry = Entry::started(2, now, timing, Request::Typed(()));
        reminders.table.insert(ReminderName::new("expiring"), entry);
        let later = TableTime::at(Duration::from_secs(1 << 40));
        let fire = reminders.fire(later, Duration::ZERO, false, typed);
        assert_eq!(fire.firings[0].deadline, None);
    }

    #[test]
    fn a_copy_saved_before_a_firing_does_not_give_its_number_again() {
        let at = |ms| TableTime::at(Duration::from_millis(ms));
        let mut reminders = due_at_once();
        let mut saved = reminders.clone();
        let sent = reminders.fire(at(1), Duration::ZERO, true, typed).firings;
        let later = saved.fire(at(2), Duration::ZERO, true, typed).firings;
        let ([sent], [later]) = (&sent[..], &later[..]) else {
            unreachable!("the timer is due");
        };
        assert_ne!(sent.firing.number, later.firing.number);
    }

    #[test]
    fn only_firings_lost_or_failed_make_a_one_shot_wait_longer() {
        let ms = Duration::from_millis;
        let mut dice = Dice {
            hasher: SipHasher24::new(),
            thrown: 0,
        };
        let mut reminders = Timed::default();
        let name = dice.name();
        let entry = Entry {
            due: Some(TableTime::at(Duration::ZERO)),
            period: None,
            firings: FiringConfig::builder()
                .retry_every(ms(10))
                .retry_max(ms(50))
                .ack_wait(ms(100))
                .build(),
            ..dice.entry(0, TableTime::at(Duration::ZERO))
        };
        reminders.table.insert(name, entry);
        let mut now = TableTime::at(Duration::ZERO);
        let mut waits = alloc::vec![];
        for step in ["failed", "unsent", "silent", "unsent", "failed", "silent"] {
            let [sending] = &reminders.fire(now, Duration::ZERO, true, typed).firings[..] else {
                unreachable!("the timer is due");
            };
            let firing = sending.firing;
            let outcome = Ok(Acknowledgement::Failed);
            match step {
                "failed" => {
                    reminders.fired(Fired { firing, outcome }, Some(now));
                }
                "unsent" => reminders.unsent(firing, now),
                _ => {
                    now = now.saturating_after(ms(100));
                    assert!(
                        reminders
                            .fire(now, Duration::ZERO, true, typed)
                            .firings
                            .is_empty(),
                        "fired at once"
                    );
                    let late = Fired { firing, outcome };
                    reminders.fired(late, Some(now));
                }
            }
            reminders = reminders.clone();
            let due = reminders.table.earliest().unwrap();
            waits.push(due.since(now));
            now = due;
        }
        assert_eq!(waits, [10, 10, 20, 10, 40, 50].map(ms));
    }
}
