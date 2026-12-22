//! Timers of grains, made of ordinary grains.
//!
//! - [`Timers`] serves [`TimerApi`] on every silo: grains start and stop their
//!   timers through it, and it hands each start or stop to the reminder grain
//!   of the target grain.
//! - [`Reminders`] is the stored virtual grain behind [`RemindersApi`], one per
//!   target grain, placed wherever the directory says: its state is the table
//!   of every timer of its grain, whichever silo started it.
//! - The silo's [`Clock`](crate::Clock) tells a reminder grain with [`Due`]
//!   when its earliest timer is due, and the reminder grain then delivers what
//!   is due to its grain as one-way messages.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::hash::Hash;
use core::hash::Hasher;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::LocalDispatch;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::DecodeMail;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;
use teatro::system::Start;
use teatro::system::TimerApi;

use crate::binding::Route;
use crate::binding::Silo;
use crate::clock::ClockApi;
use crate::cluster::CodecOf;
use crate::cluster::encode_mail;
use crate::config::Pacing;
use crate::config::TimersConfig;
use crate::host::Host;
use crate::host::Implemented;
use crate::stored::Stored;

/// The reminder grain of one grain of interface `I`, delivering requests
/// `Q`: it keeps every timer of that grain, which [`Timers`] hands it from
/// whichever silo, so that a timer is one timer across the cluster.
///
/// A reminder grain is keyed by its grain's key and placed wherever the
/// directory says, first on the silo that asks for it.
#[teatro::interface(
    name = "_teatro.reminders",
    version = 1,
    key = I::Key,
    placement = Anywhere,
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
}

/// The reminder grain did not keep the timer: the silo's clock wakes as
/// many grains as it may, or the request came encoded and this silo cannot
/// decode it. The grain keeps the timers it had.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NotArmed;

/// Start or replace the timer `name`: deliver `request` to the reminder
/// grain's grain after `due`, then every `period`, spaced as `pacing` says.
/// A reminder grain on the silo that started the timer takes it as it is;
/// one on another silo takes it as an [`ArmEncoded`].
pub struct Arm<Q> {
    /// The timer.
    pub name: ReminderName,
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries; `None` fires once.
    pub period: Option<Duration>,
    /// How later deliveries are spaced.
    pub pacing: Pacing,
    /// Request delivered to the grain.
    pub request: Q,
}

impl<Q> fmt::Debug for Arm<Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Arm")
            .field("name", &self.name)
            .field("due", &self.due)
            .field("period", &self.period)
            .field("pacing", &self.pacing)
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
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries; `None` fires once.
    pub period: Option<Duration>,
    /// How later deliveries are spaced.
    pub pacing: Pacing,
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

/// One timer of a reminder grain's table.
#[derive(Clone)]
struct Entry<Q> {
    /// When it is next due; `None` when that is too far away to represent,
    /// and it never fires.
    due: Option<Duration>,
    period: Option<Duration>,
    pacing: Pacing,
    request: Request<Q>,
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
    At(Duration),
}

/// The grain behind [`RemindersApi`]: the timers of one grain of interface
/// `I`, as a table from each timer's name to when it is next due, how it
/// repeats and the request it delivers. It is an ordinary stored virtual
/// grain, saved by the store its host was given after each turn that
/// starts, stops or ends a timer. A periodic firing only moves its timer to
/// the next deadline and defers its save as the host allows, so that the
/// table is saved once as the grain retires, drains or is fenced, or within
/// the host's `defer_for`. With a durable store, a crash before that save
/// loses it, and after the reload the firings made since the last save
/// repeat once, collapsed into one late firing: periodic timers are at least
/// once.
///
/// It tells the silo's [`Clock`](crate::Clock) its earliest deadline, and
/// only that: the clock wakes it with [`Due`], which activates it again if
/// it retired meanwhile, and it then delivers each timer that is due to its
/// grain as a one-way message, where the grain lives, encoded for the silo
/// that holds it when another does. Periodic deliveries are spaced as each
/// timer's [`Pacing`] says. Requests are cloned for each delivery, or
/// decoded again when they came encoded.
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
/// When its silo drains, the silo's clock tells it once that it is due, and
/// that `Due` reaches it on the silo where it lives next, which it then
/// tells its deadline: with a store all silos share, its timers keep
/// firing there on schedule, a firing that fell due during the move late
/// by at most the move, and with a store of each silo's own they are lost
/// with the table. Deadlines are kept on the binding's monotonic clock, so
/// the schedule holds across silos that share that clock's origin, such as
/// silos of one process; on another process they fall due early or late
/// by the difference of the origins. A silo that is fenced keeps its clock: its
/// `Due`s wait out the fence, up to the silo's response timeout, and reach the
/// grain where it lives next. A `Due` is a call, and one the grain did not
/// answer, given up on its way or answered too late, is sent again after the
/// clock's [`retry`](crate::ClockConfig::retry), unless the grain told its
/// deadline meanwhile; the grain may so take a `Due` more than once, and a
/// `Due` with nothing due delivers nothing. Nothing wakes a reminder grain
/// whose silo crashed, or stays cut off from the directory, until something
/// touches it.
///
/// A copy of the grain, such as a store keeps, forgets what the activation
/// told the clock.
///
/// Hosted with [`local::host_timers`](crate::local::host_timers) or
/// [`shared::host_timers`](crate::shared::host_timers).
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct Reminders<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    table: HashMap<ReminderName, Entry<Q>>,
    told: Told,
    interface: PhantomData<fn() -> I>,
}

impl<I: GrainInterface, Q: Clone> Clone for Reminders<I, Q> {
    fn clone(&self) -> Self {
        Self {
            table: self.table.clone(),
            told: Told::Unknown,
            interface: PhantomData,
        }
    }
}

impl<I: GrainInterface, Q> fmt::Debug for Reminders<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reminders")
            .field("timers", &self.table.len())
            .field("told", &self.told)
            .finish()
    }
}

impl<I: GrainInterface, Q: 'static> Grain for Reminders<I, Q> {
    type Interface = RemindersApi<I, Q>;
    type Error = NoReply;
}

impl<I: GrainInterface, Q: 'static> Virtual for Reminders<I, Q> {}

fn next_due(pacing: Pacing, due: Duration, now: Duration, period: Duration) -> Option<Duration> {
    match pacing {
        Pacing::FixedDelay => now.checked_add(period),
        Pacing::FixedRate => due
            .checked_add(period)
            .filter(|at| *at > now)
            .or_else(|| now.checked_add(period)),
    }
}

impl<I: GrainInterface, Q: Clone> Reminders<I, Q> {
    /// The deadline the clock should hold for this grain, if any.
    fn earliest(&self) -> Option<Duration> {
        self.table.values().filter_map(|entry| entry.due).min()
    }

    /// What the clock should hold for this grain, when it does not know it
    /// yet.
    fn untold(&self) -> Option<Told> {
        let wanted = self.earliest().map_or(Told::Nothing, Told::At);
        (self.told != wanted).then_some(wanted)
    }

    /// Put `entry` under `name`, returning the one it replaces.
    fn put(&mut self, name: ReminderName, entry: Entry<Q>) -> Option<Entry<Q>> {
        self.table.insert(name, entry)
    }

    /// Put back what [`put`](Self::put) replaced.
    fn restore(&mut self, name: ReminderName, before: Option<Entry<Q>>) {
        match before {
            Some(before) => {
                self.table.insert(name, before);
            }
            None => {
                self.table.remove(&name);
            }
        }
    }

    /// The timers due at `now`, with what each delivers.
    fn due(&self, now: Duration) -> Vec<(ReminderName, Request<Q>)> {
        self.table
            .iter()
            .filter(|(_, entry)| entry.due.is_some_and(|due| due <= now))
            .map(|(name, entry)| (*name, entry.request.clone()))
            .collect()
    }

    /// Schedule the timer `name` again after it fired at `now`, or remove
    /// it when it fires once: what changed in the table.
    fn fired(&mut self, name: ReminderName, now: Duration) -> Change {
        let Some(entry) = self.table.get_mut(&name) else {
            return Change::Nothing;
        };
        if let (Some(period), Some(due)) = (entry.period, entry.due) {
            entry.due = next_due(entry.pacing, due, now, period);
            Change::Deadlines
        } else {
            self.table.remove(&name);
            Change::Timers
        }
    }

    /// How the turn that left this table ends: cleared once empty, saved
    /// when it changed which timers exist, deferred as the host allows when
    /// only periodic timers moved on to their next deadline, and skipped
    /// otherwise.
    fn persistence(&self, change: Change) -> teatro::Persistence {
        match change {
            _ if self.table.is_empty() => teatro::Persistence::Clear,
            Change::Timers => teatro::Persistence::Save,
            Change::Deadlines => teatro::Persistence::Defer,
            Change::Nothing => teatro::Persistence::Skip,
        }
    }
}

/// What a turn changed in a reminder grain's table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    /// Nothing.
    Nothing,
    /// Only the next deadlines of periodic timers that fired.
    Deadlines,
    /// Which timers exist, or what they deliver and when.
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
        due,
        period,
        pacing,
        request,
    } = arm;
    let mail = Implemented::<I, S>::from(request);
    let (message, payload) = encode_mail::<S, <S as Route<I>>::Implements>(silo, &mail)?;
    Some(ArmEncoded {
        name,
        due,
        period,
        pacing,
        message: message.get(),
        payload: payload.as_ref().to_vec(),
    })
}

/// The grain behind [`TimerApi`] on one silo, the way grains of interface
/// `I` start and stop their timers: it hands each to the [`Reminders`]
/// grain of the target grain, wherever the directory places it, and answers
/// once that grain did, so a grain that started a timer and then stops it,
/// or moved to another silo since, reaches the same timer. A start the
/// reminder grain did not keep, or whose request this silo cannot encode
/// for another silo holding the reminder grain, is answered with no reply.
///
/// It stays because grains reach their timers through
/// [`LocalSetTimer`](teatro::system::LocalSetTimer), a capability of their
/// context that calls a grain pinned on their silo, and because a typed
/// request crosses to a reminder grain on another silo only encoded with
/// the starting silo's codec.
///
/// One instance serves every timer of `I` on its silo: hosted by
/// [`local::host_timers`](crate::local::host_timers) or
/// [`shared::host_timers`](crate::shared::host_timers) for all keys.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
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
    fn arm(&self, name: &str, start: Start<I, Q>) -> Arm<Q> {
        Arm {
            name: ReminderName::new(name),
            due: start.due,
            period: start.period,
            pacing: self.config.pacing,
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
/// A silo holds one as a field and routes its hosts in one line, `Q` being
/// what the silo's route of `I` carries, next to the route of the silo's
/// clock:
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     ClockApi<Local> => clock,
///     TimerApi<LampApi, _> => lamp_timers,
/// });
/// ```
pub struct TimerHosts<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    /// The host of [`TimerApi`].
    pub front: Host<TimerApi<I, Q>, S>,
    /// The hosts of [`RemindersApi`] and of its store.
    pub reminders: Stored<Reminders<I, Q>, S>,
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
        }
    }
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for TimerHosts<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerHosts")
            .field("front", &self.front)
            .field("reminders", &self.reminders)
            .finish()
    }
}

macro_rules! flavor {
    (
        $flavor:ident,
        $handle:ident,
        $task:ty,
        $kind:ty,
        $request:ident,
        $post:ident,
        [$($send:tt)*],
        [$($wake:tt)*],
        [$($reminders:tt)*],
        [$($front:tt)*]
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
            fn due(&self) -> $task {
                let silo = self.silo;
                let key = self.key.clone();
                Box::pin(async move {
                    let grain = GrainId::<J>::new(key.clone());
                    let told = match crate::context::Client::new(silo).$request::<J, Due>(&grain, Due).await {
                        Ok(awaiting) => awaiting.reply().await,
                        Err(_) => Err(CallError::Refused),
                    };
                    if told.is_ok() {
                        return;
                    }
                    let wake: Box<<$kind as crate::clock::ClockFlavor>::Wake> = Box::new(Self { silo, key });
                    let clock = GrainId::<ClockApi<$kind>>::new(());
                    let missed = crate::clock::Missed::<$kind> { wake };
                    let _clock_gone = crate::context::Client::new(silo).$post::<ClockApi<$kind>, _>(&clock, missed).await;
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
                let Some(wanted) = self.untold() else {
                    return Ok(());
                };
                let at = match wanted {
                    Told::At(at) => Some(at),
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
                    Err(_) => Err(CallError::Refused),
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
            use core::time::Duration;

            use teatro::{Activation as _, GrainInterface, NoReply, Persist as _};
            use teatro::system::{ReminderName, Start, Stop, StoreApi, TimerApi};
            use teatro::runtime::{EncodeMail, DecodeMail, Fingerprint};

            use super::{
                Arm, ArmEncoded, Disarm, Due, Entry, NotArmed, Reminders, RemindersApi, Request,
                TimerHosts, Timers, Waking, encoded,
            };
            use crate::activation::$flavor::{HostVirtual, PinAll, host_stored};
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo};
            use crate::clock::ClockApi;
            use crate::cluster::CodecOf;
            use crate::config::TimersConfig;
            use crate::context::{Awaiting, Cx};
            use crate::delivery::$flavor::Refusal;
            use crate::host::{Boot, ChannelsOf, Implemented, Sink};
            use crate::stored::{StoredConfig, Stores};

            type Api<I, Q> = RemindersApi<I, Q>;


                /// Put the timer `name`, telling the clock; on refusal,
                /// keep the table as it was.
            async fn keep<S, I, Q>(
                reminders: &mut Reminders<I, Q>,
                    cx: &mut Cx<S, Api<I, Q>>,
                    name: ReminderName,
                    entry: Entry<Q>,
                ) -> Result<(), NotArmed>
                where
                    S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I>,
                    I: GrainInterface<Key: Hash>,
                    Q: Clone + 'static,
                    Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                    $($reminders)*
                {
                    let before = reminders.put(name, entry);
                    let key = cx.id().key().clone();
                    let told = reminders.$flavor(cx.silo(), &key).await;
                    if told.is_err() {
                        reminders.restore(name, before);
                    }
                    cx.persist(reminders.persistence(told.is_ok().into()));
                    told
                }

            fn entry<Q>(
                now: Duration,
                (due, period, pacing): (Duration, Option<Duration>, crate::config::Pacing),
                request: Request<Q>,
            ) -> Entry<Q> {
                Entry { due: now.checked_add(due), period, pacing, request }
            }

            impl<S, I, Q> teatro::$handle<Arm<Q>, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    Arm { name, due, period, pacing, request }: Arm<Q>,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<Result<(), NotArmed>, NoReply> {
                    let now = cx.silo().binding().now();
                    let entry = entry(now, (due, period, pacing), Request::Typed(request));
                    Ok(keep(self, cx, name, entry).await)
                }
            }

            impl<S, I, Q> teatro::$handle<ArmEncoded, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I, Implements: DecodeMail<CodecOf<S>>>,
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
                    let ArmEncoded { name, due, period, pacing, message, payload } = armed;
                    let request = Request::Encoded(Fingerprint::from(message), payload);
                    if request.of::<S, I>(cx.silo()).is_none() {
                        cx.persist(teatro::Persistence::Skip);
                        return Ok(Err(NotArmed));
                    }
                    let now = cx.silo().binding().now();
                    let entry = entry(now, (due, period, pacing), request);
                    Ok(keep(self, cx, name, entry).await)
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
                    let removed = self.table.remove(&name).is_some();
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
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(&mut self, Due: Due, cx: &mut Cx<S, Api<I, Q>>) -> Result<(), NoReply> {
                    let silo = cx.silo();
                    let key = cx.id().key().clone();
                    let due = self.due(silo.binding().now());
                    let mut change = super::Change::Nothing;
                    for (name, request) in due {
                        if let Some(request) = request.of::<S, I>(silo) {
                            let _gone = crate::delivery::$flavor::deliver_anywhere::<I, S>(silo, key.clone(), request).await;
                        }
                        change = change.max(self.fired(name, silo.binding().now()));
                    }
                    self.told = super::Told::Unknown;
                    let _kept_for_its_deadline = self.$flavor(silo, &key).await;                    cx.persist(self.persistence(change));
                    Ok(())
                }
            }

            impl<S, I, Q> teatro::$handle<Start<I, Q>, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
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
                fn handle(
                    &mut self,
                    start: Start<I, Q>,
                    cx: &mut Cx<S, TimerApi<I, Q>>,
                ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                    let (target, name) = cx.id().key().clone();
                    arm::<S, I, Q>(cx.silo(), target.key().clone(), self.arm(name, start))
                }
            }

            impl<S, I, Q> teatro::$handle<Stop, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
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
                fn handle(
                    &mut self,
                    Stop: Stop,
                    cx: &mut Cx<S, TimerApi<I, Q>>,
                ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                    let (target, name) = cx.id().key().clone();
                    let disarm = Disarm { name: ReminderName::new(name) };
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
                    None,
                    |key, (arm, sink)| crate::host::Envelope::message(key, arm, sink, None),
                )
                .await;
                let (key, arm) = match forwarded {
                    Ok(()) => {
                        let kept = Awaiting::<S, Result<(), NotArmed>>::new(silo, receiver).reply().await;
                        return kept?.map_err(|NotArmed| NoReply);
                    }
                    Err(Refusal::Refused(_) | Refusal::Fenced(..)) => return Err(NoReply),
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
            /// grains activated on demand where the directory places
            /// them, first on this silo, together with the store `stores`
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
            /// A periodic firing defers its save as `config.reminders`
            /// allows, so a reminder grain saves once as it retires rather
            /// than at every firing. With a durable store, a crash before
            /// that save makes the firings since the last save repeat once
            /// after the reload: periodic timers are at least once.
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
                S: Silo + Route<Api<I, Q>, Mail = <Api<I, Q> as GrainInterface>::Request>,
                Q: 'static,
                Timers<I, Q>: PinAll<S, Interface = TimerApi<I, Q>>,
                Reminders<I, Q>: HostVirtual<S, Interface = Api<I, Q>, Mail = crate::host::Mail<Api<I, Q>, S>>,
                P: Stores<Reminders<I, Q>, Grain: PinAll<S, Interface = StoreApi<Reminders<I, Q>>>>,
            {
                let front = Timers::<I, Q>::new(config).hosted(boot, config.front);
                let stored = StoredConfig { grains: config.reminders, store: config.store };
                let reminders = host_stored::<Reminders<I, Q>, S, P>(boot, stored, stores);
                TimerHosts { front, reminders }
            }
        }
    };
}

flavor!(
    local,
    LocalHandle,
    crate::binding::LocalTask,
    crate::clock::Local,
    request_local,
    post_local,
    [],
    [],
    [],
    []
);

flavor!(
    shared,
    Handle,
    crate::binding::SendTask,
    crate::clock::Shared,
    request,
    post,
    [+ Send],
    [
        S: Sync,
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
        crate::host::Envelope<ClockApi<crate::clock::Shared>, S>: Send,
        crate::host::Envelope<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
        crate::host::Envelope<crate::ActivatorApi<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>, S>: Send,
        crate::host::Mailbox<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>, S>: Send,
        crate::host::Resolution<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
        crate::host::Resolver<ClockApi<crate::clock::Shared>, S, crate::host::Mail<ClockApi<crate::clock::Shared>, S>>: Send,
        crate::host::Mailbox<ClockApi<crate::clock::Shared>, S>: Send,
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
    ]
);
