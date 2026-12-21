//! Timers of grains, made of ordinary grains.
//!
//! - [`Timers`] serves [`TimerApi`] on every silo: grains start and stop their
//!   timers through it, and it hands each start or stop to the book of the
//!   target grain.
//! - [`ReminderBook`] is the virtual grain behind [`ReminderBookApi`], one per
//!   target grain, placed wherever the directory says: it keeps every timer of
//!   its grain, whichever silo started it, and runs each as a task of its own
//!   silo.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::poll_fn;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use duplicate::duplicate;
use futures_util::future::select;
use hashbrown::HashMap;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::InterfaceId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::DecodeMail;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;

use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::CodecOf;
use crate::cluster::encode_mail;
use crate::config::Pacing;
use crate::config::TimersConfig;
use crate::context::Cx;
use crate::host::Host;
use crate::host::Implemented;

/// The timers of one grain of interface `I`, delivering requests `Q`: the
/// book that [`Timers`] hands every start and stop of a timer of that grain
/// to, from whichever silo, so that a timer is one timer across the cluster.
///
/// A book is keyed by its grain's key and placed wherever the directory
/// says, first on the silo that asks for it. It keeps its timers in memory
/// only: they end with its activation, when its silo drains, is fenced or
/// stops, and nothing starts them again until the grain does.
#[teatro::interface(
    name = "_teatro.reminder.book",
    version = 1,
    key = I::Key,
    placement = Anywhere,
    params = &[InterfaceId::of::<I>()],
)]
pub trait ReminderBookApi<I: GrainInterface, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[local]
    fn arm(_: Arm<Q>);
    #[accepts]
    fn arm_encoded(_: ArmEncoded);
    #[accepts]
    fn disarm(_: Disarm);
}

/// Start or replace the timer `name`: deliver `request` to the book's grain
/// after `due`, then every `period`, spaced as `pacing` says. A book on the
/// silo that started the timer takes it as it is; one on another silo
/// takes it as an [`ArmEncoded`].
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
    const NAME: &'static str = "_teatro.reminder.book.arm";
    type Reply = ();
}

/// [`Arm`], crossing to the silo that holds the book: its request travels
/// as the message whose fingerprint is `message`, encoded as `payload`, and
/// that silo decodes it with its route of the grain's interface. A book
/// that cannot decode it answers no reply and keeps the timer it had.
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
    const NAME: &'static str = "_teatro.reminder.book.arm_encoded";
    type Reply = ();
}

/// Stop the timer `name`, if it is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Disarm {
    /// The timer.
    pub name: ReminderName,
}

impl Message for Disarm {
    const NAME: &'static str = "_teatro.reminder.book.disarm";
    type Reply = ();
}

/// The grain behind [`ReminderBookApi`]: the timers of one grain of
/// interface `I`, each running as a task that the silo's spawner grain
/// starts, and ending when stopped, replaced or when this grain is dropped,
/// as it is when its activation ends. Requests are cloned for each
/// delivery, or decoded again when they came encoded.
///
/// Each task listens on a channel of `C` whose only sender the book drops
/// to stop it. Periodic deliveries are spaced as each timer's [`Pacing`]
/// says, and a delivery that finds the target's mailbox full waits for
/// room, delaying the next ones. A delivery for a grain another silo holds
/// goes there encoded with the silo's codec, as [`TimerApi`] says. A `due`
/// too far away to represent never fires.
///
/// Hosted with [`local::host_timers`](crate::local::host_timers) or
/// [`shared::host_timers`](crate::shared::host_timers), which keep it in
/// memory only.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct ReminderBook<I: GrainInterface, Q, C: Channels> {
    running: HashMap<ReminderName, C::Sender<Infallible>>,
    requests: PhantomData<fn() -> (I, Q)>,
}

impl<I: GrainInterface, Q, C: Channels> fmt::Debug for ReminderBook<I, Q, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReminderBook")
            .field("running", &self.running.len())
            .finish()
    }
}

impl<I: GrainInterface, Q: 'static, C: Channels> Grain for ReminderBook<I, Q, C> {
    type Interface = ReminderBookApi<I, Q>;
    type Error = NoReply;
}

impl<I: GrainInterface, Q: 'static, C: Channels> Virtual for ReminderBook<I, Q, C> {}

/// The grain behind [`TimerApi`] on one silo, the way grains of interface
/// `I` start and stop their timers: it hands each to the
/// [`ReminderBook`] of the target grain, wherever the directory places it,
/// and answers once the book did, so a grain that started a timer and then
/// stops it, or moved to another silo since, reaches the same timer. A
/// start whose request this silo cannot encode for another silo holding
/// the book is answered with no reply, as one no book took.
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
/// A silo holds one as a field and routes both hosts in one line, `Q` being
/// what the silo's route of `I` carries:
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     TimerApi<LampApi, _> => lamp_timers,
/// });
/// ```
pub struct TimerHosts<I: GrainInterface, S: Silo, Q: 'static = <I as GrainInterface>::Request> {
    /// The host of [`TimerApi`].
    pub front: Host<TimerApi<I, Q>, S>,
    /// The host of [`ReminderBookApi`].
    pub books: Host<ReminderBookApi<I, Q>, S>,
}

impl<I: GrainInterface, S: Silo, Q: 'static> TimerHosts<I, S, Q> {
    /// Hosts that reach no timers, for a silo that never starts any.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            front: Host::nothing(),
            books: Host::nothing(),
        }
    }
}

impl<I: GrainInterface, S: Silo, Q: 'static> fmt::Debug for TimerHosts<I, S, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerHosts")
            .field("front", &self.front)
            .field("books", &self.books)
            .finish()
    }
}

/// What a timer delivers: the request as its silo started it, or the
/// message it crossed as, decoded again for each delivery.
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

/// [`Arm`] with its request encoded for the silo that holds the book;
/// `None` when this silo cannot encode it.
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

struct Ticking<S: 'static, I: GrainInterface, Q, C: Channels> {
    silo: &'static S,
    target: I::Key,
    due: Duration,
    period: Option<Duration>,
    pacing: Pacing,
    request: Request<Q>,
    halted: C::Receiver<Infallible>,
}

fn sleep_until<B: Binding>(binding: &B, at: Option<Duration>) -> Option<B::Sleep> {
    at.map(|at| binding.sleep(at.saturating_sub(binding.now())))
}

fn next_due(pacing: Pacing, due: Duration, now: Duration, period: Duration) -> Option<Duration> {
    match pacing {
        Pacing::FixedDelay => now.checked_add(period),
        Pacing::FixedRate => due
            .checked_add(period)
            .filter(|at| *at > now)
            .or_else(|| now.checked_add(period)),
    }
}

impl<I: GrainInterface, Q, C: Channels> ReminderBook<I, Q, C> {
    fn disarm(&mut self, name: ReminderName) {
        self.running.remove(&name);
    }

    /// Replace the timer `name` with one delivering `request`, returning
    /// the task to run it.
    fn arm<S: Silo>(
        &mut self,
        cx: &Cx<S, ReminderBookApi<I, Q>>,
        name: ReminderName,
        (due, period, pacing): (Duration, Option<Duration>, Pacing),
        request: Request<Q>,
    ) -> Ticking<S, I, Q, C>
    where
        Q: 'static,
    {
        self.disarm(name);
        let (halt, halted) = C::channel(Capacity::ONE);
        self.running.insert(name, halt);
        Ticking {
            silo: cx.silo(),
            target: cx.id().key().clone(),
            due,
            period,
            pacing,
            request,
            halted,
        }
    }
}

duplicate! {
    [
        handle_trait maybe_send shared_bounds sender_bounds;
        [LocalHandle] [] [] [];
        [Handle] [+ Send] [+ Send + Sync] [C::Sender<Infallible>: Send,];
    ]
    impl<A, I, Q, C> handle_trait<Disarm, A> for ReminderBook<I, Q, C>
    where
        A: teatro::Activation<Interface = ReminderBookApi<I, Q>>,
        I: GrainInterface<Key: Hash shared_bounds>,
        Q: 'static,
        C: Channels,
        sender_bounds
    {
        fn handle(
            &mut self,
            Disarm { name }: Disarm,
            _: &mut A,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.disarm(name);
            ready(Ok(()))
        }
    }
}

macro_rules! flavor {
    (
        $flavor:ident,
        $spawn_name:ident,
        $handle:ident,
        $task:ty,
        $deliver:ident,
        $host:ident,
        [$($send:tt)*],
        [$($ticking:tt)*],
        [$($spawn:tt)*],
        [$($book:tt)*],
        [$($front:tt)*]
    ) => {
        impl<S, I, Q, C> Ticking<S, I, Q, C>
        where
            S: Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>,
            I: GrainInterface<Key: Hash>,
            Q: Clone,
            C: Channels,
            CodecOf<S>: teatro::runtime::Encode<I::Key>,
            Implemented<I, S>: From<Q>,
            $($ticking)*
        {
            async fn $flavor(self) {
                let Self {
                    silo,
                    target,
                    due,
                    period,
                    pacing,
                    request,
                    mut halted,
                } = self;
                let fire = async {
                    let mut at = silo.binding().now().checked_add(due);
                    loop {
                        let sleeping = sleep_until(silo.binding(), at);
                        match sleeping {
                            Some(sleeping) => sleeping.await,
                            None => pending().await,
                        }
                        if let Some(request) = request.of::<S, I>(silo) {
                            let _gone = crate::delivery::$flavor::deliver_anywhere(
                                silo,
                                target.clone(),
                                request,
                            )
                            .await;
                        }
                        let Some(period) = period else { break };
                        at = at.and_then(|due| next_due(pacing, due, silo.binding().now(), period));
                    }
                };
                let halt = poll_fn(|cx| C::poll_recv(&mut halted, cx));
                let _stopped = select(pin!(fire), pin!(halt)).await;
            }

            /// Hand this timer's task to the silo's spawner grain.
            fn $spawn_name(self) -> impl Future<Output = Result<(), NoReply>> $($send)*
            where
                S: Route<teatro::system::SpawnApi<$task>>,
                Q: 'static,
                $($spawn)*
            {
                let silo = self.silo;
                let task: $task = Box::pin(self.$flavor());
                let spawner = GrainId::<teatro::system::SpawnApi<$task>>::new(());
                let started = crate::context::Client::new(silo)
                    .$deliver(&spawner, teatro::system::Spawn(task).into());
                async move {
                    let _refused = started.await;
                    Ok(())
                }
            }
        }

        impl<S, I, Q, C> $handle<Arm<Q>, Cx<S, ReminderBookApi<I, Q>>> for ReminderBook<I, Q, C>
        where
            S: Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>
                + Route<teatro::system::SpawnApi<$task>>,
            I: GrainInterface<Key: Hash>,
            Q: Clone + 'static,
            C: Channels,
            CodecOf<S>: teatro::runtime::Encode<I::Key>,
            Implemented<I, S>: From<Q>,
            $($ticking)*
            $($spawn)*
            $($book)*
        {
            fn handle(
                &mut self,
                Arm { name, due, period, pacing, request }: Arm<Q>,
                cx: &mut Cx<S, ReminderBookApi<I, Q>>,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                self.arm(cx, name, (due, period, pacing), Request::Typed(request)).$spawn_name()
            }
        }

        impl<S, I, Q, C> $handle<ArmEncoded, Cx<S, ReminderBookApi<I, Q>>> for ReminderBook<I, Q, C>
        where
            S: Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>
                + Route<teatro::system::SpawnApi<$task>>,
            I: GrainInterface<Key: Hash>,
            Q: Clone + 'static,
            C: Channels,
            CodecOf<S>: teatro::runtime::Encode<I::Key>,
            Implemented<I, S>: From<Q>,
            $($ticking)*
            $($spawn)*
            $($book)*
        {
            fn handle(
                &mut self,
                armed: ArmEncoded,
                cx: &mut Cx<S, ReminderBookApi<I, Q>>,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                let ArmEncoded { name, due, period, pacing, message, payload } = armed;
                let request = Request::Encoded(Fingerprint::from(message), payload);
                let decodes = request.of::<S, I>(cx.silo()).is_some();
                let spawned = decodes.then(|| self.arm(cx, name, (due, period, pacing), request).$spawn_name());
                async move {
                    match spawned {
                        Some(spawned) => spawned.await,
                        None => Err(NoReply),
                    }
                }
            }
        }

        impl<S, I, Q> $handle<Start<I, Q>, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
        where
            S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<ReminderBookApi<I, Q>>,
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            CodecOf<S>: teatro::runtime::Encode<I::Key>
                + teatro::runtime::Encode<ArmEncoded>
                + teatro::runtime::Encode<Disarm>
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
                $flavor::arm::<S, I, Q>(cx.silo(), target.key().clone(), self.arm(name, start))
            }
        }

        impl<S, I, Q> $handle<Stop, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
        where
            S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<ReminderBookApi<I, Q>>,
            I: GrainInterface<Key: Hash>,
            Q: 'static,
            CodecOf<S>: teatro::runtime::Encode<I::Key>
                + teatro::runtime::Encode<ArmEncoded>
                + teatro::runtime::Encode<Disarm>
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
                let called = crate::delivery::$flavor::call::<S, ReminderBookApi<I, Q>, Disarm>(
                    cx.silo(),
                    None,
                    target.key().clone(),
                    disarm,
                );
                async move { called.await.map_err(|_undelivered| NoReply)?.reply().await }
            }
        }

        pub(crate) mod $flavor {
            use core::hash::Hash;

            use teatro::GrainInterface;
            use teatro::NoReply;
            use teatro::runtime::EncodeMail;
            use teatro::system::TimerApi;

            use super::Arm;
            use super::ArmEncoded;
            use super::ReminderBook;
            use super::ReminderBookApi;
            use super::TimerHosts;
            use super::Timers;
            use super::encoded;
            use crate::activation::$flavor::{$host, PinAll};
            use crate::binding::{Binding, Capacity, Channels as _, Route, Silo};
            use crate::cluster::CodecOf;
            use crate::config::TimersConfig;
            use crate::context::Awaiting;
            use crate::delivery::$flavor::Refusal;
            use crate::host::{Boot, ChannelsOf, Implemented, Sink};

            /// Start the timer `arm` on the book of the grain `key`: as it
            /// is on this silo, or encoded for the silo that holds the book,
            /// and wait until the book took it.
            pub(crate) async fn arm<S, I, Q>(silo: &'static S, key: I::Key, arm: Arm<Q>) -> Result<(), NoReply>
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<ReminderBookApi<I, Q>>,
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                CodecOf<S>: teatro::runtime::Encode<I::Key>
                    + teatro::runtime::Encode<ArmEncoded>
                    + teatro::runtime::Decode<()>,
                Implemented<I, S>: From<Q>,
                $($front)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let forwarded = crate::delivery::$flavor::forward_to::<ReminderBookApi<I, Q>, S, _>(
                    silo,
                    key,
                    (arm, Sink::awaiting(sender)),
                    None,
                    |key, (arm, sink)| crate::host::Envelope::message(key, arm, sink, None),
                )
                .await;
                let (key, arm) = match forwarded {
                    Ok(()) => return Awaiting::<S, ()>::new(silo, receiver).reply().await,
                    Err(Refusal::Refused(_) | Refusal::Fenced(..)) => return Err(NoReply),
                    Err(Refusal::Remote(_, key, (arm, _sink))) => (key, arm),
                };
                let encoded = encoded::<S, I, Q>(silo, arm).ok_or(NoReply)?;
                crate::delivery::$flavor::call::<S, ReminderBookApi<I, Q>, ArmEncoded>(silo, None, key, encoded)
                    .await
                    .map_err(|_undelivered| NoReply)?
                    .reply()
                    .await
            }

            /// Host the timers of grains of interface `I` that deliver
            /// requests `Q`: the [`Timers`] grain grains reach them
            /// through, configured by `config`, pinned for every key, and
            /// the [`ReminderBook`]s keeping them, activated on demand
            /// where the directory places them, first on this silo, and
            /// kept in memory only, with no store.
            ///
            /// The silo routes [`TimerApi`] and [`ReminderBookApi`] through
            /// the two hosts returned, in one line of
            /// [`routes!`](crate::routes).
            pub fn host_timers<I, S, Q>(boot: &mut Boot<S>, config: TimersConfig) -> TimerHosts<I, S, Q>
            where
                I: GrainInterface,
                S: Silo + Route<ReminderBookApi<I, Q>, Mail = <ReminderBookApi<I, Q> as GrainInterface>::Request>,
                Q: 'static,
                Timers<I, Q>: PinAll<S, Interface = TimerApi<I, Q>>,
                ReminderBook<I, Q, <S::Binding as Binding>::Channels>:
                    $host<S, Interface = ReminderBookApi<I, Q>, Mail = crate::host::Mail<ReminderBookApi<I, Q>, S>>,
            {
                let front = Timers::<I, Q>::new(config).hosted(boot, config.front);
                let books = <ReminderBook<I, Q, <S::Binding as Binding>::Channels> as $host<S>>::host(
                    boot,
                    config.books,
                );
                TimerHosts { front, books }
            }
        }
    };
}

flavor!(
    local,
    spawn_local,
    LocalHandle,
    crate::binding::LocalTask,
    deliver_local,
    HostUnstored,
    [],
    [],
    [],
    [],
    []
);

flavor!(
    shared,
    spawn_shared,
    Handle,
    crate::binding::SendTask,
    deliver,
    HostUnstored,
    [+ Send],
    [
        S: Sync,
        I::Key: Send + Sync,
        Q: Send + Sync,
        Implemented<I, S>: Send,
        C::Receiver<Infallible>: Send,
        <S::Binding as Binding>::Channels: crate::binding::SendChannels,
        <S::Binding as Binding>::Sleep: Send,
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
    ],
    [
        crate::host::Envelope<teatro::system::SpawnApi<crate::binding::SendTask>, S, crate::host::Mail<teatro::system::SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Envelope<crate::ActivatorApi<teatro::system::SpawnApi<crate::binding::SendTask>, S, crate::host::Mail<teatro::system::SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Mailbox<teatro::system::SpawnApi<crate::binding::SendTask>, S, crate::host::Mail<teatro::system::SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<teatro::system::SpawnApi<crate::binding::SendTask>, S, crate::host::Mail<teatro::system::SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
        crate::host::Resolution<teatro::system::SpawnApi<crate::binding::SendTask>, S, crate::host::Mail<teatro::system::SpawnApi<crate::binding::SendTask>, S>>: Send,
        crate::host::Resolver<teatro::system::SpawnApi<crate::binding::SendTask>, S, crate::host::Mail<teatro::system::SpawnApi<crate::binding::SendTask>, S>>: Send,
    ],
    [
        I::Key: Sync,
        C::Sender<Infallible>: Send,
    ],
    [
        S: Sync,
        I::Key: Send + Sync,
        Q: Send,
        <S::Binding as Binding>::Channels: crate::binding::SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        crate::host::Envelope<ReminderBookApi<I, Q>, S, crate::host::Mail<ReminderBookApi<I, Q>, S>>: Send,
        crate::host::Envelope<crate::ActivatorApi<ReminderBookApi<I, Q>, S, crate::host::Mail<ReminderBookApi<I, Q>, S>>, S>: Send,
        crate::host::Mailbox<ReminderBookApi<I, Q>, S, crate::host::Mail<ReminderBookApi<I, Q>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<ReminderBookApi<I, Q>, S, crate::host::Mail<ReminderBookApi<I, Q>, S>>, S>: Send,
        crate::host::Resolution<ReminderBookApi<I, Q>, S, crate::host::Mail<ReminderBookApi<I, Q>, S>>: Send,
        crate::host::Resolver<ReminderBookApi<I, Q>, S, crate::host::Mail<ReminderBookApi<I, Q>, S>>: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
        crate::host::Envelope<crate::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        crate::host::Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
    ]
);
