//! A test suite every binding runs to show it hosts grains by the rules of
//! [`teatro::runtime`].
//!
//! A binding implements [`Harness`] and expands
//! [`conformance_tests!`](crate::conformance_tests) in an integration test:
//!
//! ```ignore
//! teatro_silo::conformance_tests!(my_binding::Harness);
//! ```
//!
//! The suite runs on the [`local`](crate::local) flavor, which every binding
//! supports. Bindings with a timer grain run the scenarios of [`timers`] too.
#![expect(
    clippy::missing_panics_doc,
    reason = "scenarios are tests: they panic when a binding breaks a rule"
)]

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::poll_fn;
use core::future::ready;
#[cfg(feature = "tracing")]
use core::num::NonZeroU128;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::Accepts;
use teatro::Activated;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalForKey;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::NextTo;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Outcome;
use teatro::Persist as _;
use teatro::Persistence;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::DirectoryRequest;
use teatro::system::ETag;
use teatro::system::Eligible;
use teatro::system::Enlist;
use teatro::system::Frame;
use teatro::system::Lapsed;
use teatro::system::LinkApi;
use teatro::system::Load;
use teatro::system::LocalSubscriptions;
use teatro::system::Locate;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Refused;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StoreRequest;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
#[cfg(feature = "tracing")]
use teatro::system::TraceContext;
use teatro::system::Transmit;
use teatro::system::Unsubscribe;

use crate::Awaits;
use crate::Binding;
use crate::Boot;
use crate::Capacity;
use crate::Channels;
use crate::Client;
use crate::Cluster;
use crate::ClusterConfig;
use crate::Cx;
use crate::Exposed;
use crate::Fanout;
use crate::FanoutApi;
use crate::Host;
use crate::HostConfig;
use crate::Joining;
use crate::LocalTask;
use crate::Loss;
use crate::Network;
use crate::Publisher;
use crate::Responder;
use crate::Route;
use crate::Running;
use crate::Sends;
use crate::Silo;
use crate::SiloConfig;
use crate::SpawnLocal;
use crate::Stream;
use crate::Subscribers;
use crate::Undeliverable;
use crate::local;

/// Runs the suite on a binding.
pub trait Harness: 'static {
    /// The binding under test.
    type Binding: Binding + SpawnLocal + Clone;

    /// Random correlation ids for calls between the suite's silos.
    fn entropy() -> u64;

    /// Build a binding and run `test` on it to completion, driving every
    /// task the silo spawns meanwhile.
    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static;
}

/// How long an awaited reply may take in the suite.
pub const RESPONSE_TIMEOUT: Duration = Duration::from_millis(500);

/// Key of the counter whose stored value cannot be read.
pub const UNREADABLE: u32 = 13;

/// Key of the counter whose first write after `Activated` conflicts.
pub const CONFLICTING: u32 = 14;

/// Key of the only bus the suite pins.
pub const BUS: u32 = 1;

macro_rules! message {
    ($name:ident $(($($field:ty),*))?, $wire:literal, $reply:ty $(, ttl = $ttl:expr)?) => {
        #[doc = concat!("Suite message `", $wire, "`.")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $name $(($(pub $field),*))?;

        impl Message for $name {
            const NAME: &'static str = $wire;
            $(const TTL: Option<Duration> = Some($ttl);)?
            type Reply = $reply;
        }
    };
}

pub mod timers;

macro_rules! mailbox {
    ($interface:ident, $request:ident { $($message:ident),* $(,)? }) => {
        #[doc = concat!("Mailbox of [`", stringify!($interface), "`].")]
        #[derive(Debug)]
        pub enum $request {
            $(
                #[doc = concat!("See [`", stringify!($message), "`].")]
                $message($message),
            )*
        }

        $(
            impl From<$message> for $request {
                fn from(msg: $message) -> Self {
                    Self::$message(msg)
                }
            }

            impl Accepts<$message> for $interface {}
        )*
    };
}

message!(Add(u32), "kit.counter.add", u32);
message!(Get, "kit.counter.get", u32);
message!(Fail, "kit.counter.fail", ());
message!(Stash(u32), "kit.counter.stash", u32);
message!(Note(u32), "kit.counter.note", u32);
message!(Slow(Duration), "kit.counter.slow", u32);
message!(Busy(Duration), "kit.counter.busy", ());
message!(
    Expiring,
    "kit.counter.expiring",
    (),
    ttl = Duration::from_millis(50)
);
message!(Activations, "kit.counter.activations", u32);
message!(Poke(u32), "kit.counter.poke", ());
message!(Survey(u32), "kit.counter.survey", ());
message!(
    LastReport,
    "kit.counter.last_report",
    Option<Result<u32, NoReply>>
);

/// Outcome of a [`Survey`]: the count of the surveyed counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reported(pub u32, pub Result<u32, NoReply>);

impl Message for Reported {
    const NAME: &'static str = "kit.counter.reported";
    type Reply = ();
}

impl Outcome<Get> for Reported {
    type Context = u32;
}

impl From<(u32, Result<u32, NoReply>)> for Reported {
    fn from((from, count): (u32, Result<u32, NoReply>)) -> Self {
        Self(from, count)
    }
}

message!(Listen(u32), "kit.counter.listen", bool);
message!(Unlisten(u32), "kit.counter.unlisten", bool);

/// Numbers ticked on streams keyed by number.
#[derive(Debug)]
pub enum Ticks {}

impl Topic for Ticks {
    const NAMESPACE: &'static str = "kit.ticks";
    type Key = u32;
    type Item = u32;
}

/// An item of [`Ticks`] a counter listens to, added to its count; the
/// context is the counter's own key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heard(pub u32, pub u32);

impl Message for Heard {
    const NAME: &'static str = "kit.counter.heard";
    type Reply = ();
}

impl Delivery<Ticks> for Heard {
    type Context = u32;
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self(context, item)
    }
}

/// A virtual counter.
#[derive(Debug)]
pub enum CounterApi {}

impl GrainInterface for CounterApi {
    const NAME: &'static str = "kit.counter";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = CounterRequest;
    type Placement = Anywhere;
}

mailbox!(
    CounterApi,
    CounterRequest {
        Add,
        Get,
        Fail,
        Stash,
        Note,
        Slow,
        Busy,
        Expiring,
        Activations,
        Poke,
        Survey,
        Reported,
        LastReport,
        Listen,
        Unlisten,
        Heard,
        Activated,
    }
);

/// State of a counter.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Counter {
    count: u32,
    activations: u32,
    report: Option<Result<u32, NoReply>>,
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = ();
}

impl Virtual for Counter {}

impl<B: Binding + SpawnLocal> LocalDispatch<Cx<Kit<B>, CounterApi>, Responder<Kit<B>, CounterApi>>
    for Counter
{
    fn access(request: &CounterRequest) -> Access {
        match request {
            CounterRequest::Get(_)
            | CounterRequest::Slow(_)
            | CounterRequest::Activations(_)
            | CounterRequest::LastReport(_) => Access::Read,
            CounterRequest::Add(_)
            | CounterRequest::Fail(_)
            | CounterRequest::Stash(_)
            | CounterRequest::Note(_)
            | CounterRequest::Busy(_)
            | CounterRequest::Expiring(_)
            | CounterRequest::Poke(_)
            | CounterRequest::Survey(_)
            | CounterRequest::Reported(_)
            | CounterRequest::Listen(_)
            | CounterRequest::Unlisten(_)
            | CounterRequest::Heard(_)
            | CounterRequest::Activated(_) => Access::Write,
        }
    }

    fn activated() -> Option<CounterRequest> {
        Some(crate::activated().into())
    }

    async fn dispatch(
        &mut self,
        request: CounterRequest,
        cx: &mut Cx<Kit<B>, CounterApi>,
        responder: &mut Responder<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        match request {
            CounterRequest::Add(Add(n)) => {
                self.count += n;
                Respond::<Add>::respond(responder, self.count);
            }
            CounterRequest::Fail(_) => {
                self.count += 1000;
                cx.persist(Persistence::Skip);
                return Err(());
            }
            CounterRequest::Stash(Stash(n)) => {
                self.count += n;
                cx.persist(Persistence::Skip);
                Respond::<Stash>::respond(responder, self.count);
            }
            CounterRequest::Note(Note(n)) => {
                self.count += n;
                cx.persist(Persistence::Defer);
                Respond::<Note>::respond(responder, self.count);
            }
            CounterRequest::Busy(Busy(duration)) => {
                cx.silo().binding().sleep(duration).await;
                Respond::<Busy>::respond(responder, ());
            }
            CounterRequest::Expiring(_) => {
                self.count += 1;
                Respond::<Expiring>::respond(responder, ());
            }
            CounterRequest::Poke(Poke(other)) => {
                LocalMessenger::send(cx, &GrainId::<CounterApi>::new(other), Add(1))
                    .await
                    .map_err(|_| ())?;
                Respond::<Poke>::respond(responder, ());
            }
            CounterRequest::Survey(Survey(other)) => {
                let me = cx.id().clone();
                let to = GrainId::<CounterApi>::new(other);
                LocalCallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
                    cx, &to, Get, &me, other,
                )
                .await
                .map_err(|_| ())?;
                Respond::<Survey>::respond(responder, ());
            }
            CounterRequest::Reported(Reported(_, count)) => {
                self.report = Some(count);
                Respond::<Reported>::respond(responder, ());
            }
            CounterRequest::Listen(Listen(stream)) => {
                let me = cx.id().clone();
                let key = *me.key();
                let subscribed = LocalSubscriptions::<Ticks, CounterApi, Heard>::subscribe(
                    cx, &stream, &me, key,
                )
                .await;
                cx.persist(Persistence::Skip);
                Respond::<Listen>::respond(responder, subscribed.is_ok());
            }
            CounterRequest::Unlisten(Unlisten(stream)) => {
                let me = cx.id().clone();
                let unsubscribed =
                    LocalSubscriptions::<Ticks, CounterApi, Heard>::unsubscribe(cx, &stream, &me)
                        .await;
                cx.persist(Persistence::Skip);
                Respond::<Unlisten>::respond(responder, unsubscribed.is_ok());
            }
            CounterRequest::Heard(Heard(_, item)) => {
                self.count += item;
                Respond::<Heard>::respond(responder, ());
            }
            CounterRequest::Activated(_) => {
                self.activations += 1;
                Respond::<Activated>::respond(responder, ());
            }
            read @ (CounterRequest::Get(_)
            | CounterRequest::Slow(_)
            | CounterRequest::Activations(_)
            | CounterRequest::LastReport(_)) => {
                return LocalDispatch::query(&*self, read, cx, responder)
                    .await
                    .unwrap_or(Err(()));
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: CounterRequest,
        cx: &mut Cx<Kit<B>, CounterApi>,
        responder: &mut Responder<Kit<B>, CounterApi>,
    ) -> Result<Result<(), ()>, CounterRequest> {
        match request {
            CounterRequest::Get(_) => Respond::<Get>::respond(responder, self.count),
            CounterRequest::Slow(Slow(duration)) => {
                cx.silo().binding().sleep(duration).await;
                Respond::<Slow>::respond(responder, self.count);
            }
            CounterRequest::Activations(_) => {
                Respond::<Activations>::respond(responder, self.activations);
            }
            CounterRequest::LastReport(_) => {
                Respond::<LastReport>::respond(responder, self.report);
            }
            write @ (CounterRequest::Add(_)
            | CounterRequest::Fail(_)
            | CounterRequest::Stash(_)
            | CounterRequest::Note(_)
            | CounterRequest::Busy(_)
            | CounterRequest::Expiring(_)
            | CounterRequest::Poke(_)
            | CounterRequest::Survey(_)
            | CounterRequest::Reported(_)
            | CounterRequest::Listen(_)
            | CounterRequest::Unlisten(_)
            | CounterRequest::Heard(_)
            | CounterRequest::Activated(_)) => return Err(write),
        }
        Ok(Ok(()))
    }
}

/// Stores grains of type `G` in memory; loads of [`UNREADABLE`] fail and
/// the second save of [`CONFLICTING`] conflicts: the first write turn after
/// the `Activated` turn of its first activation.
pub struct KitStore<G> {
    grains: BTreeMap<u32, (G, ETag)>,
    issued: u64,
    conflicting_saves: u32,
}

impl<G> fmt::Debug for KitStore<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KitStore")
    }
}

impl<G> Default for KitStore<G> {
    fn default() -> Self {
        Self {
            grains: BTreeMap::new(),
            issued: 0,
            conflicting_saves: 0,
        }
    }
}

impl<G: Virtual> Grain for KitStore<G> {
    type Interface = StoreApi<G>;
    type Error = ();
}

impl<G: Virtual> Pinned for KitStore<G> {}

impl<G, C, R> LocalDispatch<C, R> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
    R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
{
    fn access(_: &StoreRequest<G>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: StoreRequest<G>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), ()>> {
        let key = *cx.id().key().key();
        let current = self.grains.get(&key).map(|(_, tag)| *tag);
        ready(match request {
            StoreRequest::Load(_) if key == UNREADABLE => Err(()),
            StoreRequest::Load(_) => {
                let loaded = self.grains.get(&key).map(|(g, tag)| (g.clone(), *tag));
                Respond::<Load<G>>::respond(responder, loaded);
                Ok(())
            }
            StoreRequest::Save(Save { grain, expected }) => {
                if key == CONFLICTING {
                    self.conflicting_saves += 1;
                }
                let conflict = key == CONFLICTING && self.conflicting_saves == 2;
                let outcome = if !conflict && current == expected {
                    self.issued += 1;
                    let tag = ETag(self.issued);
                    self.grains.insert(key, (grain.clone(), tag));
                    Ok(tag)
                } else {
                    Err(Conflict)
                };
                Respond::<Save<G>>::respond(responder, Saved { grain, outcome });
                Ok(())
            }
            StoreRequest::Clear(clear) => {
                let outcome = if current == Some(clear.expected) {
                    self.grains.remove(&key);
                    Ok(())
                } else {
                    Err(Conflict)
                };
                Respond::<Clear<G>>::respond(responder, outcome);
                Ok(())
            }
        })
    }

    fn query(
        &self,
        request: StoreRequest<G>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), ()>, StoreRequest<G>>> {
        ready(Err(request))
    }
}

message!(Total, "kit.worker.total", u32);
message!(Mutate, "kit.worker.mutate", ());

/// A stateless worker reading counters.
#[derive(Debug)]
pub enum WorkerApi {}

impl GrainInterface for WorkerApi {
    const NAME: &'static str = "kit.worker";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = WorkerRequest;
    type Placement = Worker;
}

mailbox!(WorkerApi, WorkerRequest { Total, Mutate });

/// Reads the counter sharing its key, awaiting the reply in its turn.
#[derive(Debug, Default)]
pub struct Reader;

impl Grain for Reader {
    type Interface = WorkerApi;
    type Error = NoReply;
}

impl Stateless for Reader {}

impl<B: Binding + SpawnLocal> LocalDispatch<Cx<Kit<B>, WorkerApi>, Responder<Kit<B>, WorkerApi>>
    for Reader
{
    fn access(request: &WorkerRequest) -> Access {
        match request {
            WorkerRequest::Total(_) => Access::Read,
            WorkerRequest::Mutate(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: WorkerRequest,
        cx: &mut Cx<Kit<B>, WorkerApi>,
        responder: &mut Responder<Kit<B>, WorkerApi>,
    ) -> Result<(), NoReply> {
        LocalDispatch::query(&*self, request, cx, responder)
            .await
            .unwrap_or(Ok(()))
    }

    async fn query(
        &self,
        request: WorkerRequest,
        cx: &mut Cx<Kit<B>, WorkerApi>,
        responder: &mut Responder<Kit<B>, WorkerApi>,
    ) -> Result<Result<(), NoReply>, WorkerRequest> {
        match request {
            WorkerRequest::Total(_) => {
                let counter = GrainId::<CounterApi>::new(*cx.id().key());
                let total = async {
                    let pending = LocalCaller::call(cx, &counter, Get)
                        .await
                        .map_err(|_| NoReply)?;
                    pending.await
                }
                .await;
                Ok(total.map(|total| Respond::<Total>::respond(responder, total)))
            }
            write @ WorkerRequest::Mutate(_) => Err(write),
        }
    }
}

message!(Sense, "kit.bus.sense", u32);

/// A capability pinned per key.
#[derive(Debug)]
pub enum BusApi {}

impl GrainInterface for BusApi {
    const NAME: &'static str = "kit.bus";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = BusRequest;
    type Placement = SiloOnly;
}

mailbox!(BusApi, BusRequest { Sense });

/// Answers [`Sense`] with ten times its key.
#[derive(Debug)]
pub struct Bus;

impl Grain for Bus {
    type Interface = BusApi;
    type Error = Infallible;
}

impl Pinned for Bus {}

impl<C: teatro::Activation<Interface = BusApi>, R: Respond<Sense>> LocalDispatch<C, R> for Bus {
    fn access(_: &BusRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        BusRequest::Sense(_): BusRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        Respond::<Sense>::respond(responder, cx.id().key() * 10);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: BusRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, BusRequest>> {
        ready(Err(request))
    }
}

message!(Name(Duration), "kit.echo.name", u32);

/// A capability one pinned grain serves for every key.
#[derive(Debug)]
pub enum EchoApi {}

impl GrainInterface for EchoApi {
    const NAME: &'static str = "kit.echo";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = EchoRequest;
    type Placement = SiloOnly;
}

mailbox!(EchoApi, EchoRequest { Name });

/// Answers [`Name`] with its key, after a while, in read turns.
#[derive(Debug)]
pub struct Echo;

impl Grain for Echo {
    type Interface = EchoApi;
    type Error = Infallible;
}

impl Pinned for Echo {}

impl<B: Binding> LocalDispatch<Cx<Kit<B>, EchoApi>, Responder<Kit<B>, EchoApi>> for Echo {
    fn access(_: &EchoRequest) -> Access {
        Access::Read
    }

    async fn dispatch(
        &mut self,
        request: EchoRequest,
        cx: &mut Cx<Kit<B>, EchoApi>,
        responder: &mut Responder<Kit<B>, EchoApi>,
    ) -> Result<(), Infallible> {
        LocalDispatch::query(&*self, request, cx, responder)
            .await
            .unwrap_or(Ok(()))
    }

    async fn query(
        &self,
        EchoRequest::Name(Name(after)): EchoRequest,
        cx: &mut Cx<Kit<B>, EchoApi>,
        responder: &mut Responder<Kit<B>, EchoApi>,
    ) -> Result<Result<(), Infallible>, EchoRequest> {
        cx.silo().binding().sleep(after).await;
        Respond::<Name>::respond(responder, *cx.id().key());
        Ok(Ok(()))
    }
}

message!(Measure, "kit.meter.measure", u32);
message!(Peek, "kit.meter.peek", u32);

/// A virtual grain placed next to its bus.
#[derive(Debug)]
pub enum MeterApi {}

impl GrainInterface for MeterApi {
    const NAME: &'static str = "kit.meter";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = MeterRequest;
    type Placement = NextTo<BusApi>;
}

mailbox!(MeterApi, MeterRequest { Measure, Peek });

/// Reads its bus and keeps the last reading.
#[derive(Debug, Default, Clone)]
pub struct Meter {
    last: u32,
}

impl Grain for Meter {
    type Interface = MeterApi;
    type Error = NoReply;
}

impl Virtual for Meter {}

impl<B: Binding + SpawnLocal> LocalDispatch<Cx<Kit<B>, MeterApi>, Responder<Kit<B>, MeterApi>>
    for Meter
{
    fn access(_: &MeterRequest) -> Access {
        Access::Write
    }

    async fn dispatch(
        &mut self,
        request: MeterRequest,
        cx: &mut Cx<Kit<B>, MeterApi>,
        responder: &mut Responder<Kit<B>, MeterApi>,
    ) -> Result<(), NoReply> {
        match request {
            MeterRequest::Measure(_) => {
                self.last = LocalForKey::<BusApi, Sense>::call_colocated(cx, Sense).await?;
                Respond::<Measure>::respond(responder, self.last);
            }
            MeterRequest::Peek(_) => {
                cx.persist(Persistence::Skip);
                Respond::<Peek>::respond(responder, self.last);
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: MeterRequest,
        _: &mut Cx<Kit<B>, MeterApi>,
        _: &mut Responder<Kit<B>, MeterApi>,
    ) -> impl Future<Output = Result<Result<(), NoReply>, MeterRequest>> {
        ready(Err(request))
    }
}

/// An interface no grain is registered for.
#[derive(Debug)]
pub enum NobodyApi {}

impl GrainInterface for NobodyApi {
    const NAME: &'static str = "kit.nobody";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = NobodyRequest;
    type Placement = Anywhere;
}

mailbox!(NobodyApi, NobodyRequest { Get });

/// The silo the suite runs.
pub struct Kit<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    counters: Host<CounterApi, Self>,
    counter_store: Host<StoreApi<Counter>, Self>,
    workers: Host<WorkerApi, Self>,
    buses: Host<BusApi, Self>,
    echoes: Host<EchoApi, Self>,
    meters: Host<MeterApi, Self>,
    meter_store: Host<StoreApi<Meter>, Self>,
    nobody: Host<NobodyApi, Self>,
    claims: Host<KitClaimsApi, Self>,
    ticks: Host<TopicApi<Ticks>, Self>,
    tick_streams: Host<StreamApi<Ticks>, Self>,
    tick_store: Host<StoreApi<Stream<Ticks>>, Self>,
    tick_fanout: Host<FanoutApi<Ticks>, Self>,
    tick_counters: Host<TickCounters, Self>,
    tick_counter_store: Host<StoreApi<Subscribers<Ticks, CounterApi, Heard>>, Self>,
    network: Option<Network<Self>>,
}

/// Counters listening to [`Ticks`].
type TickCounters = SubscribersApi<Ticks, CounterApi, Heard>;

/// The hosts of the suite's topic grains.
struct TickHosts<B: Binding> {
    ticks: Host<TopicApi<Ticks>, Kit<B>>,
    tick_streams: Host<StreamApi<Ticks>, Kit<B>>,
    tick_fanout: Host<FanoutApi<Ticks>, Kit<B>>,
    tick_counters: Host<TickCounters, Kit<B>>,
}

impl<B: Binding + SpawnLocal> TickHosts<B> {
    fn new(boot: &mut Boot<Kit<B>>) -> Self {
        let config = HostConfig::default;
        Self {
            ticks: local::pin_all(boot, config(), Publisher::<Ticks>::default()),
            tick_streams: local::host_virtual::<Stream<Ticks>, _>(boot, config()),
            tick_fanout: local::pin_all(
                boot,
                config(),
                Fanout::<Ticks, Kit<B>, LocalTask>::default().knowing::<CounterApi, Heard>(),
            ),
            tick_counters: local::host_virtual::<Subscribers<Ticks, CounterApi, Heard>, _>(
                boot,
                config(),
            ),
        }
    }
}

impl<B: Binding> fmt::Debug for Kit<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Kit")
    }
}

impl<B: Binding> Silo for Kit<B> {
    type Binding = B;
    type Cluster = KitCluster;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    /// Every silo of the kit shares the subscriber of its test, so a span's
    /// own identity tells it apart on all of them.
    #[cfg(feature = "tracing")]
    fn trace_context(&self, span: &tracing::Span) -> Option<TraceContext> {
        Some(TraceContext {
            trace: NonZeroU128::MIN,
            span: span.id()?.into_non_zero_u64(),
            flags: 0,
        })
    }

    #[cfg(feature = "tracing")]
    fn continue_trace(&self, span: &tracing::Span, sender: TraceContext) {
        span.follows_from(tracing::span::Id::from_non_zero_u64(sender.span));
    }
}

macro_rules! routes {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl<B: Binding> Route<$interface> for Kit<B> {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes! {
    SpawnApi<LocalTask> => spawner,
    CounterApi => counters,
    StoreApi<Counter> => counter_store,
    WorkerApi => workers,
    BusApi => buses,
    EchoApi => echoes,
    MeterApi => meters,
    StoreApi<Meter> => meter_store,
    NobodyApi => nobody,
    KitClaimsApi => claims,
    TopicApi<Ticks> => ticks,
    StreamApi<Ticks> => tick_streams,
    StoreApi<Stream<Ticks>> => tick_store,
    FanoutApi<Ticks> => tick_fanout,
    TickCounters => tick_counters,
    StoreApi<Subscribers<Ticks, CounterApi, Heard>> => tick_counter_store,
}

/// Capacities of the suite silo, to run scenarios against small mailboxes.
#[derive(Debug, Clone, Copy)]
pub struct Tight {
    /// Each counter activation's mailbox.
    pub mailbox: Capacity,
    /// The counters' activator mailbox.
    pub activator: Capacity,
    /// The counter store's mailbox.
    pub store: Capacity,
}

impl Tight {
    /// Everything unbounded.
    pub const LOOSE: Self = Self {
        mailbox: Capacity::Unbounded,
        activator: Capacity::Unbounded,
        store: Capacity::Unbounded,
    };
}

impl<B: Binding + SpawnLocal> Kit<B> {
    /// A silo hosting every suite grain on `binding`. Counters retire after
    /// `idle` without requests, when given.
    pub fn start(binding: B, idle: Option<Duration>) -> &'static Self {
        Self::build(binding, idle, Tight::LOOSE)
    }

    /// A silo hosting every suite grain on `binding`, with the capacities
    /// of `tight` for counters.
    pub fn build(binding: B, idle: Option<Duration>, tight: Tight) -> &'static Self {
        let counters = HostConfig::builder()
            .idle(idle)
            .mailbox(tight.mailbox)
            .activator(tight.activator)
            .build();
        let counter_store = HostConfig::builder().mailbox(tight.store).build();
        Self::with(binding, counters, counter_store)
    }

    /// A silo hosting every suite grain on `binding`, with `counters` for
    /// counters and `counter_store` for their store.
    pub fn with(binding: B, counters: HostConfig, counter_store: HostConfig) -> &'static Self {
        Self::running(binding, counters, counter_store).0
    }

    /// [`with`](Self::with), keeping the handle that drains the silo.
    pub fn running(
        binding: B,
        counters: HostConfig,
        counter_store: HostConfig,
    ) -> (&'static Self, Running<Self>) {
        let mut boot = Boot::new();
        let tick_hosts = TickHosts::new(&mut boot);
        let tick_store = local::pin_all(
            &mut boot,
            HostConfig::default(),
            KitStore::<Stream<Ticks>>::default(),
        );
        let tick_counter_store = local::pin_all(
            &mut boot,
            HostConfig::default(),
            KitStore::<Subscribers<Ticks, CounterApi, Heard>>::default(),
        );
        let silo: &'static Self = Box::leak(Box::new(Self {
            binding,
            config: SiloConfig::builder()
                .response_timeout(RESPONSE_TIMEOUT)
                .build(),
            spawner: local::spawner(&mut boot, HostConfig::default()),
            counters: local::host_virtual::<Counter, _>(&mut boot, counters),
            counter_store: local::pin_all(&mut boot, counter_store, KitStore::<Counter>::default()),
            workers: local::host_stateless::<Reader, _>(&mut boot, HostConfig::default()),
            buses: local::pin(&mut boot, HostConfig::default(), [(BUS, Bus)]),
            echoes: local::pin_all(&mut boot, HostConfig::default(), Echo),
            meters: local::host_virtual::<Meter, _>(&mut boot, HostConfig::default()),
            meter_store: local::pin_all(
                &mut boot,
                HostConfig::default(),
                KitStore::<Meter>::default(),
            ),
            nobody: Host::nothing(),
            claims: Host::nothing(),
            ticks: tick_hosts.ticks,
            tick_streams: tick_hosts.tick_streams,
            tick_store,
            tick_fanout: tick_hosts.tick_fanout,
            tick_counters: tick_hosts.tick_counters,
            tick_counter_store,
            network: None,
        }));
        let started = boot.start(silo);
        assert!(started.is_ok(), "the binding refused a suite grain");
        let Ok(running) = started else {
            unreachable!("asserted above");
        };
        (silo, running)
    }
}

async fn ask<B, I, M>(client: Client<Kit<B>>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    B: Binding,
    Kit<B>: Route<I>,
    I: Accepts<M>
        + GrainInterface<Key = u32, Placement: Sends<Kit<B>, I, M> + Awaits<Kit<B>, I, M>>,
    M: Message<Reply: Send>,
{
    match client.request_local(&GrainId::<I>::new(key), msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(NoReply),
    }
}

async fn count<B: Binding>(client: Client<Kit<B>>, key: u32) -> Result<u32, NoReply> {
    ask::<B, CounterApi, _>(client, key, Get).await
}

/// A virtual grain starts from `Default`, keeps its writes and is saved.
pub async fn virtual_grains_start_from_default_and_keep_writes<B: Binding + SpawnLocal>(
    binding: B,
) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(count(client, 1).await, Ok(0));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(2)).await, Ok(2));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(5));
    assert_eq!(count(client, 2).await, Ok(0));
}

/// A retired activation is reloaded from its store, and `Activated` runs
/// first in every activation.
pub async fn retired_grains_reload_their_saved_state<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(7)).await, Ok(7));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(1));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(7));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// A failed write turn is saved anyway, even when it asked to skip its
/// save, and its caller gets no reply.
pub async fn failed_write_turns_are_saved_without_a_reply<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Fail).await, Err(NoReply));
    assert_eq!(count(client, 1).await, Ok(1000));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(1000));
}

/// A write turn that skips its save replies without storing its change.
pub async fn skipped_saves_store_nothing<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Stash(5)).await, Ok(6));
    assert_eq!(count(client, 1).await, Ok(6));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(1));
}

/// A skipped save keeps the entity tag, so the next saved turn stores the
/// skipped change along with its own.
pub async fn skipped_saves_keep_the_entity_tag<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Stash(2)).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(6));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(6));
}

/// A grain never stored that skips its first save is stored as new by the
/// next saved turn.
pub async fn skipped_saves_of_new_grains_stay_new<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(ask::<B, MeterApi, _>(client, BUS, Peek).await, Ok(0));
    assert_eq!(ask::<B, MeterApi, _>(client, BUS, Measure).await, Ok(10));
    assert_eq!(ask::<B, MeterApi, _>(client, BUS, Peek).await, Ok(10));
}

/// A grain whose stored value cannot be read is never activated.
pub async fn unreadable_grains_are_never_activated<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNREADABLE, Add(1)).await,
        Err(NoReply)
    );
    assert_eq!(count(client, UNREADABLE).await, Err(NoReply));
}

/// A write that cannot be saved is not answered, and the next request
/// starts over from the store.
pub async fn conflicting_saves_discard_the_turn<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Add(1)).await,
        Err(NoReply)
    );
    assert_eq!(count(client, CONFLICTING).await, Ok(0));
}

/// Read turns run alongside each other.
pub async fn reads_interleave<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let slow = ask::<B, CounterApi, _>(client, 1, Slow(Duration::from_millis(300)));
    let fast = async {
        silo.binding().sleep(Duration::from_millis(20)).await;
        let started = silo.binding().now();
        let reply = count(client, 1).await;
        (reply, silo.binding().now().saturating_sub(started))
    };
    let (slow, (fast, waited)) = join(slow, fast).await;
    assert_eq!(slow, Ok(0));
    assert_eq!(fast, Ok(0));
    assert!(
        waited < Duration::from_millis(200),
        "read waited {waited:?}"
    );
}

/// A grain pinned for every key knows in each read turn which grain it is
/// asked as, whatever the turns running alongside.
pub async fn overlapping_reads_know_their_grain<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let name = |key, after| ask::<B, EchoApi, _>(client, key, Name(Duration::from_millis(after)));
    let (slow, fast) = join(name(1, 60), name(2, 20)).await;
    assert_eq!((slow, fast), (Ok(1), Ok(2)));
}

/// A request that expires while queued is answered with no reply and never
/// handled.
pub async fn expired_requests_are_never_handled<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let busy = ask::<B, CounterApi, _>(client, 1, Busy(Duration::from_millis(150)));
    let expiring = async {
        silo.binding().sleep(Duration::from_millis(20)).await;
        ask::<B, CounterApi, _>(client, 1, Expiring).await
    };
    let (busy, expiring) = join(busy, expiring).await;
    assert_eq!(busy, Ok(()));
    assert_eq!(expiring, Err(NoReply));
    assert_eq!(count(client, 1).await, Ok(0));
}

/// An awaited reply resolves to no reply after the response timeout.
pub async fn replies_time_out<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let started = silo.binding().now();
    let reply = ask::<B, CounterApi, _>(client, 1, Busy(RESPONSE_TIMEOUT * 3)).await;
    assert_eq!(reply, Err(NoReply));
    assert!(silo.binding().now().saturating_sub(started) < RESPONSE_TIMEOUT * 2);
}

/// One-way messages reach their target.
pub async fn one_way_messages_arrive<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Poke(2)).await, Ok(()));
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(count(client, 2).await, Ok(1));
}

/// The outcome of a call made with `call_into` arrives as a message, and so
/// does its failure.
pub async fn outcomes_arrive_as_messages<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 2, Add(4)).await, Ok(4));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Survey(2)).await, Ok(()));
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, LastReport).await,
        Ok(Some(Ok(4)))
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Survey(UNREADABLE)).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, LastReport).await,
        Ok(Some(Err(NoReply)))
    );
}

/// Publish `item` on stream `stream` of [`Ticks`] through `client`.
async fn tick<B: Binding>(client: Client<Kit<B>>, stream: u32, item: u32) {
    let published = match client
        .request_local(&GrainId::<TopicApi<Ticks>>::new(stream), Publish(item))
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(NoReply),
    };
    assert_eq!(published, Ok(()), "the item was refused");
}

/// Grains subscribed to a stream on a silo without a network hear every
/// item published on it, typed, and nothing once they unsubscribe.
pub async fn subscribers_hear_what_is_published<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 41, Listen(7)).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 42, Listen(7)).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 43, Listen(8)).await,
        Ok(true)
    );
    tick(client, 7, 5).await;
    assert!(
        eventually(silo.binding(), || async {
            count(client, 41).await == Ok(5) && count(client, 42).await == Ok(5)
        })
        .await,
        "{:?} {:?}",
        count(client, 41).await,
        count(client, 42).await
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 42, Unlisten(7)).await,
        Ok(true)
    );
    tick(client, 7, 2).await;
    assert!(
        eventually(silo.binding(), || async {
            count(client, 41).await == Ok(7)
        })
        .await
    );
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert_eq!(count(client, 42).await, Ok(5));
    assert_eq!(count(client, 43).await, Ok(0));
}

/// Items published on several streams at once each stay on their own.
pub async fn items_published_at_once_keep_to_their_stream<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    for (counter, stream) in [(46, 10), (47, 11)] {
        assert_eq!(
            ask::<B, CounterApi, _>(client, counter, Listen(stream)).await,
            Ok(true)
        );
    }
    join(tick(client, 10, 1), tick(client, 11, 100)).await;
    let heard = || async { (count(client, 46).await, count(client, 47).await) };
    assert!(
        eventually(silo.binding(), || async {
            heard().await == (Ok(1), Ok(100))
        })
        .await,
        "{:?}",
        heard().await
    );
}

/// Subscribing again replaces the subscription instead of adding one.
pub async fn subscribing_twice_delivers_once<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 44, Listen(9)).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 44, Listen(9)).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 45, Listen(9)).await,
        Ok(true)
    );
    tick(client, 9, 3).await;
    assert!(
        eventually(silo.binding(), || async {
            count(client, 45).await == Ok(3)
        })
        .await
    );
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert_eq!(count(client, 44).await, Ok(3));
}

/// A stateless worker answers reads, awaiting other grains, and refuses
/// writes.
pub async fn stateless_workers_only_read<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 3, Add(9)).await, Ok(9));
    assert_eq!(ask::<B, WorkerApi, _>(client, 3, Total).await, Ok(9));
    assert_eq!(
        ask::<B, WorkerApi, _>(client, 3, Mutate).await,
        Err(NoReply)
    );
}

/// A grain placed next to a capability reaches the one sharing its key.
pub async fn colocated_capabilities_share_the_key<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, MeterApi, _>(client, BUS, Measure).await,
        Ok(BUS * 10)
    );
}

/// A grain placed next to a capability the silo does not pin for its key is
/// never activated here: its messages are handed back.
pub async fn grains_are_only_activated_where_placement_allows<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let undelivered = client
        .post_local(&GrainId::<MeterApi>::new(BUS + 1), Measure)
        .await;
    assert_eq!(
        undelivered.map_err(teatro::Undelivered::into_message),
        Err(Measure)
    );
}

/// A message for an interface nobody hosts is handed back.
pub async fn unhosted_interfaces_hand_messages_back<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let undelivered = client.post_local(&GrainId::<NobodyApi>::new(1), Get).await;
    assert_eq!(
        undelivered.map_err(teatro::Undelivered::into_message),
        Err(Get)
    );
}

/// Activations retiring between bursts of writes lose no request and never
/// run twice at once: a second activation would conflict on save and
/// answer no reply.
pub async fn retiring_activations_lose_no_requests<B: Binding + SpawnLocal>(binding: B) {
    const BURST: u32 = 5;
    const ROUNDS: u32 = 20;
    let silo = Kit::start(binding, Some(Duration::from_millis(5)));
    let client = Client::new(silo);
    for round in 0..ROUNDS {
        let burst = join_all((0..BURST).map(|_| ask::<B, CounterApi, _>(client, 1, Add(1))));
        for reply in burst.await {
            assert!(reply.is_ok(), "round {round}: {reply:?}");
        }
        let pause = Duration::from_millis(u64::from(round % 4) * 3);
        silo.binding().sleep(pause).await;
    }
    assert_eq!(count(client, 1).await, Ok(BURST * ROUNDS));
    let activations = ask::<B, CounterApi, _>(client, 1, Activations).await;
    assert!(
        activations.is_ok_and(|n| n > 1),
        "activations retired: {activations:?}"
    );
}

/// Senders wait for room in a full activation mailbox, and every request is
/// handled.
pub async fn full_mailboxes_make_senders_wait<B: Binding + SpawnLocal>(binding: B) {
    const BURST: u32 = 20;
    let tight = Tight {
        mailbox: Capacity::from_const(2),
        ..Tight::LOOSE
    };
    let client = Client::new(Kit::build(binding, None, tight));
    let burst = join_all((0..BURST).map(|_| ask::<B, CounterApi, _>(client, 1, Add(1))));
    let replies: Vec<Result<u32, NoReply>> = burst.await;
    assert!(replies.iter().all(Result::is_ok), "{replies:?}");
    let mut counts: Vec<u32> = replies.into_iter().flatten().collect();
    counts.sort_unstable();
    assert_eq!(counts, (1..=BURST).collect::<Vec<_>>());
    assert_eq!(count(client, 1).await, Ok(BURST));
}

/// Senders wait while the activator's mailbox is full instead of losing
/// their messages, and every message is handled.
pub async fn full_activators_make_senders_wait<B: Binding + SpawnLocal>(binding: B) {
    const POSTS: u32 = 20;
    let tight = Tight {
        activator: Capacity::from_const(2),
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let client = Client::new(silo);
    let counter = GrainId::<CounterApi>::new(1);
    let posts = join_all((0..POSTS).map(|_| client.post_local(&counter, Add(1))));
    for posted in posts.await {
        assert!(posted.is_ok(), "a sender lost its message");
    }
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(count(client, 1).await, Ok(POSTS));
}

/// A sender whose target's mailbox stays full until the response timeout
/// gets its message back, while the message already queued is kept.
pub async fn mailboxes_that_stay_full_hand_messages_back<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        mailbox: Capacity::from_const(1),
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let client = Client::new(silo);
    let counter = GrainId::<CounterApi>::new(1);
    assert_eq!(count(client, 1).await, Ok(0));
    let busy = client
        .post_local(&counter, Busy(RESPONSE_TIMEOUT * 3))
        .await;
    assert!(busy.is_ok(), "the idle activation took the busy request");
    silo.binding().sleep(Duration::from_millis(20)).await;
    let queued = client.post_local(&counter, Add(1)).await;
    assert!(queued.is_ok(), "the empty mailbox took a request");
    let started = silo.binding().now();
    let refused = client.post_local(&counter, Add(2)).await;
    let waited = silo.binding().now().saturating_sub(started);
    assert_eq!(
        refused.map_err(teatro::Undelivered::into_message),
        Err(Add(2))
    );
    assert!(
        waited >= RESPONSE_TIMEOUT / 2,
        "the sender waited {waited:?}"
    );
}

/// Many activations starting at once wait for a store whose mailbox is
/// full instead of failing.
pub async fn many_activations_start_at_once<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        store: Capacity::from_const(1),
        ..Tight::LOOSE
    };
    let client = Client::new(Kit::build(binding, None, tight));
    let started = join_all((100..120).map(|key| ask::<B, CounterApi, _>(client, key, Add(1))));
    for reply in started.await {
        assert_eq!(reply, Ok(1));
    }
}

/// Activations that cannot load end while their activator's mailbox is
/// full, every request to their grain is answered, and other grains of the
/// interface are still activated.
pub async fn abandoned_activations_end_under_load<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        activator: Capacity::from_const(2),
        ..Tight::LOOSE
    };
    let client = Client::new(Kit::build(binding, None, tight));
    let flood = join_all((0..10).map(|_| ask::<B, CounterApi, _>(client, UNREADABLE, Add(1))));
    for reply in flood.await {
        assert_eq!(reply, Err(NoReply));
    }
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
}

/// The count the store holds for counter `key`.
async fn stored<B: Binding>(client: Client<Kit<B>>, key: u32) -> Option<u32> {
    let store = GrainId::<StoreApi<Counter>>::new(GrainId::new(key));
    let Ok(awaiting) = client.request_local(&store, Load::new()).await else {
        return None;
    };
    awaiting
        .reply()
        .await
        .ok()
        .flatten()
        .map(|(counter, _)| counter.count)
}

/// A silo whose counters defer up to `turns` turns for up to `within`.
fn deferring<B: Binding + SpawnLocal>(
    binding: B,
    idle: Option<Duration>,
    turns: usize,
    within: Option<Duration>,
) -> &'static Kit<B> {
    Kit::with(
        binding,
        counters(idle, turns, within),
        HostConfig::default(),
    )
}

/// Deferred turns reply before they are saved, and are saved once enough
/// of them are unsaved.
pub async fn deferred_turns_are_saved_after_enough_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(deferring(binding, None, 3, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(1)).await, Ok(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(1)).await, Ok(2));
    assert_eq!(stored(client, 1).await, Some(0));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(1)).await, Ok(3));
    assert_eq!(stored(client, 1).await, Some(3));
}

/// Deferred turns are saved once the first of them waited long enough.
pub async fn deferred_turns_are_saved_after_waiting<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, None, 0, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(4)).await, Ok(4));
    assert_eq!(stored(client, 1).await, Some(0));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(4));
}

/// A stream of deferred turns does not hold back their save.
pub async fn busy_grains_save_deferred_turns_in_time<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, None, 0, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    for _ in 0..20 {
        assert!(ask::<B, CounterApi, _>(client, 1, Note(1)).await.is_ok());
        silo.binding().sleep(Duration::from_millis(10)).await;
    }
    assert!(stored(client, 1).await.is_some_and(|count| count > 0));
}

/// A turn that saves stores the deferred turns before it.
pub async fn saved_turns_store_deferred_ones<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(deferring(binding, None, 10, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(2)).await, Ok(2));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(3));
    assert_eq!(stored(client, 1).await, Some(3));
}

/// Deferred turns are saved before their activation retires.
pub async fn retiring_activations_save_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, Some(Duration::from_millis(50)), 10, None);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(2)).await, Ok(2));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(2));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// Deferred turns whose save fails are lost, although their callers saw
/// them succeed, and the activation ends.
pub async fn failed_saves_lose_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(deferring(binding, None, 2, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Note(1)).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Note(1)).await,
        Ok(2)
    );
    assert_eq!(count(client, CONFLICTING).await, Ok(0));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Activations).await,
        Ok(2)
    );
}

/// Without bounds on deferring, a deferred turn is saved like any other.
pub async fn unbounded_hosts_save_deferred_turns_at_once<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(2)).await, Ok(2));
    assert_eq!(stored(client, 1).await, Some(2));
}

/// Counter settings retiring after `idle` and deferring up to `turns`
/// turns for up to `within`.
fn counters(idle: Option<Duration>, turns: usize, within: Option<Duration>) -> HostConfig {
    HostConfig::builder()
        .idle(idle)
        .defer_turns(Capacity::from_const(turns))
        .defer_for(within)
        .build()
}

/// A silo whose counters never retire and defer up to ten turns, with the
/// handle that drains it.
fn drainable<B: Binding + SpawnLocal>(binding: B) -> (&'static Kit<B>, Running<Kit<B>>) {
    Kit::running(binding, counters(None, 10, None), HostConfig::default())
}

/// Draining saves deferred turns, without an idle timeout or a bound
/// reached.
pub async fn draining_saves_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(2)).await, Ok(2));
    assert_eq!(stored(client, 1).await, Some(0));
    running.drain().await;
    assert_eq!(stored(client, 1).await, Some(2));
}

/// Requests queued when draining starts are all handled.
pub async fn draining_handles_queued_requests<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let (busy, (added, ())) = join(
        ask::<B, CounterApi, _>(client, 1, Busy(Duration::from_millis(100))),
        join(
            async {
                silo.binding().sleep(Duration::from_millis(10)).await;
                ask::<B, CounterApi, _>(client, 1, Add(1)).await
            },
            async {
                silo.binding().sleep(Duration::from_millis(30)).await;
                running.drain().await;
            },
        ),
    )
    .await;
    assert_eq!(busy, Ok(()));
    assert_eq!(added, Ok(1));
    assert_eq!(stored(client, 1).await, Some(1));
}

/// Draining waits for a turn outlasting the response timeout.
pub async fn draining_outlasts_the_response_timeout<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(3)).await, Ok(3));
    let long = RESPONSE_TIMEOUT.saturating_add(Duration::from_millis(200));
    let (_timed_out, ()) = join(ask::<B, CounterApi, _>(client, 1, Busy(long)), async {
        silo.binding().sleep(Duration::from_millis(20)).await;
        running.drain().await;
    })
    .await;
    assert_eq!(stored(client, 1).await, Some(3));
}

/// A drained silo starts no activation and hands requests back.
pub async fn drained_grains_refuse_requests<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    running.drain().await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Add(1)).await,
        Err(NoReply)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 2, Add(1)).await,
        Err(NoReply)
    );
    assert_eq!(stored(client, 1).await, Some(1));
    assert_eq!(stored(client, 2).await, None);
}

/// Draining a silo without activations, or draining it again, returns.
pub async fn draining_twice_returns<B: Binding + SpawnLocal>(binding: B) {
    let (_silo, running) = drainable(binding);
    running.drain().await;
    running.drain().await;
}

/// A drain started after an abandoned one, while a turn runs, still waits
/// for the activation to end.
pub async fn draining_after_an_abandoned_drain_waits<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Note(2)).await, Ok(2));
    let busy = ask::<B, CounterApi, _>(client, 1, Busy(Duration::from_millis(200)));
    let (busy, ()) = join(busy, async {
        silo.binding().sleep(Duration::from_millis(10)).await;
        let abandoned = pin!(running.drain());
        let _gave_up = select(
            abandoned,
            pin!(silo.binding().sleep(Duration::from_millis(20))),
        )
        .await;
        running.drain().await;
        assert_eq!(stored(client, 1).await, Some(2));
    })
    .await;
    assert_eq!(busy, Ok(()));
}

/// The suite's wire format: little-endian `u32`s, and nothing for messages
/// without fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KitCodec;

/// [`KitCodec`] could not write or read a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unreadable;

impl Codec for KitCodec {
    type Error = Unreadable;
}

/// How [`KitCodec`] writes and reads a value.
pub trait KitWire: Sized {
    /// Write the value into `out`, returning how many bytes it took.
    fn write(&self, out: &mut [u8]) -> Option<usize>;

    /// Read a value back.
    #[must_use]
    fn read(bytes: &[u8]) -> Option<Self>;
}

impl KitWire for Duration {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        u32::try_from(self.as_millis()).ok()?.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|ms| Self::from_millis(ms.into()))
    }
}

impl KitWire for Option<Result<u32, NoReply>> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let (tag, count) = match self {
            None => (0, 0),
            Some(Ok(count)) => (1, *count),
            Some(Err(NoReply)) => (2, 0),
        };
        *out.first_mut()? = tag;
        Some(1 + count.write(out.get_mut(1..)?)?)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (&tag, count) = bytes.split_first()?;
        match tag {
            0 => Some(None),
            1 => Some(Some(Ok(u32::read(count)?))),
            2 => Some(Some(Err(NoReply))),
            _ => None,
        }
    }
}

impl KitWire for u32 {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..4)?.copy_from_slice(&self.to_le_bytes());
        Some(4)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Some(Self::from_le_bytes(bytes.try_into().ok()?))
    }
}

impl KitWire for bool {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        *out.first_mut()? = u8::from(*self);
        Some(1)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        match bytes {
            [0] => Some(false),
            [1] => Some(true),
            _ => None,
        }
    }
}

impl KitWire for () {
    fn write(&self, _: &mut [u8]) -> Option<usize> {
        Some(0)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(())
    }
}

macro_rules! kit_wire {
    (units: $($unit:ident),*; numbers: $($number:ident),*; durations: $($duration:ident),* $(,)?) => {
        $(
            impl KitWire for $unit {
                fn write(&self, _: &mut [u8]) -> Option<usize> {
                    Some(0)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    bytes.is_empty().then_some($unit)
                }
            }
        )*
        $(
            impl KitWire for $number {
                fn write(&self, out: &mut [u8]) -> Option<usize> {
                    self.0.write(out)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    u32::read(bytes).map($number)
                }
            }
        )*
        $(
            impl KitWire for $duration {
                fn write(&self, out: &mut [u8]) -> Option<usize> {
                    self.0.write(out)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    Duration::read(bytes).map($duration)
                }
            }
        )*
    };
}

kit_wire!(
    units: Get, Fail, Expiring, Activations, LastReport, Total, Mutate, Measure, Peek;
    numbers: Add, Stash, Note, Poke, Survey, Listen, Unlisten;
    durations: Slow, Busy,
);

impl KitWire for Enlist {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let Self(SubscriberType { interface, version }) = self;
        out.get_mut(..8)?
            .copy_from_slice(&interface.get().to_le_bytes());
        out.get_mut(8..10)?.copy_from_slice(&version.to_le_bytes());
        Some(10)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (interface, version) = bytes.split_at_checked(8)?;
        Some(Self(SubscriberType {
            interface: u64::from_le_bytes(interface.try_into().ok()?).into(),
            version: u16::from_le_bytes(version.try_into().ok()?),
        }))
    }
}

/// Write `first` and `second` one after the other.
fn write_pair(first: u32, second: u32, out: &mut [u8]) -> Option<usize> {
    let at = first.write(out)?;
    Some(at + second.write(out.get_mut(at..)?)?)
}

/// Read what [`write_pair`] wrote.
fn read_pair(bytes: &[u8]) -> Option<(u32, u32)> {
    let (first, second) = bytes.split_at_checked(4)?;
    Some((u32::read(first)?, u32::read(second)?))
}

impl KitWire for Subscribe<u32, u32> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.subscriber, self.context, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(subscriber, context)| Self {
            subscriber,
            context,
        })
    }
}

impl KitWire for Unsubscribe<u32> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.subscriber.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|subscriber| Self { subscriber })
    }
}

impl KitWire for Heard {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.0, self.1, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(context, item)| Self(context, item))
    }
}

impl KitWire for Publish<Ticks> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.0.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(Publish)
    }
}

impl<T: KitWire> Encode<T> for KitCodec {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Unreadable> {
        value.write(buf).ok_or(Unreadable)
    }
}

impl<T: KitWire> Decode<T> for KitCodec {
    fn decode(&self, bytes: &[u8]) -> Result<T, Unreadable> {
        T::read(bytes).ok_or(Unreadable)
    }
}

/// Decode message `M` into the mailbox `R` when `message` names it.
fn decode_as<M, R>(
    message: Fingerprint,
    payload: &[u8],
) -> Option<Result<R, DecodeError<Unreadable>>>
where
    M: Message + KitWire,
    R: From<M>,
{
    (message == Fingerprint::message::<M>()).then(|| {
        KitCodec
            .decode(payload)
            .map(R::from)
            .map_err(DecodeError::Codec)
    })
}

impl DecodeRequest<KitCodec> for CounterApi {
    fn decode_request(
        _: &KitCodec,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<CounterRequest, DecodeError<Unreadable>> {
        decode_as::<Add, _>(message, payload)
            .or_else(|| decode_as::<Get, _>(message, payload))
            .or_else(|| decode_as::<Fail, _>(message, payload))
            .or_else(|| decode_as::<Activations, _>(message, payload))
            .or_else(|| decode_as::<Poke, _>(message, payload))
            .or_else(|| decode_as::<Survey, _>(message, payload))
            .or_else(|| decode_as::<LastReport, _>(message, payload))
            .or_else(|| decode_as::<Listen, _>(message, payload))
            .or_else(|| decode_as::<Unlisten, _>(message, payload))
            .or_else(|| decode_as::<Heard, _>(message, payload))
            .unwrap_or(Err(DecodeError::UnknownMessage))
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        [
            message.name_of::<Add>(),
            message.name_of::<Get>(),
            message.name_of::<Fail>(),
            message.name_of::<Activations>(),
            message.name_of::<Poke>(),
            message.name_of::<Survey>(),
            message.name_of::<LastReport>(),
            message.name_of::<Listen>(),
            message.name_of::<Unlisten>(),
            message.name_of::<Heard>(),
            message.name_of::<Reported>(),
        ]
        .into_iter()
        .flatten()
        .next()
    }

    fn decode_outcome(
        _: &KitCodec,
        message: Fingerprint,
        context: &[u8],
        reply: Option<&[u8]>,
    ) -> Result<CounterRequest, DecodeError<Unreadable>> {
        if message != Fingerprint::message::<Reported>() {
            return Err(DecodeError::UnknownMessage);
        }
        let unreadable = DecodeError::Codec(Unreadable);
        let from = u32::read(context).ok_or(unreadable)?;
        let count = match reply {
            Some(reply) => Ok(u32::read(reply).ok_or(unreadable)?),
            None => Err(NoReply),
        };
        Ok(Reported(from, count).into())
    }
}

/// Address of a silo of the suite's cluster.
pub type KitPeer = u8;

/// The silo the suite's scenarios call from.
pub const LEFT: KitPeer = 1;

/// The other silo of the suite's cluster.
pub const RIGHT: KitPeer = 2;

/// What the suite's silos carry across links: [`KitCodec`] frames in
/// vectors, between [`KitPeer`]s.
#[derive(Debug)]
pub enum KitCluster {}

impl Cluster for KitCluster {
    type Codec = KitCodec;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

/// The directory of the suite's cluster, shared by its silos and keyed by
/// the silo asking.
#[derive(Debug)]
pub enum KitClaimsApi {}

impl GrainInterface for KitClaimsApi {
    const NAME: &'static str = "kit.claims";
    const VERSION: u16 = 1;
    type Key = KitPeer;
    type Request = KitClaimsRequest;
    type Placement = SiloOnly;
}

/// Take the suite's directory down, or bring it back: while down, every
/// directory request fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outage(pub bool);

impl Message for Outage {
    const NAME: &'static str = "kit.claims.outage";
    type Reply = ();
}

/// End the lease of the silo `0`, as an operator revoking it would: its
/// claims and advertisements are dropped, and its next renewal is answered
/// with [`Lapsed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lapse(pub KitPeer);

impl Message for Lapse {
    const NAME: &'static str = "kit.claims.lapse";
    type Reply = ();
}

/// Leave every renewal of the silo `0` unanswered from now on, as a
/// directory that stopped responding without refusing would: the silo's
/// [`KitDirectory`] hangs on it, and on whatever the silo asks after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hang(pub KitPeer);

impl Message for Hang {
    const NAME: &'static str = "kit.claims.hang";
    type Reply = ();
}

/// Whether the renewals of the silo `0` are to be left unanswered, as
/// [`Hang`] made them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hung(pub KitPeer);

impl Message for Hung {
    const NAME: &'static str = "kit.claims.hung";
    type Reply = bool;
}

/// Mailbox of [`KitClaimsApi`].
#[derive(Debug)]
pub enum KitClaimsRequest {
    /// A request of the directory protocol.
    Directory(DirectoryRequest<Vec<u8>, KitPeer>),
    /// See [`Outage`].
    Outage(Outage),
    /// See [`Lapse`].
    Lapse(Lapse),
    /// See [`Hang`].
    Hang(Hang),
    /// See [`Hung`].
    Hung(Hung),
}

macro_rules! claims_request {
    ($($message:ty),*) => {
        $(
            impl From<$message> for KitClaimsRequest {
                fn from(msg: $message) -> Self {
                    Self::Directory(msg.into())
                }
            }

            impl Accepts<$message> for KitClaimsApi {}
        )*
    };
}

claims_request!(
    Renew,
    Advertise<Vec<u8>>,
    Claim<Vec<u8>, KitPeer>,
    Release<Vec<u8>>,
    Locate<Vec<u8>, KitPeer>
);

impl From<Outage> for KitClaimsRequest {
    fn from(msg: Outage) -> Self {
        Self::Outage(msg)
    }
}

impl Accepts<Outage> for KitClaimsApi {}

impl From<Lapse> for KitClaimsRequest {
    fn from(msg: Lapse) -> Self {
        Self::Lapse(msg)
    }
}

impl Accepts<Lapse> for KitClaimsApi {}

impl From<Hang> for KitClaimsRequest {
    fn from(msg: Hang) -> Self {
        Self::Hang(msg)
    }
}

impl Accepts<Hang> for KitClaimsApi {}

impl From<Hung> for KitClaimsRequest {
    fn from(msg: Hung) -> Self {
        Self::Hung(msg)
    }
}

impl Accepts<Hung> for KitClaimsApi {}

/// The grains each silo advertises and the activations each holds.
#[derive(Debug, Default)]
pub struct KitClaims {
    advertised: Vec<(Fingerprint, Eligible<Vec<u8>>, KitPeer, u16)>,
    claims: Vec<(Fingerprint, Vec<u8>, KitPeer)>,
    lapsed: Vec<KitPeer>,
    hung: Vec<KitPeer>,
    down: bool,
}

impl Grain for KitClaims {
    type Interface = KitClaimsApi;
    type Error = NoReply;
}

impl Pinned for KitClaims {}

impl KitClaims {
    fn holder(&self, interface: Fingerprint, key: &[u8]) -> Option<KitPeer> {
        self.claims
            .iter()
            .find(|(at, held, _)| *at == interface && held == key)
            .map(|&(_, _, holder)| holder)
    }

    fn locate(&self, interface: Fingerprint, version: u16, key: &[u8]) -> Option<KitPeer> {
        if let Some(holder) = self.holder(interface, key) {
            return Some(holder);
        }
        let eligible = || {
            self.advertised.iter().filter(move |(at, eligible, _, _)| {
                *at == interface
                    && match eligible {
                        Eligible::AnyKey => true,
                        Eligible::Key(only) => only == key,
                    }
            })
        };
        eligible()
            .find(|&&(_, _, _, at)| at >= version)
            .or_else(|| eligible().next())
            .map(|&(_, _, peer, _)| peer)
    }
}

impl KitClaims {
    fn handle<R>(
        &mut self,
        asking: KitPeer,
        request: DirectoryRequest<Vec<u8>, KitPeer>,
        responder: &mut R,
    ) where
        R: Respond<Renew>
            + Respond<Advertise<Vec<u8>>>
            + Respond<Claim<Vec<u8>, KitPeer>>
            + Respond<Release<Vec<u8>>>
            + Respond<Locate<Vec<u8>, KitPeer>>,
    {
        match request {
            DirectoryRequest::Renew(renew) => {
                if renew.lease.is_zero() {
                    self.claims.retain(|&(_, _, holder)| holder != asking);
                    self.advertised.retain(|&(_, _, peer, _)| peer != asking);
                }
                let lapsed = self.lapsed.contains(&asking) && !renew.lease.is_zero();
                if lapsed {
                    self.lapsed.retain(|&peer| peer != asking);
                }
                let renewal = if lapsed { Err(Lapsed) } else { Ok(()) };
                Respond::<Renew>::respond(responder, renewal);
            }
            DirectoryRequest::Advertise(advert) => {
                self.advertised
                    .retain(|(at, _, peer, _)| !(*at == advert.interface && *peer == asking));
                if !advert.lease.is_zero() {
                    self.advertised.push((
                        advert.interface,
                        advert.eligible,
                        asking,
                        advert.version,
                    ));
                }
                Respond::<Advertise<Vec<u8>>>::respond(responder, Ok(()));
            }
            DirectoryRequest::Claim(claim) => {
                let outcome = match self.holder(claim.interface, &claim.key) {
                    Some(holder) if holder != asking => Err(Claimed(holder)),
                    Some(_) => Ok(()),
                    None => {
                        self.claims.push((claim.interface, claim.key, asking));
                        Ok(())
                    }
                };
                Respond::<Claim<Vec<u8>, KitPeer>>::respond(responder, outcome);
            }
            DirectoryRequest::Release(release) => {
                self.claims.retain(|(at, key, holder)| {
                    !(*at == release.interface && *key == release.key && *holder == asking)
                });
                Respond::<Release<Vec<u8>>>::respond(responder, ());
            }
            DirectoryRequest::Locate(locate) => {
                let found = self.locate(locate.interface, locate.version, &locate.key);
                Respond::<Locate<Vec<u8>, KitPeer>>::respond(responder, found);
            }
        }
    }
}

macro_rules! claims_dispatch {
    ($dispatch:ident, [$($send:tt)*]) => {
        impl<C, R> $dispatch<C, R> for KitClaims
        where
            C: teatro::Activation<Interface = KitClaimsApi>,
            R: Respond<Renew>
                + Respond<Advertise<Vec<u8>>>
                + Respond<Claim<Vec<u8>, KitPeer>>
                + Respond<Release<Vec<u8>>>
                + Respond<Locate<Vec<u8>, KitPeer>>
                + Respond<Outage>
                + Respond<Lapse>
                + Respond<Hang>
                + Respond<Hung>,
        {
            fn access(_: &KitClaimsRequest) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                request: KitClaimsRequest,
                cx: &mut C,
                responder: &mut R,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                ready(match request {
                    KitClaimsRequest::Outage(Outage(down)) => {
                        self.down = down;
                        Respond::<Outage>::respond(responder, ());
                        Ok(())
                    }
                    KitClaimsRequest::Lapse(Lapse(asking)) => {
                        self.claims.retain(|&(_, _, holder)| holder != asking);
                        self.advertised.retain(|&(_, _, peer, _)| peer != asking);
                        self.lapsed.push(asking);
                        Respond::<Lapse>::respond(responder, ());
                        Ok(())
                    }
                    KitClaimsRequest::Hang(Hang(asking)) => {
                        self.hung.push(asking);
                        Respond::<Hang>::respond(responder, ());
                        Ok(())
                    }
                    KitClaimsRequest::Hung(Hung(asking)) => {
                        Respond::<Hung>::respond(responder, self.hung.contains(&asking));
                        Ok(())
                    }
                    KitClaimsRequest::Directory(_) if self.down => Err(NoReply),
                    KitClaimsRequest::Directory(request) => {
                        self.handle(*cx.id().key(), request, responder);
                        Ok(())
                    }
                })
            }

            fn query(
                &self,
                request: KitClaimsRequest,
                _: &mut C,
                _: &mut R,
            ) -> impl Future<Output = Result<Result<(), NoReply>, KitClaimsRequest>> $($send)* {
                ready(Err(request))
            }
        }
    };
}

claims_dispatch!(LocalDispatch, []);
claims_dispatch!(Dispatch, [+ Send]);

/// A silo's view of the suite's directory: it asks [`KitClaims`] as the
/// silo `me`.
#[derive(Debug)]
pub struct KitDirectory {
    me: KitPeer,
}

impl Grain for KitDirectory {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl Pinned for KitDirectory {}

impl KitDirectory {
    /// The view of silo `me`.
    #[must_use]
    pub const fn new(me: KitPeer) -> Self {
        Self { me }
    }
}

macro_rules! directory_dispatch {
    ($dispatch:ident, $on_silo:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        impl<C, R> $dispatch<C, R> for KitDirectory
        where
            C: $on_silo<KitClaimsApi, Renew>
                + $on_silo<KitClaimsApi, Hung>
                + $on_silo<KitClaimsApi, Advertise<Vec<u8>>>
                + $on_silo<KitClaimsApi, Claim<Vec<u8>, KitPeer>>
                + $on_silo<KitClaimsApi, Release<Vec<u8>>>
                + $on_silo<KitClaimsApi, Locate<Vec<u8>, KitPeer>>
                $($bounds)*,
            R: Respond<Renew>
                + Respond<Advertise<Vec<u8>>>
                + Respond<Claim<Vec<u8>, KitPeer>>
                + Respond<Release<Vec<u8>>>
                + Respond<Locate<Vec<u8>, KitPeer>>
                $($bounds)*,
        {
            fn access(_: &DirectoryRequest<Vec<u8>, KitPeer>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                request: DirectoryRequest<Vec<u8>, KitPeer>,
                cx: &mut C,
                responder: &mut R,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                let me = self.me;
                async move {
                    match request {
                        DirectoryRequest::Renew(msg) => {
                            if $on_silo::<KitClaimsApi, _>::call_local(cx, &me, Hung(me)).await? {
                                pending::<()>().await;
                            }
                            let renewal =
                                $on_silo::<KitClaimsApi, _>::call_local(cx, &me, msg).await?;
                            Respond::<Renew>::respond(responder, renewal);
                        }
                        DirectoryRequest::Advertise(msg) => {
                            let renewal =
                                $on_silo::<KitClaimsApi, _>::call_local(cx, &me, msg).await?;
                            Respond::<Advertise<Vec<u8>>>::respond(responder, renewal);
                        }
                        DirectoryRequest::Claim(msg) => {
                            let outcome =
                                $on_silo::<KitClaimsApi, _>::call_local(cx, &me, msg).await?;
                            Respond::<Claim<Vec<u8>, KitPeer>>::respond(responder, outcome);
                        }
                        DirectoryRequest::Release(msg) => {
                            $on_silo::<KitClaimsApi, _>::call_local(cx, &me, msg).await?;
                            Respond::<Release<Vec<u8>>>::respond(responder, ());
                        }
                        DirectoryRequest::Locate(msg) => {
                            let found =
                                $on_silo::<KitClaimsApi, _>::call_local(cx, &me, msg).await?;
                            Respond::<Locate<Vec<u8>, KitPeer>>::respond(responder, found);
                        }
                    }
                    Ok(())
                }
            }

            fn query(
                &self,
                request: DirectoryRequest<Vec<u8>, KitPeer>,
                _: &mut C,
                _: &mut R,
            ) -> impl Future<Output = Result<Result<(), NoReply>, DirectoryRequest<Vec<u8>, KitPeer>>>
                   $($send)* {
                ready(Err(request))
            }
        }
    };
}

directory_dispatch!(LocalDispatch, LocalOnSilo, [], []);
directory_dispatch!(Dispatch, OnSilo, [+ Send], [+ Send]);

/// Frames on their way to one silo of the suite's cluster.
pub type KitFrames<B> = <<B as Binding>::Channels as Channels>::Sender<Receive<Vec<u8>, KitPeer>>;

/// A silo's links to its peers: each frame goes straight into the channel
/// its peer's reader task drains.
pub struct KitLink<B: Binding> {
    me: KitPeer,
    peers: Vec<(KitPeer, KitFrames<B>)>,
}

impl<B: Binding> fmt::Debug for KitLink<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KitLink")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for KitLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for KitLink<B> {}

impl<B: Binding> KitLink<B> {
    /// The links of silo `me`, reaching each peer through its channel.
    #[must_use]
    pub const fn new(me: KitPeer, peers: Vec<(KitPeer, KitFrames<B>)>) -> Self {
        Self { me, peers }
    }

    fn transmit(&self, to: KitPeer, frame: Frame<Vec<u8>, KitPeer>) -> Result<(), Refused> {
        let from = self.me;
        self.peers
            .iter()
            .find(|(peer, _)| *peer == to)
            .ok_or(Refused)
            .and_then(|(_, wire)| {
                B::Channels::try_send(wire, Receive { from, frame }).map_err(|_| Refused)
            })
    }
}

macro_rules! link_dispatch {
    ($dispatch:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        impl<B, C, R> $dispatch<C, R> for KitLink<B>
        where
            B: Binding,
            C: teatro::Activation<Interface = LinkApi<Vec<u8>, KitPeer>>,
            R: Respond<Transmit<Vec<u8>, KitPeer>>,
            $($bounds)*
        {
            fn access(_: &Transmit<Vec<u8>, KitPeer>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                Transmit(frame): Transmit<Vec<u8>, KitPeer>,
                cx: &mut C,
                responder: &mut R,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let sent = self.transmit(*cx.id().key(), frame);
                Respond::<Transmit<Vec<u8>, KitPeer>>::respond(responder, sent);
                ready(Ok(()))
            }

            fn query(
                &self,
                request: Transmit<Vec<u8>, KitPeer>,
                _: &mut C,
                _: &mut R,
            ) -> impl Future<Output = Result<Result<(), Infallible>, Transmit<Vec<u8>, KitPeer>>> $($send)* {
                ready(Err(request))
            }
        }
    };
}

link_dispatch!(LocalDispatch, [], []);
link_dispatch!(Dispatch, [+ Send], [KitFrames<B>: Send + Sync,]);

/// Whether a silo of the suite's cluster runs counters or reaches them on
/// the other silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// It hosts counters and serves them to the other silo.
    Host,
    /// It hosts no counter.
    Remote,
}

/// The ends of the channels carrying frames to each silo.
struct Wires<B: Binding> {
    left: KitFrames<B>,
    right: KitFrames<B>,
}

/// How the suite's silos join their cluster.
struct Joint<'a, B: Binding> {
    wires: &'a Wires<B>,
    entropy: fn() -> u64,
    config: ClusterConfig,
}

/// A host of `I` reaching the pinned grains `other` holds, or `own` when
/// there is none to share.
fn shared_or<I: GrainInterface, B: Binding>(
    other: Option<&Host<I, Kit<B>>>,
    own: impl FnOnce() -> Host<I, Kit<B>>,
) -> Host<I, Kit<B>> {
    other.and_then(Host::share).unwrap_or_else(own)
}

impl<B: Binding + SpawnLocal + Clone> Kit<B> {
    /// A silo of the suite's cluster, not yet started, sharing the stores
    /// and directory backend of `shared` when given.
    fn member(
        binding: B,
        me: KitPeer,
        role: Role,
        idle: Option<Duration>,
        shared: Option<&'static Self>,
        joint: &Joint<'_, B>,
    ) -> (&'static Self, Boot<Self>) {
        let Joint {
            wires,
            entropy,
            config: cluster,
        } = *joint;
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let counter_store = shared_or(shared.map(|other| &other.counter_store), || {
            local::pin_all(&mut boot, config(), KitStore::<Counter>::default())
        });
        let meter_store = shared_or(shared.map(|other| &other.meter_store), || {
            local::pin_all(&mut boot, config(), KitStore::<Meter>::default())
        });
        let claims = shared_or(shared.map(|other| &other.claims), || {
            local::pin_all(&mut boot, config(), KitClaims::default())
        });
        let tick_store = shared_or(shared.map(|other| &other.tick_store), || {
            local::pin_all(&mut boot, config(), KitStore::<Stream<Ticks>>::default())
        });
        let tick_counter_store = shared_or(shared.map(|other| &other.tick_counter_store), || {
            local::pin_all(
                &mut boot,
                config(),
                KitStore::<Subscribers<Ticks, CounterApi, Heard>>::default(),
            )
        });
        let tick_hosts = TickHosts::new(&mut boot);
        let peers = alloc::vec![(LEFT, wires.left.clone()), (RIGHT, wires.right.clone())];
        let links = local::pin_all(&mut boot, config(), KitLink::<B>::new(me, peers));
        let directory = local::pin_all(&mut boot, config(), KitDirectory::new(me));
        let counters = HostConfig::builder().idle(idle).build();
        let counters = match role {
            Role::Host => local::host_virtual::<Counter, _>(&mut boot, counters),
            Role::Remote => local::host_remote::<CounterApi, _>(&mut boot, counters),
        };
        let mut exposed = Exposed::new();
        if role == Role::Host {
            local::expose::<CounterApi, Self>(&mut exposed);
        }
        local::expose::<StreamApi<Ticks>, Self>(&mut exposed);
        local::expose::<TickCounters, Self>(&mut exposed);
        let joining = Joining {
            me,
            codec: KitCodec,
            entropy,
            config: cluster,
            links,
            directory,
        };
        boot.on_undelivered(lost::<B>);
        let network = local::network(&mut boot, joining, exposed);
        let silo: &'static Self = Box::leak(Box::new(Self {
            binding,
            config: SiloConfig::builder()
                .response_timeout(RESPONSE_TIMEOUT)
                .build(),
            spawner: local::spawner(&mut boot, config()),
            counters,
            counter_store,
            workers: local::host_stateless::<Reader, _>(&mut boot, config()),
            buses: local::pin(&mut boot, config(), [(BUS, Bus)]),
            echoes: local::pin_all(&mut boot, config(), Echo),
            meters: local::host_virtual::<Meter, _>(&mut boot, config()),
            meter_store,
            nobody: Host::nothing(),
            claims,
            ticks: tick_hosts.ticks,
            tick_streams: tick_hosts.tick_streams,
            tick_store,
            tick_fanout: tick_hosts.tick_fanout,
            tick_counters: tick_hosts.tick_counters,
            tick_counter_store,
            network: Some(network),
        }));
        (silo, boot)
    }

    /// Deliver every frame arriving on `frames` to `silo`.
    fn read(
        silo: &'static Self,
        mut frames: <B::Channels as Channels>::Receiver<Receive<Vec<u8>, KitPeer>>,
    ) {
        let reading: LocalTask = Box::pin(async move {
            let client = Client::new(silo);
            while let Some(Receive { from, frame }) =
                poll_fn(|cx| B::Channels::poll_recv(&mut frames, cx)).await
            {
                let _refused = client.receive_local(from, frame).await;
            }
        });
        assert!(
            silo.binding().spawn_local(reading).is_ok(),
            "the binding refused a link reader"
        );
    }
}

/// The counter that counts the frames the suite's silos dropped for
/// having been forwarded too often.
pub const LOST: u32 = 99;

/// Count, in counter [`LOST`], every frame dropped for having been
/// forwarded too often.
fn lost<B: Binding + SpawnLocal>(silo: &'static Kit<B>, undeliverable: &Undeliverable<KitPeer>) {
    if undeliverable.loss != Loss::Forwarded {
        return;
    }
    let counted: LocalTask = Box::pin(async move {
        let _uncounted = Client::new(silo)
            .post_local(&GrainId::<CounterApi>::new(LOST), Add(1))
            .await;
    });
    let _refused = silo.binding().spawn_local(counted);
}

/// The suite's two-silo cluster on `binding`, started: [`LEFT`] and
/// [`RIGHT`] share stores and a directory, and reach each other through
/// channels.
fn cluster<H: Harness>(
    binding: H::Binding,
    left: Role,
    right: Role,
    idle: Option<Duration>,
) -> (&'static Kit<H::Binding>, &'static Kit<H::Binding>) {
    let (left, right, _) =
        draining_cluster::<H>(binding, left, right, idle, ClusterConfig::default());
    (left, right)
}

/// The suite's two silos, and the handle that drains [`RIGHT`].
type Pair<B> = (&'static Kit<B>, &'static Kit<B>, Running<Kit<B>>);

/// [`cluster`], keeping the handle that drains [`RIGHT`].
fn draining_cluster<H: Harness>(
    binding: H::Binding,
    left: Role,
    right: Role,
    idle: Option<Duration>,
    config: ClusterConfig,
) -> Pair<H::Binding> {
    let (to_left, left_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
    };
    let joint = Joint {
        wires: &wires,
        entropy: H::entropy,
        config,
    };
    let (l, left_boot) = Kit::member(binding.clone(), LEFT, left, idle, None, &joint);
    let (r, right_boot) = Kit::member(binding, RIGHT, right, idle, Some(l), &joint);
    assert!(
        left_boot.start(l).is_ok(),
        "the binding refused a suite grain"
    );
    let started = right_boot.start(r);
    assert!(started.is_ok(), "the binding refused a suite grain");
    let Ok(running) = started else {
        unreachable!("asserted above");
    };
    Kit::read(l, left_frames);
    Kit::read(r, right_frames);
    (l, r, running)
}

/// Wait until `check` holds, or give up after the response timeout.
async fn eventually<B: Binding, F: Future<Output = bool>>(
    binding: &B,
    mut check: impl FnMut() -> F,
) -> bool {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        if check().await {
            return true;
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    false
}

/// Wait until the directory knows a silo that may host counters.
async fn advertised<B: Binding + SpawnLocal>(binding: &B, client: Client<Kit<B>>) {
    let key = alloc::vec![0; 4];
    let found = eventually(binding, || {
        let locate = Locate::new(Fingerprint::interface::<CounterApi>(), 1, key.clone());
        async move {
            let Ok(awaiting) = client
                .request_local(&GrainId::<KitClaimsApi>::new(LEFT), locate)
                .await
            else {
                return false;
            };
            matches!(awaiting.reply().await, Ok(Some(_)))
        }
    })
    .await;
    assert!(found, "no silo advertised counters");
}

/// A call to a grain hosted only by another silo crosses to it, and the
/// grain keeps a single activation there.
pub async fn calls_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 7, Add(2)).await, Ok(2));
    assert_eq!(ask::<_, CounterApi, _>(left, 7, Add(3)).await, Ok(5));
    assert_eq!(count(right, 7).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 7, Activations).await, Ok(1));
}

/// A one-way message to a grain on another silo arrives.
pub async fn one_way_messages_reach_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let sent = left
        .post_local(&GrainId::<CounterApi>::new(8), Add(3))
        .await;
    assert!(sent.is_ok(), "the message was not delivered");
    assert!(eventually(&binding, || async { count(right, 8).await == Ok(3) }).await);
}

/// A turn that fails on another silo answers its caller with no reply
/// before the response timeout.
pub async fn failed_turns_on_other_silos_answer_no_reply<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let left = Client::new(left);
    advertised(&binding, left).await;
    let asked = binding.now();
    assert_eq!(ask::<_, CounterApi, _>(left, 4, Fail).await, Err(NoReply));
    assert!(binding.now().saturating_sub(asked) < RESPONSE_TIMEOUT);
}

/// Silos that both may host a grain and both call it at once agree on
/// one activation.
pub async fn grains_have_one_activation_across_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding, Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    let (from_left, from_right) = join(
        ask::<_, CounterApi, _>(left, 5, Add(1)),
        ask::<_, CounterApi, _>(right, 5, Add(1)),
    )
    .await;
    assert!(
        from_left.is_ok() && from_right.is_ok(),
        "{from_left:?} {from_right:?}"
    );
    assert_eq!(count(left, 5).await, Ok(2));
    assert_eq!(count(right, 5).await, Ok(2));
    assert_eq!(ask::<_, CounterApi, _>(right, 5, Activations).await, Ok(1));
}

/// A grain whose activation retired is claimed by the next silo that calls
/// it, which loads what the first one saved.
pub async fn retired_grains_move_to_their_next_caller<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle));
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(right, 9, Add(4)).await, Ok(4));
    binding.sleep(idle * 10).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Add(1)).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Activations).await, Ok(2));
    assert_eq!(count(right, 9).await, Ok(5));
}

/// A drained silo releases the grains it held, so the next caller claims
/// them and loads what they saved.
pub async fn drained_silos_hand_their_grains_over<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding,
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(right, 6, Add(4)).await, Ok(4));
    running.drain().await;
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Add(1)).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Activations).await, Ok(2));
}

/// Ask the suite's directory, as [`LEFT`], with `msg`.
async fn directory<B, M>(client: Client<Kit<B>>, msg: M) -> Result<M::Reply, NoReply>
where
    B: Binding,
    M: Message<Reply: Send>,
    KitClaimsApi: Accepts<M>,
{
    match client
        .request_local(&GrainId::<KitClaimsApi>::new(LEFT), msg)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(NoReply),
    }
}

/// The key of counter `key`, as the directory knows it.
fn counter_key(key: u32) -> Vec<u8> {
    key.to_le_bytes().to_vec()
}

/// A silo that remembers a grain on a silo no longer holding it sends the
/// request there anyway; that silo forwards it to the holder, which
/// answers the caller directly.
pub async fn stale_locations_are_forwarded<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle));
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(right, 11, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(5));
    binding.sleep(idle * 10).await;
    let interface = Fingerprint::interface::<CounterApi>();
    let claimed = directory(left, Claim::new(interface, counter_key(11))).await;
    assert_eq!(claimed, Ok(Ok(())));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(6));
    assert_eq!(count(right, 11).await, Ok(6));
}

/// A silo that is not to forward requests any further drops one whose
/// grain moved on, and tells its hooks.
pub async fn frames_forwarded_too_often_are_reported<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let config = ClusterConfig::builder().max_forwards(0).build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle), config);
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(right, 11, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(5));
    binding.sleep(idle * 10).await;
    let interface = Fingerprint::interface::<CounterApi>();
    let claimed = directory(left, Claim::new(interface, counter_key(11))).await;
    assert_eq!(claimed, Ok(Ok(())));
    assert_eq!(
        ask::<_, CounterApi, _>(left, 11, Add(1)).await,
        Err(NoReply)
    );
    assert!(eventually(&binding, || async { count(right, LOST).await == Ok(1) }).await);
}

/// Claim grain `key` of `interface` in the suite's directory as `holder`.
async fn claim_as<B: Binding>(client: Client<Kit<B>>, holder: KitPeer, key: u32) {
    let claim = Claim::new(Fingerprint::interface::<CounterApi>(), counter_key(key));
    let claimed = match client
        .request_local(&GrainId::<KitClaimsApi>::new(holder), claim)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(NoReply),
    };
    assert_eq!(claimed, Ok(Ok(())));
}

/// The outcome of a call made with `call_into` to a grain on another silo
/// comes back as a message to the caller.
pub async fn outcomes_cross_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Add(5)).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Survey(22)).await, Ok(()));
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, 21, LastReport).await == Ok(Some(Ok(5)))
        })
        .await
    );
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Activations).await, Ok(1));
}

/// A call made with `call_into` whose turn fails on another silo comes
/// back to the caller as no outcome.
pub async fn failed_turns_on_other_silos_answer_no_outcome<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(left, 23, Add(1)).await, Ok(1));
    claim_as(right, RIGHT, UNREADABLE).await;
    assert_eq!(
        ask::<_, CounterApi, _>(left, 23, Survey(UNREADABLE)).await,
        Ok(())
    );
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, 23, LastReport).await == Ok(Some(Err(NoReply)))
        })
        .await
    );
}

/// The outcome of a call made with `call_into` to a grain on the caller's
/// silo reaches the grain it is for on another silo.
pub async fn outcomes_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (mut left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(left, 25, Add(3)).await, Ok(3));
    assert_eq!(ask::<_, CounterApi, _>(right, 26, Add(1)).await, Ok(1));
    let called = LocalCallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut left,
        &GrainId::new(25),
        Get,
        &GrainId::new(26),
        25,
    )
    .await;
    assert!(called.is_ok(), "the call was refused");
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(right, 26, LastReport).await == Ok(Some(Ok(3)))
        })
        .await,
        "{:?}",
        ask::<_, CounterApi, _>(right, 26, LastReport).await
    );
    assert_eq!(ask::<_, CounterApi, _>(left, 26, Activations).await, Ok(1));
}

/// Grains subscribed to a stream on either silo hear what either silo
/// publishes on it, and nothing once they unsubscribe.
pub async fn subscribers_hear_items_from_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(left, 47, Listen(11)).await,
        Ok(true)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, 48, Listen(11)).await,
        Ok(true)
    );
    tick(right, 11, 4).await;
    tick(left, 11, 1).await;
    let counts = || async { (count(left, 47).await, count(right, 48).await) };
    assert!(
        eventually(&binding, || async { counts().await == (Ok(5), Ok(5)) }).await,
        "{:?}",
        counts().await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, 48, Unlisten(11)).await,
        Ok(true)
    );
    tick(right, 11, 2).await;
    assert!(eventually(&binding, || async { count(left, 47).await == Ok(7) }).await);
    assert_eq!(count(right, 48).await, Ok(5));
}

/// A drained silo withdraws its advertisements, so the directory places
/// no more grains on it.
pub async fn drained_silos_withdraw_their_advertisements<H: Harness>(binding: H::Binding) {
    let (left, _right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let left = Client::new(left);
    advertised(&binding, left).await;
    running.drain().await;
    let interface = Fingerprint::interface::<CounterApi>();
    let located = directory(left, Locate::new(interface, 1, counter_key(0))).await;
    assert_eq!(located, Ok(None));
}

/// A silo that could not renew its lease for a whole lease retires its
/// activations, and claims their grains again once the directory is back.
pub async fn silos_that_lose_their_lease_fence_their_grains<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    binding.sleep(Duration::from_millis(250)).await;
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Activations).await, Ok(2));
    assert_eq!(count(right, 12).await, Ok(1));
}

/// A silo whose renewal hangs fences its grains once its lease ends, not
/// once the renewal gives up: another silo may claim them by then.
pub async fn silos_whose_renewals_hang_fence_in_time<H: Harness>(binding: H::Binding) {
    let lease = Duration::from_millis(100);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(lease * 2).await;
    assert!(lease * 3 < RESPONSE_TIMEOUT);
    assert_eq!(
        ask::<_, CounterApi, _>(right, 12, Add(1)).await,
        Err(NoReply)
    );
}

/// A silo told that its lease lapsed fences its grains on that renewal,
/// without waiting out the lease, and keeps serving under the new one.
pub async fn silos_whose_lease_lapsed_fence_at_once<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Lapse(LEFT)).await, Ok(()));
    assert_eq!(directory(right, Lapse(RIGHT)).await, Ok(()));
    binding.sleep(Duration::from_millis(250)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Activations).await, Ok(2));
    assert_eq!(count(right, 12).await, Ok(1));
}

/// A message to a grain no silo of the cluster hosts is handed back.
pub async fn grains_no_silo_hosts_are_undelivered<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding, Role::Remote, Role::Remote, None);
    let left = Client::new(left);
    let sent = left
        .post_local(&GrainId::<CounterApi>::new(3), Add(1))
        .await;
    assert_eq!(
        sent.map_err(|undelivered| *undelivered.message()),
        Err(Add(1))
    );
}

/// Expands one `#[test]` per conformance scenario for a [`Harness`].
#[macro_export]
macro_rules! conformance_tests {
    ($harness:ty) => {
        $crate::conformance_tests!(@tests $harness;
            virtual_grains_start_from_default_and_keep_writes,
            retired_grains_reload_their_saved_state,
            failed_write_turns_are_saved_without_a_reply,
            skipped_saves_store_nothing,
            skipped_saves_keep_the_entity_tag,
            skipped_saves_of_new_grains_stay_new,
            deferred_turns_are_saved_after_enough_turns,
            deferred_turns_are_saved_after_waiting,
            busy_grains_save_deferred_turns_in_time,
            saved_turns_store_deferred_ones,
            retiring_activations_save_deferred_turns,
            failed_saves_lose_deferred_turns,
            unbounded_hosts_save_deferred_turns_at_once,
            draining_saves_deferred_turns,
            draining_handles_queued_requests,
            draining_outlasts_the_response_timeout,
            drained_grains_refuse_requests,
            draining_twice_returns,
            draining_after_an_abandoned_drain_waits,
            unreadable_grains_are_never_activated,
            conflicting_saves_discard_the_turn,
            reads_interleave,
            overlapping_reads_know_their_grain,
            expired_requests_are_never_handled,
            replies_time_out,
            one_way_messages_arrive,
            outcomes_arrive_as_messages,
            subscribers_hear_what_is_published,
            items_published_at_once_keep_to_their_stream,
            subscribing_twice_delivers_once,
            stateless_workers_only_read,
            colocated_capabilities_share_the_key,
            grains_are_only_activated_where_placement_allows,
            unhosted_interfaces_hand_messages_back,
            retiring_activations_lose_no_requests,
            full_mailboxes_make_senders_wait,
            mailboxes_that_stay_full_hand_messages_back,
            full_activators_make_senders_wait,
            many_activations_start_at_once,
            abandoned_activations_end_under_load,
        );
        $crate::conformance_tests!(@cluster $harness;
            calls_reach_grains_on_other_silos,
            one_way_messages_reach_other_silos,
            failed_turns_on_other_silos_answer_no_reply,
            grains_have_one_activation_across_silos,
            retired_grains_move_to_their_next_caller,
            drained_silos_hand_their_grains_over,
            stale_locations_are_forwarded,
            drained_silos_withdraw_their_advertisements,
            silos_that_lose_their_lease_fence_their_grains,
            silos_whose_lease_lapsed_fence_at_once,
            silos_whose_renewals_hang_fence_in_time,
            grains_no_silo_hosts_are_undelivered,
            frames_forwarded_too_often_are_reported,
            outcomes_cross_silos,
            failed_turns_on_other_silos_answer_no_outcome,
            outcomes_reach_grains_on_other_silos,
            subscribers_hear_items_from_other_silos,
        );
    };
    (@cluster $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::conformance::Harness>::run(
                    $crate::conformance::$scenario::<$harness>,
                );
            }
        )*
    };
    (@tests $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::conformance::Harness>::run(
                    $crate::conformance::$scenario,
                );
            }
        )*
    };
}
