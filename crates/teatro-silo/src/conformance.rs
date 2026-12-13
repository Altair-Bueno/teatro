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
//! supports.
#![expect(
    clippy::missing_panics_doc,
    reason = "scenarios are tests: they panic when a binding breaks a rule"
)]

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::num::NonZeroU32;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::{join, join_all, select};
use teatro::runtime::{Access, LocalDispatch, Respond};
use teatro::system::{Clear, Conflict, ETag, Load, Save, Saved, SpawnApi, StoreApi, StoreRequest};
use teatro::{
    Accepts, Activated, Activation as _, Anywhere, Grain, GrainId, GrainInterface, LocalCallInto,
    LocalCaller, LocalForKey, LocalMessenger, Message, NextTo, NoReply, Outcome, Persist as _,
    Persistence, Pinned, SiloOnly, Stateless, Virtual, Worker,
};

use crate::{
    Binding, Boot, Capacity, Client, Cx, Host, HostConfig, HostSettings, LocalTask, Responder,
    Route, Running, Silo, SiloConfig, SpawnLocal, local,
};

/// Runs the suite on a binding.
pub trait Harness: 'static {
    /// The binding under test.
    type Binding: Binding + SpawnLocal;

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

impl<B: Binding + SpawnLocal> LocalDispatch<Cx<Kit<B>, CounterApi>, Responder> for Counter {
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
        responder: &mut Responder,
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
        responder: &mut Responder,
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

impl<B: Binding + SpawnLocal> LocalDispatch<Cx<Kit<B>, WorkerApi>, Responder> for Reader {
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
        responder: &mut Responder,
    ) -> Result<(), NoReply> {
        LocalDispatch::query(&*self, request, cx, responder)
            .await
            .unwrap_or(Ok(()))
    }

    async fn query(
        &self,
        request: WorkerRequest,
        cx: &mut Cx<Kit<B>, WorkerApi>,
        responder: &mut Responder,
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

impl<B: Binding + SpawnLocal> LocalDispatch<Cx<Kit<B>, MeterApi>, Responder> for Meter {
    fn access(_: &MeterRequest) -> Access {
        Access::Write
    }

    async fn dispatch(
        &mut self,
        request: MeterRequest,
        cx: &mut Cx<Kit<B>, MeterApi>,
        responder: &mut Responder,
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
        _: &mut Responder,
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
    meters: Host<MeterApi, Self>,
    meter_store: Host<StoreApi<Meter>, Self>,
    nobody: Host<NobodyApi, Self>,
}

impl<B: Binding> fmt::Debug for Kit<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Kit")
    }
}

impl<B: Binding> Silo for Kit<B> {
    type Binding = B;
    type Config = SiloConfig;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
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
    MeterApi => meters,
    StoreApi<Meter> => meter_store,
    NobodyApi => nobody,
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
    pub fn with(
        binding: B,
        counters: impl HostSettings,
        counter_store: impl HostSettings,
    ) -> &'static Self {
        Self::running(binding, counters, counter_store).0
    }

    /// [`with`](Self::with), keeping the handle that drains the silo.
    pub fn running(
        binding: B,
        counters: impl HostSettings,
        counter_store: impl HostSettings,
    ) -> (&'static Self, Running<Self>) {
        let mut boot = Boot::new();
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
            meters: local::host_virtual::<Meter, _>(&mut boot, HostConfig::default()),
            meter_store: local::pin_all(
                &mut boot,
                HostConfig::default(),
                KitStore::<Meter>::default(),
            ),
            nobody: Host::nothing(),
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
    I: Accepts<M> + GrainInterface<Key = u32>,
    M: Message,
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
    turns: u32,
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
fn counters(idle: Option<Duration>, turns: u32, within: Option<Duration>) -> HostConfig {
    HostConfig::builder()
        .idle(idle)
        .defer_turns(NonZeroU32::new(turns))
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
            expired_requests_are_never_handled,
            replies_time_out,
            one_way_messages_arrive,
            outcomes_arrive_as_messages,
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
