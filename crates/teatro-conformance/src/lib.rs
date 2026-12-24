//! A test suite every binding runs to show it hosts grains by the rules of
//! [`teatro::runtime`].
//!
//! A binding implements [`Harness`] and expands
//! [`conformance_tests!`](crate::conformance_tests) in an integration test:
//!
//! ```ignore
//! teatro_conformance::conformance_tests!(my_binding::Harness);
//! ```
//!
//! The suite runs on the [`local`] flavor, which every binding
//! supports. Bindings with a timer grain run the scenarios of [`timers`] too,
//! and those whose executor ends only the task that panicked those of
//! [`panics`]. The scenario of [`crashes`] ends its process, so it runs in a
//! child of the test's.
#![no_std]
#![expect(
    clippy::missing_panics_doc,
    reason = "scenarios are tests: they panic when a binding breaks a rule"
)]

extern crate alloc;

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::poll_fn;
use core::future::ready;
#[cfg(feature = "tracing")]
use core::num::NonZeroU128;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use derive_where::derive_where;
use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::maybe_done;
use futures_util::future::select;
use hashbrown::HashMap;
use teatro::Accepts;
use teatro::Activated;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NextTo;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Outcome;
use teatro::Persist;
use teatro::Persistence;
use teatro::Pinned;
use teatro::Query;
use teatro::SameAs;
use teatro::SiloOnly;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::Continuation;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::Delist;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::ETag;
use teatro::system::Eligible;
use teatro::system::Enlist;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Hosting;
use teatro::system::Kind;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Load;
use teatro::system::LocalSetReminder;
use teatro::system::LocalSubscriptions;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Refused;
use teatro::system::Release;
use teatro::system::ReminderName;
use teatro::system::Renew;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Schedule;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::TimerApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
#[cfg(feature = "tracing")]
use teatro::system::TraceContext;
use teatro::system::Transmit;
use teatro::system::Unsubscribe;
use teatro::system::Wanted;
use teatro_silo::ActivatorApi;
use teatro_silo::ArmEncoded;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::BufferOf;
use teatro_silo::CallsApi;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::Disarm;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Due;
use teatro_silo::Envelope;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Fired;
use teatro_silo::Firing;
use teatro_silo::FiringConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::Mail;
use teatro_silo::Mailbox;
use teatro_silo::MemoryStore;
use teatro_silo::MemoryStores;
use teatro_silo::Network;
use teatro_silo::NotArmed;
use teatro_silo::Pacing;
use teatro_silo::PeerOf;
use teatro_silo::PoolConfig;
use teatro_silo::Publisher;
use teatro_silo::Reminders;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::ScanConfig;
use teatro_silo::Scans;
use teatro_silo::SendChannels;
use teatro_silo::Sends;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Sleeping;
use teatro_silo::Slots;
use teatro_silo::SpawnLocal;
use teatro_silo::Stores;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::TimerHosts;
use teatro_silo::TimersConfig;
use teatro_silo::Undeliverable;
use teatro_silo::local;
use teatro_silo::pick_advertiser;

/// Runs the suite on a binding.
pub trait Harness: 'static {
    /// The binding under test.
    type Binding: Binding + SpawnLocal + Clone;

    /// The seed of a cluster of the suite: each of its silos draws ids from
    /// a [`child`](teatro_silo::Seed::child) of it of its own.
    fn seed() -> teatro_silo::Seed;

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

/// Key of another such counter.
pub const ALSO_UNREADABLE: u32 = 906;

/// Key of the counter whose first write after `Activated` conflicts.
pub const CONFLICTING: u32 = 14;

/// Key of the counter whose stored value cannot be cleared.
pub const UNCLEARABLE: u32 = 18;

/// The number [`KitCodec`] panics on reading.
pub const PANICKING: u32 = 0x5041_4e49;

/// Key of the counter whose saves all conflict.
pub const UNSAVABLE: u32 = 904;

/// Key of the counter whose second save conflicts, as that of
/// [`CONFLICTING`] does, and whose second load fails.
pub const RELAPSING: u32 = 905;

/// Key of the only bus the suite pins.
pub const BUS: u32 = 1;

pub mod answers;
pub mod crashes;
pub mod delivery;
pub mod directory;
pub mod drains;
pub mod elsewhere;
pub mod executor;
pub mod firings;
pub mod full;
pub mod held_back;
pub mod losses;
pub mod panics;
pub mod queues;
pub mod refusals;
pub mod replay;
pub mod timeouts;
pub mod timers;
pub mod topics;

use refusals::in_time;
use timers::lookouts::KitScanner;

/// Suite message `kit.counter.add`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.counter.add", reply = u32)]
pub struct Add(pub u32);

impl Outcome<Get> for Reported {
    type Context = u32;
}

impl From<(u32, Result<u32, CallError>)> for Reported {
    fn from((from, count): (u32, Result<u32, CallError>)) -> Self {
        Self { from, count }
    }
}

/// Numbers ticked on streams keyed by number.
#[derive(Debug)]
pub enum Ticks {}

impl Topic for Ticks {
    const NAMESPACE: &'static str = "kit.ticks";
    type Key = u32;
    type Item = u32;
}

impl Delivery<Ticks> for Heard {
    type Context = u32;
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self {
            counter: context,
            item,
        }
    }
}

/// A virtual counter.
#[teatro::interface(
    name = "kit.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
pub trait CounterApi {
    #[accepts]
    fn add(_: Add);
    /// Suite message `kit.counter.get`.
    #[query]
    fn get() -> u32;
    /// Suite message `kit.counter.fail`.
    fn fail();
    /// Suite message `kit.counter.stash`.
    fn stash(n: u32) -> u32;
    /// Suite message `kit.counter.note`.
    fn note(n: u32) -> u32;
    /// Suite message `kit.counter.erase`: delete the stored counter, and
    /// reply with the count the activation keeps.
    fn erase() -> u32;
    /// Suite message `kit.counter.slow`.
    #[query]
    fn slow(duration: Duration) -> u32;
    /// Suite message `kit.counter.busy`.
    fn busy(duration: Duration);
    /// Suite message `kit.counter.plod`: count one, after `duration`.
    fn plod(duration: Duration);
    /// Suite message `kit.counter.expiring`.
    #[message(ttl = Duration::from_millis(50))]
    fn expiring();
    /// Suite message `kit.counter.lasting`: count `n` more, whenever that
    /// arrives within a minute.
    #[message(ttl = Duration::from_secs(60))]
    fn lasting(n: u32);
    /// Suite message `kit.counter.activations`.
    #[query]
    fn activations() -> u32;
    /// Suite message `kit.counter.poke`.
    fn poke(other: u32);
    /// Suite message `kit.counter.survey`.
    fn survey(other: u32);
    /// Suite message `kit.counter.ring`: ask counter `other` for its count,
    /// or, when `back`, to do the same with this one, awaiting the answer in
    /// the turn. What came of it is the counter's last report.
    fn ring(other: u32, back: bool);
    /// Outcome of a [`Survey`]: the count of the surveyed counter.
    #[outcome(Get)]
    fn reported(from: u32, count: Result<u32, CallError>);
    /// Suite message `kit.counter.last_report`.
    #[query]
    fn last_report() -> Option<Result<u32, CallError>>;
    /// Suite message `kit.counter.listen`.
    fn listen(stream: u32) -> bool;
    /// Suite message `kit.counter.unlisten`.
    fn unlisten(stream: u32) -> bool;
    /// An item of [`Ticks`] a counter listens to, added to its count; the
    /// context is the counter's own key.
    #[callback]
    fn heard(counter: u32, item: u32);
    /// Suite message `kit.counter.arm`: the counter adds 2 to its count
    /// after `due`, on a timer of its own called `chime`.
    fn arm(due: Duration);
    /// Suite message `kit.counter.tap`: count one more, from the silo the
    /// counter lives on only.
    #[local]
    fn tap();
}

/// What only a counter's timers deliver to it, which no other grain can
/// send.
#[teatro::interface(
    private,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone))
)]
pub trait CounterChimes {
    /// Suite message `kit.counter.chime`.
    #[message(name = "kit.counter.chime")]
    fn chime(n: u32);
    /// Suite message `kit.counter.swell`: count `n` more, and reply with
    /// more bytes than any silo of the suite sends in a frame.
    #[message(name = "kit.counter.swell")]
    fn swell(n: u32) -> Vec<u8>;
}

/// What a counter takes: the requests of [`CounterApi`], [`Activated`] and
/// those of [`CounterChimes`].
pub type CounterMail = <Counter as Interfaces>::Mailbox;

/// State of a counter.
#[derive(Debug, Default, Clone, PartialEq, Eq, teatro::LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi, CounterChimes)]
pub struct Counter {
    count: u32,
    activations: u32,
    report: Option<Result<u32, CallError>>,
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = ();
}

impl Virtual for Counter {}

impl<C> LocalHandle<Add, C> for Counter {
    fn handle(&mut self, Add(n): Add, _: &mut C) -> impl Future<Output = Result<u32, ()>> {
        self.count += n;
        ready(Ok(self.count))
    }
}

impl<C: Persist> LocalHandle<Fail, C> for Counter {
    fn handle(&mut self, Fail: Fail, cx: &mut C) -> impl Future<Output = Result<(), ()>> {
        self.count += 1000;
        cx.persist(Persistence::Skip);
        ready(Err(()))
    }
}

impl<C: Persist> LocalHandle<Stash, C> for Counter {
    fn handle(&mut self, Stash { n }: Stash, cx: &mut C) -> impl Future<Output = Result<u32, ()>> {
        self.count += n;
        cx.persist(Persistence::Skip);
        ready(Ok(self.count))
    }
}

impl<C: Persist> LocalHandle<Note, C> for Counter {
    fn handle(&mut self, Note { n }: Note, cx: &mut C) -> impl Future<Output = Result<u32, ()>> {
        self.count += n;
        cx.persist(Persistence::Defer);
        ready(Ok(self.count))
    }
}

impl<C: Persist> LocalHandle<Erase, C> for Counter {
    fn handle(&mut self, Erase: Erase, cx: &mut C) -> impl Future<Output = Result<u32, ()>> {
        cx.persist(Persistence::Clear);
        ready(Ok(self.count))
    }
}

impl<B: Binding> LocalHandle<Busy, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Busy { duration }: Busy,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        cx.silo().binding().sleep(duration).await;
        Ok(())
    }
}

impl<B: Binding> LocalHandle<Plod, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Plod { duration }: Plod,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        cx.silo().binding().sleep(duration).await;
        self.count += 1;
        Ok(())
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Arm, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Arm { due }: Arm,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        let chime = ReminderName::new("chime");
        LocalSetReminder::<Self>::remind(cx, chime, Schedule::once(due), Chime { n: 2 })
            .await
            .map_err(|_unset| ())
    }
}

impl<C> LocalHandle<Chime, C> for Counter {
    fn handle(&mut self, Chime { n }: Chime, _: &mut C) -> impl Future<Output = Result<(), ()>> {
        self.count += n;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Swell, C> for Counter {
    fn handle(
        &mut self,
        Swell { n }: Swell,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<u8>, ()>> {
        self.count += n;
        ready(Ok(alloc::vec![0; DEFAULT_FRAME_LIMIT + 1]))
    }
}

impl<C> LocalHandle<Tap, C> for Counter {
    fn handle(&mut self, Tap: Tap, _: &mut C) -> impl Future<Output = Result<(), ()>> {
        self.count += 1;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Expiring, C> for Counter {
    fn handle(&mut self, Expiring: Expiring, _: &mut C) -> impl Future<Output = Result<(), ()>> {
        self.count += 1;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Lasting, C> for Counter {
    fn handle(
        &mut self,
        Lasting { n }: Lasting,
        _: &mut C,
    ) -> impl Future<Output = Result<(), ()>> {
        self.count += n;
        ready(Ok(()))
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Poke, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Poke { other }: Poke,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        LocalMessenger::send(cx, &GrainId::<CounterApi>::new(other), Add(1))
            .await
            .map_err(|_| ())
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Survey, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Survey { other }: Survey,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        let me = cx.id().clone();
        let to = GrainId::<CounterApi>::new(other);
        LocalCallInto::<CounterApi, Get, CounterApi, Reported>::call_into(cx, &to, Get, &me, other)
            .await
            .map_err(|_| ())
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Ring, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Ring { other, back }: Ring,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        let me = *cx.id().key();
        let to = GrainId::<CounterApi>::new(other);
        let refused = Err(CallError::Refused);
        self.report = Some(if back {
            let (other, back) = (me, false);
            match LocalCaller::call(cx, &to, Ring { other, back }).await {
                Ok(ringing) => ringing.await.map(|()| 0),
                Err(_) => refused,
            }
        } else {
            match LocalCaller::call(cx, &to, Get).await {
                Ok(asking) => asking.await,
                Err(_) => refused,
            }
        });
        Ok(())
    }
}

impl<C> LocalHandle<Reported, C> for Counter {
    fn handle(
        &mut self,
        Reported { count, .. }: Reported,
        _: &mut C,
    ) -> impl Future<Output = Result<(), ()>> {
        self.report = Some(count);
        ready(Ok(()))
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Listen, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<bool, ()> {
        let me = cx.id().clone();
        let key = *me.key();
        let subscribed =
            LocalSubscriptions::<Ticks, CounterApi, Heard>::subscribe(cx, &stream, &me, key).await;
        cx.persist(Persistence::Skip);
        Ok(subscribed.is_ok())
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Unlisten, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Unlisten { stream }: Unlisten,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<bool, ()> {
        let me = cx.id().clone();
        let unsubscribed =
            LocalSubscriptions::<Ticks, CounterApi, Heard>::unsubscribe(cx, &stream, &me).await;
        cx.persist(Persistence::Skip);
        Ok(unsubscribed.is_ok())
    }
}

impl<C> LocalHandle<Heard, C> for Counter {
    fn handle(
        &mut self,
        Heard { item, .. }: Heard,
        _: &mut C,
    ) -> impl Future<Output = Result<(), ()>> {
        self.count += item;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Activated, C> for Counter
where
    C: Persist + teatro::Activation<Interface = CounterApi>,
{
    fn handle(&mut self, _: Activated, cx: &mut C) -> impl Future<Output = Result<(), ()>> {
        self.activations += 1;
        if *cx.id().key() == QUIET {
            cx.persist(Persistence::Skip);
        }
        ready(Ok(()))
    }
}

impl<C> LocalQuery<Get, C> for Counter {
    fn query(&self, Get: Get, _: &mut C) -> impl Future<Output = Result<u32, ()>> {
        ready(Ok(self.count))
    }
}

impl<B: Binding> LocalQuery<Slow, Cx<Kit<B>, CounterApi>> for Counter {
    async fn query(
        &self,
        Slow { duration }: Slow,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<u32, ()> {
        cx.silo().binding().sleep(duration).await;
        Ok(self.count)
    }
}

impl<C> LocalQuery<Activations, C> for Counter {
    fn query(&self, Activations: Activations, _: &mut C) -> impl Future<Output = Result<u32, ()>> {
        ready(Ok(self.activations))
    }
}

impl<C> LocalQuery<LastReport, C> for Counter {
    fn query(
        &self,
        LastReport: LastReport,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Result<u32, CallError>>, ()>> {
        ready(Ok(self.report))
    }
}

/// Stores grains of type `G` in memory; loads of [`UNREADABLE`] and
/// [`ALSO_UNREADABLE`] fail, the
/// second save of [`CONFLICTING`] conflicts: the first write turn after the
/// `Activated` turn of its first activation, and every save of
/// [`UNSAVABLE`] and clear of [`UNCLEARABLE`] conflicts. The second save of
/// [`RELAPSING`] conflicts too, and its second load fails.
#[derive_where(Default)]
#[derive(teatro::LocalDispatch)]
pub struct KitStore<G> {
    grains: BTreeMap<u32, (G, ETag)>,
    issued: u64,
    conflicting_saves: u32,
    /// The loads and the saves of [`RELAPSING`].
    relapsing: (u32, u32),
}

impl<G> fmt::Debug for KitStore<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KitStore")
    }
}

impl<G: Virtual> Grain for KitStore<G> {
    type Interface = StoreApi<G>;
    type Error = ();
}

impl<G: Virtual> Pinned for KitStore<G> {}

impl<G, C> LocalHandle<Load<G>, C> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        _: Load<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(G, ETag)>, ()>> {
        let key = *cx.id().key().key();
        if key == RELAPSING {
            self.relapsing.0 += 1;
        }
        ready(
            if matches!(key, UNREADABLE | ALSO_UNREADABLE)
                || (key == RELAPSING && self.relapsing.0 == 2)
            {
                Err(())
            } else {
                Ok(self.grains.get(&key).map(|(g, tag)| (g.clone(), *tag)))
            },
        )
    }
}

impl<G, C> LocalHandle<Save<G>, C> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        Save { grain, expected }: Save<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Saved<G>, ()>> {
        let key = *cx.id().key().key();
        let current = self.grains.get(&key).map(|(_, tag)| *tag);
        if key == CONFLICTING {
            self.conflicting_saves += 1;
        }
        if key == RELAPSING {
            self.relapsing.1 += 1;
        }
        let conflict = key == UNSAVABLE
            || (key == CONFLICTING && self.conflicting_saves == 2)
            || (key == RELAPSING && self.relapsing.1 == 2);
        let outcome = if !conflict && current == expected {
            self.issued += 1;
            let tag = ETag(self.issued);
            self.grains.insert(key, (grain.clone(), tag));
            Ok(tag)
        } else {
            Err(Conflict)
        };
        ready(Ok(Saved { grain, outcome }))
    }
}

impl<G, C> LocalHandle<Clear<G>, C> for KitStore<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Clone,
    C: teatro::Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        clear: Clear<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, ()>> {
        let key = *cx.id().key().key();
        let current = self.grains.get(&key).map(|(_, tag)| *tag);
        let outcome = if key != UNCLEARABLE && current == clear.expected {
            self.grains.remove(&key);
            Ok(())
        } else {
            Err(Conflict)
        };
        ready(Ok(outcome))
    }
}

/// Hands out memory stores that count as outliving their silo, standing in
/// for a store that does, such as one on a server that all silos share.
struct LastingStores;

impl<G: Virtual> Stores<G> for LastingStores {
    type Grain = MemoryStore<G>;

    fn grain(&self) -> MemoryStore<G> {
        MemoryStores.grain()
    }
}

impl<G: Virtual> Scans<G> for LastingStores {
    type Scanner = KitScanner<G>;

    fn scanner(&self) -> KitScanner<G> {
        KitScanner::default()
    }
}

/// The store of the counters' reminder grains: a [`MemoryStore`] whose saves
/// of the timers of counter [`HELD`] wait at its [`SaveGate`], when it has one.
#[derive(teatro::LocalDispatch)]
pub struct HeldTables<B: Binding> {
    store: MemoryStore<CounterTables>,
    gate: Option<SaveGate<B>>,
}

impl<B: Binding> fmt::Debug for HeldTables<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldTables")
            .field("gated", &self.gate.is_some())
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for HeldTables<B> {
    type Interface = StoreApi<CounterTables>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for HeldTables<B> {}

impl<B, C> LocalHandle<Load<CounterTables>, C> for HeldTables<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<CounterTables>>,
{
    fn handle(
        &mut self,
        load: Load<CounterTables>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(CounterTables, ETag)>, Infallible>> {
        LocalHandle::handle(&mut self.store, load, cx)
    }
}

impl<B, C> LocalHandle<Clear<CounterTables>, C> for HeldTables<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<CounterTables>>,
{
    fn handle(
        &mut self,
        clear: Clear<CounterTables>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, Infallible>> {
        LocalHandle::handle(&mut self.store, clear, cx)
    }
}

impl<B, C> LocalHandle<Save<CounterTables>, C> for HeldTables<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<CounterTables>>,
{
    async fn handle(
        &mut self,
        save: Save<CounterTables>,
        cx: &mut C,
    ) -> Result<Saved<CounterTables>, Infallible> {
        let key = *cx.id().key().key();
        if key == HELD
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        LocalHandle::handle(&mut self.store, save, cx).await
    }
}

/// Key of the counter whose saves a [`HeldStore`] holds.
pub const HELD: u32 = 15;

/// Key of the counter whose loads a [`HeldStore`] holds.
pub const STARTING: u32 = 16;

/// Key of the counter whose activations store nothing before a message
/// makes them.
pub const QUIET: u32 = 901;

/// What holds the saves of counter [`HELD`] once it counts above zero, and
/// its clears, and the loads of counter [`STARTING`]: each tells `entered` the
/// key and waits for a value on `release`, or for every sender of `release` to
/// be gone.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct SaveGate<B: Binding> {
    /// Told the key of each held save as it starts.
    pub entered: <B::Channels as Channels>::Sender<u32>,
    /// Lets one held save through per value.
    pub release: <B::Channels as Channels>::Receiver<()>,
}

/// The counters' store of the suite's cluster: a [`KitStore`] whose saves
/// of counter [`HELD`] counting above zero, its clears, and loads of counter
/// [`STARTING`], wait at its [`SaveGate`], when it has one.
#[derive(teatro::LocalDispatch)]
pub struct HeldStore<B: Binding> {
    store: KitStore<Counter>,
    gate: Option<SaveGate<B>>,
}

impl<B: Binding> fmt::Debug for HeldStore<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldStore")
            .field("gated", &self.gate.is_some())
            .finish_non_exhaustive()
    }
}

impl<B: Binding> HeldStore<B> {
    /// An empty store holding saves at `gate`, when given.
    #[must_use]
    pub fn new(gate: Option<SaveGate<B>>) -> Self {
        Self {
            store: KitStore::default(),
            gate,
        }
    }
}

impl<B: Binding> Grain for HeldStore<B> {
    type Interface = StoreApi<Counter>;
    type Error = ();
}

impl<B: Binding> Pinned for HeldStore<B> {}

impl<B, C> LocalHandle<Load<Counter>, C> for HeldStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<Counter>>,
{
    async fn handle(
        &mut self,
        load: Load<Counter>,
        cx: &mut C,
    ) -> Result<Option<(Counter, ETag)>, ()> {
        let key = *cx.id().key().key();
        if (key == STARTING || key == RELAPSING)
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        self.store.handle(load, cx).await
    }
}

impl<B, C> LocalHandle<Save<Counter>, C> for HeldStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<Counter>>,
{
    async fn handle(&mut self, save: Save<Counter>, cx: &mut C) -> Result<Saved<Counter>, ()> {
        let key = *cx.id().key().key();
        if key == HELD
            && save.grain.count > 0
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        self.store.handle(save, cx).await
    }
}

impl<B, C> LocalHandle<Clear<Counter>, C> for HeldStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<Counter>>,
{
    async fn handle(
        &mut self,
        clear: Clear<Counter>,
        cx: &mut C,
    ) -> Result<Result<(), Conflict>, ()> {
        let key = *cx.id().key().key();
        if key == HELD
            && let Some(gate) = &mut self.gate
        {
            let _test_gone = B::Channels::try_send(&gate.entered, key);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        self.store.handle(clear, cx).await
    }
}

/// A stateless worker reading counters.
#[teatro::interface(
    name = "kit.worker",
    version = 1,
    key = u32,
    placement = Worker,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait WorkerApi {
    /// Suite message `kit.worker.total`.
    #[query]
    fn total() -> u32;
    /// Suite message `kit.worker.mutate`.
    fn mutate();
}

/// Reads the counter sharing its key, awaiting the reply in its turn.
#[derive(Debug, Default, teatro::LocalDispatch)]
pub struct Reader;

impl Grain for Reader {
    type Interface = WorkerApi;
    type Error = NoReply;
}

impl Stateless for Reader {}

impl<B: Binding + SpawnLocal> LocalQuery<Total, Cx<Kit<B>, WorkerApi>> for Reader {
    async fn query(&self, Total: Total, cx: &mut Cx<Kit<B>, WorkerApi>) -> Result<u32, NoReply> {
        let counter = GrainId::<CounterApi>::new(*cx.id().key());
        let pending = LocalCaller::call(cx, &counter, Get)
            .await
            .map_err(|_| NoReply)?;
        Ok(pending.await?)
    }
}

impl<C> LocalHandle<Mutate, C> for Reader {
    fn handle(&mut self, Mutate: Mutate, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Err(NoReply))
    }
}

/// A capability pinned per key.
#[teatro::interface(
    name = "kit.bus",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait BusApi {
    /// Suite message `kit.bus.sense`.
    #[local]
    fn sense() -> u32;
}

/// Answers [`Sense`] with ten times its key.
#[derive(Debug, teatro::LocalDispatch)]
pub struct Bus;

impl Grain for Bus {
    type Interface = BusApi;
    type Error = Infallible;
}

impl Pinned for Bus {}

impl<C: teatro::Activation<Interface = BusApi>> LocalHandle<Sense, C> for Bus {
    fn handle(
        &mut self,
        Sense: Sense,
        cx: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> {
        ready(Ok(cx.id().key() * 10))
    }
}

/// Tallies a silo of the suite keeps in a pinned grain, which serves them
/// even while the silo is fenced.
#[teatro::interface(
    name = "kit.tally",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait TallyApi {
    /// Suite message `kit.tally.bump`: count one more.
    #[local]
    fn bump();
    /// Suite message `kit.tally.tallied`.
    #[query]
    #[local]
    fn tallied() -> u32;
}

/// Every tally of a silo, by key.
#[derive(Debug, Default, teatro::LocalDispatch)]
pub struct Tallies(BTreeMap<u32, u32>);

impl Grain for Tallies {
    type Interface = TallyApi;
    type Error = Infallible;
}

impl Pinned for Tallies {}

impl<C: teatro::Activation<Interface = TallyApi>> LocalHandle<Bump, C> for Tallies {
    fn handle(&mut self, Bump: Bump, cx: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        *self.0.entry(*cx.id().key()).or_default() += 1;
        ready(Ok(()))
    }
}

impl<C: teatro::Activation<Interface = TallyApi>> LocalQuery<Tallied, C> for Tallies {
    fn query(&self, Tallied: Tallied, cx: &mut C) -> impl Future<Output = Result<u32, Infallible>> {
        ready(Ok(self.0.get(cx.id().key()).copied().unwrap_or_default()))
    }
}

/// A capability one pinned grain serves for every key.
#[teatro::interface(
    name = "kit.echo",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait EchoApi {
    /// Suite message `kit.echo.name`.
    #[query]
    #[local]
    fn name(after: Duration) -> u32;
    /// Suite message `kit.echo.relay`: send counter `to` [`Add`] of `n`
    /// one way, answering whether it left.
    #[local]
    fn relay(to: u32, n: u32) -> bool;
    /// Suite message `kit.echo.feel`: what bus `bus` of this silo answers.
    #[local]
    fn feel(bus: u32) -> Result<u32, CallError>;
}

/// Answers [`Name`] with its key, after a while, in read turns, relays
/// [`Relay`] to its counter, and [`Feel`] to its bus.
#[derive(Debug, teatro::LocalDispatch)]
pub struct Echo;

impl Grain for Echo {
    type Interface = EchoApi;
    type Error = Infallible;
}

impl Pinned for Echo {}

impl<B: Binding> LocalQuery<Name, Cx<Kit<B>, EchoApi>> for Echo {
    async fn query(
        &self,
        Name { after }: Name,
        cx: &mut Cx<Kit<B>, EchoApi>,
    ) -> Result<u32, Infallible> {
        cx.silo().binding().sleep(after).await;
        Ok(*cx.id().key())
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Relay, Cx<Kit<B>, EchoApi>> for Echo {
    async fn handle(
        &mut self,
        Relay { to, n }: Relay,
        cx: &mut Cx<Kit<B>, EchoApi>,
    ) -> Result<bool, Infallible> {
        let sent = LocalMessenger::send(cx, &GrainId::<CounterApi>::new(to), Add(n)).await;
        Ok(sent.is_ok())
    }
}

impl<B: Binding + SpawnLocal> LocalHandle<Feel, Cx<Kit<B>, EchoApi>> for Echo {
    async fn handle(
        &mut self,
        Feel { bus }: Feel,
        cx: &mut Cx<Kit<B>, EchoApi>,
    ) -> Result<Result<u32, CallError>, Infallible> {
        Ok(LocalOnSilo::<BusApi, Sense>::call_local(cx, &bus, Sense).await)
    }
}

/// Key of the suite's pools.
const POOL: u32 = 1;

/// Members of each of the suite's pools.
const MEMBERS: NonZeroUsize = NonZeroUsize::new(2).expect("two is not zero");

/// The counter whose count lets members of [`FlakyPoolApi`] start.
const SWITCH: u32 = 900;

/// How long a scenario gives a pool to break a rule before checking it
/// did not.
const SETTLE: Duration = Duration::from_millis(20);

/// The channels a [`Wait`] carries, type-erased so that the message does
/// not name the binding: where its member tells which request it started,
/// and where the test releases it.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Gate(Box<dyn Any>);

impl Gate {
    /// A gate over the channels of binding `B`.
    pub fn new<B: Binding>(
        started: <B::Channels as Channels>::Sender<usize>,
        release: <B::Channels as Channels>::Receiver<()>,
    ) -> Self {
        Self(Box::new((started, release)))
    }
}

/// A pool of members that open their resource in their first turn.
#[teatro::interface(
    name = "kit.pool",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug),
    mailbox(derive(Debug)),
)]
pub trait PoolApi {
    /// Suite message `kit.pool.wait`: tell `gate` that request `request`
    /// started, keep the member until `gate` releases it, and answer how
    /// many turns the member has run since it opened its resource.
    #[local]
    fn wait(request: usize, gate: Gate) -> u32;
    /// Suite message `kit.pool.count`: answer the same, at once.
    #[local]
    fn count() -> u32;
    /// Suite message `kit.pool.refuse`: fail the turn, which still counts.
    #[local]
    fn refuse();
}

/// A pool member holding a resource it opens when activated.
#[derive(Debug, Default, teatro::LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub struct Member {
    open: bool,
    turns: u32,
}

impl Member {
    fn turn(&mut self) -> Result<u32, NoReply> {
        if !self.open {
            return Err(NoReply);
        }
        self.turns += 1;
        Ok(self.turns)
    }
}

impl Grain for Member {
    type Interface = PoolApi;
    type Error = NoReply;
}

impl Pinned for Member {}

impl<C> LocalHandle<Activated, C> for Member {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.open = true;
        ready(Ok(()))
    }
}

impl<B: Binding> LocalHandle<Wait, Cx<Kit<B>, PoolApi>> for Member {
    async fn handle(
        &mut self,
        Wait { request, gate }: Wait,
        _: &mut Cx<Kit<B>, PoolApi>,
    ) -> Result<u32, NoReply> {
        let Ok(gate) = gate.0.downcast::<(
            <B::Channels as Channels>::Sender<usize>,
            <B::Channels as Channels>::Receiver<()>,
        )>() else {
            return Err(NoReply);
        };
        let (started, mut release) = *gate;
        let _test_gone = B::Channels::try_send(&started, request);
        let _released = B::Channels::recv(&mut release).await;
        self.turn()
    }
}

impl<C> LocalHandle<Count, C> for Member {
    fn handle(&mut self, Count: Count, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(self.turn())
    }
}

impl<C> LocalHandle<Refuse, C> for Member {
    fn handle(&mut self, Refuse: Refuse, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        let _counted = self.turn();
        ready(Err(NoReply))
    }
}

/// A pool whose members open their resource only once counter `SWITCH`
/// counts above zero.
#[teatro::interface(
    name = "kit.pool.flaky",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait FlakyPoolApi {
    /// Suite message `kit.pool.flaky.ping`.
    #[local]
    fn ping();
}

/// A pool member whose first turn fails while counter `SWITCH` is zero.
#[derive(Debug, Default, teatro::LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub struct Flaky;

impl Grain for Flaky {
    type Interface = FlakyPoolApi;
    type Error = NoReply;
}

impl Pinned for Flaky {}

impl<B: Binding + SpawnLocal> LocalHandle<Activated, Cx<Kit<B>, FlakyPoolApi>> for Flaky {
    async fn handle(
        &mut self,
        _: Activated,
        cx: &mut Cx<Kit<B>, FlakyPoolApi>,
    ) -> Result<(), NoReply> {
        let switch = GrainId::<CounterApi>::new(SWITCH);
        let pending = LocalCaller::call(cx, &switch, Get)
            .await
            .map_err(|_| NoReply)?;
        if pending.await? == 0 {
            return Err(NoReply);
        }
        Ok(())
    }
}

impl<C> LocalHandle<Ping, C> for Flaky {
    fn handle(&mut self, Ping: Ping, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

/// A pool that grains on any silo may borrow from.
#[teatro::interface(
    name = "kit.lending",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait LendingApi {
    /// Suite message `kit.lending.lend`: answer how many turns the member
    /// has run.
    fn lend() -> u32;
}

/// A member of the pool behind [`LendingApi`].
#[derive(Debug, Default, teatro::LocalDispatch)]
pub struct Lender {
    turns: u32,
}

impl Grain for Lender {
    type Interface = LendingApi;
    type Error = NoReply;
}

impl Pinned for Lender {}

impl<C> LocalHandle<Lend, C> for Lender {
    fn handle(&mut self, Lend: Lend, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.turns += 1;
        ready(Ok(self.turns))
    }
}

/// Grains pinned to one silo that grains on any silo may reach.
#[teatro::interface(
    name = "kit.keeper",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait KeeperApi {
    /// Suite message `kit.keeper.kept`: answer what the grain keeps.
    #[query]
    fn kept() -> u32;
}

/// A pinned grain keeping a number.
#[derive(Debug, teatro::LocalDispatch)]
pub struct Keeper(u32);

impl Grain for Keeper {
    type Interface = KeeperApi;
    type Error = NoReply;
}

impl Pinned for Keeper {}

impl<C> LocalQuery<Kept, C> for Keeper {
    fn query(&self, Kept: Kept, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0))
    }
}

/// The key of the suite's [`Keeper`], and what it keeps.
const KEPT: u32 = 21;

/// The settings of the suite's pools.
fn pool_config() -> PoolConfig {
    PoolConfig::builder().members(MEMBERS).build()
}

/// A virtual grain placed next to its bus.
#[teatro::interface(
    name = "kit.meter",
    version = 1,
    key = u32,
    placement = NextTo<BusApi>,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait MeterApi {
    /// Suite message `kit.meter.measure`.
    fn measure() -> u32;
    /// Suite message `kit.meter.peek`.
    fn peek() -> u32;
}

/// Reads its bus and keeps the last reading.
#[derive(Debug, Default, Clone, teatro::LocalDispatch)]
pub struct Meter {
    last: u32,
}

impl Grain for Meter {
    type Interface = MeterApi;
    type Error = NoReply;
}

impl Virtual for Meter {}

impl<B: Binding + SpawnLocal> LocalHandle<Measure, Cx<Kit<B>, MeterApi>> for Meter {
    async fn handle(
        &mut self,
        Measure: Measure,
        cx: &mut Cx<Kit<B>, MeterApi>,
    ) -> Result<u32, NoReply> {
        self.last = LocalForKey::<BusApi, Sense>::call_colocated(cx, Sense).await?;
        Ok(self.last)
    }
}

impl<C: Persist> LocalHandle<Peek, C> for Meter {
    fn handle(&mut self, Peek: Peek, cx: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        cx.persist(Persistence::Skip);
        ready(Ok(self.last))
    }
}

/// A virtual grain that may only live where a [`Meter`] of its key may.
#[teatro::interface(
    name = "kit.gauge",
    version = 1,
    key = u32,
    placement = SameAs<MeterApi>,
    mailbox(derive(Debug)),
)]
pub trait GaugeApi {
    #[accepts]
    fn get(_: Get);
}

/// Counts how often it was read.
#[derive(Debug, Default, Clone, teatro::LocalDispatch)]
pub struct Gauge(u32);

impl Grain for Gauge {
    type Interface = GaugeApi;
    type Error = NoReply;
}

impl Virtual for Gauge {}

impl<C> LocalHandle<Get, C> for Gauge {
    fn handle(&mut self, Get: Get, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

/// An interface no grain is registered for.
#[teatro::interface(
    name = "kit.nobody",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug)),
)]
pub trait NobodyApi {
    #[accepts]
    fn get(_: Get);
}

/// The silo the suite runs.
pub struct Kit<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    counters: Host<CounterApi, Self, CounterMail>,
    counter_store: Host<StoreApi<Counter>, Self>,
    counter_timers: TimerHosts<CounterApi, Self>,
    clock: Host<ClockApi<Local>, Self>,
    workers: Host<WorkerApi, Self>,
    buses: Host<BusApi, Self>,
    tallies: Host<TallyApi, Self>,
    echoes: Host<EchoApi, Self>,
    pool: Host<PoolApi, Self>,
    flaky_pool: Host<FlakyPoolApi, Self>,
    meters: Host<MeterApi, Self>,
    lending: Host<LendingApi, Self>,
    keepers: Host<KeeperApi, Self>,
    meter_store: Host<StoreApi<Meter>, Self>,
    gauges: Host<GaugeApi, Self>,
    gauge_store: Host<StoreApi<Gauge>, Self>,
    nobody: Host<NobodyApi, Self>,
    claims: Host<KitClaimsApi, Self>,
    view: Host<DirectoryApi<Vec<u8>, KitPeer>, Self>,
    ticks: Host<TopicApi<Ticks>, Self>,
    tick_streams: Host<StreamApi<Ticks>, Self>,
    tick_store: Host<StoreApi<Stream<Ticks>>, Self>,
    tick_fanout: Host<FanoutApi<Ticks>, Self>,
    tick_counters: Host<TickCounters, Self>,
    tick_counter_store: Host<StoreApi<Subscribers<Ticks, CounterApi, Heard>>, Self>,
    network: Option<Network<Self>>,
    /// Counts the messages the silo gave up, as the suite's cluster does.
    lost: Option<Hook<B>>,
    /// Who else hears of them, as the test asked for.
    ear: Option<Ear<B>>,
}

/// Hears of a message a suite silo gave up.
type Hook<B> = fn(&'static Kit<B>, &Undeliverable<KitPeer>);

/// Who hears of the messages a suite silo gave up, besides its counts.
enum Ear<B: Binding> {
    /// A hook of the scenario.
    Hook(Hook<B>),
    /// The test, over this channel.
    Told(<B::Channels as Channels>::Sender<Undeliverable<KitPeer>>),
}

impl<B: Binding> fmt::Debug for Kit<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Kit")
    }
}

/// The timers that deliver a counter's mail.
type CounterTimers = TimerApi<CounterApi, CounterMail>;

/// The reminder grains that keep a counter's timers.
type CounterReminders = teatro_silo::RemindersApi<CounterApi, CounterMail>;

/// Their state, as the store has it.
type CounterTables = Reminders<CounterApi, CounterMail>;

/// How long a reminder grain of the suite's cluster may idle before it
/// retires.
const REMINDER_IDLE: Duration = Duration::from_millis(100);

/// The timers of the suite's cluster: their reminder grains retire after
/// [`REMINDER_IDLE`], and each one's mailbox holds `mailbox` messages; a
/// firing not delivered is delivered again five timer periods later, up to
/// `attempts` times, and one nothing is heard of after `ack_wait`. The silo
/// looks for timers no clock wakes every `scan`, when given.
fn kit_timers(
    mailbox: Capacity,
    attempts: Capacity,
    ack_wait: Duration,
    scan: Option<Duration>,
) -> TimersConfig {
    let reminders = HostConfig::builder()
        .idle(Some(REMINDER_IDLE))
        .mailbox(mailbox)
        .build();
    let firings = FiringConfig::builder()
        .retry_every(TIMER_PERIOD * 5)
        .attempts(attempts)
        .ack_wait(ack_wait)
        .build();
    TimersConfig::builder()
        .reminders(reminders)
        .firings(firings)
        .scan(ScanConfig::builder().every(scan).build())
        .build()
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

/// Where the grains of [`Ticks`] live in the suite's cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TickLayout {
    /// Every silo hosts every tick grain, and its fanout knows
    /// [`TickCounters`].
    Everywhere,
    /// [`LEFT`] alone hosts streams, and [`RIGHT`] alone hosts
    /// [`TickCounters`], which the fanout of [`LEFT`] knows.
    SubscribersRight,
    /// [`SubscribersRight`](Self::SubscribersRight), but the fanout of
    /// [`LEFT`] does not know [`TickCounters`].
    SubscribersUnknownLeft,
    /// Every silo hosts every tick grain, but no fanout knows
    /// [`TickCounters`].
    SubscribersUnknown,
    /// [`RIGHT`] alone hosts streams and [`TickCounters`], which its fanout
    /// does not know.
    SubscribersUnknownRight,
}

impl TickLayout {
    /// Whether silo `me` hosts streams.
    fn streams(self, me: KitPeer) -> bool {
        match self {
            Self::Everywhere | Self::SubscribersUnknown => true,
            Self::SubscribersRight | Self::SubscribersUnknownLeft => me == LEFT,
            Self::SubscribersUnknownRight => me == RIGHT,
        }
    }

    /// Whether silo `me` hosts [`TickCounters`].
    fn counters(self, me: KitPeer) -> bool {
        matches!(self, Self::Everywhere | Self::SubscribersUnknown) || me == RIGHT
    }
}

impl<B: Binding + SpawnLocal> TickHosts<B> {
    fn new(boot: &mut Boot<Kit<B>>) -> Self {
        Self::laid_out(boot, LEFT, TickLayout::Everywhere)
    }

    /// The tick grains of silo `me` in a cluster laid out as `layout` says.
    fn laid_out(boot: &mut Boot<Kit<B>>, me: KitPeer, layout: TickLayout) -> Self {
        let config = HostConfig::default;
        let fanout = Fanout::<Ticks, Kit<B>, LocalTask>::default();
        let unknown = match layout {
            TickLayout::Everywhere | TickLayout::SubscribersRight => false,
            TickLayout::SubscribersUnknownLeft => me == LEFT,
            TickLayout::SubscribersUnknown | TickLayout::SubscribersUnknownRight => true,
        };
        let fanout = if unknown {
            fanout
        } else {
            fanout.knowing::<CounterApi, Heard>()
        };
        Self {
            ticks: local::pin_all(boot, config(), Publisher::<Ticks>::default()),
            tick_streams: if layout.streams(me) {
                local::host_virtual::<Stream<Ticks>, _>(boot, config())
            } else {
                local::host_remote::<StreamApi<Ticks>, _>(boot, config())
            },
            tick_fanout: local::pin_all(boot, config(), fanout),
            tick_counters: if layout.counters(me) {
                local::host_virtual::<Subscribers<Ticks, CounterApi, Heard>, _>(boot, config())
            } else if layout == TickLayout::SubscribersRight {
                local::host_remote::<TickCounters, _>(boot, config())
            } else {
                Host::nothing()
            },
        }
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

    fn undelivered(&'static self, lost: &Undeliverable<KitPeer>) {
        if let Some(count) = self.lost {
            count(self, lost);
        }
        match &self.ear {
            Some(Ear::Hook(hook)) => hook(self, lost),
            Some(Ear::Told(told)) => {
                let _test_gone = <B::Channels as Channels>::try_send(told, lost.clone());
            }
            None => {}
        }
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

teatro_silo::routes!(impl<B: Binding> Kit<B> {
    SpawnApi<LocalTask> => spawner,
    CounterApi => counters as Counter,
    StoreApi<Counter> => counter_store,
    TimerApi<CounterApi, _> => counter_timers,
    ClockApi<Local> => clock,
    WorkerApi => workers,
    BusApi => buses,
    TallyApi => tallies,
    EchoApi => echoes,
    PoolApi => pool,
    FlakyPoolApi => flaky_pool,
    MeterApi => meters,
    LendingApi => lending,
    KeeperApi => keepers,
    StoreApi<Meter> => meter_store,
    GaugeApi => gauges,
    StoreApi<Gauge> => gauge_store,
    NobodyApi => nobody,
    KitClaimsApi => claims,
    DirectoryApi<Vec<u8>, KitPeer> => view,
    TopicApi<Ticks> => ticks,
    StreamApi<Ticks> => tick_streams,
    StoreApi<Stream<Ticks>> => tick_store,
    FanoutApi<Ticks> => tick_fanout,
    TickCounters => tick_counters,
    StoreApi<Subscribers<Ticks, CounterApi, Heard>> => tick_counter_store,
});

/// Capacities of the suite silo, to run scenarios against small mailboxes.
#[derive(Debug, Clone, Copy)]
pub struct Tight {
    /// Each counter activation's mailbox.
    pub mailbox: Capacity,
    /// The counters' activator mailbox.
    pub activator: Capacity,
    /// The counter store's mailbox.
    pub store: Capacity,
    /// The spawner's mailbox.
    pub spawner: Capacity,
}

impl Tight {
    /// Everything unbounded.
    pub const LOOSE: Self = Self {
        mailbox: Capacity::Unbounded,
        activator: Capacity::Unbounded,
        store: Capacity::Unbounded,
        spawner: Capacity::Unbounded,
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
        let spawner = HostConfig::builder().mailbox(tight.spawner).build();
        Self::assembled(
            binding,
            counters,
            counter_store,
            spawner,
            (None, kit_config(), None),
        )
        .0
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
        let spawner = HostConfig::default();
        Self::assembled(
            binding,
            counters,
            counter_store,
            spawner,
            (None, kit_config(), None),
        )
    }

    /// [`running`](Self::running), with `spawner` for the spawner, the
    /// counters' store holding at `gate`, the silo set as `config` says, and
    /// `ear` hearing of the messages it gives up.
    fn assembled(
        binding: B,
        counters: HostConfig,
        counter_store: HostConfig,
        spawner: HostConfig,
        (gate, config, ear): (Option<SaveGate<B>>, SiloConfig, Option<Ear<B>>),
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
            config,
            spawner: local::spawner(&mut boot, spawner),
            counters: local::host_virtual::<Counter, _>(&mut boot, counters),
            counter_store: local::pin_all(&mut boot, counter_store, HeldStore::<B>::new(gate)),
            counter_timers: TimerHosts::nothing(),
            clock: Host::nothing(),
            workers: local::host_stateless::<Reader, _>(&mut boot, HostConfig::default()),
            buses: local::pin(&mut boot, HostConfig::default(), [(BUS, Bus)]),
            tallies: Host::nothing(),
            echoes: local::pin_all(&mut boot, HostConfig::default(), Echo),
            pool: local::pool::<Member, _>(&mut boot, pool_config(), [POOL]),
            flaky_pool: local::pool::<Flaky, _>(&mut boot, pool_config(), [POOL]),
            meters: local::host_virtual::<Meter, _>(&mut boot, HostConfig::default()),
            lending: Host::nothing(),
            keepers: Host::nothing(),
            meter_store: local::pin_all(
                &mut boot,
                HostConfig::default(),
                KitStore::<Meter>::default(),
            ),
            gauges: Host::nothing(),
            gauge_store: Host::nothing(),
            nobody: Host::nothing(),
            claims: Host::nothing(),
            view: Host::nothing(),
            ticks: tick_hosts.ticks,
            tick_streams: tick_hosts.tick_streams,
            tick_store,
            tick_fanout: tick_hosts.tick_fanout,
            tick_counters: tick_hosts.tick_counters,
            tick_counter_store,
            network: None,
            lost: None,
            ear,
        }));
        let started = boot.start(silo);
        assert!(started.is_ok(), "the binding refused a suite grain");
        let Ok(running) = started else {
            unreachable!("asserted above");
        };
        (silo, running)
    }
}

/// The settings of the suite's lone silos.
fn kit_config() -> SiloConfig {
    SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .delivery_retry_every(Duration::from_millis(10))
        .build()
}

async fn ask<B, I, M>(client: Client<Kit<B>>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    B: Binding,
    Kit<B>: Route<I>,
    I: Accepts<M>
        + GrainInterface<Key = u32, Placement: Sends<Kit<B>, I, M> + Awaits<Kit<B>, I, M>>,
    M: Message<Reply: Send>,
{
    match client.request_local(&GrainId::<I>::new(key), msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    }
}

async fn count<B: Binding>(client: Client<Kit<B>>, key: u32) -> Result<u32, CallError> {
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
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Fail).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(client, 1).await, Ok(1000));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(count(client, 1).await, Ok(1000));
}

/// A write turn that skips its save replies without storing its change.
pub async fn skipped_saves_store_nothing<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Stash { n: 5 }).await,
        Ok(6)
    );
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
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Stash { n: 2 }).await,
        Ok(3)
    );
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
    let added = ask::<B, CounterApi, _>(client, UNREADABLE, Add(1)).await;
    assert!(added.is_err(), "{added:?}");
    assert!(count(client, UNREADABLE).await.is_err());
}

/// A write that cannot be saved is not answered, and the next request
/// starts over from the store.
pub async fn conflicting_saves_discard_the_turn<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Add(1)).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(client, CONFLICTING).await, Ok(0));
}

/// Read turns run alongside each other.
pub async fn reads_interleave<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let slow = ask::<B, CounterApi, _>(
        client,
        1,
        Slow {
            duration: Duration::from_millis(300),
        },
    );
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

/// A read that arrives after the first of a batch has ended still runs
/// alongside the reads that joined it, and a write waits for all of them.
pub async fn reads_join_a_batch_until_a_write<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let slow = |after, duration| async move {
        silo.binding().sleep(Duration::from_millis(after)).await;
        let duration = Duration::from_millis(duration);
        ask::<B, CounterApi, _>(client, 1, Slow { duration }).await
    };
    let late = async {
        silo.binding().sleep(Duration::from_millis(80)).await;
        let started = silo.binding().now();
        let reply = count(client, 1).await;
        (reply, silo.binding().now().saturating_sub(started))
    };
    let write = async {
        silo.binding().sleep(Duration::from_millis(100)).await;
        ask::<B, CounterApi, _>(client, 1, Add(1)).await
    };
    let ((short, long), ((late, waited), write)) =
        join(join(slow(0, 40), slow(10, 300)), join(late, write)).await;
    assert_eq!((short, long, late, write), (Ok(0), Ok(0), Ok(0), Ok(1)));
    assert!(
        waited < Duration::from_millis(150),
        "read waited {waited:?}"
    );
}

/// A grain pinned for every key knows in each read turn which grain it is
/// asked as, whatever the turns running alongside.
pub async fn overlapping_reads_know_their_grain<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let name = |key, after| {
        ask::<B, EchoApi, _>(
            client,
            key,
            Name {
                after: Duration::from_millis(after),
            },
        )
    };
    let (slow, fast) = join(name(1, 60), name(2, 20)).await;
    assert_eq!((slow, fast), (Ok(1), Ok(2)));
}

/// The next value on `receiver`, unless none comes within `wait`.
async fn recv_within<B: Binding, T: 'static>(
    binding: &B,
    receiver: &mut <B::Channels as Channels>::Receiver<T>,
    wait: Duration,
) -> Option<T> {
    let next = pin!(B::Channels::recv(receiver));
    match select(next, pin!(binding.sleep(wait))).await {
        Either::Left((next, _)) => next,
        Either::Right(((), _)) => None,
    }
}

/// The next request a member of `silo`'s pool reports it started, within
/// the response timeout.
async fn next_start<B: Binding>(
    silo: &'static Kit<B>,
    starts: &mut <B::Channels as Channels>::Receiver<usize>,
) -> usize {
    let started = recv_within(silo.binding(), starts, RESPONSE_TIMEOUT).await;
    assert!(started.is_some(), "no request started in time");
    let Some(request) = started else {
        unreachable!("asserted above");
    };
    request
}

/// A pool takes as many requests at once as it may have members, starting
/// a member for each, and queues the rest until one is free, which takes
/// the next request without starting again.
pub async fn pools_take_one_request_per_member<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let (started, mut starts) = B::Channels::channel::<usize>(Capacity::Unbounded);
    let mut releases = Vec::new();
    let waits = (0..=MEMBERS.get())
        .map(|request| {
            let (release, gate) = B::Channels::channel::<()>(Capacity::ONE);
            releases.push(release);
            let gate = Gate::new::<B>(started.clone(), gate);
            ask::<B, PoolApi, _>(client, POOL, Wait { request, gate })
        })
        .collect::<Vec<_>>();
    let steer = async {
        let mut running = Vec::new();
        for _ in 0..MEMBERS.get() {
            running.push(next_start(silo, &mut starts).await);
        }
        silo.binding().sleep(SETTLE).await;
        assert!(
            B::Channels::try_recv(&mut starts).is_none(),
            "a request started while every member was busy"
        );
        let _released = B::Channels::try_send(&releases[running[0]], ());
        let last = next_start(silo, &mut starts).await;
        assert!(!running.contains(&last), "a request started twice");
        for request in running.iter().skip(1).chain([&last]) {
            let _released = B::Channels::try_send(&releases[*request], ());
        }
    };
    let (turns, ()) = join(join_all(waits), steer).await;
    let mut turns: Vec<_> = turns.into_iter().map(Result::ok).collect();
    turns.sort_unstable();
    let mut expected: Vec<_> = (0..MEMBERS.get()).map(|_| Some(1)).collect();
    expected.push(Some(2));
    assert_eq!(turns, expected);
}

/// A member whose turn fails answers no reply and stays in its pool, with
/// what it holds.
pub async fn pool_members_outlast_failed_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, PoolApi, _>(client, POOL, Refuse).await,
        Err(CallError::NoReply)
    );
    assert_eq!(
        ask::<B, PoolApi, _>(client, POOL, Refuse).await,
        Err(CallError::NoReply)
    );
    assert_eq!(ask::<B, PoolApi, _>(client, POOL, Count).await, Ok(3));
}

/// A member that fails to start refuses the request that started it, of
/// which no turn ran, and leaves its place free, so the next request starts
/// another.
pub async fn pools_start_members_again_after_failed_starts<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let ping = || ask::<B, FlakyPoolApi, _>(client, POOL, Ping);
    for _ in 0..=MEMBERS.get() {
        assert_eq!(ping().await, Err(CallError::Refused));
    }
    assert_eq!(ask::<B, CounterApi, _>(client, SWITCH, Add(1)).await, Ok(1));
    assert_eq!(ping().await, Ok(()));
}

/// A silo tells once of a one-way message to a pool whose member for it
/// failed to start.
pub async fn lone_silos_hear_of_messages_no_pool_member_started_for<B: Binding + SpawnLocal>(
    binding: B,
) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = Client::new(silo);
    let pool = GrainId::<FlakyPoolApi>::new(POOL);
    assert!(client.post_local(&pool, Ping).await.is_ok());
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<FlakyPoolApi>()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
    silo.binding().sleep(SETTLE).await;
    assert!(<B::Channels as Channels>::try_recv(&mut hearing).is_none());
}

/// A request that expires while queued is refused, and never handled.
pub async fn expired_requests_are_never_handled<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let busy = ask::<B, CounterApi, _>(
        client,
        1,
        Busy {
            duration: Duration::from_millis(150),
        },
    );
    let expiring = async {
        silo.binding().sleep(Duration::from_millis(20)).await;
        ask::<B, CounterApi, _>(client, 1, Expiring).await
    };
    let (busy, expiring) = join(busy, expiring).await;
    assert_eq!(busy, Ok(()));
    assert_eq!(expiring, Err(CallError::Refused));
    assert_eq!(count(client, 1).await, Ok(0));
}

/// An awaited reply resolves to no reply after the response timeout.
pub async fn replies_time_out<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let started = silo.binding().now();
    let reply = ask::<B, CounterApi, _>(
        client,
        1,
        Busy {
            duration: RESPONSE_TIMEOUT * 3,
        },
    )
    .await;
    assert_eq!(reply, Err(CallError::NoReply));
    assert!(silo.binding().now().saturating_sub(started) < RESPONSE_TIMEOUT * 2);
}

/// One-way messages reach their target.
pub async fn one_way_messages_arrive<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Poke { other: 2 }).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(count(client, 2).await, Ok(1));
}

/// The outcome of a call made with `call_into` arrives as a message, and so
/// does its failure.
pub async fn outcomes_arrive_as_messages<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 2, Add(4)).await, Ok(4));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Survey { other: 2 }).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, LastReport).await,
        Ok(Some(Ok(4)))
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Survey { other: UNREADABLE }).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, LastReport).await,
        Ok(Some(Err(CallError::Refused)))
    );
}

/// Publish `item` on stream `stream` of [`Ticks`] through `client`.
async fn tick<B: Binding>(client: Client<Kit<B>>, stream: u32, item: u32) {
    let published = match client
        .request_local(&GrainId::<TopicApi<Ticks>>::new(stream), Publish(item))
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    };
    assert_eq!(published, Ok(()), "the item was refused");
}

/// Grains subscribed to a stream on a silo without a network hear every
/// item published on it, typed, and nothing once they unsubscribe.
pub async fn subscribers_hear_what_is_published<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 41, Listen { stream: 7 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 42, Listen { stream: 7 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 43, Listen { stream: 8 }).await,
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
        ask::<B, CounterApi, _>(client, 42, Unlisten { stream: 7 }).await,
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
            ask::<B, CounterApi, _>(client, counter, Listen { stream }).await,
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
        ask::<B, CounterApi, _>(client, 44, Listen { stream: 9 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 44, Listen { stream: 9 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 45, Listen { stream: 9 }).await,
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
        Err(CallError::Refused)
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
    let replies: Vec<Result<u32, CallError>> = burst.await;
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

/// Send `msg` one way to the pinned grain `key` if its mailbox has room for
/// it right now, and whether it had: a message that would have to wait is
/// dropped with its sender.
fn posted_at_once<B, I, M>(client: Client<Kit<B>>, key: I::Key, msg: M) -> bool
where
    B: Binding,
    Kit<B>: Route<I>,
    I: Accepts<M> + GrainInterface<Key: core::hash::Hash, Placement: Sends<Kit<B>, I, M>>,
    M: Message,
{
    let grain = GrainId::<I>::new(key);
    let posting = pin!(client.post_local(&grain, msg));
    let posted = posting.poll(&mut Context::from_waker(Waker::noop()));
    matches!(posted, Poll::Ready(Ok(())))
}

/// [`posted_at_once`], for a task handed to the spawner of `silo`.
fn spawned_at_once<B: Binding>(silo: &'static Kit<B>, task: LocalTask) -> bool {
    let spawn = teatro::system::Spawn(task);
    posted_at_once::<B, SpawnApi<LocalTask>, _>(Client::new(silo), (), spawn)
}

/// A spawner whose mailbox is full takes no further task, which never runs
/// once its sender stopped waiting, and the one it took still runs.
pub async fn full_spawners_refuse_tasks<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        spawner: Capacity::ONE,
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let (ran, mut runs) = B::Channels::channel(Capacity::Unbounded);
    let task = |n: u32| -> LocalTask {
        let ran = ran.clone();
        Box::pin(async move {
            let _test_gone = B::Channels::try_send(&ran, n);
        })
    };
    assert!(spawned_at_once(silo, task(1)));
    assert!(!spawned_at_once(silo, task(2)));
    assert_eq!(B::Channels::recv(&mut runs).await, Some(1));
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert_eq!(B::Channels::try_recv(&mut runs), None);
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
        .post_local(
            &counter,
            Busy {
                duration: RESPONSE_TIMEOUT * 3,
            },
        )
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
        assert!(reply.is_err(), "{reply:?}");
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
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 1 }).await,
        Ok(2)
    );
    assert_eq!(stored(client, 1).await, Some(0));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 1 }).await,
        Ok(3)
    );
    assert_eq!(stored(client, 1).await, Some(3));
}

/// Deferred turns are saved once the first of them waited long enough.
pub async fn deferred_turns_are_saved_after_waiting<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, None, 0, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 4 }).await,
        Ok(4)
    );
    assert_eq!(stored(client, 1).await, Some(0));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(4));
}

/// A stream of deferred turns does not hold back their save.
pub async fn busy_grains_save_deferred_turns_in_time<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, None, 0, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    for _ in 0..20 {
        assert!(
            ask::<B, CounterApi, _>(client, 1, Note { n: 1 })
                .await
                .is_ok()
        );
        silo.binding().sleep(Duration::from_millis(10)).await;
    }
    assert!(stored(client, 1).await.is_some_and(|count| count > 0));
}

/// A turn that saves stores the deferred turns before it.
pub async fn saved_turns_store_deferred_ones<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(deferring(binding, None, 10, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(3));
    assert_eq!(stored(client, 1).await, Some(3));
}

/// Deferred turns are saved before their activation retires.
pub async fn retiring_activations_save_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let silo = deferring(binding, Some(Duration::from_millis(50)), 10, None);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(2));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// Deferred turns whose save fails are lost, although their callers saw
/// them succeed, and the activation ends.
pub async fn failed_saves_lose_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(deferring(binding, None, 2, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, CONFLICTING, Note { n: 1 }).await,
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
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    assert_eq!(stored(client, 1).await, Some(2));
}

/// A turn that clears its grain deletes it from the store before it
/// replies, and the activation keeps its state; once it retired, the grain
/// starts over from `Default`, as one never stored.
pub async fn cleared_grains_leave_no_stored_value<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(stored(client, 1).await, Some(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(count(client, 1).await, Ok(3));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(1));
    assert_eq!(count(client, 1).await, Ok(0));
}

/// Clearing a grain the store no longer holds succeeds, and the activation
/// stays.
pub async fn clearing_cleared_grains_again_replies<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(1));
}

/// A turn that saves after a clear stores the grain again, as a new one.
pub async fn saves_after_a_clear_store_the_grain_again<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, Some(Duration::from_millis(50)));
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(2)).await, Ok(5));
    assert_eq!(stored(client, 1).await, Some(5));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(6));
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, Some(6));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Activations).await, Ok(2));
}

/// A clear supersedes the deferred turns before it: they are saved
/// neither once they waited long enough nor when the silo drains.
pub async fn clears_supersede_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = Kit::running(
        binding,
        counters(None, 10, Some(Duration::from_millis(50))),
        HostConfig::default(),
    );
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(3)
    );
    assert_eq!(stored(client, 1).await, Some(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(3));
    assert_eq!(stored(client, 1).await, None);
    silo.binding().sleep(Duration::from_millis(200)).await;
    assert_eq!(stored(client, 1).await, None);
    drain_fully(&running).await;
    assert_eq!(stored(client, 1).await, None);
}

/// A turn deferred after a clear stores the grain again once it is saved.
pub async fn deferred_turns_after_a_clear_store_the_grain_again<B: Binding + SpawnLocal>(
    binding: B,
) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Erase).await, Ok(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(3)
    );
    assert_eq!(stored(client, 1).await, None);
    drain_fully(&running).await;
    assert_eq!(stored(client, 1).await, Some(3));
}

/// A clear the store refuses is reported as a failed save is: its caller
/// gets no reply, the activation ends, and the store keeps the grain.
pub async fn failed_clears_are_reported_like_failed_saves<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNCLEARABLE, Add(1)).await,
        Ok(1)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNCLEARABLE, Erase).await,
        Err(CallError::NoReply)
    );
    assert_eq!(stored(client, UNCLEARABLE).await, Some(1));
    assert_eq!(
        ask::<B, CounterApi, _>(client, UNCLEARABLE, Activations).await,
        Ok(2)
    );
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

/// A drain whose activation could not save the turns it deferred reports
/// it, rather than ending cleanly while those turns are lost; the other
/// activations save theirs.
pub async fn drains_report_failed_final_saves<H: Harness>(binding: H::Binding) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<_, CounterApi, _>(client, CONFLICTING, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    let drained = running.drain(DrainConfig::default()).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: false,
            unsaved: 1,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        },
        "the lost turns went unreported"
    );
    assert_eq!(stored(client, CONFLICTING).await, Some(0));
    assert_eq!(stored(client, 1).await, Some(2));
}

/// Drain a silo whose counter `key` deferred `notes` turns and is running
/// the turn that `last` sends it, whose save, clear or flush of deferred
/// turns the store refuses only once the drain began: that turn is answered
/// `answered`, and the drain reports as many activations that lost deferred
/// turns as `unsaved` says.
async fn refused_during_a_drain<H: Harness>(
    binding: H::Binding,
    (key, notes): (u32, u32),
    last: impl AsyncFnOnce(
        Client<Kit<H::Binding>>,
        GrainId<CounterApi>,
    ) -> Option<teatro_silo::Awaiting<Kit<H::Binding>, u32>>,
    answered: Result<u32, CallError>,
    unsaved: usize,
) {
    let tuning = Tuning {
        defer_turns: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        Some(gate),
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(count(right, key).await, Ok(0));
    for n in 1..=notes {
        assert_eq!(
            ask::<_, CounterApi, _>(right, key, Note { n: 1 }).await,
            Ok(n)
        );
    }
    let holding = left
        .request_local(&GrainId::<CounterApi>::new(HELD), Add(1))
        .await
        .ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the store never held a save"
    );
    let asked = last(right, GrainId::new(key)).await;
    let (drained, ()) = join(running.drain(DrainConfig::default()), async {
        drains_beside(&binding, left).await;
        drop(release);
    })
    .await;
    assert_eq!(reply(holding).await, Ok(1));
    assert_eq!(reply(asked).await, answered);
    assert_eq!(
        drained,
        Drained {
            unsaved,
            ..Drained::default()
        },
        "the drain miscounted the activations that lost deferred turns"
    );
}

/// Wait until [`RIGHT`] told the directory that it drains, while [`LEFT`]
/// still hosts counters. Its activators were told of the drain before.
async fn drains_beside<B: Binding>(binding: &B, client: Client<Kit<B>>) {
    let counters = Fingerprint::interface::<CounterApi>();
    let told = eventually(binding, || async move {
        directory(client, Advertises(RIGHT, counters)).await == Ok(Some(Hosting::Draining))
    })
    .await;
    assert!(told, "the silo never told of its drain");
}

/// A drain during which a queued turn's save is refused reports the turns
/// its activation had deferred before, which are lost with it although
/// their callers saw them succeed.
pub async fn drains_report_turns_lost_to_a_refused_save<H: Harness>(binding: H::Binding) {
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Add(1)).await.ok()
    };
    let answered = Err(CallError::NoReply);
    refused_during_a_drain::<H>(binding, (CONFLICTING, 1), last, answered, 1).await;
}

/// A drain during which a queued turn's clear is refused reports the turns
/// its activation had deferred before.
pub async fn drains_report_turns_lost_to_a_refused_clear<H: Harness>(binding: H::Binding) {
    let last =
        async |right: Client<Kit<H::Binding>>, grain| right.request_local(&grain, Erase).await.ok();
    let answered = Err(CallError::NoReply);
    refused_during_a_drain::<H>(binding, (UNCLEARABLE, 1), last, answered, 1).await;
}

/// A drain during which the save that enough deferred turns trigger is
/// refused reports them.
pub async fn drains_report_turns_lost_to_a_refused_flush<H: Harness>(binding: H::Binding) {
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Note { n: 1 }).await.ok()
    };
    let answered = Ok(2);
    refused_during_a_drain::<H>(binding, (CONFLICTING, 1), last, answered, 1).await;
}

/// A drain during which a turn's save is refused reports nothing lost when
/// its activation had deferred no turn: the turn's caller got no reply.
pub async fn drains_do_not_report_refused_turns_without_deferred_ones<H: Harness>(
    binding: H::Binding,
) {
    let last = async |right: Client<Kit<H::Binding>>, grain| {
        right.request_local(&grain, Add(1)).await.ok()
    };
    let answered = Err(CallError::NoReply);
    refused_during_a_drain::<H>(binding, (CONFLICTING, 0), last, answered, 0).await;
}

/// Draining saves deferred turns, without an idle timeout or a bound
/// reached.
pub async fn draining_saves_deferred_turns<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    assert_eq!(stored(client, 1).await, Some(0));
    drain_fully(&running).await;
    assert_eq!(stored(client, 1).await, Some(2));
}

/// Requests queued when draining starts are all handled.
pub async fn draining_handles_queued_requests<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let (busy, (added, ())) = join(
        ask::<B, CounterApi, _>(
            client,
            1,
            Busy {
                duration: Duration::from_millis(100),
            },
        ),
        join(
            async {
                silo.binding().sleep(Duration::from_millis(10)).await;
                ask::<B, CounterApi, _>(client, 1, Add(1)).await
            },
            async {
                silo.binding().sleep(Duration::from_millis(30)).await;
                drain_fully(&running).await;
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
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 3 }).await,
        Ok(3)
    );
    let long = RESPONSE_TIMEOUT.saturating_add(Duration::from_millis(200));
    let (_timed_out, ()) = join(
        ask::<B, CounterApi, _>(client, 1, Busy { duration: long }),
        async {
            silo.binding().sleep(Duration::from_millis(20)).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(stored(client, 1).await, Some(3));
}

/// A drained silo starts no activation and hands requests back.
pub async fn drained_grains_refuse_requests<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
    drain_fully(&running).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Add(1)).await,
        Err(CallError::Refused)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 2, Add(1)).await,
        Err(CallError::Refused)
    );
    assert_eq!(stored(client, 1).await, Some(1));
    assert_eq!(stored(client, 2).await, None);
}

/// Draining a silo without activations, or draining it again, returns.
pub async fn draining_twice_returns<B: Binding + SpawnLocal>(binding: B) {
    let (_silo, running) = drainable(binding);
    drain_fully(&running).await;
    drain_fully(&running).await;
}

/// A drain started after an abandoned one, while a turn runs, still waits
/// for the activation to end.
pub async fn draining_after_an_abandoned_drain_waits<B: Binding + SpawnLocal>(binding: B) {
    let (silo, running) = drainable(binding);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Note { n: 2 }).await,
        Ok(2)
    );
    let busy = ask::<B, CounterApi, _>(
        client,
        1,
        Busy {
            duration: Duration::from_millis(200),
        },
    );
    let (busy, ()) = join(busy, async {
        silo.binding().sleep(Duration::from_millis(10)).await;
        let abandoned = pin!(running.drain(DrainConfig::default()));
        let _gave_up = select(
            abandoned,
            pin!(silo.binding().sleep(Duration::from_millis(20))),
        )
        .await;
        drain_fully(&running).await;
        assert_eq!(stored(client, 1).await, Some(2));
    })
    .await;
    assert_eq!(busy, Ok(()));
}

/// The suite's wire format: little-endian `u32`s, and nothing for messages
/// without fields, as a silo of some version of the suite reads it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KitCodec(pub Version);

/// Which messages a silo of the suite knows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Version {
    /// Every one.
    #[default]
    Current,
    /// All but the [recent](KitWire::RECENT) ones, which it cannot read.
    Older,
}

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

    /// Whether a silo of an [older version](Version::Older) does not know the
    /// value.
    const RECENT: bool = false;
}

impl KitWire for Vec<u8> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..self.len())?.copy_from_slice(self);
        Some(self.len())
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Some(bytes.to_vec())
    }
}

impl KitWire for Chime {
    const RECENT: bool = true;

    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.n.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|n| Self { n })
    }
}

impl KitWire for Duration {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        u32::try_from(self.as_millis()).ok()?.write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        u32::read(bytes).map(|ms| Self::from_millis(ms.into()))
    }
}

impl KitWire for Option<Result<u32, CallError>> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let (tag, count) = match self {
            None => (0, 0),
            Some(Ok(count)) => (1, *count),
            Some(Err(CallError::NoReply)) => (2, 0),
            Some(Err(CallError::Refused)) => (3, 0),
        };
        *out.first_mut()? = tag;
        Some(1 + count.write(out.get_mut(1..)?)?)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (&tag, count) = bytes.split_first()?;
        match tag {
            0 => Some(None),
            1 => Some(Some(Ok(u32::read(count)?))),
            2 => Some(Some(Err(CallError::NoReply))),
            3 => Some(Some(Err(CallError::Refused))),
            _ => None,
        }
    }
}

impl KitWire for Result<(), NotArmed> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        self.is_ok().write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Some(if bool::read(bytes)? {
            Ok(())
        } else {
            Err(NotArmed)
        })
    }
}

impl KitWire for u32 {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..4)?.copy_from_slice(&self.to_le_bytes());
        Some(4)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let number = Self::from_le_bytes(bytes.try_into().ok()?);
        assert_ne!(number, PANICKING, "the codec panics on this number");
        Some(number)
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

impl KitWire for Disarm {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        out.get_mut(..8)?
            .copy_from_slice(&self.name.get().to_le_bytes());
        Some(8)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let name = u64::from_le_bytes(bytes.try_into().ok()?);
        Some(Self {
            name: ReminderName::from(name),
        })
    }
}

impl KitWire for FiringConfig {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let at = self.retry_every.write(out)?;
        let at = at + self.retry_max.write(out.get_mut(at..)?)?;
        let at = at + self.ack_wait.write(out.get_mut(at..)?)?;
        let attempts = self
            .attempts
            .limit()
            .map_or(Some(0), |limit| u32::try_from(limit).ok())?;
        Some(at + attempts.write(out.get_mut(at..)?)?)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (retry_every, bytes) = bytes.split_at_checked(4)?;
        let (retry_max, bytes) = bytes.split_at_checked(4)?;
        let (ack_wait, attempts) = bytes.split_at_checked(4)?;
        let attempts = usize::try_from(u32::read(attempts)?).ok()?;
        Some(Self {
            retry_every: Duration::read(retry_every)?,
            retry_max: Duration::read(retry_max)?,
            ack_wait: Duration::read(ack_wait)?,
            attempts: Capacity::from_const(attempts),
        })
    }
}

impl KitWire for Firing {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let at = Disarm { name: self.name }.write(out)?;
        out.get_mut(at..at + 8)?
            .copy_from_slice(&self.armed.to_le_bytes());
        out.get_mut(at + 8..at + 16)?
            .copy_from_slice(&self.number.to_le_bytes());
        Some(at + 16)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (name, bytes) = bytes.split_at_checked(8)?;
        let (armed, number) = bytes.split_at_checked(8)?;
        Some(Self {
            name: Disarm::read(name)?.name,
            armed: u64::from_le_bytes(armed.try_into().ok()?),
            number: u64::from_le_bytes(number.try_into().ok()?),
        })
    }
}

impl KitWire for ArmEncoded {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        let at = Disarm { name: self.name }.write(out)?;
        let at = at + self.schedule.due.write(out.get_mut(at..)?)?;
        *out.get_mut(at)? = u8::from(self.schedule.period.is_some());
        let period = self.schedule.period.unwrap_or_default();
        let at = at + 1 + period.write(out.get_mut(at + 1..)?)?;
        *out.get_mut(at)? = u8::from(self.ttl.is_some());
        let ttl = self.ttl.unwrap_or_default();
        let at = at + 1 + ttl.write(out.get_mut(at + 1..)?)?;
        *out.get_mut(at)? = u8::from(self.pacing == Pacing::FixedDelay);
        let at = at + 1;
        let at = at + self.firings.write(out.get_mut(at..)?)?;
        out.get_mut(at..at + 8)?
            .copy_from_slice(&self.message.to_le_bytes());
        let at = at + 8;
        out.get_mut(at..at + self.payload.len())?
            .copy_from_slice(&self.payload);
        Some(at + self.payload.len())
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        let (name, bytes) = bytes.split_at_checked(8)?;
        let (due, bytes) = bytes.split_at_checked(4)?;
        let (periodic, bytes) = bytes.split_first()?;
        let (period, bytes) = bytes.split_at_checked(4)?;
        let (expires, bytes) = bytes.split_first()?;
        let (ttl, bytes) = bytes.split_at_checked(4)?;
        let (delayed, bytes) = bytes.split_first()?;
        let (firings, bytes) = bytes.split_at_checked(16)?;
        let (message, payload) = bytes.split_at_checked(8)?;
        Some(Self {
            name: Disarm::read(name)?.name,
            schedule: Schedule {
                due: Duration::read(due)?,
                period: bool::read(&[*periodic])?
                    .then(|| Duration::read(period))
                    .flatten(),
            },
            ttl: bool::read(&[*expires])?
                .then(|| Duration::read(ttl))
                .flatten(),
            pacing: if bool::read(&[*delayed])? {
                Pacing::FixedDelay
            } else {
                Pacing::FixedRate
            },
            firings: FiringConfig::read(firings)?,
            message: u64::from_le_bytes(message.try_into().ok()?),
            payload: payload.to_vec(),
        })
    }
}

macro_rules! kit_wire {
    (units: $($unit:ident),*; numbers: $($number:ident { $nfield:tt }),*; durations: $($duration:ident { $dfield:tt }),* $(,)?) => {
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
                    self.$nfield.write(out)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    u32::read(bytes).map(|value| $number { $nfield: value })
                }
            }
        )*
        $(
            impl KitWire for $duration {
                fn write(&self, out: &mut [u8]) -> Option<usize> {
                    self.$dfield.write(out)
                }

                fn read(bytes: &[u8]) -> Option<Self> {
                    Duration::read(bytes).map(|value| $duration { $dfield: value })
                }
            }
        )*
    };
}

kit_wire!(
    units: Get, Fail, Erase, Expiring, Activations, LastReport, Total, Mutate, Measure, Peek, Lend, Kept, Due;
    numbers: Add { 0 }, Stash { n }, Note { n }, Poke { other }, Survey { other }, Listen { stream },
        Unlisten { stream }, Swell { n }, Lasting { n };
    durations: Slow { duration }, Busy { duration }, Plod { duration }, Arm { due },
);

impl KitWire for Ring {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        write_pair(self.other, u32::from(self.back), out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(other, back)| Self {
            other,
            back: back != 0,
        })
    }
}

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

impl KitWire for Delist {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        Enlist(self.0).write(out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        Enlist::read(bytes).map(|Enlist(subscribers)| Self(subscribers))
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
        write_pair(self.counter, self.item, out)
    }

    fn read(bytes: &[u8]) -> Option<Self> {
        read_pair(bytes).map(|(context, item)| Self {
            counter: context,
            item,
        })
    }
}

/// The item of [`Ticks`] that [`KitCodec`] cannot write.
pub const UNWRITABLE: u32 = u32::MAX;

impl KitWire for Publish<Ticks> {
    fn write(&self, out: &mut [u8]) -> Option<usize> {
        (self.0 != UNWRITABLE).then_some(self.0)?.write(out)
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
        if T::RECENT && self.0 == Version::Older {
            return Err(Unreadable);
        }
        T::read(bytes).ok_or(Unreadable)
    }
}

/// Address of a silo of the suite's cluster. It names one run of one silo,
/// incarnation included: a silo started again takes another one.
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
#[teatro::interface(
    name = "kit.claims",
    version = 1,
    key = KitPeer,
    placement = SiloOnly,
    mailbox(derive(Debug)),
)]
pub trait KitClaimsApi {
    #[accepts]
    #[local]
    fn renew(_: Renew);
    #[accepts]
    #[local]
    fn leave(_: Leave);
    #[accepts]
    #[local]
    fn advertise(_: Advertise<Vec<u8>>);
    #[accepts]
    #[local]
    fn claim(_: Claim<Vec<u8>, KitPeer>);
    #[accepts]
    #[local]
    fn release(_: Release<Vec<u8>>);
    #[accepts]
    #[local]
    fn locate(_: Locate<Vec<u8>, KitPeer>);
    #[accepts]
    #[local]
    fn outage(_: Outage);
    #[accepts]
    #[local]
    fn lapse(_: Lapse);
    #[accepts]
    #[local]
    fn hang(_: Hang);
    #[accepts]
    #[local]
    fn hang_from(_: HangFrom);
    #[accepts]
    #[local]
    fn lapse_then_hang(_: LapseThenHang);
    #[accepts]
    #[local]
    fn lapse_unheard(_: LapseUnheard);
    #[accepts]
    #[local]
    fn hung(_: Hung);
    #[accepts]
    #[local]
    fn unanswered(_: Unanswered);
    #[accepts]
    #[local]
    fn renewals(_: Renewals);
    #[accepts]
    #[local]
    fn repeated(_: Repeated);
    #[accepts]
    #[local]
    fn advertises(_: Advertises);
    #[accepts]
    #[local]
    fn join(_: Join);
    #[accepts]
    #[local]
    fn leases(_: Leases);
    #[accepts]
    #[local]
    fn presences(_: Presences);
    #[accepts]
    #[local]
    fn holder(_: Holder);
    #[accepts]
    #[local]
    fn sought(_: Sought);
}

/// Take the suite's directory down, or bring it back: while down, every
/// directory request fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.claims.outage", reply = ())]
pub struct Outage(pub bool);

/// End the lease of the silo `0`, as an operator revoking it would: its
/// claims and advertisements are dropped, and its next renewal is granted
/// another, with a [`Term`] of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lapse(pub KitPeer);

impl Message for Lapse {
    const NAME: &'static str = "kit.claims.lapse";
    type Reply = ();
}

/// Leave every renewal and advertisement of the silo `0` unanswered from
/// now on, as a directory that stopped responding without refusing would:
/// the silo's [`KitDirectory`] hangs on them, and on whatever else the silo
/// asks after one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hang(pub KitPeer);

impl Message for Hang {
    const NAME: &'static str = "kit.claims.hang";
    type Reply = ();
}

/// What a silo's [`KitDirectory`] is asked, as far as a fault tells it
/// apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// To renew the silo's lease.
    Renewal,
    /// To advertise the silo's counters.
    Counters,
    /// To advertise any other interface.
    Advert,
    /// To advertise that the silo's counters drain.
    CountersDraining,
    /// To advertise that any other interface drains.
    Draining,
    /// To withdraw any advertisement.
    Withdrawal,
}

impl From<&Advertise<Vec<u8>>> for Asked {
    fn from(advert: &Advertise<Vec<u8>>) -> Self {
        let counters = advert.interface == Fingerprint::interface::<CounterApi>();
        match (advert.hosting, counters) {
            (Hosting::Open, true) => Self::Counters,
            (Hosting::Open, false) => Self::Advert,
            (Hosting::Draining, true) => Self::CountersDraining,
            (Hosting::Draining, false) => Self::Draining,
            (Hosting::Withdrawn, _) => Self::Withdrawal,
        }
    }
}

/// Leave what the silo `0` asks as `1` unanswered from now on. From the
/// first unanswered [`Asked::CountersDraining`] on, the directory answers the
/// silo nothing more, as if it had been sent a [`Hang`] then: it stops
/// responding as the silo's drain starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HangFrom(pub KitPeer, pub Asked);

impl Message for HangFrom {
    const NAME: &'static str = "kit.claims.hang_from";
    type Reply = ();
}

/// End the lease of the silo `0` as [`Lapse`] does, and leave what it asks
/// as [`Asked::Advert`] unanswered once a renewal told it so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LapseThenHang(pub KitPeer);

impl Message for LapseThenHang {
    const NAME: &'static str = "kit.claims.lapse_then_hang";
    type Reply = ();
}

/// End the lease of the silo `0` as [`Lapse`] does, and lose the answer to
/// the renewal that is granted the next one: the directory carried it out,
/// but the silo gets no reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LapseUnheard(pub KitPeer);

impl Message for LapseUnheard {
    const NAME: &'static str = "kit.claims.lapse_unheard";
    type Reply = ();
}

/// How many advertisements of the silo `0` were left unanswered,
/// withdrawals included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unanswered(pub KitPeer);

impl Message for Unanswered {
    const NAME: &'static str = "kit.claims.unanswered";
    type Reply = usize;
}

/// How often the silo `0` advertised or withdrew an interface while it
/// still waited for the answer to an earlier such request, which it does
/// for [`RESPONSE_TIMEOUT`]. Requests may take a little longer to arrive
/// than the next, so the last tenth of that time does not count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Repeated(pub KitPeer);

impl Message for Repeated {
    const NAME: &'static str = "kit.claims.repeated";
    type Reply = usize;
}

/// As what the silo `0` advertises the interface `1`, if it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Advertises(pub KitPeer, pub Fingerprint);

impl Message for Advertises {
    const NAME: &'static str = "kit.claims.advertises";
    type Reply = Option<Hosting>;
}

/// How often the lease of the silo `0` was renewed since it last ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Renewals(pub KitPeer);

impl Message for Renewals {
    const NAME: &'static str = "kit.claims.renewals";
    type Reply = usize;
}

/// Whether what the silo `0` asks as `1` is to be left unanswered, as
/// [`Hang`] or [`HangFrom`] made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hung(pub KitPeer, pub Asked);

impl Message for Hung {
    const NAME: &'static str = "kit.claims.hung";
    type Reply = bool;
}

/// Start the lease of the silo asking, as a silo connecting to a real
/// directory does: it is known under `name` if it has one, and supersedes
/// the earlier silo known under the same name, whose claims and
/// advertisements are dropped, and whose renewals are answered
/// [`Superseded`] until the lease of the later one ended.
/// A silo asking with the address of one that joined, whether its lease
/// holds, lapsed or ended since, or of one that left, gets no reply, and
/// nothing changes: two silos never share a lease, and one that left stays
/// gone. A silo only seen asking before may join once.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "kit.claims.join", reply = ())]
pub struct Join {
    /// The silo's stable name, as [`ClusterConfig::name`] gives it.
    pub name: Option<String>,
    /// How long the lease holds without renewal.
    pub lease: Duration,
    /// How often the silo renews its lease, as
    /// [`ClusterConfig::renew_every`] gives it: its claims are kept for
    /// this long past the lease.
    pub renew_every: Duration,
}

/// How many leases the directory holds: one for each silo that joined, or
/// was seen asking, and neither left nor lapsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.claims.leases", reply = usize)]
pub struct Leases;

/// Every silo that joined or left since revision `after`, lapsed leases
/// included, as [`KitPresence`] publishes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Presences {
    /// The revision of the last change already known.
    pub after: u64,
}

impl Message for Presences {
    const NAME: &'static str = "kit.claims.presences";
    type Reply = Vec<Presence<KitPeer>>;
}

/// Which silo holds the claim of the grain whose interface has fingerprint
/// `interface` and whose encoded key is `key`, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    /// The grain's interface.
    pub interface: Fingerprint,
    /// The grain's encoded key.
    pub key: Vec<u8>,
}

impl Message for Holder {
    const NAME: &'static str = "kit.claims.holder";
    type Reply = Option<KitPeer>;
}

/// How many lookups of grains whose encoded key is `0` found no host, whether
/// or not a silo drained that may have hosted them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sought(pub Vec<u8>);

impl Message for Sought {
    const NAME: &'static str = "kit.claims.sought";
    type Reply = usize;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KitLeaseState {
    Held,
    Lapsed,
    Left,
}

#[derive(Debug)]
struct KitLease {
    peer: KitPeer,
    name: Option<String>,
    until: Option<Duration>,
    grace: Duration,
    state: KitLeaseState,
    /// Goes up with each lease granted after one lapsed.
    term: Term,
    /// Whether a silo joined under this lease, rather than being seen
    /// asking first.
    joined: bool,
    /// How often it was renewed since it last ended.
    renewals: usize,
}

/// The grains each silo advertises, the activations each holds, with the
/// number of the claim, and the lease each silo's holdings hang from. A
/// [`KitPeer`] is the address of one run of a silo.
///
/// It records a silo as joined when its lease starts holding, as it joins or
/// is first seen asking, or renews after its lease lapsed; and as left when
/// its lease stops holding, as it leaves, lapses, runs out or is superseded
/// by a silo of the same name. Lapses with time are noticed when the
/// directory is next asked anything, [`Presences`] included.
#[derive(Debug, Default, teatro::LocalDispatch, teatro::Dispatch)]
pub struct KitClaims {
    advertised: Vec<(KitPeer, Advertise<Vec<u8>>)>,
    claims: Vec<(Fingerprint, Vec<u8>, KitPeer, ClaimNumber)>,
    leases: Vec<KitLease>,
    hung: Vec<KitPeer>,
    /// What else is left unanswered, and to which silo.
    hanging: Vec<(KitPeer, Asked)>,
    /// The silos whose advertisements hang once told of a lapse.
    hanging_once_told: Vec<KitPeer>,
    /// The silos whose next renewal is carried out without an answer.
    unheard: Vec<KitPeer>,
    /// How many advertisements of each silo were left unanswered.
    unanswered: HashMap<KitPeer, usize>,
    /// When each silo last asked about an interface without an answer.
    waiting: HashMap<(KitPeer, Fingerprint), Duration>,
    /// How often each silo asked again meanwhile.
    repeated: HashMap<KitPeer, usize>,
    /// The keys of the grains looked up that no silo hosted.
    sought: Vec<Vec<u8>>,
    down: bool,
    grace: Duration,
    presences: Vec<Presence<KitPeer>>,
}

impl KitClaims {
    /// Claims whose silos keep them for `grace` past their lease, as
    /// directories keep them for the silos' renewal period, unless a silo
    /// gave its own renewal period as it [`Join`]ed.
    #[must_use]
    pub fn new(grace: Duration) -> Self {
        Self {
            grace,
            ..Self::default()
        }
    }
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
            .find(|(at, held, ..)| *at == interface && held == key)
            .map(|&(_, _, holder, _)| holder)
    }

    fn locate(&self, interface: Fingerprint, version: u16, key: &[u8]) -> Located<KitPeer> {
        if let Some(holder) = self.holder(interface, key) {
            return Located::At(holder);
        }
        let covering = self.advertised.iter().filter(|(_, advert)| {
            advert.interface == interface
                && match &advert.eligible {
                    Eligible::AnyKey => true,
                    Eligible::Key(only) => only == key,
                }
        });
        let advertisers = covering.map(|(peer, advert)| (advert.version, advert.hosting, *peer));
        pick_advertiser(advertisers, version, 0)
    }
}

impl KitClaims {
    fn state(&self, asking: KitPeer) -> Option<KitLeaseState> {
        self.leases
            .iter()
            .find(|lease| lease.peer == asking)
            .map(|lease| lease.state)
    }

    /// Where the lease of `asking` is kept, starting it in `state` if the
    /// silo was not known.
    fn find(&mut self, asking: KitPeer, state: KitLeaseState) -> usize {
        if let Some(at) = self.leases.iter().position(|lease| lease.peer == asking) {
            return at;
        }
        self.leases.push(KitLease {
            peer: asking,
            name: None,
            until: None,
            grace: self.grace,
            state,
            term: Term::OPENING,
            joined: false,
            renewals: 0,
        });
        if state == KitLeaseState::Held {
            self.announce(asking, true);
        }
        self.leases.len() - 1
    }

    fn lease(&mut self, asking: KitPeer) -> &mut KitLease {
        let at = self.find(asking, KitLeaseState::Held);
        &mut self.leases[at]
    }

    /// Record that `silo` joined, or left.
    fn announce(&mut self, silo: KitPeer, joined: bool) {
        let revision = self.presences.last().map_or(1, |last| last.revision() + 1);
        self.presences.push(if joined {
            Presence::Joined { silo, revision }
        } else {
            Presence::Left { silo, revision }
        });
    }

    /// Move the lease at `at` to `state`, announcing the silo when its lease
    /// starts or stops holding.
    fn enter(&mut self, at: usize, state: KitLeaseState) {
        let lease = &mut self.leases[at];
        let held = lease.state == KitLeaseState::Held;
        lease.state = state;
        let peer = lease.peer;
        if held != (state == KitLeaseState::Held) {
            self.announce(peer, !held);
        }
    }

    fn drop_holdings(&mut self, peer: KitPeer) {
        self.claims.retain(|&(_, _, holder, _)| holder != peer);
        self.advertised.retain(|(at, _)| *at != peer);
    }

    fn expire(&mut self, now: Duration) {
        for at in 0..self.leases.len() {
            let lease = &self.leases[at];
            if lease.state == KitLeaseState::Held && lease.until.is_some_and(|until| until <= now) {
                let peer = lease.peer;
                self.enter(at, KitLeaseState::Lapsed);
                self.drop_holdings(peer);
            }
        }
    }

    /// Start the lease of `asking` as `join` says, unless a silo with the
    /// same address joined or left already: that is another silo, which must
    /// not share its record.
    fn join(&mut self, asking: KitPeer, join: Join, now: Duration) -> Result<(), NoReply> {
        let taken = self.leases.iter().any(|lease| {
            lease.peer == asking && (lease.joined || lease.state == KitLeaseState::Left)
        });
        if taken {
            return Err(NoReply);
        }
        if let Some(name) = &join.name {
            for at in 0..self.leases.len() {
                let lease = &self.leases[at];
                if lease.peer != asking
                    && lease.state != KitLeaseState::Left
                    && lease.name.as_ref() == Some(name)
                {
                    let peer = lease.peer;
                    self.enter(at, KitLeaseState::Lapsed);
                    self.drop_holdings(peer);
                }
            }
        }
        let at = self.find(asking, KitLeaseState::Held);
        let lease = &mut self.leases[at];
        lease.name = join.name;
        lease.grace = join.renew_every;
        lease.until = Some(now + join.lease + lease.grace);
        lease.joined = true;
        self.enter(at, KitLeaseState::Held);
        Ok(())
    }

    fn renew(
        &mut self,
        asking: KitPeer,
        lease: Duration,
        now: Duration,
    ) -> Result<Term, Superseded> {
        let at = self.find(asking, KitLeaseState::Held);
        if self.superseded(at) {
            return Err(Superseded);
        }
        let held = &mut self.leases[at];
        held.until = Some(now + lease + held.grace);
        held.renewals += 1;
        if held.state == KitLeaseState::Lapsed {
            held.term = Term(held.term.0 + 1);
            self.enter(at, KitLeaseState::Held);
            if self.hanging_once_told.contains(&asking) {
                self.hanging.push((asking, Asked::Advert));
            }
        }
        Ok(self.leases[at].term)
    }

    /// Whether the silo with the lease at `at`, which ended, has a later run:
    /// another silo that holds a lease under its name.
    fn superseded(&self, at: usize) -> bool {
        let ended = &self.leases[at];
        ended.state != KitLeaseState::Held
            && ended.name.is_some()
            && self
                .leases
                .iter()
                .any(|lease| lease.state == KitLeaseState::Held && lease.name == ended.name)
    }

    /// Whether what `asking` asks as `asked` is left unanswered.
    fn hangs(&self, asking: KitPeer, asked: Asked) -> bool {
        self.hung.contains(&asking) || self.hanging.contains(&(asking, asked))
    }

    /// Leave an advertisement of `asking` unanswered, which it asked as
    /// `asked`.
    fn leave_unanswered(&mut self, asking: KitPeer, asked: Asked) {
        *self.unanswered.entry(asking).or_default() += 1;
        if asked == Asked::CountersDraining {
            self.hung.push(asking);
        }
    }

    fn refuses(&self, asking: KitPeer) -> bool {
        self.down || self.state(asking) == Some(KitLeaseState::Left)
    }

    fn refuses_leased(&self, asking: KitPeer) -> bool {
        self.refuses(asking) || self.state(asking) == Some(KitLeaseState::Lapsed)
    }

    fn leave(&mut self, asking: KitPeer) {
        let at = self.find(asking, KitLeaseState::Left);
        self.enter(at, KitLeaseState::Left);
        self.drop_holdings(asking);
    }

    fn lapse(&mut self, asking: KitPeer) {
        self.drop_holdings(asking);
        let at = self.find(asking, KitLeaseState::Lapsed);
        self.leases[at].renewals = 0;
        if self.leases[at].state == KitLeaseState::Held {
            self.enter(at, KitLeaseState::Lapsed);
        }
    }

    fn claim(
        &mut self,
        asking: KitPeer,
        claim: Claim<Vec<u8>, KitPeer>,
    ) -> Result<(), Claimed<KitPeer>> {
        let held = self
            .claims
            .iter_mut()
            .find(|(at, key, ..)| *at == claim.interface && *key == claim.key);
        match held {
            Some((_, _, holder, _)) if *holder != asking => Err(Claimed(*holder)),
            Some((.., number)) => {
                *number = claim.number.max(*number);
                Ok(())
            }
            None => {
                self.claims
                    .push((claim.interface, claim.key, asking, claim.number));
                Ok(())
            }
        }
    }
}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<S: Silo> handle_trait<Renew, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            Renew { lease }: Renew,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> maybe_send {
            let asking = *cx.id().key();
            let now = cx.silo().binding().now();
            self.expire(now);
            if self.refuses(asking) {
                return ready(Err(NoReply));
            }
            let renewed = self.renew(asking, lease, now);
            let unheard = self.unheard.iter().position(|silo| *silo == asking);
            ready(match unheard {
                Some(at) => {
                    self.unheard.swap_remove(at);
                    Err(NoReply)
                }
                None => Ok(renewed),
            })
        }
    }

    impl<S: Silo> handle_trait<Leave, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            _: Leave,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let asking = *cx.id().key();
            self.expire(cx.silo().binding().now());
            ready(if self.down {
                Err(NoReply)
            } else {
                self.leave(asking);
                Ok(())
            })
        }
    }

    impl<S: Silo> handle_trait<Advertise<Vec<u8>>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            advert: Advertise<Vec<u8>>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let asking = *cx.id().key();
            self.expire(cx.silo().binding().now());
            let asked = Asked::from(&advert);
            let now = cx.silo().binding().now();
            let before = self.waiting.get(&(asking, advert.interface));
            if before.is_some_and(|before| now < *before + RESPONSE_TIMEOUT * 9 / 10) {
                *self.repeated.entry(asking).or_default() += 1;
            }
            if self.hangs(asking, asked) {
                self.waiting.insert((asking, advert.interface), now);
                self.leave_unanswered(asking, asked);
                return ready(Err(NoReply));
            }
            if self.refuses_leased(asking) {
                return ready(Err(NoReply));
            }
            self.lease(asking);
            self.advertised.retain(|(peer, before)| {
                !(before.interface == advert.interface
                    && before.eligible == advert.eligible
                    && *peer == asking)
            });
            if advert.hosting != Hosting::Withdrawn {
                self.advertised.push((asking, advert));
            }
            ready(Ok(()))
        }
    }

    impl<S: Silo> handle_trait<Claim<Vec<u8>, KitPeer>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            claim: Claim<Vec<u8>, KitPeer>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Result<(), Claimed<KitPeer>>, NoReply>> maybe_send {
            let asking = *cx.id().key();
            self.expire(cx.silo().binding().now());
            ready(if self.refuses_leased(asking) {
                Err(NoReply)
            } else {
                self.lease(asking);
                Ok(self.claim(asking, claim))
            })
        }
    }

    impl<S: Silo> handle_trait<Release<Vec<u8>>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            release: Release<Vec<u8>>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            if self.down {
                return ready(Err(NoReply));
            }
            let asking = *cx.id().key();
            self.claims.retain(|(at, key, holder, number)| {
                !(*at == release.interface
                    && *key == release.key
                    && *holder == asking
                    && *number <= release.number)
            });
            ready(Ok(()))
        }
    }

    impl<S: Silo> handle_trait<Locate<Vec<u8>, KitPeer>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            locate: Locate<Vec<u8>, KitPeer>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Located<KitPeer>, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            ready(if self.down {
                Err(NoReply)
            } else {
                let located = self.locate(locate.interface, locate.version, &locate.key);
                if !matches!(located, Located::At(_)) {
                    self.sought.push(locate.key);
                }
                Ok(located)
            })
        }
    }

    impl<C> handle_trait<Outage, C> for KitClaims {
        fn handle(
            &mut self,
            Outage(down): Outage,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.down = down;
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Lapse, C> for KitClaims {
        fn handle(
            &mut self,
            Lapse(asking): Lapse,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.lapse(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Hang, C> for KitClaims {
        fn handle(
            &mut self,
            Hang(asking): Hang,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.hung.push(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Hung, C> for KitClaims {
        fn handle(
            &mut self,
            Hung(asking, asked): Hung,
            _: &mut C,
        ) -> impl Future<Output = Result<bool, NoReply>> maybe_send {
            ready(Ok(self.hangs(asking, asked)))
        }
    }

    impl<C> handle_trait<HangFrom, C> for KitClaims {
        fn handle(
            &mut self,
            HangFrom(asking, asked): HangFrom,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.hanging.push((asking, asked));
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<LapseThenHang, C> for KitClaims {
        fn handle(
            &mut self,
            LapseThenHang(asking): LapseThenHang,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.lapse(asking);
            self.hanging_once_told.push(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<LapseUnheard, C> for KitClaims {
        fn handle(
            &mut self,
            LapseUnheard(asking): LapseUnheard,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.lapse(asking);
            self.unheard.push(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Unanswered, C> for KitClaims {
        fn handle(
            &mut self,
            Unanswered(asking): Unanswered,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.unanswered.get(&asking).copied().unwrap_or_default()))
        }
    }

    impl<C> handle_trait<Sought, C> for KitClaims {
        fn handle(
            &mut self,
            Sought(key): Sought,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.sought.iter().filter(|sought| **sought == key).count()))
        }
    }

    impl<C> handle_trait<Repeated, C> for KitClaims {
        fn handle(
            &mut self,
            Repeated(asking): Repeated,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.repeated.get(&asking).copied().unwrap_or_default()))
        }
    }

    impl<C> handle_trait<Advertises, C> for KitClaims {
        fn handle(
            &mut self,
            Advertises(silo, interface): Advertises,
            _: &mut C,
        ) -> impl Future<Output = Result<Option<Hosting>, NoReply>> maybe_send {
            let advertised = self
                .advertised
                .iter()
                .find(|(peer, advert)| advert.interface == interface && *peer == silo)
                .map(|(_, advert)| advert.hosting);
            ready(Ok(advertised))
        }
    }

    impl<C> handle_trait<Renewals, C> for KitClaims {
        fn handle(
            &mut self,
            Renewals(asking): Renewals,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            let lease = self.leases.iter().find(|lease| lease.peer == asking);
            ready(Ok(lease.map_or(0, |lease| lease.renewals)))
        }
    }

    impl<S: Silo> handle_trait<Join, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            join: Join,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let asking = *cx.id().key();
            let now = cx.silo().binding().now();
            self.expire(now);
            ready(self.join(asking, join, now))
        }
    }

    impl<S: Silo> handle_trait<Holder, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            Holder { interface, key }: Holder,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Option<KitPeer>, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            ready(Ok(self.holder(interface, &key)))
        }
    }

    impl<S: Silo> handle_trait<Leases, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            _: Leases,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            let held = self
                .leases
                .iter()
                .filter(|lease| lease.state == KitLeaseState::Held)
                .count();
            ready(Ok(held))
        }
    }

    impl<S: Silo> handle_trait<Presences, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            Presences { after }: Presences,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Vec<Presence<KitPeer>>, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            let since = self
                .presences
                .iter()
                .filter(|presence| presence.revision() > after)
                .copied()
                .collect();
            ready(Ok(since))
        }
    }
}

/// How [`KitPresence`] publishes.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct KitPresenceConfig {
    /// How often the publisher asks [`KitClaims`] what changed, which also
    /// lets the leases that ran out lapse.
    #[builder(default = Duration::from_millis(10))]
    pub poll_every: Duration,
    /// How long the publisher waits before publishing an event again that
    /// the topic did not take, or asking [`KitClaims`] again when it did
    /// not answer.
    #[builder(default = Duration::from_millis(10))]
    pub retry_every: Duration,
}

/// Publishes every silo joining or leaving the suite's directory on the
/// [`Silos`] topic of a silo, as the publishers of real directories do.
///
/// An event counts as published once the topic replied to it; until then
/// it is published again, under the same [`Presence::revision`], holding
/// back the events after it.
#[derive(Debug, Clone)]
pub struct KitPresence {
    me: KitPeer,
    config: KitPresenceConfig,
}

impl KitPresence {
    /// A publisher asking [`KitClaims`] as silo `me`.
    #[must_use]
    pub const fn new(me: KitPeer, config: KitPresenceConfig) -> Self {
        Self { me, config }
    }

    /// Publish every change on the [`Silos`] topic of `silo`, which hosts
    /// or reaches [`KitClaims`]. Spawn it next to the silo once it started;
    /// it runs until dropped.
    pub async fn publish<S>(self, silo: &'static S)
    where
        S: Route<KitClaimsApi> + Route<TopicApi<Silos<KitPeer>>> + Sync,
        SiloOnly: Sends<S, KitClaimsApi, Presences> + Awaits<S, KitClaimsApi, Presences>,
        Anywhere: Sends<S, TopicApi<Silos<KitPeer>>, Publish<Silos<KitPeer>>>
            + Awaits<S, TopicApi<Silos<KitPeer>>, Publish<Silos<KitPeer>>>,
        <S::Binding as Binding>::Channels: SendChannels,
        Envelope<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Envelope<ActivatorApi<KitClaimsApi, S, Mail<KitClaimsApi, S>>, S>: Send,
        Mailbox<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Mailbox<ActivatorApi<KitClaimsApi, S, Mail<KitClaimsApi, S>>, S>: Send,
        Resolution<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Resolver<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Envelope<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        Envelope<ActivatorApi<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>, S>:
            Send,
        Mailbox<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        Mailbox<ActivatorApi<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>, S>:
            Send,
        Resolution<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        Resolver<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        let client = Client::new(silo);
        let claims = GrainId::<KitClaimsApi>::new(self.me);
        let feed = GrainId::<TopicApi<Silos<KitPeer>>>::new(());
        let mut after = 0;
        loop {
            let asked = match client.request(&claims, Presences { after }).await {
                Ok(awaiting) => awaiting.reply().await.ok(),
                Err(_undelivered) => None,
            };
            let Some(changes) = asked else {
                silo.binding().sleep(self.config.retry_every).await;
                continue;
            };
            for presence in changes {
                loop {
                    let taken = match client.request(&feed, Publish(presence)).await {
                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                        Err(_undelivered) => false,
                    };
                    if taken {
                        break;
                    }
                    silo.binding().sleep(self.config.retry_every).await;
                }
                after = presence.revision();
            }
            silo.binding().sleep(self.config.poll_every).await;
        }
    }
}

/// A silo's view of the suite's directory: it asks [`KitClaims`] as the
/// silo `me`. Renewals and advertisements run side by side, so one that
/// hangs does not hold up the others.
#[derive(Debug, teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(writes, reads(Renew, Advertise<Vec<u8>>))]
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

duplicate! {
    [
        handle_trait on_silo_trait maybe_send shared_bounds;
        [LocalHandle] [LocalOnSilo] [] [];
        [Handle] [OnSilo] [+ Send] [+ Send];
    ]
    impl<C> handle_trait<Leave, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Leave> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Leave,
            cx: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }

    impl<C> handle_trait<Claim<Vec<u8>, KitPeer>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Claim<Vec<u8>, KitPeer>> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Claim<Vec<u8>, KitPeer>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Result<(), Claimed<KitPeer>>, NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }

    impl<C> handle_trait<Release<Vec<u8>>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Release<Vec<u8>>> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Release<Vec<u8>>,
            cx: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }

    impl<C> handle_trait<Locate<Vec<u8>, KitPeer>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Locate<Vec<u8>, KitPeer>> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Locate<Vec<u8>, KitPeer>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Located<KitPeer>, NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }
}

duplicate! {
    [
        query_trait on_silo_trait maybe_send shared_bounds;
        [LocalQuery] [LocalOnSilo] [] [];
        [Query] [OnSilo] [+ Send] [+ Send];
    ]
    impl<C> query_trait<Renew, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Renew> + on_silo_trait<KitClaimsApi, Hung> shared_bounds,
    {
        fn query(
            &self,
            msg: Renew,
            cx: &mut C,
        ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> maybe_send {
            let me = self.me;
            async move {
                if on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, Hung(me, Asked::Renewal)).await? {
                    pending::<()>().await;
                }
                on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, msg).await.map_err(NoReply::from)
            }
        }
    }

    impl<C> query_trait<Advertise<Vec<u8>>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Advertise<Vec<u8>>> + on_silo_trait<KitClaimsApi, Hung> shared_bounds,
    {
        fn query(
            &self,
            msg: Advertise<Vec<u8>>,
            cx: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let me = self.me;
            async move {
                let asked = Asked::from(&msg);
                let answer = on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, msg).await;
                if answer.is_err()
                    && on_silo_trait::<KitClaimsApi, _>::call_local(cx, &me, Hung(me, asked)).await?
                {
                    pending::<()>().await;
                }
                answer.map_err(NoReply::from)
            }
        }
    }
}

/// Key of the counter whose claims a [`HeldDirectory`] holds.
pub const CLAIMED: u32 = 17;

/// Key of the counter whose releases a [`HeldDirectory`] serves late.
pub const OVERTAKEN: u32 = 18;

/// Key of the counter whose claims a [`HeldDirectory`] makes but does not
/// answer, after the first.
pub const UNANSWERED: u32 = 19;

/// Key of the counter that a [`HeldDirectory`] confirms no renewal beside,
/// from its second claim until it is released.
pub const REGAINED: u32 = 20;

/// Key of the counter whose first claim a [`HeldDirectory`] refuses.
pub const STALLED: u32 = 21;

/// Key of the counter whose lookups a [`HeldDirectory`] holds.
pub const LOOKED_UP: u32 = 22;

/// A [`KitDirectory`] that serves some counters badly when it has a
/// [`SaveGate`], as a directory out of reach or serving requests side by side
/// does:
///
/// - claims of [`CLAIMED`] and [`STALLED`], those of [`HELD`], [`UNANSWERED`]
///   and [`REGAINED`] after the first, and lookups of [`LOOKED_UP`] wait at the
///   gate, telling it the key;
/// - the first claim of [`STALLED`] is not made then, and gets no reply;
/// - those of [`UNANSWERED`] then stand, but get no reply;
/// - after that of [`REGAINED`] renewals get no reply, and do not renew, until
///   a release of the counter came;
/// - a release of [`OVERTAKEN`] is answered at once, telling the gate the key,
///   but served only after the next claim of the counter.
#[derive(teatro::LocalDispatch)]
#[dispatch(writes, reads(Renew, Advertise<Vec<u8>>))]
pub struct HeldDirectory<B: Binding> {
    directory: KitDirectory,
    gate: Option<SaveGate<B>>,
    /// The counters claimed so far.
    claimed: Vec<u32>,
    overtaken: Option<Release<Vec<u8>>>,
    muted: bool,
}

impl<B: Binding> fmt::Debug for HeldDirectory<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldDirectory")
            .field("directory", &self.directory)
            .field("gated", &self.gate.is_some())
            .field("claimed", &self.claimed)
            .field("overtaken", &self.overtaken)
            .field("muted", &self.muted)
            .finish()
    }
}

impl<B: Binding> HeldDirectory<B> {
    /// The view of silo `me`, holding claims at `gate`, when given.
    #[must_use]
    pub const fn new(me: KitPeer, gate: Option<SaveGate<B>>) -> Self {
        Self {
            directory: KitDirectory::new(me),
            gate,
            claimed: Vec::new(),
            overtaken: None,
            muted: false,
        }
    }
}

impl<B: Binding> Grain for HeldDirectory<B> {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for HeldDirectory<B> {}

impl<B, C> LocalHandle<Claim<Vec<u8>, KitPeer>, C> for HeldDirectory<B>
where
    B: Binding,
    C: LocalOnSilo<KitClaimsApi, Claim<Vec<u8>, KitPeer>>
        + LocalOnSilo<KitClaimsApi, Release<Vec<u8>>>,
{
    async fn handle(
        &mut self,
        claim: Claim<Vec<u8>, KitPeer>,
        cx: &mut C,
    ) -> Result<Result<(), Claimed<KitPeer>>, NoReply> {
        let Some(gate) = &mut self.gate else {
            return LocalHandle::handle(&mut self.directory, claim, cx).await;
        };
        let counter = counter_of(claim.interface, &claim.key);
        let again = counter.is_some_and(|counter| self.claimed.contains(&counter));
        self.claimed.extend(counter.filter(|_| !again));
        let waits = match counter {
            Some(CLAIMED | CONFLICTING | STALLED) => true,
            Some(HELD | UNANSWERED | REGAINED) => again,
            Some(_) | None => false,
        };
        if let Some(counter) = counter.filter(|_| waits) {
            let _test_gone = B::Channels::try_send(&gate.entered, counter);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        if counter == Some(STALLED) && !again {
            return Err(NoReply);
        }
        let overtaken = self.overtaken.take_if(|_| counter == Some(OVERTAKEN));
        let answer = LocalHandle::handle(&mut self.directory, claim, cx).await;
        if let Some(release) = overtaken {
            LocalHandle::handle(&mut self.directory, release, cx).await?;
        }
        self.muted |= waits && counter == Some(REGAINED);
        if waits && counter == Some(UNANSWERED) {
            return Err(NoReply);
        }
        answer
    }
}

impl<B, C> LocalHandle<Release<Vec<u8>>, C> for HeldDirectory<B>
where
    B: Binding,
    C: LocalOnSilo<KitClaimsApi, Release<Vec<u8>>>,
{
    async fn handle(&mut self, release: Release<Vec<u8>>, cx: &mut C) -> Result<(), NoReply> {
        let counter = counter_of(release.interface, &release.key);
        if let Some(gate) = &self.gate
            && counter == Some(OVERTAKEN)
        {
            self.overtaken = Some(release);
            let _test_gone = B::Channels::try_send(&gate.entered, OVERTAKEN);
            return Ok(());
        }
        self.muted &= counter != Some(REGAINED);
        LocalHandle::handle(&mut self.directory, release, cx).await
    }
}

impl<B, C> LocalQuery<Renew, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalQuery<Renew, C>,
{
    async fn query(&self, renew: Renew, cx: &mut C) -> Result<Result<Term, Superseded>, NoReply> {
        if self.muted {
            return Err(NoReply);
        }
        LocalQuery::query(&self.directory, renew, cx).await
    }
}

/// The counter whose encoded `key` this is, if `interface` is that of
/// counters.
fn counter_of(interface: Fingerprint, key: &[u8]) -> Option<u32> {
    (interface == Fingerprint::interface::<CounterApi>())
        .then(|| <u32 as KitWire>::read(key))
        .flatten()
}

impl<B, C> LocalHandle<Leave, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalHandle<Leave, C>,
{
    fn handle(&mut self, leave: Leave, cx: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        LocalHandle::handle(&mut self.directory, leave, cx)
    }
}

impl<B, C> LocalHandle<Locate<Vec<u8>, KitPeer>, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalHandle<Locate<Vec<u8>, KitPeer>, C>,
{
    async fn handle(
        &mut self,
        locate: Locate<Vec<u8>, KitPeer>,
        cx: &mut C,
    ) -> Result<Located<KitPeer>, NoReply> {
        if let Some(gate) = &mut self.gate
            && counter_of(locate.interface, &locate.key) == Some(LOOKED_UP)
        {
            let _test_gone = B::Channels::try_send(&gate.entered, LOOKED_UP);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        LocalHandle::handle(&mut self.directory, locate, cx).await
    }
}

impl<B, C> LocalQuery<Advertise<Vec<u8>>, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalQuery<Advertise<Vec<u8>>, C>,
{
    fn query(
        &self,
        advert: Advertise<Vec<u8>>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        LocalQuery::query(&self.directory, advert, cx)
    }
}

/// The gates of one silo of the suite's cluster: where its counters'
/// store holds saves, where its view of the directory holds claims, and
/// where its spawner holds tasks, each when given, and who else hears of the
/// messages it gives up, and where the store of its reminder grains holds
/// saves.
type MemberGates<B> = (
    Option<SaveGate<B>>,
    Option<SaveGate<B>>,
    Option<SpawnGate<B>>,
    Option<Ear<B>>,
    Option<SaveGate<B>>,
);

/// Where a [`HeldSpawner`] is told to hold the next task it is handed,
/// tells that it holds one, and is let go.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct SpawnGate<B: Binding> {
    /// Each value asks to hold the next task.
    pub holds: <B::Channels as Channels>::Receiver<()>,
    /// Told as a task is held.
    pub entered: <B::Channels as Channels>::Sender<()>,
    /// Lets one held task through per value.
    pub release: <B::Channels as Channels>::Receiver<()>,
}

/// The spawner of the suite's cluster silos: it starts each task it is
/// handed on the binding, holding the next one, without starting any
/// other meanwhile, each time its [`SpawnGate`] asks it to.
#[derive(teatro::LocalDispatch)]
pub struct HeldSpawner<B: Binding> {
    gate: Option<SpawnGate<B>>,
}

impl<B: Binding> fmt::Debug for HeldSpawner<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldSpawner")
            .field("gated", &self.gate.is_some())
            .finish()
    }
}

impl<B: Binding> HeldSpawner<B> {
    /// A spawner holding tasks at `gate`, when given.
    #[must_use]
    pub const fn new(gate: Option<SpawnGate<B>>) -> Self {
        Self { gate }
    }
}

impl<B: Binding> Grain for HeldSpawner<B> {
    type Interface = SpawnApi<LocalTask>;
    type Error = teatro_silo::Refused;
}

impl<B: Binding> Pinned for HeldSpawner<B> {}

impl<B, S> LocalHandle<teatro::system::Spawn<LocalTask>, Cx<S, SpawnApi<LocalTask>>>
    for HeldSpawner<B>
where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B>,
{
    async fn handle(
        &mut self,
        teatro::system::Spawn(task): teatro::system::Spawn<LocalTask>,
        cx: &mut Cx<S, SpawnApi<LocalTask>>,
    ) -> Result<(), teatro_silo::Refused> {
        if let Some(gate) = &mut self.gate
            && B::Channels::try_recv(&mut gate.holds).is_some()
        {
            let _test_gone = B::Channels::try_send(&gate.entered, ());
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        cx.silo()
            .binding()
            .offer_local(task)
            .await
            .map_err(|_task| teatro_silo::Refused)
    }
}

/// Where the reader of a frame tells its sender whether the silo took it,
/// or why not.
pub type KitReceipt<B> = <<B as Binding>::Channels as Channels>::Sender<Result<(), Declined>>;

/// A frame on its way to one silo of the suite's cluster.
pub type KitWired = Receive<Vec<u8>, KitPeer>;

/// Frames on their way to one silo of the suite's cluster, each with where
/// its reader tells whether the silo took it.
pub type KitFrames<B> = <<B as Binding>::Channels as Channels>::Sender<(KitWired, KitReceipt<B>)>;

/// Where a test decides whether a [`KitLink`] that holds a request frame
/// takes it: `true` takes it, and `false` or dropping the sender refuses it.
pub type KitDecision<B> = <<B as Binding>::Channels as Channels>::Sender<bool>;

/// Where a [`KitLink`] that holds requests tells, for each call or one-way
/// frame, where to decide whether it takes the frame.
pub type KitHold<B> = <<B as Binding>::Channels as Channels>::Sender<KitDecision<B>>;

/// A silo's links to its peers: each frame goes straight into the channel
/// its peer's reader task drains, and the link settles it once the reader
/// tells whether the peer took it.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct KitLink<B: Binding> {
    me: KitPeer,
    peers: Vec<(KitPeer, KitFrames<B>)>,
    hold: Option<KitHold<B>>,
    every: bool,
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
        Self {
            me,
            peers,
            hold: None,
            every: false,
        }
    }

    /// These links, holding each call and one-way frame until the test
    /// decides at `hold` whether they take it.
    #[must_use]
    pub fn holding(self, hold: KitHold<B>) -> Self {
        Self {
            hold: Some(hold),
            ..self
        }
    }

    /// These links, holding each call and one-way frame until the test
    /// decides at `hold` whether they take it, and when `every`, every
    /// other frame too, replies included, as a test that cuts the silo off
    /// at some point does.
    #[must_use]
    pub fn severing(self, hold: KitHold<B>, every: bool) -> Self {
        Self {
            hold: Some(hold),
            every,
            ..self
        }
    }

    /// Send `frame` from `from` down `wire`, and return where its reader
    /// tells whether the peer took it, and the frame to settle.
    fn transmit(
        from: KitPeer,
        wire: Option<&KitFrames<B>>,
        frame: Frame<Vec<u8>, KitPeer>,
    ) -> Result<(KitAnswer<B>, KitFrame), Refused> {
        let wire = wire.ok_or(Refused)?;
        let (receipt, answer) = B::Channels::channel(Capacity::ONE);
        let kept = frame.clone();
        B::Channels::try_send(wire, (Receive { from, frame }, receipt)).map_err(|_| Refused)?;
        Ok((answer, kept))
    }
}

/// A frame between the suite's silos.
type KitFrame = Frame<Vec<u8>, KitPeer>;

/// Where a [`KitLink`] hears whether the peer took a frame, or why not.
type KitAnswer<B> = <<B as Binding>::Channels as Channels>::Receiver<Result<(), Declined>>;

/// How a frame fared, as its reader answered on `answer`.
async fn kit_fate<B: Binding>(mut answer: KitAnswer<B>) -> Fate {
    match B::Channels::recv(&mut answer).await {
        Some(Ok(())) => Fate::Arrived,
        Some(Err(Declined::Busy)) => Fate::Declined,
        Some(Err(Declined::Full)) => Fate::Full,
        Some(Err(Declined::Fenced(lapse_in))) => Fate::Fenced(lapse_in),
        Some(Err(Declined::Unknown)) | None => Fate::Unknown,
    }
}

duplicate! {
    [
        handle_trait spawn_trait offer_method settle_method maybe_send shared_bounds;
        [LocalHandle] [SpawnLocal] [offer_local] [settle_local] [] [];
        [Handle] [teatro_silo::Spawn] [offer] [settle] [+ Send] [
            S: Sync,
            B: Sync,
            B::Channels: SendChannels,
            B::Sleep: Send,
            KitFrames<B>: Send + Sync,
            KitHold<B>: Send + Sync,
            KitAnswer<B>: Send,
            <B::Channels as Channels>::Receiver<bool>: Send,
            Envelope<teatro::system::IngressApi<Vec<u8>, KitPeer>, S>: Send,
            Mailbox<teatro::system::IngressApi<Vec<u8>, KitPeer>, S>: Send,
            ReplySender<S>: Send,
            ReplyReceiver<S>: Send,
            Mailbox<CallsApi<S>, S>: Send,
            Envelope<CallsApi<S>, S>: Send,
            Mailbox<LinkApi<Vec<u8>, KitPeer>, S>: Send,
            Envelope<LinkApi<Vec<u8>, KitPeer>, S>: Send,
        ];
    ]
    impl<B, S> handle_trait<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>> for KitLink<B>
    where
        B: Binding + spawn_trait,
        S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Transmit(frame): Transmit<Vec<u8>, KitPeer>,
            cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
        ) -> impl Future<Output = Result<Result<(), Refused>, Infallible>> maybe_send {
            let silo = cx.silo();
            let to = *cx.id().key();
            let from = self.me;
            let wire = self
                .peers
                .iter()
                .find(|(peer, _)| *peer == to)
                .map(|(_, wire)| wire.clone());
            let held = self
                .hold
                .as_ref()
                .filter(|_| self.every || matches!(frame.header.kind, Kind::Call(_) | Kind::Send))
                .map(|hold| {
                    let (decide, decided) = B::Channels::channel(Capacity::ONE);
                    let _test_gone = B::Channels::try_send(hold, decide);
                    decided
                });
            async move {
                if let Some(mut decided) = held
                    && B::Channels::recv(&mut decided).await != Some(true)
                {
                    return Ok(Err(Refused));
                }
                let (answer, kept) = match Self::transmit(from, wire.as_ref(), frame) {
                    Ok(sent) => sent,
                    Err(refused) => return Ok(Err(refused)),
                };
                let started = silo.binding().now();
                let settled = Box::pin(async move {
                    let fate = kit_fate::<B>(answer).await;
                    let elapsed = silo.binding().now().saturating_sub(started);
                    Client::new(silo).settle_method(to, kept, fate, elapsed).await;
                });
                let settling = silo.binding().offer_method(settled).await;
                Ok(settling.map_err(|_task| Refused))
            }
        }
    }
}

/// A call or one-way frame [`WideLink`] holds.
struct Held<B: Binding> {
    /// The encoded key of the frame's grain.
    key: Vec<u8>,
    /// The encoded message.
    payload: Vec<u8>,
    /// Where the test decides whether the link takes the frame.
    decide: KitDecision<B>,
}

/// A [`KitLink`] that holds any number of calls and one-way frames at once,
/// each until the test decides whether it takes it.
#[derive(teatro::LocalDispatch)]
#[dispatch(reads)]
struct WideLink<B: Binding> {
    link: KitLink<B>,
    hold: <B::Channels as Channels>::Sender<Held<B>>,
}

impl<B: Binding> Grain for WideLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for WideLink<B> {}

impl<B, S> LocalQuery<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>> for WideLink<B>
where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
{
    async fn query(
        &self,
        Transmit(frame): Transmit<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<Result<(), Refused>, Infallible> {
        if matches!(frame.header.kind, Kind::Call(_) | Kind::Send) {
            let (decide, mut decided) = B::Channels::channel(Capacity::ONE);
            let held = Held {
                key: frame.key.clone(),
                payload: frame.payload.clone(),
                decide,
            };
            let _test_gone = B::Channels::try_send(&self.hold, held);
            if B::Channels::recv(&mut decided).await != Some(true) {
                return Ok(Err(Refused));
            }
        }
        let mut link = KitLink::<B>::new(self.link.me, self.link.peers.clone());
        LocalHandle::handle(&mut link, Transmit(frame), cx).await
    }
}

/// A [`KitLink`] that passes each one-way frame on to its peer and then fails
/// its turn, so that its silo never hears whether it took the frame.
#[derive(teatro::LocalDispatch)]
struct FailingLink<B: Binding> {
    link: KitLink<B>,
    /// Told of each one-way frame the link is handed.
    seen: <B::Channels as Channels>::Sender<()>,
}

impl<B: Binding> Grain for FailingLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for FailingLink<B> {}

impl<B, S> LocalHandle<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>>
    for FailingLink<B>
where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
{
    async fn handle(
        &mut self,
        Transmit(frame): Transmit<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<Result<(), Refused>, NoReply> {
        let one_way = frame.header.kind == Kind::Send;
        if one_way {
            let _test_gone = B::Channels::try_send(&self.seen, ());
        }
        match LocalHandle::handle(&mut self.link, Transmit(frame), cx).await {
            Ok(Ok(())) if one_way => Err(NoReply),
            Ok(answer) => Ok(answer),
        }
    }
}

/// How the links of a silo treat the frames that a test follows.
enum Holding<B: Binding> {
    /// One at a time, as [`KitLink::severing`] says.
    InTurn(KitHold<B>, bool),
    /// Any number at once, as [`WideLink`] does.
    Abreast(<B::Channels as Channels>::Sender<Held<B>>),
    /// Passed on at once, as [`FailingLink`] does.
    Failing(<B::Channels as Channels>::Sender<()>),
}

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
    third: Option<KitFrames<B>>,
}

/// How the suite's silos join their cluster.
struct Joint<'a, B: Binding> {
    wires: &'a Wires<B>,
    seed: teatro_silo::Seed,
    config: ClusterConfig,
    tuning: Tuning,
    /// How the silo's links hold its frames, when they do.
    hold: Option<Holding<B>>,
}

/// Capacities and settings of the suite's cluster silos.
#[derive(Debug, Clone, Copy)]
struct Tuning {
    /// The silos' response timeout.
    response_timeout: Duration,
    /// The counters' capacities, and the spawner's.
    tight: Tight,
    /// How many deferred turns of a counter trigger a save.
    defer_turns: Capacity,
    /// How long the first deferred turn of a counter waits for its save.
    defer_for: Option<Duration>,
    /// Where the grains of [`Ticks`] live.
    ticks: TickLayout,
    /// How many times a topic item is offered.
    delivery_attempts: Capacity,
    /// How many subscribers a task delivers a topic item to, and how long
    /// the topic grains wait for the spawner to take one.
    deliveries: (Capacity, Duration),
    /// Whether each silo keeps the counters' saved state, and the tables of
    /// their reminder grains, in stores of its own, rather than all silos
    /// sharing them.
    per_silo_stores: bool,
    /// The mailbox of the silos' views of the directory.
    directory: Capacity,
    /// Each link's mailbox.
    links: Capacity,
    /// Each reminder grain's mailbox.
    reminders: Capacity,
    /// How many times a one-shot timer's firing is delivered.
    firing_attempts: Capacity,
    /// How long a reminder grain waits to hear what became of a firing.
    ack_wait: Duration,
    /// How often each silo looks through the reminder grains' store.
    scan: Option<Duration>,
    /// The silo of an [older version](Version::Older), if any.
    older: Option<KitPeer>,
    /// How many grains each silo's clock wakes.
    clock: Capacity,
    /// Whether the counters' hosts claim them before asking the directory.
    prefer_local: bool,
    /// How long a silo trusts where it was told a counter lives, when not
    /// as long as [`HostConfig`]'s default.
    short_location_ttl: Option<Duration>,
}

impl Tuning {
    /// Everything unbounded, no deferred turn, and every tick grain on every
    /// silo.
    const LOOSE: Self = Self {
        response_timeout: RESPONSE_TIMEOUT,
        tight: Tight::LOOSE,
        defer_turns: Capacity::Unbounded,
        defer_for: None,
        ticks: TickLayout::Everywhere,
        delivery_attempts: Capacity::from_const(10),
        deliveries: (Capacity::from_const(16), Duration::from_secs(30)),
        per_silo_stores: false,
        directory: Capacity::Unbounded,
        links: Capacity::Unbounded,
        clock: Capacity::Unbounded,
        prefer_local: true,
        reminders: Capacity::Unbounded,
        firing_attempts: Capacity::Unbounded,
        ack_wait: Duration::from_secs(90),
        scan: None,
        older: None,
        short_location_ttl: None,
    };

    /// The settings of each silo's clock, which tells a grain again five
    /// timer periods after a message telling it was given up.
    fn clock_config(&self) -> ClockConfig {
        ClockConfig::builder()
            .entries(self.clock)
            .retry(TIMER_PERIOD * 5)
            .build()
    }

    /// The settings of the host of a silo's view of the directory.
    fn views(&self) -> HostConfig {
        HostConfig::builder().mailbox(self.directory).build()
    }

    /// The settings of the host of a silo's counters, which retire after
    /// `idle`.
    fn counters(&self, idle: Option<Duration>) -> HostConfig {
        let mut counters = HostConfig::builder()
            .idle(idle)
            .mailbox(self.tight.mailbox)
            .activator(self.tight.activator)
            .defer_turns(self.defer_turns)
            .defer_for(self.defer_for)
            .prefer_local(self.prefer_local)
            .build();
        if let Some(ttl) = self.short_location_ttl {
            counters.location_ttl = Some(ttl);
        }
        counters
    }

    /// The settings of a silo tuned so: its response timeout, and
    /// short waits between attempts to deliver a topic item.
    fn silo(&self) -> SiloConfig {
        SiloConfig::builder()
            .response_timeout(self.response_timeout)
            .delivery_attempts(self.delivery_attempts)
            .deliveries_per_task(self.deliveries.0)
            .spawn_timeout(Some(self.deliveries.1))
            .delivery_retry_every(Duration::from_millis(10))
            .delivery_retry_max(Duration::from_millis(40))
            .delivery_retry_jitter(false)
            .build()
    }
}

/// What a silo's link reader does with a frame, as its test plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mishap {
    /// The frame never reaches the silo, and its sender never hears of it.
    Lose,
    /// The silo declines the frame, as one whose grain had no room for it.
    Refuse,
    /// The silo's reader takes the frame, and the silo never sees it.
    Keep,
    /// The silo takes the frame, and its sender never hears of it.
    Mute,
}

/// Tell the sender of a frame, unless its test keeps that from it, how the
/// silo took it.
fn tell_sender<B: Binding>(receipt: Option<KitReceipt<B>>, taken: Result<(), Declined>) {
    if let Some(receipt) = receipt {
        let _sender_gone = B::Channels::try_send(&receipt, taken);
    }
}

/// How a test steers the calls and one-way requests of one interface that a
/// silo reads: each one is told to the test on `seen`, and meets the next
/// mishap planned on `plans`, if there is one.
struct Steer<B: Binding> {
    interface: Fingerprint,
    /// Whether it steers one-way requests whose outcome nobody hears, too.
    unfollowed: bool,
    plans: <B::Channels as Channels>::Receiver<Mishap>,
    seen: <B::Channels as Channels>::Sender<Kind>,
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
        (saves, claiming, spawns, ear, tables): MemberGates<B>,
    ) -> (&'static Self, Boot<Self>) {
        let Joint {
            wires,
            seed,
            config: ref cluster,
            tuning,
            ref hold,
        } = *joint;
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let own_counter_store =
            |boot: &mut Boot<Self>| local::pin_all(boot, config(), HeldStore::<B>::new(saves));
        let counter_store = if tuning.per_silo_stores {
            own_counter_store(&mut boot)
        } else {
            shared_or(shared.map(|other| &other.counter_store), || {
                own_counter_store(&mut boot)
            })
        };
        let meter_store = shared_or(shared.map(|other| &other.meter_store), || {
            local::pin_all(&mut boot, config(), KitStore::<Meter>::default())
        });
        let claims = shared_or(shared.map(|other| &other.claims), || {
            local::pin_all(&mut boot, config(), KitClaims::new(cluster.renew_every))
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
        let tick_hosts = TickHosts::laid_out(&mut boot, me, tuning.ticks);
        let mut peers = alloc::vec![(LEFT, wires.left.clone()), (RIGHT, wires.right.clone())];
        peers.extend(wires.third.clone().map(|third| (THIRD, third)));
        let link = KitLink::<B>::new(me, peers);
        let links = Self::links(&mut boot, link, hold.as_ref(), tuning.links);
        let views = tuning.views();
        let directory = local::pin_all(&mut boot, views, HeldDirectory::<B>::new(me, claiming));
        let view = shared_or(Some(&directory), Host::nothing);
        let counters = tuning.counters(idle);
        let counters = match role {
            Role::Host => local::host_virtual::<Counter, _>(&mut boot, counters),
            Role::Remote => local::host_remote::<CounterApi, _>(&mut boot, counters),
        };
        let (lending, keepers) = Self::lent(&mut boot, role);
        let joining = Joining {
            me,
            codec: KitCodec(if tuning.older == Some(me) {
                Version::Older
            } else {
                Version::Current
            }),
            seed: seed.child(u64::from(me)),
            config: cluster.clone(),
            links,
            directory,
        };
        let network = local::network(&mut boot, joining);
        let silo: &'static Self = Box::leak(Box::new(Self {
            binding,
            config: tuning.silo(),
            spawner: local::pin_all(
                &mut boot,
                HostConfig::builder().mailbox(tuning.tight.spawner).build(),
                HeldSpawner::<B>::new(spawns),
            ),
            counters,
            counter_store,
            counter_timers: Self::timers(&mut boot, tuning, shared, tables),
            clock: local::clock(&mut boot, tuning.clock_config()),
            workers: local::host_stateless::<Reader, _>(&mut boot, config()),
            buses: local::pin(&mut boot, config(), [(BUS, Bus)]),
            tallies: local::pin_all(&mut boot, config(), Tallies::default()),
            echoes: local::pin_all(&mut boot, config(), Echo),
            pool: local::pool::<Member, _>(&mut boot, pool_config(), [POOL]),
            flaky_pool: local::pool::<Flaky, _>(&mut boot, pool_config(), [POOL]),
            meters: local::host_virtual::<Meter, _>(&mut boot, config()),
            lending,
            keepers,
            meter_store,
            gauges: local::host_virtual::<Gauge, _>(&mut boot, config()),
            gauge_store: local::pin_all(&mut boot, config(), KitStore::<Gauge>::default()),
            nobody: Host::nothing(),
            claims,
            view,
            ticks: tick_hosts.ticks,
            tick_streams: tick_hosts.tick_streams,
            tick_store,
            tick_fanout: tick_hosts.tick_fanout,
            tick_counters: tick_hosts.tick_counters,
            tick_counter_store,
            network: Some(network),
            lost: Some(lost::<B>),
            ear,
        }));
        (silo, boot)
    }

    /// The pool and the pinned grain other silos reach: hosted here as
    /// `role` says, or reached on another silo.
    /// The counters' timers: their reminder grains keep their tables in the
    /// store of `shared` when given, or in one that holds their saves at
    /// `tables`, those of firings deferred until they retire, unless `tuning`
    /// keeps stores per silo.
    fn timers(
        boot: &mut Boot<Self>,
        tuning: Tuning,
        shared: Option<&'static Self>,
        tables: Option<SaveGate<B>>,
    ) -> TimerHosts<CounterApi, Self> {
        let mut config = kit_timers(
            tuning.reminders,
            tuning.firing_attempts,
            tuning.ack_wait,
            tuning.scan,
        );
        if tuning.per_silo_stores {
            return local::host_timers(boot, config, MemoryStores);
        }
        if tables.is_some() {
            config.reminders.defer_for = Some(RESPONSE_TIMEOUT * 100);
        }
        let mut timers = local::host_timers(boot, config, LastingStores);
        if let Some(gate) = tables {
            let held = HeldTables {
                store: MemoryStore::default(),
                gate: Some(gate),
            };
            timers.reminders.store = local::pin_all(boot, HostConfig::default(), held);
        }
        if let Some(store) = shared.and_then(|other| other.counter_timers.reminders.store.share()) {
            timers.reminders.store = store;
        }
        timers
    }

    fn lent(boot: &mut Boot<Self>, role: Role) -> (Host<LendingApi, Self>, Host<KeeperApi, Self>) {
        let config = HostConfig::default;
        match role {
            Role::Host => (
                local::pool::<Lender, _>(boot, pool_config(), [POOL]),
                local::pin(boot, config(), [(KEPT, Keeper(KEPT))]),
            ),
            Role::Remote => (
                local::host_remote::<LendingApi, _>(boot, config()),
                local::host_remote::<KeeperApi, _>(boot, config()),
            ),
        }
    }

    /// The silo's links, treating its frames as `hold` says, when given.
    fn links(
        boot: &mut Boot<Self>,
        link: KitLink<B>,
        hold: Option<&Holding<B>>,
        mailbox: Capacity,
    ) -> Host<LinkApi<Vec<u8>, KitPeer>, Self> {
        let config = HostConfig::builder().mailbox(mailbox).build();
        match hold {
            Some(Holding::InTurn(hold, every)) => {
                local::pin_all(boot, config, link.severing(hold.clone(), *every))
            }
            Some(Holding::Abreast(hold)) => {
                let hold = hold.clone();
                local::pin_all(boot, config, WideLink { link, hold })
            }
            Some(Holding::Failing(seen)) => {
                let seen = seen.clone();
                local::pin_all(boot, config, FailingLink { link, seen })
            }
            None => local::pin_all(boot, config, link),
        }
    }

    /// Deliver every frame arriving on `frames` to `silo`, each in a task
    /// of its own that tells the frame's sender whether the silo took it,
    /// unless `steer` plans a mishap for it.
    fn read(silo: &'static Self, mut frames: KitInbox<B>, mut steer: Option<Steer<B>>) {
        let reading: LocalTask = Box::pin(async move {
            while let Some((Receive { from, frame }, receipt)) =
                B::Channels::recv(&mut frames).await
            {
                let steered = steer.as_mut().filter(|steer| {
                    let followed = matches!(frame.header.kind, Kind::Call(_))
                        || (frame.header.kind == Kind::Send
                            && (steer.unfollowed || frame.continuation.is_some()));
                    steer.interface == frame.header.interface && followed
                });
                let mut receipt = Some(receipt);
                if let Some(steer) = steered {
                    let _test_gone = B::Channels::try_send(&steer.seen, frame.header.kind);
                    match B::Channels::try_recv(&mut steer.plans) {
                        Some(Mishap::Lose) => continue,
                        Some(Mishap::Refuse) => {
                            tell_sender::<B>(receipt, Err(Declined::Busy));
                            continue;
                        }
                        Some(Mishap::Keep) => {
                            tell_sender::<B>(receipt, Ok(()));
                            continue;
                        }
                        Some(Mishap::Mute) => receipt = None,
                        None => {}
                    }
                }
                let taking: LocalTask = Box::pin(async move {
                    let taken = Client::new(silo).receive_local(from, frame).await;
                    tell_sender::<B>(receipt, taken);
                });
                let _executor_gone = silo.binding().offer_local(taking).await;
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

/// The counter that counts the frames the suite's silos dropped for
/// failing to decode them.
pub const UNDECODABLE: u32 = 98;

/// The counter that counts the frames the suite's silos dropped for being
/// of an interface they do not serve to other silos.
pub const UNSERVED: u32 = 97;

/// The counter that counts the frames the suite's silos dropped because
/// the silo holding their grain never received them.
pub const NEVER_RECEIVED: u32 = 96;

/// The counter that counts the frames the suite's silos dropped because
/// their grain had no room for them until their deadline.
pub const REFUSED: u32 = 95;

/// The tally of each silo that counts the messages it gave up because the
/// silo holding their grain was fenced and nobody took the grain over in
/// time: a fenced silo itself counts them, so a [`Tallies`] grain keeps
/// them rather than a counter.
pub const FENCED: u32 = 94;

/// The tally of each silo that counts the messages it gave up because no
/// silo hosted their grain for a drain in time, kept as [`FENCED`] is.
pub const LOST_TO_DRAIN: u32 = 93;

/// Count every frame dropped for having been forwarded too often in counter
/// [`LOST`], for failing to decode in [`UNDECODABLE`], for an interface the
/// silo does not serve in [`UNSERVED`], for never reaching the silo
/// holding its grain in [`NEVER_RECEIVED`], and for finding no room in its
/// grain in [`REFUSED`]; tally every message given up for a fence in
/// [`FENCED`], and for a drain in [`LOST_TO_DRAIN`].
fn lost<B: Binding + SpawnLocal>(silo: &'static Kit<B>, undeliverable: &Undeliverable<KitPeer>) {
    let tally = match undeliverable.loss {
        Loss::Forwarded => LOST,
        Loss::Undecodable => UNDECODABLE,
        Loss::Unserved => UNSERVED,
        Loss::Lost => NEVER_RECEIVED,
        Loss::Refused => REFUSED,
        Loss::Unreachable | Loss::Held => return,
        Loss::Fenced => return tallied(silo, FENCED),
        Loss::Drained => return tallied(silo, LOST_TO_DRAIN),
    };
    let counted: LocalTask = Box::pin(async move {
        let _uncounted = Client::new(silo)
            .post_local(&GrainId::<CounterApi>::new(tally), Add(1))
            .await;
    });
    let _refused = silo.binding().spawn_local(counted);
}

/// Count one more in `tally` of `silo`.
fn tallied<B: Binding + SpawnLocal>(silo: &'static Kit<B>, tally: u32) {
    let tallied: LocalTask = Box::pin(async move {
        let _uncounted = Client::new(silo)
            .post_local(&GrainId::<TallyApi>::new(tally), Bump)
            .await;
    });
    let _refused = silo.binding().spawn_local(tallied);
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
    tuned_cluster::<H>(
        binding,
        (left, right),
        idle,
        config,
        Tuning::LOOSE,
        None,
        None,
    )
}

/// [`draining_cluster`], each counter's mailbox holding `mailbox` requests.
fn tight_cluster<H: Harness>(
    binding: H::Binding,
    left: Role,
    right: Role,
    idle: Option<Duration>,
    config: ClusterConfig,
    mailbox: Capacity,
) -> Pair<H::Binding> {
    let tuning = Tuning {
        tight: Tight {
            mailbox,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    tuned_cluster::<H>(binding, (left, right), idle, config, tuning, None, None)
}

/// [`draining_cluster`], with the silos tuned as `tuning` says, the
/// counters' store holding saves at `saves`, and the links of [`LEFT`]
/// holding its calls at `hold`, when given.
fn tuned_cluster<H: Harness>(
    binding: H::Binding,
    roles: (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    saves: Option<SaveGate<H::Binding>>,
    hold: Option<KitHold<H::Binding>>,
) -> Pair<H::Binding> {
    let gates = (saves, (hold, None), None, None, None);
    steered_cluster::<H>(binding, roles, idle, config, tuning, gates)
}

/// The gates of [`steered_cluster`]: where the counters' store holds saves,
/// where the links of [`LEFT`] hold its calls and one-way frames, then
/// where those of [`RIGHT`] hold every frame, how [`RIGHT`] reads the
/// frames from [`LEFT`], where the directory of [`RIGHT`] holds claims, and
/// where the spawner of [`RIGHT`] holds tasks, each when given.
type Gates<B, L = KitHold<B>> = (
    Option<SaveGate<B>>,
    (Option<L>, Option<L>),
    Option<Steer<B>>,
    Option<SaveGate<B>>,
    Option<SpawnGate<B>>,
);

/// [`tuned_cluster`], [`RIGHT`] also reading the frames from [`LEFT`] as the
/// steer of `gates` says, when given.
fn steered_cluster<H: Harness>(
    binding: H::Binding,
    roles: (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    gates: Gates<H::Binding>,
) -> Pair<H::Binding> {
    wired_cluster::<H>(
        binding,
        roles,
        idle,
        config,
        tuning,
        gates,
        (None, None, |_| {}),
    )
    .0
}

/// What comes with a [`wired_cluster`]: the wires to [`THIRD`], who else
/// hears of what [`RIGHT`] gives up, and what else is registered with it.
type Beside<B, P> = (Option<KitFrames<B>>, Option<Ear<B>>, P);

/// [`steered_cluster`], its silos also reaching [`THIRD`] through `third`,
/// when given, `ear` hearing of what [`RIGHT`] gives up, `prepare`
/// registering what else runs with it, and the
/// wires another silo reaches them through.
fn wired_cluster<H: Harness>(
    binding: H::Binding,
    (left, right): (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    (saves, (hold, right_hold), steer, claims, spawns): Gates<H::Binding>,
    joining: Beside<H::Binding, impl FnOnce(&mut Boot<Kit<H::Binding>>)>,
) -> (Pair<H::Binding>, Wires<H::Binding>) {
    let holds = (
        hold.map(|hold| Holding::InTurn(hold, false)),
        right_hold.map(|hold| Holding::InTurn(hold, true)),
    );
    let gates = (saves, holds, steer, claims, spawns);
    linked_cluster::<H>(binding, (left, right), idle, config, tuning, gates, joining)
}

/// [`wired_cluster`], the links of its silos holding frames as `gates` says.
fn linked_cluster<H: Harness>(
    binding: H::Binding,
    (left, right): (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    (saves, (hold, right_hold), steer, claims, spawns): Gates<H::Binding, Holding<H::Binding>>,
    (third, ear, prepare): Beside<H::Binding, impl FnOnce(&mut Boot<Kit<H::Binding>>)>,
) -> (Pair<H::Binding>, Wires<H::Binding>) {
    let (to_left, left_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third,
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config,
        tuning,
        hold,
    };
    let (l, left_boot) = Kit::member(
        binding.clone(),
        LEFT,
        left,
        idle,
        None,
        &joint,
        (saves, None, None, None, None),
    );
    let joint = Joint {
        hold: right_hold,
        ..joint
    };
    let gates = (None, claims, spawns, ear, None);
    let (r, mut right_boot) = Kit::member(binding, RIGHT, right, idle, Some(l), &joint, gates);
    prepare(&mut right_boot);
    assert!(
        left_boot.start(l).is_ok(),
        "the binding refused a suite grain"
    );
    let started = right_boot.start(r);
    assert!(started.is_ok(), "the binding refused a suite grain");
    let Ok(running) = started else {
        unreachable!("asserted above");
    };
    Kit::read(l, left_frames, None);
    Kit::read(r, right_frames, steer);
    ((l, r, running), wires)
}

/// The silo [`LEFT`] of a cluster it did not join yet.
struct Late<B: Binding> {
    silo: &'static Kit<B>,
    boot: Boot<Kit<B>>,
    frames: KitInbox<B>,
}

impl<B: Binding + SpawnLocal + Clone> Late<B> {
    /// Have it join.
    fn join(self) -> Client<Kit<B>> {
        assert!(
            self.boot.start(self.silo).is_ok(),
            "the binding refused a suite grain"
        );
        Kit::read(self.silo, self.frames, None);
        Client::new(self.silo)
    }
}

/// What [`lone_silo`] gives.
type Lone<B> = (Client<Kit<B>>, Running<Kit<B>>, Late<B>);

/// A cluster whose only silo is [`RIGHT`], the handle that drains it, and the
/// silo that may join it later, sharing the stores of [`RIGHT`] unless
/// `per_silo_stores`.
fn lone_silo<H: Harness>(
    binding: H::Binding,
    per_silo_stores: bool,
    config: ClusterConfig,
) -> Lone<H::Binding> {
    let tuning = Tuning {
        per_silo_stores,
        ..Tuning::LOOSE
    };
    gated_lone_silo::<H>(
        binding,
        tuning,
        config,
        (None, None, None, None, None),
        None,
    )
}

/// [`lone_silo`], its silos tuned as `tuning` says, and [`RIGHT`] held up and
/// heard as `gates` says, reading the frames sent to it as `steer` does, when
/// given.
fn gated_lone_silo<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    config: ClusterConfig,
    gates: MemberGates<H::Binding>,
    steer: Option<Steer<H::Binding>>,
) -> Lone<H::Binding> {
    let (to_left, frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third: None,
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config,
        tuning,
        hold: None,
    };
    let host = Role::Host;
    let (right, right_boot) = Kit::member(binding.clone(), RIGHT, host, None, None, &joint, gates);
    let ungated = (None, None, None, None, None);
    let (silo, boot) = Kit::member(binding, LEFT, host, None, Some(right), &joint, ungated);
    let started = right_boot.start(right);
    assert!(started.is_ok(), "the binding refused a suite grain");
    let Ok(running) = started else {
        unreachable!("asserted above");
    };
    Kit::read(right, right_frames, steer);
    let late = Late { silo, boot, frames };
    (Client::new(right), running, late)
}

/// Silos with `response_timeout` join their cluster as `config` says, and
/// one reaches a grain on the other. What the settings they start with cost
/// is told to subscribers.
pub async fn silos_join_with<H: Harness>(
    binding: H::Binding,
    response_timeout: Duration,
    config: ClusterConfig,
) {
    let tuning = Tuning {
        response_timeout,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(count(Client::new(right), 1).await, Ok(0));
}

/// The counter whose messages take the places to [`RIGHT`], which hosts it.
const TO_RIGHT: u32 = 301;

/// The counter whose messages take the places to [`LEFT`], once it claimed
/// it.
const TO_LEFT: u32 = 302;

/// The counter whose messages take the places to [`GONE`], once it claimed
/// it.
const TO_GONE: u32 = 303;

/// The places among the requests on their way from one silo of a
/// [`laned_cluster`] to each of its peers, taken by real one-way messages:
/// the silo's links hold every request, so that a message has a place when
/// its frame reached its link, and has none while its frame does not.
struct Lanes<B: Binding> {
    binding: B,
    /// The silo whose links hold its requests.
    from: Client<Kit<B>>,
    holding: <B::Channels as Channels>::Receiver<Held<B>>,
    /// The frames held that the test did not ask for yet.
    others: Vec<Held<B>>,
}

/// [`draining_cluster`], none of its grains retiring, the links of
/// [`RIGHT`] when `from_right`, and of [`LEFT`] when not, holding each
/// request until the test decides, and the lanes of that silo.
fn laned_cluster<H: Harness>(
    binding: H::Binding,
    from_right: bool,
    config: ClusterConfig,
) -> (Pair<H::Binding>, Lanes<H::Binding>) {
    let (hold, holding) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let hold = Some(Holding::Abreast(hold));
    let holds = if from_right {
        (None, hold)
    } else {
        (hold, None)
    };
    let pair = linked_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        config,
        Tuning::LOOSE,
        (None, holds, None, None, None),
        (None, None, |_| {}),
    )
    .0;
    let from = Client::new(if from_right { pair.1 } else { pair.0 });
    let lanes = Lanes {
        binding,
        from,
        holding,
        others: Vec::new(),
    };
    (pair, lanes)
}

impl<B: Binding + SpawnLocal> Lanes<B> {
    /// Wait until the frame of a request to counter `key` reached its link:
    /// where the test decides whether the link takes it.
    async fn reached(&mut self, key: u32) -> KitDecision<B> {
        let key = counter_key(key);
        if let Some(at) = self.others.iter().position(|held| held.key == key) {
            return self.others.remove(at).decide;
        }
        loop {
            let held = B::Channels::recv(&mut self.holding).await;
            let Some(held) = held else {
                unreachable!("the silo outlives the scenario");
            };
            if held.key == key {
                return held.decide;
            }
            self.others.push(held);
        }
    }

    /// Have the link take the next request to counter `key`.
    async fn let_through(&mut self, key: u32) {
        let taken = B::Channels::try_send(&self.reached(key).await, true);
        assert!(taken.is_ok(), "the link stopped holding the request");
    }

    /// How many requests to counter `key` reached their link and wait for
    /// the test to decide.
    fn undecided(&mut self, key: u32) -> usize {
        while let Some(held) = B::Channels::try_recv(&mut self.holding) {
            self.others.push(held);
        }
        let key = counter_key(key);
        self.others.iter().filter(|held| held.key == key).count()
    }

    /// Send counter `key` a one-way message, whose sender stops waiting
    /// after `patience` or once the frame reached its link. The message
    /// keeps its place until the value returned is dropped, when the link
    /// refuses it and nobody is left to send it again; `None` when it got
    /// no place.
    async fn board(&mut self, key: u32, patience: Duration) -> Option<KitDecision<B>> {
        let timeout = self.binding.sleep(patience);
        let grain = GrainId::<CounterApi>::new(key);
        let posting = self.from.post_local(&grain, Add(1));
        let boarding = pin!(async {
            match select(pin!(self.reached(key)), pin!(posting)).await {
                Either::Left((held, _)) => Some(held),
                Either::Right(_) => None,
            }
        });
        match select(boarding, pin!(timeout)).await {
            Either::Left((held, _)) => held,
            Either::Right(((), _)) => None,
        }
    }

    /// Whether exactly one more request finds a place on its way to
    /// [`RIGHT`], once the places come back.
    async fn one_left(&mut self) -> bool {
        let first = self.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
        first.is_some() && self.board(TO_RIGHT, NO_PLACE).await.is_none()
    }

    /// Whether two requests at once find a place on their way to [`RIGHT`],
    /// once the places come back.
    async fn two_left(&mut self) -> bool {
        let first = self.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
        let second = self.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
        first.is_some() && second.is_some()
    }
}

/// How long a message waits for a place before a scenario holds that there
/// is none for it.
const NO_PLACE: Duration = Duration::from_millis(50);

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

/// What `work` gives, or `None` when it does not end within `most`.
async fn ended_within<B: Binding, F: Future>(
    binding: &B,
    most: Duration,
    work: F,
) -> Option<F::Output> {
    match select(pin!(work), pin!(binding.sleep(most))).await {
        Either::Left((output, _)) => Some(output),
        Either::Right(_) => None,
    }
}

/// Wait until the directory knows a silo that may host counters, and their
/// reminder grains.
async fn advertised<B: Binding + SpawnLocal>(binding: &B, client: Client<Kit<B>>) {
    for interface in [
        Fingerprint::interface::<CounterApi>(),
        Fingerprint::interface::<CounterReminders>(),
    ] {
        let found = eventually(binding, || hosted(client, interface, 0));
        assert!(found.await, "no silo advertised counters");
    }
}

/// Whether the directory knows a silo that may host the grain `key` of
/// `interface`.
async fn hosted<B: Binding>(client: Client<Kit<B>>, interface: Fingerprint, key: u32) -> bool {
    let locate = Locate::new(interface, 1, counter_key(key));
    matches!(directory(client, locate).await, Ok(Located::At(_)))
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
    assert_eq!(
        ask::<_, CounterApi, _>(left, 4, Fail).await,
        Err(CallError::NoReply)
    );
    assert!(binding.now().saturating_sub(asked) < RESPONSE_TIMEOUT);
}

/// Silos that draw the same correlation ids, as every silo does, counting
/// up from 0, still answer each other's calls made at once: an id only
/// needs to be unique among the calls its caller awaits.
pub async fn silos_drawing_the_same_call_ids_answer_each_other<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Add(1)).await, Ok(1));
    let crossed = join(
        ask::<_, CounterApi, _>(right, 21, Add(2)),
        ask::<_, CounterApi, _>(left, 22, Add(3)),
    )
    .await;
    assert_eq!(crossed, (Ok(3), Ok(4)));
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Activations).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Activations).await, Ok(1));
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
    drain_fully(&running).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Add(1)).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Activations).await, Ok(2));
}

/// [`draining_cluster`] of two hosts, each silo keeping the counters' saved
/// state in a store of its own rather than sharing one.
fn per_silo_cluster<H: Harness>(binding: H::Binding, idle: Option<Duration>) -> Pair<H::Binding> {
    let tuning = Tuning {
        per_silo_stores: true,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    tuned_cluster::<H>(
        binding,
        roles,
        idle,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    )
}

/// With a store of each silo's own, a grain whose silo drained is next
/// activated on another silo and starts from `Default` there: the state
/// stays in the store of the silo that drained.
/// [`drained_silos_hand_their_grains_over`] is the case of a shared store.
pub async fn memory_stored_grains_start_fresh_after_their_silo_drained<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = per_silo_cluster::<H>(binding, None);
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(right, 6, Add(4)).await, Ok(4));
    drain_fully(&running).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(left, 6, Activations).await, Ok(1));
}

/// With a store of each silo's own, a grain that idled out is next
/// activated on the silo that calls it, which has no state for it: it
/// starts from `Default` there, without any drain. The silo that calls
/// claims the grain itself (`prefer_local`, the default).
/// [`retired_grains_move_to_their_next_caller`] is the case of a shared
/// store.
pub async fn per_silo_stored_grains_may_start_fresh_after_idling_out<H: Harness>(
    binding: H::Binding,
) {
    let idle = Duration::from_millis(20);
    let (left, right, _running) = per_silo_cluster::<H>(binding.clone(), Some(idle));
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(right, 9, Add(4)).await, Ok(4));
    binding.sleep(idle * 10).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(left, 9, Activations).await, Ok(1));
}

/// How long the busy turn lasts that keeps a grain of the drain scenarios
/// retiring.
const RETIRING: Duration = Duration::from_millis(100);

/// Whether counter `key`, seen from `client`, comes to count `total`, and
/// still does a while later.
async fn settles_at<B: Binding>(binding: &B, client: Client<Kit<B>>, key: u32, total: u32) -> bool {
    let reached = eventually(
        binding,
        || async move { count(client, key).await == Ok(total) },
    )
    .await;
    binding.sleep(RETIRING).await;
    reached && count(client, key).await == Ok(total)
}

/// A call from another silo to a grain whose silo drains reaches the
/// grain's next activation and gets its reply, and one-way messages sent
/// meanwhile each arrive once, without waiting to ask again. The call takes
/// no place, so it may overtake one-way messages sent before it.
pub async fn calls_from_other_silos_during_a_drain_get_their_reply<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::default();
    let fenced_retry = config.fenced_retry;
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 41;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let ((posted, called, took), ()) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let sent = binding.now();
            let mut posted = 0;
            for _ in 0..QUEUED {
                if left.post_local(&grain, Add(1)).await.is_ok() {
                    posted += 1;
                }
            }
            let called = ask::<_, CounterApi, _>(left, key, Add(1)).await;
            (posted, called, binding.now().saturating_sub(sent))
        },
        async {
            binding.sleep(RETIRING / 8).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(posted, QUEUED, "one-way messages were undelivered");
    assert!(
        called.is_ok_and(|count| (6..=5 + QUEUED + 1).contains(&count)),
        "{called:?}"
    );
    assert!(
        took < fenced_retry,
        "the senders waited {took:?} to ask again"
    );
    assert!(settles_at(&binding, left, key, 5 + QUEUED + 1).await);
    assert_eq!(ask::<_, CounterApi, _>(left, key, Activations).await, Ok(2));
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    assert_eq!(count(left, REFUSED).await, Ok(0));
}

/// A pinned grain on a draining silo reaches a virtual grain that already
/// moved to another silo, through its new location once learnt, without
/// waiting to ask again.
pub async fn pinned_grains_reach_moved_grains_while_their_silo_drains<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::default();
    let fenced_retry = config.fenced_retry;
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let (moved, staying) = (42, 43);
    assert_eq!(ask::<_, CounterApi, _>(right, moved, Add(4)).await, Ok(4));
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(staying),
            Busy {
                duration: RETIRING * 2,
            },
        )
        .await
        .ok();
    let (relayed, ()) = join(
        async {
            binding.sleep(RETIRING / 2).await;
            let moved_on = ask::<_, CounterApi, _>(left, moved, Add(1)).await;
            let sent = binding.now();
            let first = ask::<_, EchoApi, _>(right, 1, Relay { to: moved, n: 1 }).await;
            let again = ask::<_, EchoApi, _>(right, 1, Relay { to: moved, n: 1 }).await;
            (moved_on, first, again, binding.now().saturating_sub(sent))
        },
        drain_fully(&running),
    )
    .await;
    let (moved_on, first, again, took) = relayed;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(moved_on, Ok(5));
    assert_eq!((first, again), (Ok(true), Ok(true)));
    assert!(took < fenced_retry, "the pinned grain waited {took:?}");
    assert!(settles_at(&binding, left, moved, 7).await);
    assert_eq!(
        ask::<_, CounterApi, _>(left, moved, Activations).await,
        Ok(2)
    );
}

/// The last turns of a grain retiring from a draining silo reach another
/// grain of that silo that already retired, at its next activation on
/// another silo.
pub async fn last_turns_of_a_draining_silo_reach_their_grains_elsewhere<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let (last, retired) = (44, 45);
    assert_eq!(ask::<_, CounterApi, _>(right, retired, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(last);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let poke = right
        .request_local(&grain, Poke { other: retired })
        .await
        .ok();
    drain_fully(&running).await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        reply(poke).await,
        Ok(()),
        "the last turn's message was undelivered"
    );
    assert!(settles_at(&binding, left, retired, 5).await);
    assert_eq!(
        ask::<_, CounterApi, _>(left, retired, Activations).await,
        Ok(2)
    );
}

/// Requests reaching a grain while its activation on a draining silo still
/// retires, held by its last save, wait for it to end, and the grain's next
/// activation, on another silo, answers each of them once.
pub async fn requests_to_a_retiring_grain_wait_for_its_next_activation<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    let ((), asked) = join(drain_fully(&running), async move {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut entering).await,
            Some(HELD),
            "the retiring activation never saved"
        );
        let (here, there, ()) = futures_util::future::join3(
            ask::<_, CounterApi, _>(right, HELD, Add(1)),
            ask::<_, CounterApi, _>(left, HELD, Add(1)),
            async move {
                binding.sleep(RESPONSE_TIMEOUT / 10).await;
                drop(release);
            },
        )
        .await;
        (here, there)
    })
    .await;
    assert!(
        matches!(asked, (Ok(2), Ok(3)) | (Ok(3), Ok(2))),
        "the waiting requests were answered {asked:?}"
    );
    assert_eq!(count(left, HELD).await, Ok(3));
    assert_eq!(
        ask::<_, CounterApi, _>(left, HELD, Activations).await,
        Ok(2)
    );
}

/// A one-way message from a draining silo to a grain it retired, which no
/// silo holds yet, reaches the grain on the other silo even while that
/// silo still remembers the grain on the draining one: it is not sent back
/// and lost.
pub async fn one_way_messages_from_a_draining_silo_reach_grains_remembered_on_it<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let (remembered, staying) = (47, 48);
    assert_eq!(
        ask::<_, CounterApi, _>(right, remembered, Add(4)).await,
        Ok(4)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(left, remembered, Add(1)).await,
        Ok(5)
    );
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(staying),
            Busy {
                duration: RETIRING * 2,
            },
        )
        .await
        .ok();
    let (relayed, ()) = join(
        async {
            binding.sleep(RETIRING / 2).await;
            ask::<_, EchoApi, _>(
                right,
                1,
                Relay {
                    to: remembered,
                    n: 1,
                },
            )
            .await
        },
        drain_fully(&running),
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(relayed, Ok(true));
    assert!(settles_at(&binding, left, remembered, 6).await);
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// When no other silo may host a grain, a sender on its draining silo
/// waits for one until its message's deadline, and fails only then. The
/// drain, which had taken the message in, says that it was cut short.
pub async fn draining_the_last_host_fails_only_at_the_deadline<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (_left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let right = Client::new(right);
    let key = 46;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(key),
            Busy { duration: RETIRING },
        )
        .await
        .ok();
    let ((added, waited), drained) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let sent = binding.now();
            let added = ask::<_, CounterApi, _>(right, key, Add(1)).await;
            (added, binding.now().saturating_sub(sent))
        },
        async {
            binding.sleep(RETIRING / 8).await;
            running.drain(DrainConfig::default()).await
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            ..Drained::default()
        }
    );
    assert!(
        matches!(added, Err(CallError::Refused | CallError::NoReply)),
        "{added:?}"
    );
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the sender gave up after {waited:?}"
    );
}

/// Where a scenario cuts [`RIGHT`] off.
type Sever<B> = <<B as Binding>::Channels as Channels>::Sender<()>;

/// What the links of a silo cut off do with every frame, replies included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cut {
    /// They refuse it, as those of a silo whose executor stopped would.
    Refusing,
    /// They never answer for it.
    Silent,
}

/// The suite's two hosts, whose [`RIGHT`] silo is cut off once told so on
/// the [`Sever`] returned: until then its links take every frame, and from
/// then on they do what `cut` says. The future returned decides for those
/// links, and must run alongside the scenario; it never ends.
fn severable_cluster<H: Harness>(
    binding: H::Binding,
    cut: Cut,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    let config = ClusterConfig::default();
    severable_cluster_with::<H>(binding, cut, config, Tuning::LOOSE, None)
}

/// [`severable_cluster`], joined as `config` says, tuned by `tuning` and
/// [`RIGHT`] heard by `ear`, as in [`wired_cluster`].
fn severable_cluster_with<H: Harness>(
    binding: H::Binding,
    cut: Cut,
    config: ClusterConfig,
    tuning: Tuning,
    ear: Option<Ear<H::Binding>>,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    severable_cluster_steered::<H>(binding, cut, config, tuning, None, (ear, |_| {}))
}

/// [`severable_cluster_with`], [`RIGHT`] reading the frames from [`LEFT`]
/// as `steer` says, when given.
fn severable_cluster_steered<H: Harness>(
    binding: H::Binding,
    cut: Cut,
    config: ClusterConfig,
    tuning: Tuning,
    steer: Option<Steer<H::Binding>>,
    (ear, prepare): (
        Option<Ear<H::Binding>>,
        impl FnOnce(&mut Boot<Kit<H::Binding>>),
    ),
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (sever, mut severed) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let gates = (None, (None, Some(hold)), steer, None, None);
    let roles = (Role::Host, Role::Host);
    let pair = wired_cluster::<H>(
        binding,
        roles,
        None,
        config,
        tuning,
        gates,
        (None, ear, prepare),
    )
    .0;
    let deciding = async move {
        let mut off = false;
        let mut unanswered = Vec::new();
        while let Some(decide) = <H::Binding as Binding>::Channels::recv(&mut decisions).await {
            off |= <H::Binding as Binding>::Channels::try_recv(&mut severed).is_some();
            if off && cut == Cut::Silent {
                unanswered.push(decide);
            } else {
                let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, !off);
            }
        }
    };
    (pair, sever, deciding)
}

/// The replies of a grain's last turns on a draining silo to callers on
/// another silo leave the silo before the drain returns, so that stopping
/// the executor once it returned loses none of them.
pub async fn replies_of_the_last_turns_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 53;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let busy = right
            .request_local(
                &GrainId::<CounterApi>::new(key),
                Busy { duration: RETIRING },
            )
            .await
            .ok();
        let (asked, ()) = join(
            async {
                binding.sleep(RETIRING / 8).await;
                ask::<_, CounterApi, _>(left, key, Add(1)).await
            },
            async {
                binding.sleep(RETIRING / 4).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(
            asked,
            Ok(6),
            "the reply of a last turn had not left when the drain returned"
        );
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// Run `scenario` with the links of [`RIGHT`] served by `deciding`, as
/// [`severable_cluster`] asks.
async fn alongside(scenario: impl Future<Output = ()>, deciding: impl Future<Output = ()>) {
    let Either::Left(((), _)) = select(pin!(scenario), pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// The replies of the reads a grain on a draining silo runs as the drain
/// begins, one alone and one that joined it, leave for their callers on
/// another silo before the drain returns.
pub async fn replies_of_the_last_reads_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 80;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let slow = Slow { duration: RETIRING };
        let (first, second, ()) = futures_util::future::join3(
            ask::<_, CounterApi, _>(left, key, slow),
            ask::<_, CounterApi, _>(left, key, slow),
            async {
                binding.sleep(RETIRING / 2).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(
            (first, second),
            (Ok(5), Ok(5)),
            "the reply of a last read had not left when the drain returned"
        );
    };
    alongside(scenario, deciding).await;
}

/// The caller on another silo of a grain's last turn on a draining silo that
/// fails is told so before the drain returns, rather than left to its
/// response timeout; and one whose turn never ran there, because the grain
/// could not be saved before it, is answered by the grain's next activation.
pub async fn failures_of_the_last_turns_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let failing = 81;
        for key in [failing, CONFLICTING] {
            assert_eq!(count(right, key).await, Ok(0));
            assert_eq!(count(left, key).await, Ok(0));
        }
        let busy = Busy { duration: RETIRING };
        for key in [failing, CONFLICTING] {
            let posted = right
                .post_local(&GrainId::<CounterApi>::new(key), busy)
                .await;
            assert!(posted.is_ok(), "counter {key} took no busy turn");
        }
        let asked = binding.now();
        let (failed, unsaved, ()) = futures_util::future::join3(
            async {
                let failed = ask::<_, CounterApi, _>(left, failing, Fail).await;
                (failed, binding.now().saturating_sub(asked))
            },
            async {
                let unsaved = ask::<_, CounterApi, _>(left, CONFLICTING, Add(1)).await;
                (unsaved, binding.now().saturating_sub(asked))
            },
            async {
                binding.sleep(RETIRING / 2).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(failed.0, Err(CallError::NoReply));
        assert_eq!(unsaved.0, Ok(1));
        for waited in [failed.1, unsaved.1] {
            assert!(
                waited < RESPONSE_TIMEOUT / 2,
                "a caller was answered after {waited:?}"
            );
        }
    };
    alongside(scenario, deciding).await;
}

/// The outcome of a call that a grain on another silo made to a grain on a
/// draining silo, and that one of its last turns answers, leaves for the
/// caller before the drain returns.
pub async fn outcomes_of_the_last_turns_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (82, 83);
        assert_eq!(ask::<_, CounterApi, _>(right, other, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(1)).await, Ok(5));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(1));
        let busy = Busy { duration: RETIRING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(other), busy)
            .await;
        assert!(posted.is_ok(), "the counter took no busy turn");
        let survey = Survey { other };
        assert_eq!(ask::<_, CounterApi, _>(left, key, survey).await, Ok(()));
        binding.sleep(RETIRING / 2).await;
        drain_fully(&running).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let reported = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(5)))
        })
        .await;
        assert!(
            reported,
            "the outcome of a last turn had not left when the drain returned: {:?}",
            ask::<_, CounterApi, _>(left, key, LastReport).await
        );
    };
    alongside(scenario, deciding).await;
}

/// The outcome of a call between two grains of a draining silo, answered by
/// one of the last turns once the grain that made the call retired, leaves
/// for that grain's next silo before the drain returns.
pub async fn outcomes_between_drained_grains_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (86, 87);
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
        assert_eq!(ask::<_, CounterApi, _>(right, other, Add(5)).await, Ok(5));
        let busy = Busy { duration: RETIRING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(other), busy)
            .await;
        assert!(posted.is_ok(), "the counter took no busy turn");
        let survey = Survey { other };
        assert_eq!(ask::<_, CounterApi, _>(right, key, survey).await, Ok(()));
        drain_fully(&running).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let reported = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(5)))
        })
        .await;
        assert!(
            reported,
            "the outcome of a last turn had not left when the drain returned: {:?}",
            ask::<_, CounterApi, _>(left, key, LastReport).await
        );
    };
    alongside(scenario, deciding).await;
}

/// The reply of a turn that outlasted a fence leaves before a drain
/// returns, although the silo claimed the grain again since and another
/// activation of it waits for that turn to end.
pub async fn replies_of_activations_fenced_before_a_drain_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let ((left, right, running), sever, deciding) =
        severable_cluster_with::<H>(binding.clone(), Cut::Refusing, config, Tuning::LOOSE, None);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 88;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let slow = Slow {
            duration: RETIRING * 2,
        };
        let (asked, _next, ()) = futures_util::future::join3(
            ask::<_, CounterApi, _>(left, key, slow),
            async {
                binding.sleep(RETIRING / 2).await;
                ask::<_, CounterApi, _>(right, key, Get).await
            },
            async {
                binding.sleep(RETIRING / 4).await;
                running.fencer().fence();
                binding.sleep(RETIRING).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(
            asked,
            Ok(5),
            "the reply of a fenced activation had not left when the drain returned"
        );
    };
    alongside(scenario, deciding).await;
}

/// Drain [`RIGHT`] for at most `window` while one of its counters answers a
/// call from [`LEFT`] through a link cut off as `cut` says, and tell how the
/// drain ended and how long it took. The turn that answers takes
/// [`RETIRING`] from when the drain begins, or a little less.
async fn drained_over_a_cut_link<H: Harness>(
    binding: H::Binding,
    cut: Cut,
    window: Option<Duration>,
) -> (Drained, Duration) {
    let ((left, right, running), sever, deciding) = severable_cluster::<H>(binding.clone(), cut);
    let (left, right) = (Client::new(left), Client::new(right));
    let (ended, mut end) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let scenario = async {
        advertised(&binding, left).await;
        let key = 84;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let plod = Plod { duration: RETIRING };
        let (asked, drained) = join(ask::<_, CounterApi, _>(left, key, plod), async {
            binding.sleep(RETIRING / 8).await;
            let started = binding.now();
            let config = DrainConfig::builder().window(window).build();
            let drained = running.drain(config).await;
            (drained, binding.now().saturating_sub(started))
        })
        .await;
        assert_eq!(asked, Err(CallError::NoReply));
        let _scenario_gone = <H::Binding as Binding>::Channels::try_send(&ended, drained);
    };
    alongside(scenario, deciding).await;
    let drained = <H::Binding as Binding>::Channels::try_recv(&mut end);
    assert!(drained.is_some(), "the drain never ended");
    drained.unwrap_or_default()
}

/// A drain with no window gives up the reply of a last turn whose link
/// never answers for it, once the response timeout passed, and reports that
/// it was cut short.
pub async fn drains_give_up_replies_their_link_never_answers_for<H: Harness>(binding: H::Binding) {
    let (drained, took) = drained_over_a_cut_link::<H>(binding, Cut::Silent, None).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(
        took >= RESPONSE_TIMEOUT,
        "the drain gave the reply up after {took:?}"
    );
    assert!(
        took < RESPONSE_TIMEOUT + RETIRING * 3,
        "the drain waited {took:?} for the reply"
    );
}

/// A drain whose window passes before the link of a last turn's reply
/// answered for it returns then, and reports that it was cut short.
pub async fn drains_past_their_window_leave_unanswered_replies<H: Harness>(binding: H::Binding) {
    let window = RETIRING * 2;
    let (drained, took) = drained_over_a_cut_link::<H>(binding, Cut::Silent, Some(window)).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(took >= window, "the drain ended after {took:?}");
    assert!(
        took < RESPONSE_TIMEOUT,
        "the drain outlasted its window: {took:?}"
    );
}

/// A drain reports that it was cut short when the link refused the reply
/// of a last turn: that reply is lost, although nothing is left to wait
/// for.
pub async fn drains_report_replies_their_link_refused<H: Harness>(binding: H::Binding) {
    let (drained, took) = drained_over_a_cut_link::<H>(binding, Cut::Refusing, None).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(
        took < RESPONSE_TIMEOUT,
        "the drain waited {took:?} for a reply already lost"
    );
}

/// A drain reports that it was cut short when the outcome of a last turn,
/// which the silo routes through its own ingress, was refused by the link
/// of the silo it goes to.
pub async fn drains_report_outcomes_their_link_refused<H: Harness>(binding: H::Binding) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (89, 90);
        assert_eq!(ask::<_, CounterApi, _>(right, other, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(1)).await, Ok(5));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(1));
        let busy = Busy { duration: RETIRING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(other), busy)
            .await;
        assert!(posted.is_ok(), "the counter took no busy turn");
        let survey = Survey { other };
        assert_eq!(ask::<_, CounterApi, _>(left, key, survey).await, Ok(()));
        binding.sleep(RETIRING / 2).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let drained = running.drain(DrainConfig::default()).await;
        assert!(drained.cut_short, "the lost outcome went unreported");
    };
    alongside(scenario, deciding).await;
}

/// A reply lost before a drain began is none of the drain's: it ends
/// cleanly.
pub async fn drains_do_not_report_replies_lost_before_them<H: Harness>(binding: H::Binding) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 91;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert_eq!(
            ask::<_, CounterApi, _>(left, key, Add(1)).await,
            Err(CallError::NoReply)
        );
        drain_fully(&running).await;
    };
    alongside(scenario, deciding).await;
}

/// A drain waits for the reply of a turn that ended before the drain began,
/// while the link has not taken that reply yet.
pub async fn replies_on_their_way_as_a_drain_begins_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    let (left, right, running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, Tuning::LOOSE, gates);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 92;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let (asked, ()) = join(ask::<_, CounterApi, _>(left, key, Add(1)), async {
        let replying = <H::Binding as Binding>::Channels::recv(&mut decisions).await;
        assert!(replying.is_some(), "the reply never reached its link");
        let mut draining = pin!(drain_fully(&running));
        let waited = pin!(binding.sleep(RETIRING));
        let early = matches!(select(draining.as_mut(), waited).await, Either::Left(_));
        assert!(!early, "the drain returned before the link took the reply");
        if let Some(decide) = replying {
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
        }
        draining.await;
    })
    .await;
    assert_eq!(asked, Ok(5));
}

/// Where a test lets the drain of [`RIGHT`] go on past its hook.
type Unhook<B> = <<B as Binding>::Channels as Channels>::Sender<()>;

/// [`severable_cluster_with`], refusing once cut off, where every drain of
/// [`RIGHT`] waits at a hook, once its activations retired too, until the
/// test uses the [`Unhook`] the drain sends on `hold` as it begins.
fn hooked_cluster<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
    hold: <<H::Binding as Binding>::Channels as Channels>::Sender<Unhook<H::Binding>>,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    hooked_cluster_steered::<H>(binding, config, None, hold)
}

/// [`hooked_cluster`], [`RIGHT`] reading the frames from [`LEFT`] as `steer`
/// says, when given.
fn hooked_cluster_steered<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
    steer: Option<Steer<H::Binding>>,
    hold: <<H::Binding as Binding>::Channels as Channels>::Sender<Unhook<H::Binding>>,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    let prepare = |boot: &mut Boot<Kit<H::Binding>>| {
        boot.on_drain(move |_| {
            let (release, mut released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
            let _test_gone = <H::Binding as Binding>::Channels::try_send(&hold, release);
            async move {
                let _released: Option<()> =
                    <H::Binding as Binding>::Channels::recv(&mut released).await;
            }
        });
    };
    let (cut, tuning) = (Cut::Refusing, Tuning::LOOSE);
    severable_cluster_steered::<H>(binding, cut, config, tuning, steer, (None, prepare))
}

/// Run the drain of `right`, which waits at its hook and hosts no counter,
/// until `right` learnt from the other silo what counter `key` counts: zero.
async fn retired<B: Binding + SpawnLocal>(
    draining: impl Future<Output = Drained> + Unpin,
    right: Client<Kit<B>>,
    key: u32,
) {
    let Either::Right((Ok(0), _)) = select(draining, pin!(count(right, key))).await else {
        unreachable!("the drain waits for its hook while the silo sends on what it is asked");
    };
}

/// Poll `future` once: what it resolved to, if it did.
async fn once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
}

/// A frame telling counter `key` to add one, sent as `kind`.
fn add_one(key: u32, kind: Kind) -> KitFrame {
    let add = Fingerprint::message::<Add>();
    raw::<CounterApi>(key, add, kind, 1_u32.to_le_bytes().to_vec())
}

/// A silo in whose ingress peers queue one frame at most.
fn one_frame() -> ClusterConfig {
    ClusterConfig::builder()
        .ingress_mailbox(Capacity::ONE)
        .build()
}

/// A call from another silo that finds the mailbox of the silo's ingress
/// full, as the drain is done with the silo's activations, is refused, or
/// waited for: here the links of the draining silo refuse every frame by
/// then, so a drain that waited for the call reports it lost.
pub async fn calls_waiting_for_the_ingress_as_a_drain_ends_are_not_lost_unseen<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let key = 96;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let mut calling = pin!(maybe_done(
            right.receive_local(LEFT, add_one(key, Kind::Call(7)))
        ));
        let _refused_or_waits = once(&mut calling).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let (drained, ()) = join(draining, calling.as_mut()).await;
        let received = calling.as_mut().take_output();
        assert!(
            drained.cut_short || matches!(received, Some(Err(_))),
            "the call was lost and nobody heard: the drain ended {drained:?}, the link {received:?}"
        );
    };
    alongside(scenario, deciding).await;
}

/// A call from another silo that finds the mailbox of the silo's ingress
/// full is refused at once, as by a grain whose mailbox is full.
pub async fn calls_to_a_full_ingress_are_refused_at_once<H: Harness>(binding: H::Binding) {
    let (hold, _holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, _running), _sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let key = 41;
        assert_eq!(count(left, key).await, Ok(0));
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let mut calling = pin!(right.receive_local(LEFT, add_one(key, Kind::Call(7))));
        assert_eq!(
            once(&mut calling).await,
            Poll::Ready(Err(Declined::Busy)),
            "the call waits for room"
        );
        assert_eq!(filling.await, Ok(()));
    };
    alongside(scenario, deciding).await;
}

/// A drain waits for a one-way message a peer refused and the silo is yet
/// to send again.
pub async fn messages_to_send_again_as_a_drain_ends_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    sent_again_before_a_drain_returns::<H>(binding, Kind::Send).await;
}

/// A drain waits for a call of another silo that a peer refused and the
/// silo is yet to send again.
pub async fn calls_to_send_again_as_a_drain_ends_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    sent_again_before_a_drain_returns::<H>(binding, Kind::Call(7)).await;
}

/// The other silo tells [`RIGHT`] that no silo hosts the grain of a request
/// it sent on, sent as `kind`, because of a drain; it waits to be sent again
/// as the drain of [`RIGHT`] is done with the silo's activations.
async fn sent_again_before_a_drain_returns<H: Harness>(binding: H::Binding, kind: Kind) {
    let config = ClusterConfig::builder().fenced_retry(RETIRING).build();
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), sever, deciding) =
        hooked_cluster::<H>(binding.clone(), config, hold);
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let key = 42;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut frame = add_one(key, kind);
        frame.peer = Some(LEFT);
        let declined = Fate::Fenced(Duration::ZERO);
        let mut settling = pin!(right.settle_local(LEFT, frame, declined, Duration::ZERO));
        let _settled_or_waits = once(&mut settling).await;
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        assert!(
            settles_at(&binding, left, key, 1).await,
            "the request to send again was lost"
        );
    };
    alongside(scenario, deciding).await;
}

/// A drain waits for a one-way message from another silo that found the
/// mailbox of the silo's ingress full.
pub async fn one_way_frames_beyond_a_full_ingress_leave_before_a_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let key = 43;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let mut beyond = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut beyond).await, Poll::Pending);
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        assert!(
            settles_at(&binding, left, key, 2).await,
            "the message that found the ingress full was lost"
        );
    };
    alongside(scenario, deciding).await;
}

/// The silo's undelivered hooks hear, before a drain returns, of a one-way
/// message a peer declined, although the mailbox of the silo's ingress is
/// full as its link reports it.
pub async fn losses_reported_to_a_full_ingress_are_heard_before_a_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), _sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let key = 44;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let declined = add_one(key, Kind::Send);
        let mut settling = pin!(right.settle_local(LEFT, declined, Fate::Declined, Duration::ZERO));
        let _settled_or_waits = once(&mut settling).await;
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        assert!(
            settles_at(&binding, left, REFUSED, 1).await,
            "no hook heard of the declined message"
        );
    };
    alongside(scenario, deciding).await;
}

/// More frames than an unbounded channel of any harness holds.
const FLOOD: usize = 200;

/// Queue all the frames of peers that the ingress of `silo` has room for, as
/// the silo tells its hooks of a frame it dropped. The silo ignores them.
fn flood<B: Binding>(silo: &'static Kit<B>, _: &Undeliverable<KitPeer>) {
    for _ in 0..FLOOD {
        let frame = add_one(0, Kind::NoReply(u64::MAX, CallError::NoReply));
        let mut filling = pin!(Client::new(silo).receive_local(LEFT, frame));
        let _queued = filling
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
    }
}

/// The outcome of a request the silo gives up reaches the grain it is for,
/// although peers sent the silo's ingress, which takes it there, more than
/// it has room for.
pub async fn outcomes_meeting_a_full_ingress_are_not_lost<H: Harness>(binding: H::Binding) {
    let ((left, right, _running), _sever, deciding) = severable_cluster_with::<H>(
        binding.clone(),
        Cut::Refusing,
        one_frame(),
        Tuning::LOOSE,
        Some(Ear::Hook(flood)),
    );
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let (key, asker) = (45, 46);
        assert_eq!(count(left, asker).await, Ok(0));
        let add = Fingerprint::message::<Add>();
        let mut unreadable = raw::<CounterApi>(key, add, Kind::Send, Vec::new());
        unreadable.continuation = Some(reported_to(asker, key));
        assert_eq!(right.receive_local(LEFT, unreadable).await, Ok(()));
        let heard = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, asker, LastReport).await
                == Ok(Some(Err(CallError::Refused)))
        });
        assert!(heard.await, "the grain never heard that its request failed");
    };
    alongside(scenario, deciding).await;
}

/// The messages a suite silo gives up, as it tells the test of them.
type Told<B> = <<B as Binding>::Channels as Channels>::Receiver<Undeliverable<KitPeer>>;

/// What a silo tells of the next message it gives up.
async fn told<B: Binding>(binding: &B, hearing: &mut Told<B>) -> Undeliverable<KitPeer> {
    let next = <B::Channels as Channels>::recv(hearing);
    let lost = in_time(binding, "hearing of the message given up", next).await;
    let Some(lost) = lost else {
        unreachable!("the silo keeps the sender");
    };
    lost
}

/// How long the busy turn of [`fill_up`] runs: several times as long as
/// anything waits for room behind it.
const BUSY_FOR: Duration = RESPONSE_TIMEOUT.saturating_mul(8);

/// Keep counter [`HELD`] in a turn that runs for [`BUSY_FOR`], with its
/// mailbox of one full.
async fn fill_up<B: Binding + SpawnLocal>(client: Client<Kit<B>>) {
    let held = GrainId::<CounterApi>::new(HELD);
    let busy = Busy { duration: BUSY_FOR };
    assert!(client.post_local(&held, busy).await.is_ok());
    // Queued once the grain took the busy message out of its mailbox.
    assert!(client.post_local(&held, Add(1)).await.is_ok());
}

/// A silo without a network, telling the test what it gives up, whose
/// counters' mailboxes hold one message and whose items are offered once.
fn lone_hearing<B: Binding + SpawnLocal>(binding: B) -> (&'static Kit<B>, Told<B>) {
    let (ear, hearing) = <B::Channels as Channels>::channel(Capacity::Unbounded);
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .delivery_retry_every(Duration::from_millis(10))
        .delivery_attempts(Capacity::ONE)
        .build();
    let (silo, _running) = Kit::assembled(
        binding,
        HostConfig::builder().mailbox(Capacity::ONE).build(),
        HostConfig::default(),
        HostConfig::default(),
        (None, config, Some(Ear::Told(ear))),
    );
    (silo, hearing)
}

/// A silo without a network tells of a topic item it gave up, as the
/// mailbox of the subscriber stayed full.
pub async fn lone_silos_hear_of_items_they_give_up<B: Binding + SpawnLocal>(binding: B) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = Client::new(silo);
    let listen = Listen { stream: 30 };
    assert_eq!(
        ask::<B, CounterApi, _>(client, HELD, listen).await,
        Ok(true)
    );
    fill_up(client).await;
    tick(client, 30, 3).await;
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
}

/// Have `client`'s counter `other` call counter [`HELD`] for its outcome,
/// while [`HELD`] is too busy to take it.
async fn call_for_a_busy_counter<B: Binding + SpawnLocal>(client: Client<Kit<B>>) {
    let other = 7;
    assert_eq!(count(client, other).await, Ok(0));
    fill_up(client).await;
    let mut from = client;
    let called = LocalCallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from,
        &GrainId::new(other),
        Get,
        &GrainId::new(HELD),
        other,
    )
    .await;
    assert!(called.is_ok(), "the call was refused");
}

/// Assert that `lost` is the outcome a [`call_for_a_busy_counter`] made.
fn assert_outcome_dropped(lost: &Undeliverable<KitPeer>) {
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.message, Fingerprint::message::<Reported>());
    assert_eq!(lost.header.kind, Kind::Outcome);
    assert_eq!(lost.loss, Loss::Refused);
}

/// A silo without a network tells of the outcome of a call that the grain
/// waiting for it did not take in time.
pub async fn lone_silos_hear_of_outcomes_a_full_grain_did_not_take<B: Binding + SpawnLocal>(
    binding: B,
) {
    let (silo, mut hearing) = lone_hearing(binding);
    call_for_a_busy_counter(Client::new(silo)).await;
    assert_outcome_dropped(&told(silo.binding(), &mut hearing).await);
}

/// A silo in a cluster tells of the outcome of a call on it that the grain
/// waiting for it, on it too, did not take in time.
pub async fn silos_hear_of_outcomes_a_full_grain_did_not_take<H: Harness>(binding: H::Binding) {
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let ((_left, right, _running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Told(ear)), |_| {}),
    );
    let client = Client::new(right);
    advertised(&binding, client).await;
    call_for_a_busy_counter(client).await;
    assert_outcome_dropped(&told::<H::Binding>(&binding, &mut hearing).await);
}

/// A silo tells of a one-way message that expired behind a long turn.
pub async fn lone_silos_hear_of_messages_that_expired<B: Binding + SpawnLocal>(binding: B) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = Client::new(silo);
    let counter = GrainId::<CounterApi>::new(3);
    let busy = Busy {
        duration: RESPONSE_TIMEOUT,
    };
    assert!(client.post_local(&counter, busy).await.is_ok());
    assert!(client.post_local(&counter, Expiring).await.is_ok());
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
    assert_eq!(count(client, 3).await, Ok(0));
}

/// A silo tells of a one-way write to a stateless grain, which takes none,
/// and not of one whose caller hears it was refused.
pub async fn lone_silos_hear_of_writes_to_stateless_grains<B: Binding + SpawnLocal>(binding: B) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = Client::new(silo);
    let called = ask::<B, WorkerApi, _>(client, 1, Mutate).await;
    assert_eq!(called, Err(CallError::Refused));
    assert!(<B::Channels as Channels>::try_recv(&mut hearing).is_none());
    let worker = GrainId::<WorkerApi>::new(1);
    assert!(client.post_local(&worker, Mutate).await.is_ok());
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(lost.header.interface, Fingerprint::interface::<WorkerApi>());
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
}

impl Outcome<Add> for Reported {
    /// An item to publish, which [`KitCodec`] cannot write when it is
    /// [`UNWRITABLE`].
    type Context = Publish<Ticks>;
}

impl From<(Publish<Ticks>, Result<u32, CallError>)> for Reported {
    fn from((item, count): (Publish<Ticks>, Result<u32, CallError>)) -> Self {
        Self {
            from: item.0,
            count,
        }
    }
}

/// A silo tells of the outcome of a call that it cannot encode for the silo
/// of the grain waiting for it.
pub async fn silos_hear_of_outcomes_they_cannot_encode<H: Harness>(binding: H::Binding) {
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, right, _running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Told(ear)), |_| {}),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let (asker, adder) = (8, 9);
    assert_eq!(count(left, asker).await, Ok(0));
    assert_eq!(count(right, adder).await, Ok(0));
    let mut from = right;
    let called = LocalCallInto::<CounterApi, Add, CounterApi, Reported>::call_into(
        &mut from,
        &GrainId::new(adder),
        Add(1),
        &GrainId::new(asker),
        Publish(UNWRITABLE),
    )
    .await;
    assert!(called.is_ok(), "the call was refused");
    let lost = told::<H::Binding>(&binding, &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<CounterApi>()
    );
    assert_eq!(lost.header.message, Fingerprint::message::<Reported>());
    assert_eq!(lost.header.kind, Kind::Outcome);
    assert_eq!(lost.loss, Loss::Undecodable);
}

/// A drain waits for the requests its silo received but did not look at
/// yet: here a call from another silo, and a message sent again after a
/// fenced silo refused it, are queued for the silo's ingress at the very
/// moment the drain is done with the silo's activations.
pub async fn requests_queued_as_a_drain_ends_are_handed_on_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (seen, mut crossed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        unfollowed: false,
        interface: Fingerprint::interface::<CounterApi>(),
        plans,
        seen,
    };
    let ((left, right, running), sever, deciding) =
        hooked_cluster_steered::<H>(binding.clone(), config, Some(steer), hold);
    let scenario = async {
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        let (key, elsewhere) = (95, 47);
        assert_eq!(count(left, key).await, Ok(0));
        claim_as(right, RIGHT, elsewhere).await;
        let _kept = <H::Binding as Binding>::Channels::try_send(&plan, Mishap::Keep);
        let asked = left
            .request_local(&GrainId::<CounterApi>::new(elsewhere), Add(1))
            .await
            .ok();
        let called = <H::Binding as Binding>::Channels::recv(&mut crossed).await;
        let Some(called) = called else {
            unreachable!("the silo outlives the scenario");
        };
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut receiving = pin!(right.receive_local(LEFT, add_one(key, called)));
        assert_eq!(once(&mut receiving).await, Poll::Pending);
        let mut again = add_one(key, Kind::Send);
        again.peer = Some(RIGHT);
        let mut settling = pin!(right.settle_local(LEFT, again, Fate::Unreachable, Duration::ZERO));
        let _settled_or_waits = once(&mut settling).await;
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        let answered = reply(asked).await;
        assert!(
            answered.is_ok(),
            "the drain ended {drained:?}, and the caller got {answered:?}"
        );
        assert!(
            settles_at(&binding, left, key, 2).await,
            "the message sent again was lost"
        );
    };
    alongside(scenario, deciding).await;
}

/// A write from another silo that waited behind the reads of a grain on a
/// draining silo, and that never ran there because the turns the grain
/// deferred could not be saved before it, is handed on before the drain
/// returns: the grain's next activation answers it.
pub async fn writes_behind_a_failed_save_are_answered_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        defer_for: Some(RETIRING / 4),
        ..Tuning::LOOSE
    };
    let ((left, right, running), sever, deciding) = severable_cluster_with::<H>(
        binding.clone(),
        Cut::Refusing,
        ClusterConfig::default(),
        tuning,
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        assert_eq!(count(right, CONFLICTING).await, Ok(0));
        assert_eq!(count(left, CONFLICTING).await, Ok(0));
        let grain = GrainId::<CounterApi>::new(CONFLICTING);
        let noted = right.request_local(&grain, Note { n: 1 }).await.ok();
        let slow = Slow { duration: RETIRING };
        let read = right.request_local(&grain, slow).await.ok();
        let asked = binding.now();
        let ((added, waited), drained) = join(
            async {
                let added = ask::<_, CounterApi, _>(left, CONFLICTING, Add(1)).await;
                (added, binding.now().saturating_sub(asked))
            },
            async {
                binding.sleep(RETIRING / 2).await;
                let drained = running.drain(DrainConfig::default()).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
                drained
            },
        )
        .await;
        assert_eq!(reply(noted).await, Ok(1));
        assert!(
            reply(read).await.is_ok(),
            "the read before the write failed"
        );
        assert_eq!(
            drained,
            Drained {
                cut_short: false,
                unsaved: 1,
                unfinished: 0,
                unwoken: 0,
                kept: 0,
            }
        );
        assert_eq!(added, Ok(1));
        assert!(
            waited < RESPONSE_TIMEOUT / 2,
            "the caller was answered after {waited:?}"
        );
    };
    alongside(scenario, deciding).await;
}

/// The replies of the last turns of a grain that outlasted a first drain's
/// window leave before a second drain returns.
pub async fn replies_of_the_last_turns_leave_before_a_second_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 85;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let slow = Slow {
            duration: WINDOW * 3,
        };
        let (asked, ()) = join(ask::<_, CounterApi, _>(left, key, slow), async {
            binding.sleep(RETIRING / 8).await;
            let first = drain_within(&running).await;
            assert!(first.cut_short, "the first drain ended {first:?}");
            drain_fully(&running).await;
            let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        })
        .await;
        assert_eq!(
            asked,
            Ok(5),
            "the reply of a last turn had not left when the second drain returned"
        );
    };
    alongside(scenario, deciding).await;
}

/// A drain returns only once every sender waiting on the draining silo for
/// a grain's next location was answered and sent on, so that stopping the
/// executor once it returned loses none of them: here the links of the
/// draining silo refuse every frame from the moment the drain returned.
pub async fn drains_return_once_their_waiting_senders_are_answered<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let deciding = pin!(deciding);
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 49;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let busy = right
            .request_local(
                &GrainId::<CounterApi>::new(key),
                Busy { duration: RETIRING },
            )
            .await
            .ok();
        let (asked, ()) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                ask::<_, CounterApi, _>(left, key, Add(1)).await
            },
            async {
                binding.sleep(RETIRING / 8).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(
            asked,
            Ok(6),
            "the drain returned while a sender still waited for the grain's next location"
        );
        assert!(settles_at(&binding, left, key, 6).await);
    });
    let Either::Left(((), _)) = select(scenario, deciding).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A grain's last turn on a draining silo that sends to the grain itself
/// gets its message to the grain's next activation on another silo, and
/// does not hold the drain until the message's deadline.
pub async fn last_turns_sending_to_their_own_grain_reach_its_next_activation<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 50;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let poke = right.request_local(&grain, Poke { other: key }).await.ok();
    let started = binding.now();
    drain_fully(&running).await;
    let held = binding.now().saturating_sub(started);
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        reply(poke).await,
        Ok(()),
        "the last turn's message to its own grain was undelivered"
    );
    assert!(
        held < RESPONSE_TIMEOUT,
        "the drain was held {held:?} by a last turn sending to its own grain"
    );
    assert!(settles_at(&binding, left, key, 5).await);
}

/// A request that cannot cross to another silo, sent on a draining silo to
/// a grain whose activation there still retires, is not taken in to be
/// handed on to the grain's next silo, where it could never go: its sender
/// gets it back once the activation ended, as the sender of a request to
/// a grain another silo holds does, and the grain never counts it.
pub async fn local_requests_to_a_grain_retiring_from_a_draining_silo_come_back<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 54;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let (tapped, ()) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            right.deliver_local(&grain, Tap.into()).await
        },
        async {
            binding.sleep(RETIRING / 8).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert!(
        tapped.is_err(),
        "a request that cannot cross was taken in to be handed to another silo"
    );
    assert!(settles_at(&binding, left, key, 4).await);
}

/// The outcome of a call that reaches a grain while its activation still
/// retires from a draining silo reaches the grain's next activation, on
/// another silo.
pub async fn outcomes_for_a_grain_retiring_from_a_draining_silo_reach_its_next_activation<
    H: Harness,
>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let (key, other) = (55, 56);
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, other, Add(3)).await, Ok(3));
    let grain = GrainId::<CounterApi>::new(key);
    let first = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let survey = right.request_local(&grain, Survey { other }).await.ok();
    let last = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    binding.sleep(RETIRING / 8).await;
    drain_fully(&running).await;
    assert_eq!(reply(first).await, Ok(()));
    assert_eq!(reply(survey).await, Ok(()));
    assert_eq!(reply(last).await, Ok(()));
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(3)))
    })
    .await;
    assert!(
        reported,
        "the outcome never reached the grain: {:?}",
        ask::<_, CounterApi, _>(left, key, LastReport).await
    );
}

/// The outcome of a call that reaches a grain while its activation still
/// retires from a draining silo leaves that silo before the drain returns,
/// so that stopping the executor once it returned does not lose it: here
/// the links of the draining silo refuse every frame from the moment the
/// drain returned.
pub async fn outcomes_for_a_retiring_grain_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let (key, other) = (57, 58);
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(3)).await, Ok(3));
        let grain = GrainId::<CounterApi>::new(key);
        let first = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let survey = right.request_local(&grain, Survey { other }).await.ok();
        let last = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        binding.sleep(RETIRING / 8).await;
        drain_fully(&running).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert_eq!(reply(first).await, Ok(()));
        assert_eq!(reply(survey).await, Ok(()));
        assert_eq!(reply(last).await, Ok(()));
        let _sent_to_the_silo_cut_off = ask::<_, CounterApi, _>(left, key, LastReport).await;
        let reported = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(3)))
        })
        .await;
        assert!(
            reported,
            "the outcome had not left when the drain returned: {:?}",
            ask::<_, CounterApi, _>(left, key, LastReport).await
        );
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A drain waits for the link to take an outcome sent on for a grain that
/// retired from the draining silo: here the link never answers for it, so
/// the drain gives it up only after a response timeout.
pub async fn drains_wait_for_outcomes_sent_on_for_a_retiring_grain<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Silent);
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (93, 94);
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(3)).await, Ok(3));
        let grain = GrainId::<CounterApi>::new(key);
        let survey = right.request_local(&grain, Survey { other }).await.ok();
        let last = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let (retired, drained) = join(
            async {
                assert_eq!(reply(survey).await, Ok(()));
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
                assert_eq!(reply(last).await, Ok(()));
                binding.now()
            },
            async {
                let _given_up = running.drain(DrainConfig::default()).await;
                binding.now()
            },
        )
        .await;
        let waited = drained.saturating_sub(retired);
        assert!(
            waited > RESPONSE_TIMEOUT / 2,
            "the drain waited only {waited:?} for the outcome to leave"
        );
    };
    alongside(scenario, deciding).await;
}

/// A call from another silo to a grain whose only host drains waits for a
/// host until just before its caller stops waiting, and fails only then,
/// rather than at its first retry. The drain, which had taken the call in,
/// says that it was cut short.
pub async fn callers_on_other_silos_of_the_last_host_fail_only_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .refusal_margin(Duration::from_millis(20))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 51;
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(1));
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(key),
            Busy { duration: RETIRING },
        )
        .await
        .ok();
    let ((added, waited), drained) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let sent = binding.now();
            let added = ask::<_, CounterApi, _>(left, key, Add(1)).await;
            (added, binding.now().saturating_sub(sent))
        },
        async {
            binding.sleep(RETIRING / 8).await;
            running.drain(DrainConfig::default()).await
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            ..Drained::default()
        }
    );
    assert!(
        matches!(added, Err(CallError::Refused | CallError::NoReply)),
        "{added:?}"
    );
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the caller gave up after {waited:?}"
    );
}

/// A caller on another silo that never reached a grain, sending to it once
/// the grain's only host drained and left the directory, fails at once: the
/// drain is over, and nothing tells that silo from one that never was.
pub async fn new_callers_of_a_drained_last_host_fail_at_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 60;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    drain_fully(&running).await;
    fails_at_once(&binding, left, key).await;
}

/// How long `sending` takes, and what it answers.
async fn timed<B: Binding, F: Future>(binding: &B, sending: F) -> (F::Output, Duration) {
    let sent = binding.now();
    let outcome = sending.await;
    (outcome, binding.now().saturating_sub(sent))
}

/// Check that a call and a one-way message to counter `key` from the silo
/// of `client` both fail well before their deadline.
async fn fails_at_once<B: Binding + SpawnLocal>(binding: &B, client: Client<Kit<B>>, key: u32) {
    let (added, waited) = timed(binding, ask::<_, CounterApi, _>(client, key, Add(1))).await;
    assert_eq!(added, Err(CallError::Refused));
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the caller waited {waited:?}"
    );
    let grain = GrainId::<CounterApi>::new(key);
    let (posted, waited) = timed(binding, client.post_local(&grain, Add(1))).await;
    assert_eq!(
        posted.map_err(teatro::Undelivered::into_message),
        Err(Add(1))
    );
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the sender waited {waited:?}"
    );
}

/// Senders to a grain that no silo ever hosted fail at once on every silo,
/// whether their silo only reaches such grains elsewhere or hosts others of
/// the interface.
pub async fn senders_to_grains_nothing_ever_hosted_fail_at_once<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Remote, None);
    for silo in [left, right] {
        let client = Client::new(silo);
        fails_at_once(&binding, client, 70).await;
        let (measured, waited) =
            timed(&binding, ask::<_, MeterApi, _>(client, BUS + 1, Measure)).await;
        assert_eq!(measured, Err(CallError::Refused));
        assert!(
            waited < RESPONSE_TIMEOUT / 2,
            "the caller waited {waited:?}"
        );
    }
}

/// A call and a one-way message from a peer for a grain of an interface
/// this silo serves, but that no silo may host, are declined at once, and
/// not as by a fenced silo, which would have the peer send them again.
pub async fn frames_from_peers_to_grains_nothing_hosts_are_declined_at_once<H: Harness>(
    binding: H::Binding,
) {
    let (left, _to_right) = lone::<H>(binding.clone());
    let left = Client::new(left);
    let peek = Fingerprint::message::<Peek>();
    for kind in [Kind::Call(5), Kind::Send] {
        let frame = raw::<MeterApi>(BUS + 1, peek, kind, Vec::new());
        let (received, waited) = timed(&binding, left.receive_local(RIGHT, frame)).await;
        assert_eq!(received, Err(Declined::Busy), "{kind:?}");
        assert!(
            waited < RESPONSE_TIMEOUT / 2,
            "{kind:?} waited for {waited:?}"
        );
    }
}

/// While the directory does not answer, a sender to a grain its silo does
/// not know the holder of fails at once: no drain is known to be in
/// progress.
pub async fn senders_fail_at_once_while_the_directory_does_not_answer<H: Harness>(
    binding: H::Binding,
) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let left = Client::new(left);
    advertised(&binding, left).await;
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    fails_at_once(&binding, left, 71).await;
}

/// How long the lease of the silos of
/// [`senders_to_a_crashed_last_host_fail_once_the_directory_forgets_it`]
/// holds.
const CRASH_LEASE: Duration = Duration::from_millis(100);

/// What the suite's directory tells of a counter nothing holds.
async fn hosts<B: Binding>(client: Client<Kit<B>>) -> Result<Located<KitPeer>, CallError> {
    let interface = Fingerprint::interface::<CounterApi>();
    directory(client, Locate::new(interface, 1, counter_key(0))).await
}

/// Wait until the directory tells that the silos that hosted counters drain.
async fn told_of_a_drain<B: Binding>(binding: &B, client: Client<Kit<B>>) {
    let told = eventually(binding, || async {
        hosts(client).await == Ok(Located::Draining)
    })
    .await;
    assert!(told, "the directory never told of the drain");
}

/// Once the directory forgot the only host of a grain, cut off from it for
/// a whole lease, senders to that grain fail at once, whether the silo was
/// `draining` as it was cut off or not. The directory tells of a drain
/// before that only when it was.
async fn forgotten<H: Harness>(binding: H::Binding, draining: bool) {
    let config = ClusterConfig::builder()
        .lease(CRASH_LEASE)
        .renew_every(CRASH_LEASE / 10)
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    let sent = right
        .post_local(&GrainId::<CounterApi>::new(72), busy)
        .await;
    assert!(sent.is_ok(), "the message was refused");
    let crashing = async {
        if draining {
            told_of_a_drain(&binding, left).await;
        } else {
            assert_eq!(hosts(left).await, Ok(Located::At(RIGHT)));
        }
        assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
        let forgotten = eventually(&binding, || async {
            directory(left, Leases).await == Ok(1)
        })
        .await;
        assert!(forgotten, "the directory never forgot the silo");
        fails_at_once(&binding, left, 73).await;
    };
    if !draining {
        return crashing.await;
    }
    let drain = pin!(running.drain(DrainConfig::default()));
    let Either::Left(((), _)) = select(pin!(crashing), drain).await else {
        unreachable!("the busy grain outlives the scenario");
    };
}

/// Senders to a grain whose only host was cut off from the directory fail
/// at once, as soon as the directory forgot that silo.
pub async fn senders_to_a_crashed_last_host_fail_once_the_directory_forgets_it<H: Harness>(
    binding: H::Binding,
) {
    forgotten::<H>(binding, false).await;
}

/// While the directory still names a silo that no link reaches as the
/// holder of a grain, a caller waits that silo out until its message's
/// deadline, though no silo drains; once the directory forgot it, senders
/// fail well before theirs.
pub async fn callers_wait_out_an_unreachable_holder_the_directory_still_names<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, _right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Remote, None, config);
    let left = Client::new(left);
    let key = 79;
    claim_as(left, GONE, key).await;
    let (added, waited) = timed(&binding, ask::<_, CounterApi, _>(left, key, Add(1))).await;
    assert_eq!(added, Err(CallError::Refused));
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the caller gave up after {waited:?}"
    );
    assert_eq!(directory(left, Lapse(GONE)).await, Ok(()));
    fails_at_once(&binding, left, key).await;
}

/// The drain of a silo cut off from the directory is over once the
/// directory forgot the silo: senders to grains it was the only host of
/// fail at once from then on.
pub async fn senders_to_a_last_host_that_crashed_while_draining_fail_once_it_is_forgotten<
    H: Harness,
>(
    binding: H::Binding,
) {
    forgotten::<H>(binding, true).await;
}

/// A sender on another silo to a grain it never reached, whose only host is
/// draining, waits for a host until its message's deadline.
pub async fn new_callers_of_a_draining_last_host_fail_only_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    let sent = right
        .post_local(&GrainId::<CounterApi>::new(74), busy)
        .await;
    assert!(sent.is_ok(), "the message was refused");
    let grain = GrainId::<CounterApi>::new(76);
    let (((added, called), (posted, sent)), ()) = join(
        async {
            told_of_a_drain(&binding, left).await;
            join(
                timed(&binding, ask::<_, CounterApi, _>(left, 75, Add(1))),
                timed(&binding, left.post_local(&grain, Add(1))),
            )
            .await
        },
        drain_fully(&running),
    )
    .await;
    assert_eq!(added, Err(CallError::Refused));
    assert_eq!(
        posted.map_err(teatro::Undelivered::into_message),
        Err(Add(1))
    );
    for waited in [called, sent] {
        assert!(
            waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
            "a sender gave up after {waited:?}"
        );
    }
}

/// [`LEFT`], hosting no counter, and [`RIGHT`], their only host, whose
/// drain lasts until the scenario lets the save of counter [`HELD`] go.
struct LastHost<B: Binding> {
    pair: Pair<B>,
    gated: Gated<B>,
    config: ClusterConfig,
    wires: Wires<B>,
    /// What [`LEFT`] sends to [`THIRD`].
    third: KitInbox<B>,
}

fn last_host<H: Harness>(binding: H::Binding) -> LastHost<H::Binding> {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (to_third, third) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let (pair, wires) = wired_cluster::<H>(
        binding,
        (Role::Remote, Role::Host),
        None,
        config.clone(),
        Tuning::LOOSE,
        (Some(gate), (None, None), None, None, None),
        (Some(to_third), None, |_| {}),
    );
    LastHost {
        pair,
        gated: (entering, release),
        config,
        wires,
        third,
    }
}

/// Wait until a sender to each counter in `keys` found no host for it, from
/// now on.
async fn sought_again<B: Binding>(binding: &B, client: Client<Kit<B>>, keys: [u32; 2]) {
    let asked = async |key| directory(client, Sought(counter_key(key))).await.ok();
    let mut before = Vec::new();
    for key in keys {
        before.push((key, asked(key).await));
    }
    for (key, before) in before {
        assert!(
            eventually(binding, || async { asked(key).await > before }).await,
            "no sender to {key} looked for a host"
        );
    }
}

/// What `sending` answers, started once the directory tells that [`RIGHT`]
/// drains. That silo leaves only once the senders to the counters `keys`
/// found no host, and `then` runs once they looked again after it left.
async fn outlive_a_drain<B: Binding + SpawnLocal, F: Future>(
    binding: &B,
    (left, right, running): Pair<B>,
    (mut entering, release): Gated<B>,
    keys: [u32; 2],
    sending: F,
    then: impl AsyncFnOnce(),
) -> F::Output {
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(binding, left).await;
    let held = GrainId::<CounterApi>::new(HELD);
    assert!(right.post_local(&held, Add(1)).await.is_ok());
    assert_eq!(B::Channels::recv(&mut entering).await, Some(HELD));
    let (leave, mut left_it) = B::Channels::channel(Capacity::ONE);
    let draining = async {
        drain_fully(&running).await;
        let _scenario_gone = B::Channels::try_send(&leave, ());
    };
    let waiting = async {
        told_of_a_drain(binding, left).await;
        let watching = async {
            sought_again(binding, left, keys).await;
            drop(release);
            assert_eq!(B::Channels::recv(&mut left_it).await, Some(()));
            assert_eq!(hosts(left).await, Ok(Located::Nowhere));
            sought_again(binding, left, keys).await;
            then().await;
        };
        join(sending, watching).await.0
    };
    join(draining, waiting).await.1
}

/// Senders told to wait while the only host of their grain drained keep
/// waiting for a host once that silo left the directory, and fail only at
/// their message's deadline.
pub async fn senders_waiting_out_a_drain_fail_only_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let LastHost { pair, gated, .. } = last_host::<H>(binding.clone());
    let left = Client::new(pair.0);
    let (called, told) = (77, 78);
    let grain = GrainId::<CounterApi>::new(told);
    let sending = join(
        timed(&binding, ask::<_, CounterApi, _>(left, called, Add(1))),
        timed(&binding, left.post_local(&grain, Add(1))),
    );
    let ((added, asking), (posted, telling)) =
        outlive_a_drain(&binding, pair, gated, [called, told], sending, async || {}).await;
    assert_eq!(added, Err(CallError::Refused));
    assert_eq!(
        posted.map_err(teatro::Undelivered::into_message),
        Err(Add(1))
    );
    for waited in [asking, telling] {
        assert!(
            waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
            "a sender gave up after {waited:?}"
        );
    }
}

/// Messages told to wait while the only host of their grain drained reach,
/// once each, a silo that starts hosting it only after that one left.
pub async fn messages_waiting_out_a_drain_reach_the_next_host_once<H: Harness>(
    binding: H::Binding,
) {
    let LastHost {
        pair,
        gated,
        config,
        wires,
        third,
    } = last_host::<H>(binding.clone());
    let silo = pair.0;
    let left = Client::new(silo);
    let (called, told) = (80, 81);
    let grain = GrainId::<CounterApi>::new(told);
    let sending = join(
        ask::<_, CounterApi, _>(left, called, Add(1)),
        left.post_local(&grain, Add(1)),
    );
    let starting = async || {
        let joint = Joint {
            wires: &wires,
            seed: H::seed(),
            config,
            tuning: Tuning::LOOSE,
            hold: None,
        };
        let gates = (None, None, None, None, None);
        let (next, boot) = Kit::member(
            binding.clone(),
            THIRD,
            Role::Host,
            None,
            Some(silo),
            &joint,
            gates,
        );
        assert!(
            boot.start(next).is_ok(),
            "the binding refused a suite grain"
        );
        Kit::read(next, third, None);
    };
    let (added, posted) =
        outlive_a_drain(&binding, pair, gated, [called, told], sending, starting).await;
    assert_eq!(added, Ok(1));
    assert!(posted.is_ok(), "the message was handed back");
    assert!(eventually(&binding, || async { count(left, told).await == Ok(1) }).await);
    assert_eq!(count(left, called).await, Ok(1));
}

/// What the directory tells of a grain once its only host left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Left {
    /// No silo hosts it, and none drains.
    Nobody,
    /// No silo hosts it, but another one that may have hosted it drains.
    Drainer,
    /// Nothing: it does not answer.
    Silence,
}

/// How long a call waits that [`LEFT`] sends in role `role` to [`RIGHT`],
/// the only host of its grain, which declines its frame as `why` as it
/// leaves the directory, that telling `then` of the grain. In the role of a
/// host, the grain is one [`LEFT`] serves but may not host itself. Also why
/// the call failed.
async fn declined_by_a_host_that_left<H: Harness>(
    binding: H::Binding,
    role: Role,
    why: Declined,
    then: Left,
) -> (CallError, Duration) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (silo, mut to_right, _to_third) = watched_as::<H>(
        binding.clone(),
        role,
        config,
        Tuning::LOOSE,
        (None, None, None, None, None),
    );
    let left = Client::new(silo);
    let (interface, key) = match role {
        Role::Host => (Fingerprint::interface::<MeterApi>(), BUS + 1),
        Role::Remote => (Fingerprint::interface::<CounterApi>(), 82),
    };
    let claim = Claim::new(interface, counter_key(key), ClaimNumber(1));
    let claimed = left
        .request_local(&GrainId::<KitClaimsApi>::new(RIGHT), claim)
        .await
        .ok();
    assert_eq!(reply(claimed).await, Ok(Ok(())));
    let declining = async {
        let Some((_, receipt)) = <H::Binding as Binding>::Channels::recv(&mut to_right).await
        else {
            unreachable!("the silo outlives the scenario");
        };
        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
        match then {
            Left::Nobody => {}
            Left::Drainer => {
                let advert = Advertise {
                    interface,
                    version: 1,
                    eligible: Eligible::AnyKey,
                    hosting: Hosting::Draining,
                };
                assert_eq!(directory_as(left, GONE, advert).await, Ok(()));
            }
            Left::Silence => assert_eq!(directory(left, Outage(true)).await, Ok(())),
        }
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Err(why));
    };
    let asking = async {
        match role {
            Role::Host => ask::<_, MeterApi, _>(left, key, Measure).await,
            Role::Remote => ask::<_, CounterApi, _>(left, key, Add(1)).await,
        }
    };
    let ((asked, waited), ()) = join(timed(&binding, asking), declining).await;
    let Err(error) = asked else {
        unreachable!("the call was answered: {asked:?}");
    };
    (error, waited)
}

/// Check that a call [`declined_by_a_host_that_left`] waited until its
/// deadline: whether it is refused by then or its caller stops waiting
/// first, nobody says.
async fn declined_calls_wait<H: Harness>(
    binding: H::Binding,
    role: Role,
    why: Declined,
    then: Left,
) {
    let (_, waited) = declined_by_a_host_that_left::<H>(binding, role, why, then).await;
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the caller gave up after {waited:?}"
    );
}

/// Check that a call [`declined_by_a_host_that_left`], a fenced one, was
/// refused well before its deadline.
async fn declined_calls_fail<H: Harness>(binding: H::Binding, role: Role, then: Left) {
    let (error, waited) = declined_by_a_host_that_left::<H>(binding, role, FENCED_PEER, then).await;
    assert_eq!(error, CallError::Refused);
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the caller waited {waited:?}"
    );
}

/// How a draining silo that knows no other host declines a frame.
const DRAINING_PEER: Declined = Declined::Fenced(Duration::ZERO);

/// How a fenced silo declines a frame.
const FENCED_PEER: Declined = Declined::Fenced(Duration::from_millis(1));

/// A call whose frame a draining silo declined, as it knew no other host,
/// waits for one until its deadline, even when that silo left before the
/// frame is sent again.
pub async fn calls_a_draining_silo_declined_wait_until_their_deadline<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_wait::<H>(binding, Role::Host, DRAINING_PEER, Left::Nobody).await;
}

/// The same holds on a silo that only calls the grain's interface.
pub async fn calls_a_draining_silo_declined_wait_on_silos_hosting_nothing<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_wait::<H>(binding, Role::Remote, DRAINING_PEER, Left::Nobody).await;
}

/// On a silo that only calls the grain's interface, a call whose frame a
/// fenced silo declined waits until its deadline when the directory names
/// a silo that drains once the frame is sent again.
pub async fn calls_a_fenced_silo_declined_wait_for_a_drain_on_silos_hosting_nothing<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_wait::<H>(binding, Role::Remote, FENCED_PEER, Left::Drainer).await;
}

/// A call whose frame a fenced silo declined fails well before its
/// deadline once the directory names no host for its grain: no drain is
/// known to be in progress.
pub async fn calls_a_fenced_silo_declined_fail_once_it_left<H: Harness>(binding: H::Binding) {
    declined_calls_fail::<H>(binding, Role::Host, Left::Nobody).await;
}

/// The same holds on a silo that only calls the grain's interface.
pub async fn calls_a_fenced_silo_declined_fail_on_silos_hosting_nothing<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_fail::<H>(binding, Role::Remote, Left::Nobody).await;
}

/// On a silo that only calls the grain's interface, a call whose frame a
/// fenced silo declined fails well before its deadline while the directory
/// does not answer.
pub async fn calls_a_fenced_silo_declined_fail_without_a_directory<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_fail::<H>(binding, Role::Remote, Left::Silence).await;
}

/// A silo that may host a grain itself, though it lets the directory place
/// it, hosts it while its advertisements did not reach the directory yet,
/// rather than fail its senders.
pub async fn hosts_not_advertised_yet_take_the_grains_they_may_host<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        prefer_local: false,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let config = ClusterConfig::default();
    let (left, _right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let left = Client::new(left);
    advertised(&binding, left).await;
    let withdraw = Advertise {
        interface: Fingerprint::interface::<CounterApi>(),
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Withdrawn,
    };
    assert_eq!(directory(left, withdraw).await, Ok(()));
    assert_eq!(ask::<_, CounterApi, _>(left, 83, Add(1)).await, Ok(1));
}

/// Every one-way message sent to a grain retiring from a draining silo as
/// the drain's window passes either reaches the grain's next activation or
/// is reported to the silo's undelivered hooks, those whose senders had
/// reserved room in the mailbox taking them in included.
pub async fn messages_taken_in_as_a_window_passes_are_all_accounted_for<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 61;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(
            &grain,
            Busy {
                duration: WINDOW * 2,
            },
        )
        .await
        .ok();
    let senders = (0..QUEUED * 4).map(|n| {
        let binding = binding.clone();
        let grain = grain.clone();
        async move {
            let before = WINDOW.saturating_sub(WINDOW / 8);
            binding.sleep(before + WINDOW / 32 * n).await;
            right.post_local(&grain, Add(1)).await.is_ok()
        }
    });
    let config = DrainConfig::builder().window(Some(WINDOW)).build();
    let (posted, report) = join(join_all(senders), running.drain(config)).await;
    let posted = u32::try_from(posted.into_iter().filter(|posted| *posted).count()).unwrap_or(0);
    assert!(report.cut_short, "the drain ended {report:?}");
    assert_eq!(reply(busy).await, Ok(()));
    let accounted = eventually(&binding, || async {
        let arrived = count(left, key).await.map_or(0, |count| count - 4);
        let refused = count(left, REFUSED).await.unwrap_or(0);
        arrived + refused == posted
    })
    .await;
    assert!(accounted, "messages were lost unseen");
}

/// How long the drain of [`drains_past_their_window_answer_waiting_senders`]
/// may take.
const WINDOW: Duration = RETIRING;

/// Drain the silo behind `running`, for at most [`WINDOW`].
async fn drain_within<B: Binding>(running: &Running<Kit<B>>) -> Drained {
    let config = DrainConfig::builder().window(Some(WINDOW)).build();
    running.drain(config).await
}

/// Drain the silo behind `running` with no window, and check that the
/// drain did all it had to.
async fn drain_fully<S: Silo>(running: &Running<S>) {
    let drained = running.drain(DrainConfig::default()).await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
}

/// A drain of the last silo that may host a grain gives up the messages
/// taken in for it within one response timeout of the activation's end,
/// all of them together, rather than one response timeout per message, and
/// says that it was cut short.
pub async fn drains_of_the_last_host_give_parked_messages_up_together<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (_left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let right = Client::new(right);
    let key = 59;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let started = binding.now();
    let (posted, drained) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let mut posted = 0;
            for _ in 0..QUEUED {
                if right.post_local(&grain, Add(1)).await.is_ok() {
                    posted += 1;
                }
            }
            posted
        },
        running.drain(DrainConfig::default()),
    )
    .await;
    let took = binding.now().saturating_sub(started);
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(posted, QUEUED, "one-way messages were refused at once");
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            ..Drained::default()
        }
    );
    assert!(
        took < RETIRING + RESPONSE_TIMEOUT * 2,
        "the drain took {took:?}"
    );
}

/// Messages a sender sends to a grain retiring from a draining silo, then
/// once its activation ended, reach the grain's next activation in the
/// order they were sent: the later ones do not overtake those taken in.
pub async fn messages_to_a_retired_grain_keep_their_order<H: Harness>(binding: H::Binding) {
    let ((left, right, running), deciding) = held_first_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 58;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        let grain = GrainId::<CounterApi>::new(key);
        let busy = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let (asked, ()) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                for _ in 0..QUEUED {
                    assert!(right.post_local(&grain, Add(1)).await.is_ok());
                }
                binding.sleep(RETIRING).await;
                ask::<_, CounterApi, _>(right, key, Add(1)).await
            },
            drain_fully(&running),
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(
            asked,
            Ok(4 + QUEUED + 1),
            "the later call overtook the messages taken in"
        );
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// The suite's two hosts, whose [`RIGHT`] silo's links hold the first frame
/// it sends for [`RETIRING`], and take every frame. The future returned
/// decides for those links, and must run alongside the scenario.
fn held_first_cluster<H: Harness>(
    binding: H::Binding,
) -> (Pair<H::Binding>, impl Future<Output = ()>) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    let pair = steered_cluster::<H>(binding.clone(), roles, None, config, Tuning::LOOSE, gates);
    let deciding = async move {
        let Some(first) = <H::Binding as Binding>::Channels::recv(&mut decisions).await else {
            return;
        };
        let ((), ()) = join(
            async {
                binding.sleep(RETIRING).await;
                let _link_gone = <H::Binding as Binding>::Channels::try_send(&first, true);
            },
            async {
                while let Some(decide) =
                    <H::Binding as Binding>::Channels::recv(&mut decisions).await
                {
                    let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
                }
            },
        )
        .await;
    };
    (pair, deciding)
}

/// One-way messages taken in for a grain retiring from a draining silo, which
/// were being handed on when the drain's caller dropped its future, each
/// reach the grain's next activation all the same.
pub async fn drains_dropped_while_handing_on_lose_nothing<H: Harness>(binding: H::Binding) {
    let ((left, right, running), deciding) = held_first_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 57;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        let grain = GrainId::<CounterApi>::new(key);
        let busy = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let (posted, _gave_up) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                let mut posted = 0;
                for _ in 0..QUEUED {
                    if right.post_local(&grain, Add(1)).await.is_ok() {
                        posted += 1;
                    }
                }
                posted
            },
            select(
                pin!(running.drain(DrainConfig::default())),
                pin!(binding.sleep(RETIRING + RETIRING / 2)),
            ),
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(posted, QUEUED, "one-way messages were refused at once");
        assert!(settles_at(&binding, left, key, 4 + QUEUED).await);
        assert_eq!(count(left, REFUSED).await, Ok(0));
        assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A drain whose window passes while it hands the messages taken in for a
/// retired grain on, its link still holding the first, gives the others
/// up, each one-way message reported to the silo's undelivered hooks, and
/// returns once that link answered: none is lost unseen.
pub async fn drains_past_their_window_give_up_what_they_still_hand_on<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), deciding) = held_first_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(right));
    let deciding = pin!(deciding);
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 56;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        let grain = GrainId::<CounterApi>::new(key);
        let busy = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let window = RETIRING + RETIRING / 2;
        let (posted, report) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                let mut posted = 0;
                for _ in 0..QUEUED {
                    if right.post_local(&grain, Add(1)).await.is_ok() {
                        posted += 1;
                    }
                }
                posted
            },
            running.drain(DrainConfig::builder().window(Some(window)).build()),
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(posted, QUEUED, "one-way messages were refused at once");
        assert!(!report.is_clean(), "the drain ended {report:?}");
        let refused = QUEUED - 1;
        let reported = eventually(&binding, || async {
            count(left, REFUSED).await == Ok(refused)
        })
        .await;
        assert!(reported, "the one-way messages given up were not reported");
        assert!(settles_at(&binding, left, key, 5).await);
        assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    });
    let Either::Left(((), _)) = select(scenario, deciding).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A drain whose window passes while a grain still retires returns then,
/// and answers every sender still waiting for the grain: a caller on
/// another silo gets no reply at once, and a one-way message sent on the
/// draining silo is reported undelivered, rather than either waiting for
/// the activation or being dropped unseen.
pub async fn drains_past_their_window_answer_waiting_senders<H: Harness>(binding: H::Binding) {
    // The test hears of the loss itself: a hook that hands it on to a grain
    // as the window passes may meet the fence that the outlasting turn brings.
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, right, running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Told(ear)), |_| {}),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 52;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(
            &grain,
            Busy {
                duration: WINDOW * 4,
            },
        )
        .await
        .ok();
    let started = binding.now();
    let ((posted, (asked, answered)), (report, drained)) = join(
        async {
            binding.sleep(WINDOW / 4).await;
            let posted = right.post_local(&grain, Add(1)).await.is_ok();
            let asked = ask::<_, CounterApi, _>(left, key, Add(1)).await;
            (posted, (asked, binding.now().saturating_sub(started)))
        },
        async {
            let report = drain_within(&running).await;
            (report, binding.now().saturating_sub(started))
        },
    )
    .await;
    assert_eq!(
        report,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(drained < WINDOW * 2, "the drain returned after {drained:?}");
    assert!(posted, "the one-way message was refused at once");
    assert_eq!(asked, Err(CallError::Refused));
    assert!(
        answered < WINDOW * 2,
        "the caller waited {answered:?} for its answer"
    );
    let lost = told::<H::Binding>(&binding, &mut hearing).await;
    assert_eq!((lost.header.kind, lost.loss), (Kind::Send, Loss::Refused));
    assert_eq!(reply(busy).await, Ok(()));
    assert!(settles_at(&binding, left, key, 5).await);
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    let again = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert!(again.is_none(), "heard of {again:?} too");
}

/// Messages to a grain retiring from a draining silo beyond what its
/// mailbox holds wait for room, as for a full mailbox, then, beyond what
/// may wait for the grain's next location, ask again; each reaches the
/// grain's next activation once.
pub async fn messages_beyond_a_retiring_grains_mailbox_arrive_once<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, right, running) = tight_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        config,
        Capacity::ONE,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 55;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let (posted, ()) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let mut posted = 0;
            for _ in 0..QUEUED {
                if right.post_local(&grain, Add(1)).await.is_ok() {
                    posted += 1;
                }
            }
            posted
        },
        async {
            binding.sleep(RETIRING / 8).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(posted, QUEUED, "one-way messages were undelivered");
    assert!(settles_at(&binding, left, key, 4 + QUEUED).await);
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    assert_eq!(count(left, REFUSED).await, Ok(0));
}

/// A one-way message taken in for a grain retiring from a draining silo
/// whose drain's caller stopped waiting for the drain, by dropping its
/// future, reaches the grain's next activation all the same.
pub async fn drains_dropped_early_lose_nothing<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 54;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let (posted, _gave_up) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            right.post_local(&grain, Add(1)).await.is_ok()
        },
        select(
            pin!(running.drain(DrainConfig::default())),
            pin!(binding.sleep(RETIRING / 2)),
        ),
    )
    .await;
    assert!(posted, "the one-way message was refused at once");
    assert_eq!(reply(busy).await, Ok(()));
    assert!(settles_at(&binding, left, key, 5).await);
    assert_eq!(count(left, REFUSED).await, Ok(0));
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// Ask the suite's directory, as [`LEFT`], with `msg`.
async fn directory<B, M>(client: Client<Kit<B>>, msg: M) -> Result<M::Reply, CallError>
where
    B: Binding,
    M: Message<Reply: Send>,
    KitClaimsApi: Accepts<M>,
{
    directory_as(client, LEFT, msg).await
}

/// Ask the suite's directory, as `silo`, with `msg`.
async fn directory_as<B, M>(
    client: Client<Kit<B>>,
    silo: KitPeer,
    msg: M,
) -> Result<M::Reply, CallError>
where
    B: Binding,
    M: Message<Reply: Send>,
    KitClaimsApi: Accepts<M>,
{
    match client
        .request_local(&GrainId::<KitClaimsApi>::new(silo), msg)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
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
    let claim = Claim::new(interface, counter_key(11), ClaimNumber(1));
    assert_eq!(directory(left, claim).await, Ok(Ok(())));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(6));
    assert_eq!(count(right, 11).await, Ok(6));
}

/// A silo goes on asking the holder it remembers, although that one hangs
/// and its lease ended, only until the location is too old to be trusted:
/// a later call is answered by a new activation while an earlier one still
/// waits.
pub async fn calls_leave_a_hung_holder_once_its_location_lapsed<H: Harness>(binding: H::Binding) {
    let ttl = Duration::from_millis(200);
    let tuning = Tuning {
        short_location_ttl: Some(ttl),
        ..Tuning::LOOSE
    };
    let (silo, mut to_right, _to_third) = watched_as::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        tuning,
        (None, None, None, None, None),
    );
    let left = Client::new(silo);
    advertised(&binding, left).await;
    let key = 83;
    claim_as(left, RIGHT, key).await;
    let knowing = async {
        let Some((Receive { frame, .. }, receipt)) =
            <H::Binding as Binding>::Channels::recv(&mut to_right).await
        else {
            unreachable!("the silo outlives the scenario");
        };
        let Kind::Call(id) = frame.header.kind else {
            unreachable!("only the call was sent");
        };
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(()));
        let add = Fingerprint::message::<Add>();
        let answer = raw::<CounterApi>(key, add, Kind::Reply(id), 4_u32.to_le_bytes().to_vec());
        from_right(silo, answer).await;
    };
    let (known, ()) = join(ask::<_, CounterApi, _>(left, key, Add(1)), knowing).await;
    assert_eq!(known, Ok(4));

    // From here on `RIGHT` hangs: the wire takes its frames, and nothing
    // confirms or answers them.
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    let first = pin!(ask::<_, CounterApi, _>(left, key, Add(1)));
    let second = async {
        // Kept, as a receipt dropped would tell the silo the frame is lost.
        let hung = <H::Binding as Binding>::Channels::recv(&mut to_right).await;
        assert!(hung.is_some(), "the first call was not sent to the holder");
        binding.sleep(ttl).await;
        (ask::<_, CounterApi, _>(left, key, Add(1)).await, hung)
    };
    let Either::Right(((added, _hung), first)) = select(first, pin!(second)).await else {
        unreachable!("the first call ended before a later one was answered");
    };
    assert_eq!(added, Ok(1));
    assert_eq!(first.await, Err(CallError::NoReply));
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
    let claim = Claim::new(interface, counter_key(11), ClaimNumber(1));
    assert_eq!(directory(left, claim).await, Ok(Ok(())));
    assert_eq!(
        ask::<_, CounterApi, _>(left, 11, Add(1)).await,
        Err(CallError::Refused)
    );
    assert!(eventually(&binding, || async { count(right, LOST).await == Ok(1) }).await);
}

/// What the suite's directory answers a claim of counter `key` made as
/// `holder`.
async fn claims_as<B: Binding>(
    client: Client<Kit<B>>,
    holder: KitPeer,
    key: u32,
) -> Result<Result<(), Claimed<KitPeer>>, CallError> {
    let interface = Fingerprint::interface::<CounterApi>();
    let claim = Claim::new(interface, counter_key(key), ClaimNumber(1));
    match client
        .request_local(&GrainId::<KitClaimsApi>::new(holder), claim)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    }
}

/// Claim counter `key` in the suite's directory as `holder`.
async fn claim_as<B: Binding>(client: Client<Kit<B>>, holder: KitPeer, key: u32) {
    assert_eq!(claims_as(client, holder, key).await, Ok(Ok(())));
}

/// The outcome of a call made with `call_into` to a grain on another silo
/// comes back as a message to the caller.
pub async fn outcomes_cross_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Add(5)).await, Ok(5));
    assert_eq!(
        ask::<_, CounterApi, _>(left, 21, Survey { other: 22 }).await,
        Ok(())
    );
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, 21, LastReport).await == Ok(Some(Ok(5)))
        })
        .await
    );
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Activations).await, Ok(1));
}

/// A call made with `call_into` to a grain that cannot be loaded, on another
/// silo, comes back to the caller as refused: no turn of it ran.
pub async fn calls_into_grains_that_cannot_start_elsewhere_are_refused<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(ask::<_, CounterApi, _>(left, 23, Add(1)).await, Ok(1));
    claim_as(right, RIGHT, UNREADABLE).await;
    assert_eq!(
        ask::<_, CounterApi, _>(left, 23, Survey { other: UNREADABLE }).await,
        Ok(())
    );
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, 23, LastReport).await == Ok(Some(Err(CallError::Refused)))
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

/// Time between deliveries of the suite's periodic timers.
const TIMER_PERIOD: Duration = Duration::from_millis(10);

/// Ask the timer `name` of counter `key`, on the silo of `client`, with
/// `msg`.
async fn time<B, M>(client: Client<Kit<B>>, key: u32, name: &'static str, msg: M)
where
    B: Binding + SpawnLocal,
    M: Message<Reply = ()>,
    CounterTimers: Accepts<M>,
{
    let timer = GrainId::<CounterTimers>::new((GrainId::new(key), ReminderName::new(name)));
    let reply = match client.request_local(&timer, msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    };
    assert_eq!(reply, Ok(()), "the timer grain did not answer");
}

/// A timer adding `n` to its counter after `due`, then every `period`.
fn adding(due: Duration, period: Option<Duration>, n: u32) -> Start<CounterApi, CounterMail> {
    Start::new(Schedule { due, period }, Counter::mail(Add(n)))
}

/// A timer set on one silo for a grain another silo holds delivers there.
pub async fn timers_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(left, 31, "once", adding(TIMER_PERIOD, None, 3)).await;
    assert!(eventually(&binding, || async { count(right, 31).await == Ok(3) }).await);
    assert_eq!(ask::<_, CounterApi, _>(right, 31, Activations).await, Ok(1));
}

/// A timer a grain started for a message only it takes follows the grain
/// to the silo that holds it by the time the timer fires.
pub async fn timers_follow_their_grain_to_another_silo<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle));
    let (left, right) = (Client::new(left), Client::new(right));
    let armed = ask::<_, CounterApi, _>(left, 32, Arm { due: idle * 25 }).await;
    assert_eq!(armed, Ok(()));
    binding.sleep(idle * 10).await;
    claim_as(right, RIGHT, 32).await;
    binding.sleep(idle * 20).await;
    assert!(eventually(&binding, || async { count(right, 32).await == Ok(2) }).await);
}

/// A periodic timer set on one silo keeps delivering to its grain on
/// another.
pub async fn periodic_timers_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(
        left,
        33,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 33).await.is_ok_and(|n| n >= 3)
        })
        .await
    );
}

/// A timer stopped from any silo, the one that set it or another, delivers
/// to its grain no more, and one stopped before it is due never does.
pub async fn stopped_timers_stay_silent_across_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(
        left,
        34,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 34).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    time(right, 34, "beat", Stop).await;
    binding.sleep(TIMER_PERIOD * 10).await;
    let settled = count(right, 34).await;
    binding.sleep(TIMER_PERIOD * 10).await;
    assert_eq!(count(right, 34).await, settled, "the stopped timer fired");
    time(left, 35, "once", adding(TIMER_PERIOD * 5, None, 1)).await;
    time(left, 35, "once", Stop).await;
    binding.sleep(TIMER_PERIOD * 20).await;
    assert_eq!(count(right, 35).await, Ok(0), "the stopped timer fired");
}

/// What a timer started again adds to its counter at each delivery, unlike
/// the timer it replaces.
const RESTARTED: u32 = 1000;

/// What counter `key`, on the silo of `client`, gains over `periods` periods
/// of [`TIMER_PERIOD`], once a timer started again delivered to it and the
/// deliveries already on their way from the one it replaced landed.
async fn gained<B: Binding + SpawnLocal>(
    binding: &B,
    client: Client<Kit<B>>,
    key: u32,
    periods: u32,
) -> u32 {
    assert!(
        eventually(binding, || async {
            count(client, key).await.is_ok_and(|n| n >= RESTARTED)
        })
        .await,
        "the timer started again never delivered"
    );
    binding.sleep(TIMER_PERIOD * 2).await;
    let before = count(client, key).await;
    binding.sleep(TIMER_PERIOD * periods).await;
    let after = count(client, key).await;
    assert!(
        before.is_ok() && after.is_ok(),
        "the counter did not answer"
    );
    after.unwrap_or(0).saturating_sub(before.unwrap_or(0))
}

/// A periodic timer started on one silo and started again on the other, as a
/// grain that moved between them does, is one timer: only the second start
/// delivers from then on, once per period.
pub async fn a_timer_started_again_after_a_move_fires_once<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let beat = |n| adding(TIMER_PERIOD, Some(TIMER_PERIOD), n);
    time(left, 36, "beat", beat(1)).await;
    assert!(
        eventually(&binding, || async {
            count(right, 36).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    time(right, 36, "beat", beat(RESTARTED)).await;
    let periods = 10;
    let gained = gained(&binding, right, 36, periods).await;
    assert_eq!(gained % RESTARTED, 0, "the timer started first still fires");
    assert!(
        gained / RESTARTED <= periods + 1,
        "the timer fired more than once per period"
    );
}

/// A periodic timer started on one silo is stopped from the other, as by a
/// grain that moved between them, and delivers no more.
pub async fn a_timer_stopped_from_another_silo_stops<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(
        left,
        37,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 37).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    time(right, 37, "beat", Stop).await;
    binding.sleep(TIMER_PERIOD * 10).await;
    let settled = count(right, 37).await;
    binding.sleep(TIMER_PERIOD * 10).await;
    assert_eq!(count(right, 37).await, settled, "the stopped timer fired");
}

/// A timer started again from another silo with another period replaces
/// the first one's schedule wherever it ran: only the new schedule delivers.
pub async fn a_timer_started_again_replaces_the_schedule<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(
        left,
        38,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 38).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    let slower = TIMER_PERIOD * 4;
    time(right, 38, "beat", adding(slower, Some(slower), RESTARTED)).await;
    let periods = 16;
    let gained = gained(&binding, right, 38, periods).await;
    assert_eq!(gained % RESTARTED, 0, "the first schedule still delivers");
    assert!(
        gained / RESTARTED <= periods / 4 + 1,
        "the timer kept the first schedule's period"
    );
}

/// A silo that drains leaves no timer of its own behind: a timer it ran,
/// started again from the other silo, delivers only what the new start
/// asked.
pub async fn a_timer_started_again_after_its_silo_drained_fires_once<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let beat = |n| adding(TIMER_PERIOD, Some(TIMER_PERIOD), n);
    time(right, 39, "beat", beat(1)).await;
    assert!(
        eventually(&binding, || async {
            count(right, 39).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    drain_fully(&running).await;
    time(left, 39, "beat", beat(RESTARTED)).await;
    let periods = 10;
    let gained = gained(&binding, left, 39, periods).await;
    assert_eq!(
        gained % RESTARTED,
        0,
        "the drained silo's timer still fires"
    );
    assert!(
        gained / RESTARTED <= periods + 1,
        "the timer fired more than once per period"
    );
}

/// The silo holding the claim of the reminder grain of counter `key`, as
/// the suite's directory tells `client`.
async fn reminders_held<B: Binding>(client: Client<Kit<B>>, key: u32) -> Option<KitPeer> {
    let holder = Holder {
        interface: Fingerprint::interface::<CounterReminders>(),
        key: counter_key(key),
    };
    directory(client, holder).await.ok().flatten()
}

/// Whether the reminder grains' store of the silo of `client` holds a table
/// for counter `key`.
async fn reminders_stored<B: Binding>(client: Client<Kit<B>>, key: u32) -> bool {
    let table = GrainId::<StoreApi<Reminders<CounterApi, CounterMail>>>::new(GrainId::new(key));
    let loaded = match client.request_local(&table, Load::new()).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    };
    assert!(loaded.is_ok(), "the reminder grains' store did not answer");
    loaded.is_ok_and(|loaded| loaded.is_some())
}

/// How many grains the clock of the silo of `client` holds an entry for.
async fn clock_slots<B: Binding>(client: Client<Kit<B>>) -> Result<usize, CallError> {
    let clock = GrainId::<ClockApi<Local>>::new(());
    match client.request_local(&clock, Slots).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    }
}

/// Stop the timer `name` of counter `key`, whose firing is on its way, so that
/// a drain waits for no host of its reminder grain. Nothing else may be armed
/// on the silo of `client`.
async fn disarm<B>(binding: &B, client: Client<Kit<B>>, key: u32, name: &'static str)
where
    B: Binding + SpawnLocal,
{
    time(client, key, name, Stop).await;
    let idle = eventually(binding, || async { clock_slots(client).await == Ok(0) });
    assert!(idle.await, "the clock kept an entry");
}

/// Check that nothing is left of the reminder grain of counter `key` on the
/// silo of `client`: no claim, no stored table, and no clock entry.
async fn reminders_gone<B: Binding>(binding: &B, client: Client<Kit<B>>, key: u32) {
    assert!(
        eventually(binding, || async {
            reminders_held(client, key).await.is_none()
        })
        .await,
        "the reminder grain of counter {key} stayed with nothing armed"
    );
    assert!(
        !reminders_stored(client, key).await,
        "the reminder grain of counter {key} left its table stored"
    );
    assert!(
        eventually(binding, || async { clock_slots(client).await == Ok(0) }).await,
        "the clock kept an entry"
    );
}

/// A counter's timers, stopped from the silo that started them, leave no
/// reminder grain behind: neither an activation holding a claim nor a
/// stored table.
pub async fn stopped_timers_leave_no_grain_no_claim_no_stored_value<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(
        left,
        40,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 40).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    assert!(
        reminders_held(left, 40).await.is_some(),
        "no reminder grain kept the timer"
    );
    time(left, 41, "once", adding(TIMER_PERIOD * 50, None, 1)).await;
    time(left, 40, "beat", Stop).await;
    time(left, 41, "once", Stop).await;
    for key in [40, 41] {
        reminders_gone(&binding, left, key).await;
    }
}

/// A one-shot timer that fired leaves no reminder grain behind.
pub async fn fired_one_shots_leave_nothing<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(left, 42, "once", adding(TIMER_PERIOD, None, 3)).await;
    assert!(eventually(&binding, || async { count(right, 42).await == Ok(3) }).await);
    reminders_gone(&binding, left, 42).await;
    assert_eq!(count(right, 42).await, Ok(3));
}

/// Due of the timer the stop scenarios arm on [`LEFT`]: long after its
/// reminder grain idled out.
const IDLED_OUT_DUE: Duration = Duration::from_millis(600);

/// Arm a one-shot on [`LEFT`] for counter `key`, let its reminder grain
/// idle out, then stop the timer from [`RIGHT`]: the stop is answered, and
/// a reminder grain on [`RIGHT`] took it.
async fn stop_from_right_after_idling_out<B: Binding + SpawnLocal>(
    binding: &B,
    (left, right): (Client<Kit<B>>, Client<Kit<B>>),
    key: u32,
) {
    time(left, key, "once", adding(IDLED_OUT_DUE, None, 1)).await;
    assert_eq!(reminders_held(left, key).await, Some(LEFT));
    assert!(
        eventually(binding, || async {
            reminders_held(left, key).await.is_none()
        })
        .await,
        "the reminder grain did not idle out"
    );
    time(right, key, "once", Stop).await;
    assert_eq!(reminders_held(left, key).await, Some(RIGHT));
}

/// A known limitation of stores of each silo's own: once a reminder grain
/// idled out, a stop taken by another silo misses the timer, whose table
/// stayed in the store of the silo that armed it, and the timer still fires
/// once there.
pub async fn stops_from_another_silo_miss_timers_kept_in_per_silo_stores<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, _running) = per_silo_cluster::<H>(binding.clone(), None);
    let clients = (Client::new(left), Client::new(right));
    stop_from_right_after_idling_out(&binding, clients, 50).await;
    binding.sleep(IDLED_OUT_DUE).await;
    assert!(
        eventually(&binding, || async { count(clients.0, 50).await == Ok(1) }).await,
        "the timer the stop missed did not fire"
    );
    binding.sleep(IDLED_OUT_DUE).await;
    assert_eq!(count(clients.0, 50).await, Ok(1), "the timer fired twice");
}

/// With a store all silos share, a stop taken by another silo after the
/// reminder grain idled out finds the timer, and nothing fires.
pub async fn stops_from_another_silo_win_with_a_shared_store<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let clients = (Client::new(left), Client::new(right));
    stop_from_right_after_idling_out(&binding, clients, 51).await;
    binding.sleep(IDLED_OUT_DUE * 2).await;
    assert_eq!(count(clients.0, 51).await, Ok(0), "the stopped timer fired");
    reminders_gone(&binding, clients.0, 51).await;
}

/// A timer whose reminder grain's silo drained before it was due still
/// fires, from the table a shared store kept, although the `Due` of the
/// drained silo's clock found no reminder grain to wake.
pub async fn timers_whose_due_finds_their_silo_drained_still_fire<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    time(right, 52, "once", adding(TIMER_PERIOD * 30, None, 1)).await;
    assert_eq!(reminders_held(right, 52).await, Some(RIGHT));
    drain_fully(&running).await;
    binding.sleep(TIMER_PERIOD * 60).await;
    assert!(
        eventually(&binding, || async { count(left, 52).await == Ok(1) }).await,
        "the timer was never woken after its Due was lost"
    );
}

/// Whether the sleeper task of the clock of the silo of `client` runs.
async fn clock_sleeping<B: Binding>(client: Client<Kit<B>>) -> Result<bool, CallError> {
    let clock = GrainId::<ClockApi<Local>>::new(());
    match client.request_local(&clock, Sleeping).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    }
}

/// Check, as soon as the drain of the silo of `drained` returned, that its
/// clock wakes no grain and its sleeper ended: whatever it was to wake was
/// handed over.
async fn clock_handed_over<B: Binding>(drained: Client<Kit<B>>) {
    assert_eq!(
        clock_slots(drained).await,
        Ok(0),
        "the drained silo's clock kept entries"
    );
    assert_eq!(
        clock_sleeping(drained).await,
        Ok(false),
        "the drained silo's clock kept its sleeper"
    );
}

/// A one-shot timer armed on a silo that drains before it is due is woken
/// on the silo its reminder grain lives on next, as the drain hands it
/// over, and fires there once, at its deadline.
pub async fn one_shots_armed_on_a_drained_silo_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let due = TIMER_PERIOD * 30;
    let armed = binding.now();
    time(right, 200, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 200).await, Some(RIGHT));
    drain_fully(&running).await;
    clock_handed_over(right).await;
    assert!(
        eventually(&binding, || async {
            reminders_held(left, 200).await == Some(LEFT) && clock_slots(left).await == Ok(1)
        })
        .await,
        "the reminder grain was not woken on the next silo"
    );
    assert_eq!(count(left, 200).await, Ok(0), "the timer fired early");
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 200).await == Ok(1) }).await,
        "the timer never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 200).await, Ok(1), "the timer fired twice");
}

/// Period of the timer whose schedule a drain must keep.
const SCHEDULE_PERIOD: Duration = Duration::from_millis(80);

/// A periodic timer keeps its schedule across a drain of the silo that
/// held its reminder grain: none of its firings is skipped and none
/// repeats. The drain saves the firings the reminder grain deferred as it
/// retires, so with a shared store no firing since the last save repeats;
/// only a final save that failed would make them repeat once, collapsed
/// into one.
pub async fn periodic_timers_keep_their_schedule_across_a_drain<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let period = SCHEDULE_PERIOD;
    time(right, 201, "beat", adding(period, Some(period), 1)).await;
    let armed = binding.now();
    binding
        .sleep((armed + period * 5 / 2).saturating_sub(binding.now()))
        .await;
    drain_fully(&running).await;
    clock_handed_over(right).await;
    binding
        .sleep((armed + period * 17 / 2).saturating_sub(binding.now()))
        .await;
    assert_eq!(
        count(left, 201).await,
        Ok(8),
        "the timer skipped or repeated a firing across the drain"
    );
}

/// A periodic timer firing every few milliseconds, so that a `Due` is on
/// its way while the silo holding its reminder grain drains, keeps firing
/// on the next silo.
pub async fn timers_firing_while_their_silo_drains_keep_firing<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    time(
        right,
        202,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 202).await.is_ok_and(|n| n >= 2)
        })
        .await
    );
    drain_fully(&running).await;
    clock_handed_over(right).await;
    let before = count(left, 202).await.unwrap_or(0);
    assert!(
        eventually(&binding, || async {
            count(left, 202).await.is_ok_and(|n| n >= before + 5)
        })
        .await,
        "the timer stopped firing after the drain"
    );
}

/// A stop sent after the drain of the silo that held a periodic timer's
/// reminder grain wins: the timer delivers no more, and nothing is left of
/// its reminder grain.
pub async fn stops_sent_after_a_drain_win<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    time(
        right,
        203,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 203).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    drain_fully(&running).await;
    clock_handed_over(right).await;
    time(left, 203, "beat", Stop).await;
    binding.sleep(TIMER_PERIOD * 5).await;
    let settled = count(left, 203).await;
    binding.sleep(TIMER_PERIOD * 20).await;
    assert_eq!(count(left, 203).await, settled, "the stopped timer fired");
    reminders_gone(&binding, left, 203).await;
}

/// How many grains' timers the drain scenario for many grains arms.
const MANY: u32 = 40;

/// The one-shot timers of many grains, armed on a silo that drains before
/// they are due, all move to the next silo and each fires once.
pub async fn timers_of_many_grains_all_move_at_a_drain<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let due = RESPONSE_TIMEOUT * 2;
    let keys = 300..300 + MANY;
    for key in keys.clone() {
        time(right, key, "once", adding(due, None, 1)).await;
    }
    let armed = binding.now();
    drain_fully(&running).await;
    clock_handed_over(right).await;
    let woken = usize::try_from(MANY).unwrap_or(usize::MAX);
    assert!(
        eventually(&binding, || async { clock_slots(left).await == Ok(woken) }).await,
        "{:?} of {MANY} reminder grains were woken on the next silo",
        clock_slots(left).await
    );
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    for key in keys {
        assert!(
            eventually(&binding, || async { count(left, key).await == Ok(1) }).await,
            "the timer of counter {key} did not fire once: {:?}",
            count(left, key).await
        );
    }
}

/// A one-shot timer armed on a silo just as it starts draining fires once,
/// whether its reminder grain took it before or after the drain began.
pub async fn timers_armed_as_their_silo_drains_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let reminders = Fingerprint::interface::<CounterReminders>();
    let taking_over = eventually(&binding, || async {
        directory(left, Advertises(LEFT, reminders)).await == Ok(Some(Hosting::Open))
    })
    .await;
    assert!(taking_over, "the other silo never advertised its reminders");
    time(right, 204, "warm", adding(TIMER_PERIOD * 300, None, 1)).await;
    let due = TIMER_PERIOD * 30;
    join(
        drain_fully(&running),
        time(right, 204, "once", adding(due, None, 10)),
    )
    .await;
    clock_handed_over(right).await;
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 204).await == Ok(10) }).await,
        "the timer armed as the silo drained did not fire once: {:?}",
        count(left, 204).await
    );
}

/// A known limitation of stores of each silo's own: a drain hands the
/// timers of the drained silo's reminder grains over, but their tables stay
/// in that silo's store, so the reminder grain woken on the next silo
/// finds none, the timers never fire, and nothing is left behind there.
pub async fn timers_of_a_drained_silo_with_its_own_store_are_lost<H: Harness>(binding: H::Binding) {
    let (left, right, running) = per_silo_cluster::<H>(binding.clone(), None);
    let (left, right) = (Client::new(left), Client::new(right));
    let due = TIMER_PERIOD * 30;
    time(right, 205, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 205).await, Some(RIGHT));
    drain_fully(&running).await;
    clock_handed_over(right).await;
    binding.sleep(due * 2).await;
    assert_eq!(
        count(left, 205).await,
        Ok(0),
        "the timer moved without its store"
    );
    reminders_gone(&binding, left, 205).await;
}

/// A drain cut short by its window while the reminder grains of the
/// drained silo still retire, or wait to be woken on the next silo: the
/// timers they keep still fire once, at their deadline.
pub async fn timers_of_a_drain_cut_short_still_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let due = TIMER_PERIOD * 30;
    let keys = 220..230;
    for key in keys.clone() {
        time(right, key, "once", adding(due, None, 1)).await;
    }
    let armed = binding.now();
    let cut = DrainConfig::builder().window(Some(Duration::ZERO)).build();
    let drained = running.drain(cut).await;
    assert!(drained.cut_short, "the drain was not cut short");
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    for key in keys {
        assert!(
            eventually(&binding, || async { count(left, key).await == Ok(1) }).await,
            "the timer of counter {key} did not fire once after a drain cut short: {:?}",
            count(left, key).await
        );
    }
}

/// A drain whose window passes while the `Due` handing a timer over waits
/// for the directory to say where its reminder grain lives next: the drain
/// gives that `Due` up, and the timer is still to fire once, at its
/// deadline, once the directory answers again.
pub async fn timers_whose_hand_over_waits_past_the_window_still_fire<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let due = RESPONSE_TIMEOUT * 2;
    time(right, 231, "once", adding(due, None, 1)).await;
    let armed = binding.now();
    assert!(
        eventually(&binding, || async {
            reminders_held(left, 231).await.is_none()
        })
        .await,
        "the reminder grain did not idle out"
    );
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    let window = DrainConfig::builder()
        .window(Some(TIMER_PERIOD * 5))
        .build();
    let drained = running.drain(window).await;
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert!(drained.cut_short, "the drain was not cut short");
    assert!(
        eventually(&binding, || async { count(left, 231).await == Ok(0) }).await,
        "the counter was not reachable once the directory answered: {:?}",
        count(left, 231).await
    );
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 231).await == Ok(1) }).await,
        "the timer whose hand-over was given up never fired: {:?}",
        count(left, 231).await
    );
}

/// Longer than any drain of the scenarios below may take.
const DRAINED: Duration = Duration::from_secs(10);

/// The last silo of a cluster drains without a window although a timer is
/// armed, and cleanly, as the timer's table outlives the silo. As the silos
/// here do not look through their store, the timer sleeps there until
/// something touches its reminder grain, and then fires once.
pub async fn last_silos_drain_while_timers_are_armed<H: Harness>(binding: H::Binding) {
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, ClusterConfig::default());
    let due = TIMER_PERIOD * 30;
    time(right, 206, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 206).await, Some(RIGHT));
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
    clock_handed_over(right).await;
    let left = late.join();
    advertised(&binding, left).await;
    binding.sleep(due * 2).await;
    assert_eq!(count(left, 206).await, Ok(0), "something woke the timer");
    time(left, 206, "other", adding(DRAINED * 100, None, 10)).await;
    assert!(
        eventually(&binding, || async { count(left, 206).await == Ok(1) }).await,
        "the timer did not fire once its reminder grain was touched"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 206).await, Ok(1), "the timer fired twice");
}

/// The last silo of a cluster drains cleanly, and hears of nothing it gave
/// up, although a timer's reminder grain retired before the turn of its firing
/// ended, whose outcome no silo takes then.
pub async fn last_silos_drain_cleanly_as_a_timer_fires<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let gates = (Some(saves), None, None, Some(Ear::Told(ear)), None);
    let config = ClusterConfig::default();
    let (right, running, _late) =
        gated_lone_silo::<H>(binding.clone(), Tuning::LOOSE, config, gates, None);
    time(right, HELD, "once", adding(TIMER_PERIOD, None, 1)).await;
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the timer did not fire");
    let retiring = async {
        let retired = eventually(&binding, || async {
            reminders_held(right, HELD).await.is_none()
        });
        assert!(retired.await, "the reminder grain did not retire");
        let _store_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
    };
    let drain = running.drain(DrainConfig::default());
    let (drained, ()) = join(ended_within(&binding, DRAINED, drain), retiring).await;
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert_eq!((drained, lost), (Some(Drained::default()), None));
}

/// The last silo of a cluster whose timers' tables end with it drains
/// without a window, and tells how many grains had timers.
pub async fn last_silos_tell_of_the_timers_that_end_with_them<H: Harness>(binding: H::Binding) {
    let (right, running, _late) = lone_silo::<H>(binding.clone(), true, ClusterConfig::default());
    for (key, name) in [(207, "one"), (207, "two"), (208, "one")] {
        time(right, key, name, adding(DRAINED * 100, None, 1)).await;
    }
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    let expected = Drained {
        unwoken: 2,
        ..Drained::default()
    };
    assert_eq!(drained, Some(expected));
    clock_handed_over(right).await;
}

/// A silo that joins while the last one drains, once that one gave up its
/// reminder grain, takes the timer over, which fires once.
pub async fn silos_joining_as_the_last_one_drains_take_its_timers<H: Harness>(binding: H::Binding) {
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, ClusterConfig::default());
    let due = RESPONSE_TIMEOUT * 2;
    time(right, 209, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 209).await, Some(RIGHT));
    let armed = binding.now();
    let joining = async {
        let released = eventually(&binding, || async {
            reminders_held(right, 209).await.is_none()
        });
        assert!(released.await, "the reminder grain did not retire");
        late.join()
    };
    let drain = running.drain(DrainConfig::default());
    let (drained, left) = join(ended_within(&binding, DRAINED, drain), joining).await;
    assert_eq!(drained, Some(Drained::default()));
    assert_eq!(reminders_held(right, 209).await, Some(LEFT));
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 209).await == Ok(1) }).await,
        "the timer never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 209).await, Ok(1), "the timer fired twice");
}

/// A directory that does not answer says nothing of who may host a grain:
/// the drain goes on telling the reminder grain for longer than a round, and
/// the silo that joins once the directory answers again takes the timer.
pub async fn drains_keep_timers_while_the_directory_is_silent<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .renew_every(RESPONSE_TIMEOUT / 5)
        .build();
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, config);
    time(right, 210, "late", adding(DRAINED * 100, None, 1)).await;
    let released = eventually(&binding, || async {
        reminders_held(right, 210).await.is_none()
    });
    assert!(released.await, "the reminder grain did not idle out");
    assert_eq!(directory(right, Outage(true)).await, Ok(()));
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    let drained = ended_within(&binding, RESPONSE_TIMEOUT * 4, drain.as_mut()).await;
    assert_eq!(drained, None, "the drain ended on a directory's silence");
    assert_eq!(directory(right, Outage(false)).await, Ok(()));
    let left = late.join();
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained.map(|drained| drained.unwoken), Some(0));
    assert!(
        eventually(&binding, || async {
            reminders_held(right, 210).await == Some(LEFT) && clock_slots(left).await == Ok(1)
        })
        .await,
        "the timer did not move once the directory answered"
    );
}

/// A grain is given up only once every answer during a whole response timeout
/// named no silo: a directory that was silent for the first part of it leaves
/// a silo that comes back after it as long as ever to take the timer.
pub async fn drains_count_the_wait_for_a_silo_from_when_the_directory_answers<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .renew_every(RESPONSE_TIMEOUT / 10)
        .fenced_retry(RESPONSE_TIMEOUT / 50)
        .build();
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, config);
    time(right, 211, "late", adding(DRAINED * 100, None, 1)).await;
    let released = eventually(&binding, || async {
        reminders_held(right, 211).await.is_none()
    });
    assert!(released.await, "the reminder grain did not idle out");
    assert_eq!(directory(right, Outage(true)).await, Ok(()));
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    let silent = RESPONSE_TIMEOUT * 9 / 10;
    let drained = ended_within(&binding, silent, drain.as_mut()).await;
    assert_eq!(drained, None, "the drain ended on a directory's silence");
    assert_eq!(directory(right, Outage(false)).await, Ok(()));
    let drained = ended_within(&binding, RESPONSE_TIMEOUT / 3, drain.as_mut()).await;
    assert_eq!(drained, None, "the silence counted as an answer");
    let left = late.join();
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
    assert_eq!(reminders_held(right, 211).await, Some(LEFT));
    assert_eq!(clock_slots(left).await, Ok(1), "the timer did not move");
}

/// Settings of a cluster whose directory misses the release of the grains a
/// drain retires: a silo soon tells it again what it did not hear.
fn missed_release() -> ClusterConfig {
    ClusterConfig::builder()
        .renew_every(RESPONSE_TIMEOUT / 10)
        .fenced_retry(RESPONSE_TIMEOUT / 50)
        .build()
}

/// Start `drain` while the directory fails, until the reminder grain of
/// counter `key` retired and its release was lost, and have the directory
/// answer again.
async fn release_lost<B: Binding>(
    binding: &B,
    right: Client<Kit<B>>,
    key: u32,
    drain: impl Future<Output = Drained> + Unpin,
) {
    assert_eq!(reminders_held(right, key).await, Some(RIGHT));
    assert_eq!(directory(right, Outage(true)).await, Ok(()));
    let drained = ended_within(binding, RESPONSE_TIMEOUT / 2, drain).await;
    assert_eq!(drained, None, "the drain ended without a directory");
    assert_eq!(reminders_held(right, key).await, Some(RIGHT));
    assert_eq!(directory(right, Outage(false)).await, Ok(()));
}

/// A directory that missed the release of a grain a drain retired goes on
/// naming the draining silo: that one releases it again, so that a silo
/// that joins takes the grain, its timer and its messages during the drain.
pub async fn drains_free_grains_whose_release_was_lost<H: Harness>(binding: H::Binding) {
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, missed_release());
    let due = RESPONSE_TIMEOUT * 2;
    assert_eq!(count(right, 212).await, Ok(0));
    time(right, 212, "once", adding(due, None, 1)).await;
    let armed = binding.now();
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    release_lost(&binding, right, 212, &mut drain).await;
    let left = late.join();
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
    assert_eq!(reminders_held(right, 212).await, Some(LEFT));
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 212).await == Ok(1) }).await,
        "the timer never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 212).await, Ok(1), "the timer fired twice");
}

/// The last silo of a cluster ends its drain although the directory missed
/// the release of a grain with a timer.
pub async fn last_silos_drain_although_a_release_was_lost<H: Harness>(binding: H::Binding) {
    let (right, running, _late) = lone_silo::<H>(binding.clone(), false, missed_release());
    time(right, 213, "late", adding(DRAINED * 100, None, 1)).await;
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    release_lost(&binding, right, 213, &mut drain).await;
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
}

/// The last silo drained again, after a turn outlasted its first drain and
/// left it fenced for good, still ends although a timer is armed.
pub async fn last_silos_left_fenced_drain_while_timers_are_armed<H: Harness>(binding: H::Binding) {
    let (right, running, _late) = lone_silo::<H>(binding.clone(), false, ClusterConfig::default());
    time(right, 214, "late", adding(DRAINED * 100, None, 1)).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT,
    };
    let grain = GrainId::<CounterApi>::new(215);
    assert!(right.post_local(&grain, busy).await.is_ok());
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let drained = running.drain(window).await;
    assert!(drained.cut_short, "the turn did not outlast the drain");
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
}

/// The one-shot timers of many grains move at a drain through views of the
/// directory whose mailboxes hold only a few requests: each still fires
/// once.
pub async fn timers_of_many_grains_move_through_a_narrow_directory<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        directory: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let due = RESPONSE_TIMEOUT * 2;
    let keys = 400..400 + MANY;
    for key in keys.clone() {
        time(right, key, "once", adding(due, None, 1)).await;
    }
    let armed = binding.now();
    drain_fully(&running).await;
    clock_handed_over(right).await;
    assert_eq!(
        clock_slots(left).await,
        Ok(usize::try_from(MANY).unwrap_or(usize::MAX)),
        "the drain returned before every reminder grain was woken on the next silo"
    );
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    for key in keys {
        assert!(
            eventually(&binding, || async { count(left, key).await == Ok(1) }).await,
            "the timer of counter {key} did not fire once: {:?}",
            count(left, key).await
        );
    }
}

/// A stop from another silo reaches its reminder grain as a call, which
/// the reminder grain takes at once while the grain of the timer is busy:
/// no turn of the reminder grain waits for that grain, so a busy grain
/// fills no reminder grain's mailbox. The timer fires no more once the
/// firing still on its way arrived.
pub async fn stops_from_another_silo_win_while_the_timer_s_grain_is_busy<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        reminders: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    time(
        left,
        241,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(left, 241).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    assert_eq!(reminders_held(left, 241).await, Some(LEFT));
    let plodding = RESPONSE_TIMEOUT / 2;
    let counter = GrainId::<CounterApi>::new(241);
    assert!(
        left.post_local(&counter, Plod { duration: plodding })
            .await
            .is_ok()
    );
    binding.sleep(TIMER_PERIOD * 6).await;
    let timer = GrainId::<CounterTimers>::new((GrainId::new(241), ReminderName::new("beat")));
    let asked = binding.now();
    let stopped = match right.request_local(&timer, Stop).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    };
    assert_eq!(stopped, Ok(()), "the reminder grain did not take the stop");
    assert!(
        binding.now() < asked + plodding / 2,
        "the stop waited for the busy grain of the timer"
    );
    binding.sleep(plodding).await;
    binding.sleep(TIMER_PERIOD * 5).await;
    let settled = count(left, 241).await;
    binding.sleep(TIMER_PERIOD * 10).await;
    assert_eq!(count(left, 241).await, settled, "the stopped timer fired");
}

/// A stop is taken at once while the firings of its reminder grain wait
/// for the grain of the timers on another silo: one for room in that
/// grain's mailbox, the other for a place among the requests on their way
/// to that silo. The stopped timer fires at most once more, and the other
/// one once.
pub async fn stops_win_while_the_timer_s_grain_is_busy_elsewhere<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (Client::new(left), Client::new(right));
    let plodding = RESPONSE_TIMEOUT / 2;
    let counter = GrainId::<CounterApi>::new(246);
    for duration in [plodding, Duration::ZERO] {
        assert!(right.post_local(&counter, Plod { duration }).await.is_ok());
    }
    time(left, 246, "kept", adding(TIMER_PERIOD, None, 1)).await;
    assert_eq!(reminders_held(left, 246).await, Some(LEFT));
    time(left, 246, "stopped", adding(TIMER_PERIOD, None, 1000)).await;
    binding.sleep(TIMER_PERIOD * 3).await;
    let asked = binding.now();
    time(left, 246, "stopped", Stop).await;
    assert!(
        binding.now() < asked + plodding / 2,
        "the stop waited for the busy grain of the timers"
    );
    binding.sleep(plodding).await;
    let counts = || async { count(right, 246).await.unwrap_or(0) };
    assert!(
        eventually(&binding, || async { counts().await % 1000 >= 3 }).await,
        "the firing on its way was lost: {}",
        counts().await
    );
    binding.sleep(TIMER_PERIOD * 20).await;
    let total = counts().await;
    assert!([3, 1003].contains(&total), "a timer fired twice: {total}");
}

/// A one-shot timer whose firing its grain had no room for as often as the
/// silo's firing attempts allow is given up: the timer is gone, its firing
/// never arrives, and the silo's undelivered hooks hear of it as a one-way
/// message its grain refused.
pub async fn one_shots_given_up_are_reported<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        firing_attempts: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let (left, _right, _running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let left = Client::new(left);
    let refused = count(left, REFUSED).await.unwrap_or(0);
    let counter = GrainId::<CounterApi>::new(243);
    let plodding = RESPONSE_TIMEOUT * 3;
    for duration in [plodding, Duration::ZERO] {
        assert!(left.post_local(&counter, Plod { duration }).await.is_ok());
    }
    time(left, 243, "once", adding(TIMER_PERIOD, None, 1000)).await;
    binding.sleep(plodding + TIMER_PERIOD * 5).await;
    assert!(
        eventually(&binding, || async {
            count(left, REFUSED).await == Ok(refused + 1)
        })
        .await,
        "the given-up firing was not reported: {:?}",
        count(left, REFUSED).await
    );
    reminders_gone(&binding, left, 243).await;
    binding.sleep(TIMER_PERIOD * 10).await;
    assert_eq!(
        count(left, 243).await,
        Ok(2),
        "the given-up firing arrived, or a plod was lost"
    );
}

/// Arm on [`LEFT`] a one-shot timer of counter `key`, which lives there or
/// `elsewhere`, on [`RIGHT`], delivering [`Fail`], whose turn always fails,
/// with two attempts, and check that the reminder grain gives it up and reports
/// it as lost, so that each attempt was a turn that failed rather than a
/// message taken into the counter's mailbox.
async fn failing_firing_is_given_up<H: Harness>(binding: H::Binding, elsewhere: bool, key: u32) {
    let tuning = Tuning {
        firing_attempts: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    let counter = if elsewhere { right } else { left };
    assert_eq!(count(counter, key).await, Ok(0));
    let lost = count(left, NEVER_RECEIVED).await.unwrap_or(0);
    let failing = Start::new(Schedule::once(TIMER_PERIOD), Counter::mail(Fail));
    time(left, key, "once", failing).await;
    assert_eq!(reminders_held(left, key).await, Some(LEFT));
    assert!(
        eventually(&binding, || async {
            count(left, NEVER_RECEIVED).await == Ok(lost + 1)
        })
        .await,
        "the firing whose turn failed was not delivered again and given up: {:?}",
        count(left, NEVER_RECEIVED).await
    );
    reminders_gone(&binding, left, key).await;
}

/// A firing whose grain on the same silo takes it but fails its turn is
/// delivered again: a firing is acknowledged by the turn that handles it.
pub async fn firings_whose_turn_fails_are_delivered_again<H: Harness>(binding: H::Binding) {
    failing_firing_is_given_up::<H>(binding, false, 244).await;
}

/// A firing whose grain on another silo takes it but fails its turn is
/// delivered again, as on the grain's own silo.
pub async fn firings_whose_turn_fails_elsewhere_are_delivered_again<H: Harness>(
    binding: H::Binding,
) {
    failing_firing_is_given_up::<H>(binding, true, 245).await;
}

/// A reminder grain whose silo drains is woken on a silo whose clock wakes
/// as many grains as it may: its timer fires still, once, as the drained
/// silo's clock, which the reminder grain does not answer while no clock
/// keeps its deadline, tells it again that it is due.
pub async fn timers_moved_onto_a_full_clock_still_fire<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        clock: Capacity::from_const(1),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    time(left, 206, "once", adding(TIMER_PERIOD * 200, None, 1)).await;
    let due = TIMER_PERIOD * 30;
    time(right, 207, "once", adding(due, None, 1)).await;
    drain_fully(&running).await;
    clock_handed_over(right).await;
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 207).await == Ok(1) }).await,
        "the timer moved onto a full clock never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 207).await, Ok(1), "the timer fired twice");
}

/// The lease settings of the fence scenarios for timers: a short lease, so
/// that a silo cut off from the directory is fenced within the scenario.
fn short_lease() -> ClusterConfig {
    ClusterConfig::builder()
        .lease(Duration::from_millis(100))
        .renew_every(Duration::from_millis(40))
        .fence_margin(Duration::from_millis(10))
        .fenced_retry(FENCE_MARGIN)
        .build()
}

/// A one-shot timer due while the silo holding its reminder grain is
/// fenced fires once that silo serves again: its clock's `Due` waits out
/// the fence and reaches the grain where it lives next.
pub async fn timers_due_while_their_silo_is_fenced_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, short_lease());
    let (left, right) = (Client::new(left), Client::new(right));
    let due = TIMER_PERIOD * 5;
    time(right, 208, "once", adding(due, None, 1)).await;
    running.fencer().fence();
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 208).await == Ok(1) }).await,
        "the timer due during the fence never fired"
    );
    binding.sleep(due * 4).await;
    assert_eq!(count(right, 208).await, Ok(1), "the timer fired twice");
}

/// A periodic timer whose reminder grain's silo is fenced keeps firing
/// once that silo serves again.
pub async fn periodic_timers_keep_firing_across_a_fence<H: Harness>(binding: H::Binding) {
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, short_lease());
    let (left, right) = (Client::new(left), Client::new(right));
    time(
        right,
        209,
        "beat",
        adding(TIMER_PERIOD, Some(TIMER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 209).await.is_ok_and(|n| n >= 2)
        })
        .await
    );
    running.fencer().fence();
    binding.sleep(TIMER_PERIOD * 5).await;
    let before = count(left, 209).await.unwrap_or(0);
    assert!(
        eventually(&binding, || async {
            count(left, 209).await.is_ok_and(|n| n >= before + 5)
        })
        .await,
        "the timer stopped firing after the fence"
    );
}

/// A one-shot timer due while the silo holding its retired reminder grain
/// cannot renew its lease, and stays fenced, past the response timeout
/// fires once all the same: the clock's `Due`, given up while it waited,
/// is sent again, and reaches the grain where it lives next.
pub async fn timers_due_while_their_silo_stays_fenced_past_the_response_timeout_fire_once<
    H: Harness,
>(
    binding: H::Binding,
) {
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, short_lease());
    let (left, right) = (Client::new(left), Client::new(right));
    let due = REMINDER_IDLE * 3;
    time(right, 211, "once", adding(due, None, 1)).await;
    binding.sleep(REMINDER_IDLE * 2).await;
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert!(
        eventually(&binding, || async { count(left, 211).await == Ok(1) }).await,
        "the timer whose Due was given up during the fence never fired: {:?}",
        count(left, 211).await
    );
    binding.sleep(due * 4).await;
    assert_eq!(count(right, 211).await, Ok(1), "the timer fired twice");
}

/// A timer whose reminder grain's silo is cut off from the directory for
/// good, as a silo that crashed is, fires on another silo that already runs,
/// once that silo's claims lapsed: its looks before then find the timer, and
/// lose nothing by not reaching it. The cut-off silo's clock cannot reach it.
pub async fn timers_of_a_silo_cut_off_for_good_fire_elsewhere<H: Harness>(binding: H::Binding) {
    let config = short_lease();
    let due = config.lease * 4;
    let tuning = Tuning {
        scan: Some(config.lease / 2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    time(right, 210, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 210).await, Some(RIGHT));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 210).await == Ok(1) }).await,
        "the timer of the cut-off silo never fired: {:?}",
        count(left, 210).await
    );
}

/// Grains subscribed to a stream on either silo hear what either silo
/// publishes on it, and nothing once they unsubscribe.
pub async fn subscribers_hear_items_from_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(left, 47, Listen { stream: 11 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, 48, Listen { stream: 11 }).await,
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
        ask::<_, CounterApi, _>(right, 48, Unlisten { stream: 11 }).await,
        Ok(true)
    );
    tick(right, 11, 2).await;
    assert!(eventually(&binding, || async { count(left, 47).await == Ok(7) }).await);
    assert_eq!(count(right, 48).await, Ok(5));
}

/// The suite's two silos, [`LEFT`] reaching counters and [`RIGHT`] hosting
/// them, with the grains of [`Ticks`] laid out as `ticks` says and items
/// offered at most `attempts` times; and where the test plans mishaps for
/// the requests to [`TickCounters`] that [`RIGHT`] reads, and hears of each
/// such request. Counter 61 on [`RIGHT`] listens to stream 21, whose grain
/// lives on [`LEFT`].
async fn handing_over<H: Harness>(
    binding: H::Binding,
    ticks: TickLayout,
    attempts: usize,
) -> (
    Client<Kit<H::Binding>>,
    Client<Kit<H::Binding>>,
    <<H::Binding as Binding>::Channels as Channels>::Sender<Mishap>,
    <<H::Binding as Binding>::Channels as Channels>::Receiver<Kind>,
) {
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, crossed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        unfollowed: false,
        interface: Fingerprint::interface::<TickCounters>(),
        plans,
        seen,
    };
    let tuning = Tuning {
        ticks,
        delivery_attempts: Capacity::from_const(attempts),
        ..Tuning::LOOSE
    };
    let roles = (Role::Remote, Role::Host);
    let config = ClusterConfig::default();
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        roles,
        None,
        config,
        tuning,
        (None, (None, None), Some(steer), None, None),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, 61, Listen { stream: 21 }).await,
        Ok(true)
    );
    let stream = Locate::new(
        Fingerprint::interface::<StreamApi<Ticks>>(),
        StreamApi::<Ticks>::VERSION,
        counter_key(21),
    );
    assert_eq!(directory(left, stream).await, Ok(Located::At(LEFT)));
    (left, right, plan, crossed)
}

/// Take every kind of request that crossed so far from `crossed` into
/// `kinds`.
fn crossed<B: Binding>(
    crossed: &mut <B::Channels as Channels>::Receiver<Kind>,
    kinds: &mut Vec<Kind>,
) -> usize {
    while let Some(kind) = B::Channels::try_recv(crossed) {
        kinds.push(kind);
    }
    kinds.len()
}

/// An item published on [`LEFT`] for subscribers that only [`RIGHT`] hosts,
/// laid out as `ticks` says, reaches them although the first attempt to
/// hand it to [`RIGHT`] meets `mishap`.
async fn handed_over_after<H: Harness>(binding: H::Binding, ticks: TickLayout, mishap: Mishap) {
    let (left, right, plan, mut seen) = handing_over::<H>(binding.clone(), ticks, 10).await;
    assert!(
        <H::Binding as Binding>::Channels::try_send(&plan, mishap).is_ok(),
        "the reader stopped"
    );
    tick(left, 21, 3).await;
    let mut kinds = Vec::new();
    let heard = eventually(&binding, || async { count(right, 61).await == Ok(3) }).await;
    let attempts = crossed::<H::Binding>(&mut seen, &mut kinds);
    assert!(heard, "{:?} after {kinds:?}", count(right, 61).await);
    assert!(attempts >= 2, "{kinds:?}");
}

/// An item for subscribers of a type that the publishing silo does not
/// know reaches them on the silo hosting them although the first attempt
/// to hand it over is lost on the way.
pub async fn items_for_unknown_subscribers_are_handed_over_again_when_lost<H: Harness>(
    binding: H::Binding,
) {
    handed_over_after::<H>(binding, TickLayout::SubscribersUnknownLeft, Mishap::Lose).await;
}

/// An item for subscribers of a type that the publishing silo does not
/// know reaches them on the silo hosting them although that silo declines
/// the first attempt to hand it over.
pub async fn items_for_unknown_subscribers_are_handed_over_again_when_refused<H: Harness>(
    binding: H::Binding,
) {
    handed_over_after::<H>(binding, TickLayout::SubscribersUnknownLeft, Mishap::Refuse).await;
}

/// An item for subscribers of a type that the publishing silo knows but
/// does not host reaches them on the silo hosting them although the first
/// attempt to hand it over is lost on the way.
pub async fn items_for_remote_subscribers_are_handed_over_again_when_lost<H: Harness>(
    binding: H::Binding,
) {
    handed_over_after::<H>(binding, TickLayout::SubscribersRight, Mishap::Lose).await;
}

/// An item for subscribers of a type that the publishing silo does not
/// know is handed over as many times as the silo's delivery attempts allow,
/// and no more, when every attempt is lost.
pub async fn items_for_unknown_subscribers_are_given_up_after_every_attempt<H: Harness>(
    binding: H::Binding,
) {
    const ATTEMPTS: usize = 3;
    let ticks = TickLayout::SubscribersUnknownLeft;
    let (left, right, plan, mut seen) = handing_over::<H>(binding.clone(), ticks, ATTEMPTS).await;
    for _attempt in 0..=ATTEMPTS {
        assert!(
            <H::Binding as Binding>::Channels::try_send(&plan, Mishap::Lose).is_ok(),
            "the reader stopped"
        );
    }
    tick(left, 21, 3).await;
    let mut kinds = Vec::new();
    let tried = eventually(&binding, || {
        ready(crossed::<H::Binding>(&mut seen, &mut kinds) >= ATTEMPTS)
    })
    .await;
    assert!(tried, "{kinds:?}");
    binding.sleep(Duration::from_millis(200)).await;
    assert_eq!(
        crossed::<H::Binding>(&mut seen, &mut kinds),
        ATTEMPTS,
        "{kinds:?}"
    );
    assert_eq!(count(right, 61).await, Ok(0));
}

/// The directory places no more grains on a drained silo, nor tells of its
/// drain any longer.
pub async fn drained_silos_are_named_no_more<H: Harness>(binding: H::Binding) {
    let (left, _right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let left = Client::new(left);
    advertised(&binding, left).await;
    drain_fully(&running).await;
    assert_eq!(hosts(left).await, Ok(Located::Nowhere));
}

/// A silo that starts to drain while the directory does not answer says so
/// once it answers again, while its grains still retire: the directory stops
/// naming it for grains well before the drain ends, and tells of the drain.
pub async fn drains_begun_during_a_directory_outage_show_once_it_answers<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(OUTAGE_LEASE)
        .renew_every(OUTAGE_LEASE / 10)
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 59;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let busy = Busy {
        duration: OUTAGE_LEASE,
    };
    let grain = GrainId::<CounterApi>::new(key);
    assert!(right.post_local(&grain, busy).await.is_ok());
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    let showing = async {
        binding.sleep(RETIRING).await;
        assert_eq!(hosts(left).await, Err(CallError::NoReply));
        assert_eq!(directory(left, Outage(false)).await, Ok(()));
        told_of_a_drain(&binding, left).await;
    };
    join(showing, drain_fully(&running)).await;
}

/// How long the lease of the silos of
/// [`drains_during_a_directory_outage_leave_once_it_answers`]
/// holds.
const OUTAGE_LEASE: Duration = Duration::from_millis(1000);

/// A drain whose window passed before it began, on a silo that runs no
/// activation, still waits for the directory to answer that the silo left,
/// when it answers: once the drain returned, the directory holds no lease of
/// the silo, so stopping the executor then leaves nothing behind.
pub async fn drains_past_their_window_still_leave_the_directory<H: Harness>(binding: H::Binding) {
    let (left, _right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let left = Client::new(left);
    advertised(&binding, left).await;
    assert_eq!(directory(left, Leases).await, Ok(2));
    let _cut_short_or_not = running
        .drain(DrainConfig::builder().window(Some(Duration::ZERO)).build())
        .await;
    assert_eq!(
        directory(left, Leases).await,
        Ok(1),
        "the drain returned before its silo left the directory"
    );
}

/// A drain of a silo that runs no turn returns at its window while the
/// directory does not answer, not once the drained silo gave up ending its
/// lease; and once the directory answers again, the drained silo leaves
/// it well before that lease runs out. That frees the claim of a grain that
/// retired meanwhile, whose release the directory never took.
pub async fn drains_during_a_directory_outage_leave_once_it_answers<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(OUTAGE_LEASE)
        .renew_every(OUTAGE_LEASE / 10)
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 59;
    let window = RETIRING * 2;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    let started = binding.now();
    let _cut_short_or_not = running
        .drain(DrainConfig::builder().window(Some(window)).build())
        .await;
    let took = binding.now().saturating_sub(started);
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert!(
        took < window + OUTAGE_LEASE / 2,
        "the drain took {took:?}, past its window"
    );
    let interface = Fingerprint::interface::<CounterApi>();
    let left_it = eventually(&binding, || async {
        directory(left, Leases).await == Ok(1)
            && directory(left, Locate::new(interface, 1, counter_key(key))).await
                == Ok(Located::At(LEFT))
    })
    .await;
    assert!(
        left_it,
        "the drained silo was still in the directory: {:?} leases, {:?} named",
        directory(left, Leases).await,
        directory(left, Locate::new(interface, 1, counter_key(key))).await,
    );
    assert!(settles_at(&binding, left, key, 4).await);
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
    binding.sleep(Duration::from_millis(100)).await;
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
        Err(CallError::Refused)
    );
}

/// The suite's two hosts, advertised, joined with `lease` and
/// `renew_every`, their counters' store holding at a [`SaveGate`].
async fn leased_cluster<H: Harness>(
    binding: &H::Binding,
    lease: Duration,
    renew_every: Duration,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(renew_every)
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let ((left, right, running), gated) = gated_cluster_with::<H>(binding.clone(), config);
    advertised(binding, Client::new(left)).await;
    ((left, right, running), gated)
}

/// Have counter [`HELD`] of `client` run a write turn, and wait until the
/// store, which tells `entering`, holds its save. It never does when the
/// silo is fenced.
async fn held_turn<B: Binding>(
    binding: &B,
    client: Client<Kit<B>>,
    entering: &mut <B::Channels as Channels>::Receiver<u32>,
) -> Option<teatro_silo::Awaiting<Kit<B>, u32>> {
    let held = client
        .request_local(&GrainId::<CounterApi>::new(HELD), Add(1))
        .await
        .ok();
    let entered = pin!(B::Channels::recv(entering));
    let patience = pin!(binding.sleep(RESPONSE_TIMEOUT));
    let Either::Left((Some(HELD), _)) = select(entered, patience).await else {
        unreachable!("the store never held a save");
    };
    held
}

/// Run a drain that `during` does not see end.
async fn while_draining<S: Silo>(running: &Running<S>, during: impl Future<Output = ()>) {
    let drain = pin!(running.drain(DrainConfig::default()));
    let Either::Left(((), _)) = select(pin!(during), drain).await else {
        unreachable!("the drain outlives the scenario");
    };
}

/// A silo whose directory stops answering as its drain starts is fenced
/// once its lease ends, not once the directory left every advertisement of
/// the drain unanswered: a write turn still running as another silo claims
/// its grain gets no reply.
pub async fn draining_silos_whose_directory_hangs_fence_in_time<H: Harness>(binding: H::Binding) {
    let renew_every = RESPONSE_TIMEOUT / 10;
    let ((left, right, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, renew_every * 4, renew_every).await;
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(count(right, NEAR).await, Ok(0));
    let held = held_turn(&binding, right, &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::CountersDraining)).await,
        Ok(())
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, NEAR, Activations).await,
        Ok(1),
        "the silo was fenced before its drain began"
    );
    while_draining(&running, async {
        let_go(&binding, left, HELD).await;
        drop(release);
        assert_eq!(reply(held).await, Err(CallError::NoReply));
    })
    .await;
}

/// A drain whose window passes while its directory hangs waits for one more
/// request at most, the one that ends the lease: not until each of the
/// silo's advertisements went unanswered.
pub async fn drains_past_their_window_stop_asking_a_directory_that_hangs<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), (mut entering, _release)) =
        leased_cluster::<H>(&binding, Duration::from_secs(60), Duration::from_secs(20)).await;
    let left = Client::new(left);
    let _held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::CountersDraining)).await,
        Ok(())
    );
    let window = RESPONSE_TIMEOUT / 10;
    let config = DrainConfig::builder().window(Some(window)).build();
    let started = binding.now();
    let drained = running.drain(config).await;
    let took = binding.now().saturating_sub(started);
    assert!(drained.cut_short, "the drain ended {drained:?}");
    assert!(
        took < window + RESPONSE_TIMEOUT * 2,
        "the drain waited {took:?} for the directory"
    );
}

/// A draining silo whose directory answers its renewals, but not all that it
/// advertises of its drain, keeps its lease and is not fenced: a turn its grain
/// runs is answered after more renewals, `renew_every` apart, than its claims
/// would have lasted without one.
pub async fn draining_silos_renew_their_lease_while_the_word_of_it_hangs<H: Harness>(
    binding: H::Binding,
) {
    let renew_every = RESPONSE_TIMEOUT / 50;
    let ((left, right, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, renew_every * 10, renew_every).await;
    let left = Client::new(left);
    let held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Draining)).await,
        Ok(())
    );
    while_draining(&running, async {
        let telling = eventually(&binding, || async {
            matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
        })
        .await;
        assert!(telling, "the silo never told of its drain");
        let before = directory(left, Renewals(RIGHT)).await.unwrap_or_default();
        let kept = eventually(&binding, || async {
            matches!(directory(left, Renewals(RIGHT)).await, Ok(now) if now >= before + 13)
        })
        .await;
        assert!(kept, "the silo stopped renewing its lease");
        drop(release);
        assert_eq!(reply(held).await, Ok(1));
    })
    .await;
}

/// A silo whose directory answers its renewals, but not its advertisements,
/// asks for them side by side and goes on renewing: it is not fenced, and a
/// turn its grain runs is answered after more renewals, `renew_every`
/// apart, than its claims would have lasted without one. Nor does it ask
/// again for an advertisement the directory has yet to answer. It may drain
/// meanwhile.
async fn renewing_while_advertisements_hang<H: Harness>(binding: H::Binding, drains: bool) {
    let renew_every = RESPONSE_TIMEOUT / 50;
    let ((left, right, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, renew_every * 10, renew_every).await;
    let left = Client::new(left);
    let held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Advert)).await,
        Ok(())
    );
    let renewed = async |times: usize| {
        let before = directory(left, Renewals(RIGHT)).await.unwrap_or_default();
        let renewed = eventually(&binding, || async {
            matches!(directory(left, Renewals(RIGHT)).await, Ok(now) if now >= before + times)
        })
        .await;
        assert!(renewed, "the silo stopped renewing its lease");
    };
    let hanging = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
    })
    .await;
    assert!(hanging, "the silo never advertised");
    let during = async {
        renewed(2).await;
        let hanging = directory(left, Unanswered(RIGHT)).await;
        assert!(
            matches!(hanging, Ok(hanging) if hanging >= 3),
            "one advertisement held up the others: {hanging:?}"
        );
        renewed(11).await;
        assert_eq!(directory(left, Repeated(RIGHT)).await, Ok(0));
        drop(release);
        assert_eq!(reply(held).await, Ok(1));
    };
    if drains {
        while_draining(&running, during).await;
    } else {
        during.await;
    }
}

/// A silo goes on renewing its lease while its advertisements hang.
pub async fn silos_renew_their_lease_while_advertisements_hang<H: Harness>(binding: H::Binding) {
    renewing_while_advertisements_hang::<H>(binding, false).await;
}

/// A silo that starts draining while its advertisements hang goes on
/// renewing its lease as it waits for them.
pub async fn draining_silos_renew_their_lease_while_advertisements_hang<H: Harness>(
    binding: H::Binding,
) {
    renewing_while_advertisements_hang::<H>(binding, true).await;
}

/// A silo whose lease lapsed advertises again as soon as a renewal told it
/// so, even while other advertisements hang: the directory names it again
/// before it is asked for another renewal. Nor do those that hung wait for
/// one: the silo asks for them again as soon as it gave them up, and not
/// before.
pub async fn silos_whose_lease_lapsed_are_found_again_at_once<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(RESPONSE_TIMEOUT * 3 / 4)
        .build();
    let (left, _right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let left = Client::new(left);
    advertised(&binding, left).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Advert)).await,
        Ok(())
    );
    let hanging = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
    })
    .await;
    assert!(hanging, "the silo never advertised");
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    // The only advertisement that does not hang.
    let counters = Fingerprint::interface::<CounterApi>();
    let found = eventually(&binding, || hosted(left, counters, 0)).await;
    assert!(found, "no silo advertised counters again");
    assert_eq!(directory(left, Renewals(RIGHT)).await, Ok(1));
    let before = directory(left, Unanswered(RIGHT)).await.unwrap_or_default();
    let again = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > before)
    })
    .await;
    assert!(again, "the silo never asked again for what hung");
    assert_eq!(
        directory(left, Renewals(RIGHT)).await,
        Ok(1),
        "what hung waited for another renewal"
    );
    assert_eq!(directory(left, Repeated(RIGHT)).await, Ok(0));
}

/// A drain waits until the silo tried once to tell the directory of it, and
/// not for another try when that goes unanswered. The suite's directory then
/// answers nothing that writes either, so the drain waits a response timeout
/// each, one after the other: for its word, for the pinned directory to finish
/// anything, and for the answer to its leaving.
pub async fn drains_return_while_the_word_of_them_hangs<H: Harness>(binding: H::Binding) {
    let renew_every = RESPONSE_TIMEOUT / 50;
    let ((left, _right, running), _gated) =
        leased_cluster::<H>(&binding, renew_every * 10, renew_every).await;
    let left = Client::new(left);
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Draining)).await,
        Ok(())
    );
    let started = binding.now();
    let drain = pin!(running.drain(DrainConfig::default()));
    let limit = pin!(binding.sleep(RESPONSE_TIMEOUT * 5));
    assert!(
        matches!(select(drain, limit).await, Either::Left(_)),
        "the drain waited for every answer"
    );
    let took = binding.now().saturating_sub(started);
    assert!(
        took >= RESPONSE_TIMEOUT * 3,
        "the drain took {took:?}, and did not wait for its word"
    );
    assert!(matches!(directory(left, Unanswered(RIGHT)).await, Ok(hung) if hung > 0));
}

/// A silo that renews its lease only as it ends is fenced each time, and
/// serves again each time the directory confirms the renewal.
pub async fn silos_renewing_as_their_lease_ends_serve_again<H: Harness>(binding: H::Binding) {
    let lease = RESPONSE_TIMEOUT / 10;
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(lease)
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let renewed = eventually(&binding, || async {
        matches!(directory(left, Renewals(RIGHT)).await, Ok(renewals) if renewals >= 3)
    })
    .await;
    assert!(renewed, "the silo stopped renewing its lease");
    let served = eventually(&binding, || async { count(right, 12).await == Ok(0) }).await;
    assert!(served, "the renewed silo stayed fenced");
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

/// A silo told that its lease lapsed is fenced before it advertises again,
/// even when the directory then leaves the advertisements unanswered: a turn
/// still running once another silo took its grain gets no reply.
pub async fn silos_whose_lease_lapsed_fence_before_they_advertise<H: Harness>(binding: H::Binding) {
    let ((left, right, _running), (mut entering, release)) =
        leased_cluster::<H>(&binding, Duration::from_secs(60), RESPONSE_TIMEOUT / 25).await;
    let left = Client::new(left);
    let held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(directory(left, LapseThenHang(RIGHT)).await, Ok(()));
    let advertising = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
    })
    .await;
    assert!(advertising, "the silo never advertised again");
    let_go(&binding, left, HELD).await;
    drop(release);
    assert_eq!(reply(held).await, Err(CallError::NoReply));
}

/// A silo whose directory granted it another lease, but whose answer saying
/// so was lost, learns of the lapse with the next answer: it fences its
/// grains, and a silo that took one over is the only one to run it.
pub async fn silos_that_miss_the_answer_about_a_lapse_fence_with_the_next<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, LapseUnheard(RIGHT)).await, Ok(()));
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Add(1)).await, Ok(2));
    // The answer to the first renewal is lost, and the third is asked only
    // once the silo heard the second.
    let answered = eventually(&binding, || async {
        matches!(directory(left, Renewals(RIGHT)).await, Ok(renewals) if renewals >= 3)
    })
    .await;
    assert!(answered, "the silo stopped renewing its lease");
    assert_eq!(count(right, 12).await, Ok(2), "two silos run the counter");
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(3));
    assert_eq!(count(left, 12).await, Ok(3));
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Activations).await, Ok(2));
}

/// Have the suite's directory know [`RIGHT`] by a name, and then a later run
/// that starts under the same name, [`GONE`], which nobody runs.
async fn supersede<B: Binding>(client: Client<Kit<B>>, config: &ClusterConfig) {
    let join = Join {
        name: Some(String::from("host")),
        lease: config.lease,
        renew_every: config.renew_every,
    };
    for run in [RIGHT, GONE] {
        assert_eq!(directory_as(client, run, join.clone()).await, Ok(()));
    }
}

/// Wait until the silo of `client`, where counter `key` ran, serves it no
/// more, being fenced. A call the fence catches in the mailbox may fail in
/// another way than those after it.
async fn fenced<B: Binding>(binding: &B, client: Client<Kit<B>>, key: u32) {
    let refused = eventually(binding, || async move { count(client, key).await.is_err() }).await;
    assert!(refused, "the superseded silo went on serving");
}

/// A silo superseded by a later run of its name fences with its next
/// renewal, long before its lease would have run out, and runs nothing for as
/// long as the later run lives. Once that left, it hosts grains again.
pub async fn superseded_silos_stay_fenced_until_the_later_run_left<H: Harness>(
    binding: H::Binding,
) {
    let config = fenced_config(FENCE_MARGIN);
    let (left, right, _running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        config.clone(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    supersede(left, &config).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Add(1)).await, Ok(2));
    fenced(&binding, right, 12).await;
    for key in [12, 22] {
        assert_eq!(
            ask::<_, CounterApi, _>(right, key, Add(1)).await,
            Err(CallError::Refused)
        );
    }
    assert_eq!(count(left, 12).await, Ok(2));

    assert_eq!(directory_as(left, GONE, Leave).await, Ok(()));
    let hosts = eventually(&binding, || async {
        ask::<_, CounterApi, _>(right, 23, Get).await == Ok(0)
    })
    .await;
    assert!(hosts, "the silo stayed fenced after the later run left");
    let holder = Holder {
        interface: Fingerprint::interface::<CounterApi>(),
        key: counter_key(23),
    };
    assert_eq!(directory(left, holder).await, Ok(Some(RIGHT)));
    assert_eq!(count(right, 12).await, Ok(2));
    assert_eq!(count(right, 22).await, Ok(0));
}

/// The claims of a superseded silo count as lapsed from the renewal that
/// said so: a turn still running then gets no reply. Its drain ends, and
/// leaves the later run in the directory.
pub async fn drains_of_superseded_silos_end<H: Harness>(binding: H::Binding) {
    let config = fenced_config(FENCE_MARGIN);
    let ((left, right, running), (mut entering, release)) =
        gated_cluster_with::<H>(binding.clone(), config.clone());
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(count(right, 12).await, Ok(0));
    let held = held_turn(&binding, right, &mut entering).await;
    supersede(left, &config).await;
    fenced(&binding, right, 12).await;
    drop(release);
    assert_eq!(reply(held).await, Err(CallError::NoReply));
    // The silo gives up a message as it is superseded, which a drain that
    // begins at the same instant of a paused clock counts. The clock moves
    // only once the silo is idle, so this puts the loss before the drain.
    binding.sleep(FENCE_MARGIN).await;
    let drain = pin!(running.drain(DrainConfig::default()));
    let limit = pin!(binding.sleep(RESPONSE_TIMEOUT * 5));
    let Either::Left((drained, _)) = select(drain, limit).await else {
        unreachable!("the drain of a superseded silo ends");
    };
    assert!(!drained.cut_short, "the drain ended {drained:?}");
    assert_eq!(directory(left, Leases).await, Ok(2));
}

/// A fenced silo serves nothing more from the activations it retired: not
/// a request reaching one still finishing its turn, nor one coming while
/// it winds down, which would otherwise start an activation following it
/// without the directory giving the grain to the silo again.
pub async fn fenced_silos_serve_nothing_more<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    let busy = Duration::from_millis(200);
    let (_finished, asked) = join(
        ask::<_, CounterApi, _>(right, 12, Busy { duration: busy }),
        async {
            binding.sleep(busy / 4).await;
            running.fencer().fence();
            binding.sleep(busy / 4).await;
            let during = ask::<_, CounterApi, _>(right, 12, Get).await;
            binding.sleep(busy).await;
            (during, ask::<_, CounterApi, _>(right, 12, Get).await)
        },
    )
    .await;
    let refused = Err(CallError::Refused);
    assert_eq!(asked, (refused, refused));
}

/// A fenced silo starts no activation following one that closed its
/// mailbox, while that one's retirement has not reached its activator yet,
/// unless the directory gives the silo the grain again.
pub async fn fenced_silos_claim_again_before_following_closed_activations<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        config,
        tuning,
        Some(gate),
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(Duration::from_millis(50)).await;
    running.fencer().fence();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the fenced activation never saved its deferred turn"
    );
    let (asked, ()) = join(ask::<_, CounterApi, _>(right, HELD, Get), async move {
        binding.sleep(RESPONSE_TIMEOUT / 4).await;
        drop(release);
    })
    .await;
    assert_eq!(asked, Err(CallError::Refused));
}

/// Where a scenario learns which key reached the counters' [`SaveGate`],
/// and the sender that lets each through, or all once dropped.
type Gated<B> = (
    <<B as Binding>::Channels as Channels>::Receiver<u32>,
    <<B as Binding>::Channels as Channels>::Sender<()>,
);

/// The suite's two hosts, with a lease that outlasts the scenario, fences
/// that stop serving and senders that ask again within a few
/// milliseconds, counters deferring up to a hundred turns, and their store
/// holding at a [`SaveGate`].
fn gated_cluster<H: Harness>(binding: H::Binding) -> (Pair<H::Binding>, Gated<H::Binding>) {
    gated_cluster_with::<H>(binding, fenced_config(FENCE_MARGIN))
}

/// How the silos of the fence scenarios join their cluster: their leases
/// outlast the scenario, a fenced silo stops serving `margin` before its
/// claims lapse, and senders ask again within a few milliseconds.
fn fenced_config(margin: Duration) -> ClusterConfig {
    ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(margin)
        .fenced_retry(FENCE_MARGIN)
        .build()
}

/// [`gated_cluster`], joined as `config` says.
fn gated_cluster_with<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let roles = (Role::Host, Role::Host);
    let pair = tuned_cluster::<H>(binding, roles, None, config, tuning, Some(gate), None);
    (pair, (entering, release))
}

/// How many requests a scenario queues behind a turn still running.
const QUEUED: u32 = 4;

/// How long before its claims lapse a fenced silo of the fence scenarios
/// stops serving, and how long their senders wait at least before asking
/// again where a grain lives.
const FENCE_MARGIN: Duration = Duration::from_millis(5);

/// The reply `asked` awaits, if it was sent: refused otherwise.
async fn reply<B: Binding, T: 'static>(
    asked: Option<teatro_silo::Awaiting<Kit<B>, T>>,
) -> Result<T, CallError> {
    match asked {
        Some(awaiting) => awaiting.reply().await,
        None => Err(CallError::Refused),
    }
}

/// A fenced activation finishes the turn it is running, even past the
/// fence's deadline, and hands every request queued behind it to the
/// grain's next activation, which serves each once. The turn is saved, but
/// as that ended after the silo's claims lapsed, its caller gets no reply.
pub async fn fenced_activations_hand_their_queued_requests_on<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(right.request_local(&held, Add(1)).await.ok());
    }
    running.fencer().fence();
    let_go(&binding, Client::new(left), NEAR).await;
    drop(release);
    assert_eq!(reply(plodding).await, Err(CallError::NoReply));
    for asked in queued {
        assert!(reply(asked).await.is_ok(), "a queued request had no reply");
    }
    let total = 1 + QUEUED;
    assert!(
        eventually(
            &binding,
            || async move { count(right, HELD).await == Ok(total) }
        )
        .await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Activations).await,
        Ok(2)
    );
}

/// A fenced activation lets the reads it is running finish, even past the
/// fence's deadline, still saves the turns it deferred, and hands the
/// requests queued behind the reads to the grain's next activation, which
/// starts from what it saved.
pub async fn fenced_activations_finish_reads_and_save_deferred_turns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    let held = GrainId::<CounterApi>::new(HELD);
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    let slow = Slow {
        duration: RESPONSE_TIMEOUT / 2,
    };
    let reading = right.request_local(&held, slow).await.ok();
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(right.request_local(&held, Note { n: 1 }).await.ok());
    }
    running.fencer().fence();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the fenced activation never saved its deferred turn"
    );
    drop(release);
    assert_eq!(reply(reading).await, Ok(1));
    for asked in queued {
        assert!(reply(asked).await.is_ok(), "a queued request had no reply");
    }
    let total = 1 + QUEUED;
    assert!(
        eventually(
            &binding,
            || async move { count(right, HELD).await == Ok(total) }
        )
        .await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Activations).await,
        Ok(2)
    );
}

/// A fenced activation lets the reads it is running finish, even past the
/// fence's deadline: each one's request went to the grain, so it could not
/// be handed on, and its caller gets its reply.
pub async fn fenced_activations_finish_the_reads_they_run<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), _gated) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    let slow = Slow {
        duration: RESPONSE_TIMEOUT / 2,
    };
    let reading = right
        .request_local(&GrainId::<CounterApi>::new(12), slow)
        .await
        .ok();
    assert_eq!(count(right, 12).await, Ok(1));
    running.fencer().fence();
    let read = match reading {
        Some(awaiting) => awaiting.reply().await,
        None => Ok(0),
    };
    assert_eq!(read, Ok(1));
    assert!(eventually(&binding, || async move { count(right, 12).await == Ok(1) }).await);
}

/// A claim whose answer reaches a silo after it was fenced may predate the
/// fence, even once the silo renewed its lease: the silo claims the grain
/// again before an activation serves it.
pub async fn claims_answered_after_a_fence_are_made_again<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (spawn_entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, spawn_released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered: spawn_entered,
        release: spawn_released,
    };
    let gates = (None, (None, None), None, Some(claims), Some(spawns));
    let roles = (Role::Host, Role::Host);
    let (left, silo, running) = steered_cluster::<H>(
        binding.clone(),
        roles,
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        gates,
    );
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    // The next task of the silo is the one that reads the claim's answer.
    assert!(<H::Binding as Binding>::Channels::try_send(&holds, ()).is_ok());
    let fenced = async {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut entering).await,
            Some(CLAIMED),
            "the grain was never claimed"
        );
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut held).await,
            Some(()),
            "the claim's answer was not held"
        );
        let _claim_answered = <H::Binding as Binding>::Channels::try_send(&release, ());
        running.fencer().fence();
        // A fenced silo claims nothing: a claim of another grain tells that
        // the lease was renewed.
        let (_stalled, ()) = join(ask::<_, CounterApi, _>(right, STALLED, Add(1)), async {
            assert_eq!(
                <H::Binding as Binding>::Channels::recv(&mut entering).await,
                Some(STALLED),
                "the fence was never lifted"
            );
            drop(release);
            drop(unhold);
        })
        .await;
    };
    let (added, ()) = join(ask::<_, CounterApi, _>(right, CLAIMED, Add(1)), fenced).await;
    assert_eq!(added, Ok(1));
    let claimed =
        core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut entering))
            .any(|counter| counter == CLAIMED);
    assert!(
        claimed,
        "a claim answered after the fence was not made again"
    );
}

/// The suite's two hosts, with a lease that outlasts the scenario, renewed
/// every `renew_every`, and counters retiring after `idle`; [`RIGHT`] with a
/// [`HeldDirectory`] that holds claims at the gate returned.
fn claiming_cluster<H: Harness>(
    binding: H::Binding,
    renew_every: Duration,
    idle: Option<Duration>,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(renew_every)
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered,
        release: released,
    };
    let gates = (None, (None, None), None, Some(claims), None);
    let roles = (Role::Host, Role::Host);
    let pair = steered_cluster::<H>(binding, roles, idle, config, Tuning::LOOSE, gates);
    (pair, (entering, release))
}

/// A silo that retires a grain and is asked for it again at once claims it
/// anew, and holds it even when the directory serves the release of its
/// former claim after the new one.
pub async fn grains_claimed_again_outlive_a_late_release<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, _running), (mut entering, _release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, Some(IDLE));
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, OVERTAKEN, Add(1)).await,
        Ok(1)
    );
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(OVERTAKEN),
        "the idle grain was never released"
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, OVERTAKEN, Add(1)).await,
        Ok(2)
    );
    assert_eq!(
        claims_as(left, LEFT, OVERTAKEN).await,
        Ok(Err(Claimed(RIGHT))),
        "the late release freed a grain its silo had claimed again"
    );
}

/// A silo that claims a grain once more, as the directory left the first
/// claim unanswered for long, gives back the later claim once the grain
/// retired, though its activation started under the earlier one.
pub async fn grains_claimed_twice_are_given_back<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, _running), (_entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, Some(IDLE));
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let unanswered = ask::<_, CounterApi, _>(right, CLAIMED, Add(1)).await;
    assert!(unanswered.is_err(), "{unanswered:?} without a claim");
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    let (added, ()) = join(ask::<_, CounterApi, _>(right, CLAIMED, Add(1)), async {
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        drop(release);
    })
    .await;
    assert!(added.is_ok(), "{added:?}");
    let freed = eventually(&binding, || async move {
        matches!(claims_as(left, LEFT, CLAIMED).await, Ok(Ok(())))
    });
    assert!(freed.await, "a claim of the retired grain still stands");
}

/// The answer to a claim that a silo asked before its last one settles
/// nothing: told late that its first claim failed, the silo still waits for
/// the second, and holds the grain under that one.
pub async fn answers_to_an_earlier_claim_settle_nothing<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, _running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let pause = RESPONSE_TIMEOUT / 10;
    let first = ask::<_, CounterApi, _>(right, STALLED, Add(1)).await;
    assert!(first.is_err(), "{first:?} without a claim");
    let first_claim = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(first_claim, Some(STALLED));
    binding.sleep(pause).await;
    let later = async {
        binding.sleep(pause).await;
        let _first_claim_refused = <H::Binding as Binding>::Channels::try_send(&release, ());
        let second_claim = <H::Binding as Binding>::Channels::recv(&mut entering).await;
        assert_eq!(second_claim, Some(STALLED));
        binding.sleep(pause).await;
        let granting = async {
            binding.sleep(pause).await;
            let _second_claim_granted = <H::Binding as Binding>::Channels::try_send(&release, ());
        };
        join(ask::<_, CounterApi, _>(right, STALLED, Add(1)), granting)
            .await
            .0
    };
    let (_second, third) = join(ask::<_, CounterApi, _>(right, STALLED, Add(1)), later).await;
    assert!(third.is_ok(), "{third:?}");
    for _ in 0..10 {
        assert_eq!(
            claims_as(left, LEFT, STALLED).await,
            Ok(Err(Claimed(RIGHT))),
            "another silo may claim a grain that runs"
        );
        binding.sleep(Duration::from_millis(5)).await;
    }
}

/// Have `right` claim `counter` once more while its fenced activation still
/// runs a turn of `duration`, and hold that claim at the gate: nobody waits
/// for the grain any more. Hands back the reply to that turn, which gets
/// none if it ends after the claims lapsed.
async fn claim_beside_a_fenced_turn<H: Harness>(
    binding: &H::Binding,
    right: Client<Kit<H::Binding>>,
    fencer: &teatro_silo::Fencer<Kit<H::Binding>>,
    entering: &mut <<H::Binding as Binding>::Channels as Channels>::Receiver<u32>,
    (counter, duration): (u32, Duration),
) -> Option<teatro_silo::Awaiting<Kit<H::Binding>, ()>> {
    let busy = Busy { duration };
    let grain = GrainId::<CounterApi>::new(counter);
    let ending = right.request_local(&grain, busy).await.ok();
    // One fenced before its turn began would hand it to the next activation.
    binding.sleep(duration / 4).await;
    fencer.fence();
    let claimed_again = matches!(
        select(
            pin!(ask::<_, CounterApi, _>(right, counter, Add(1))),
            pin!(<H::Binding as Binding>::Channels::recv(entering)),
        )
        .await,
        Either::Right((Some(held), _)) if held == counter
    );
    assert!(claimed_again, "the grain was never claimed again");
    ending
}

/// A claim granted once the silo was fenced is given back itself, not only
/// the former claim of the activation that is still ending: another silo may
/// claim the grain once that one ended, rather than once the lease ran out.
pub async fn claims_granted_while_fenced_are_given_back<H: Harness>(binding: H::Binding) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let fencer = running.fencer();
    let turn = (REGAINED, RETIRING);
    let _ending =
        claim_beside_a_fenced_turn::<H>(&binding, right, &fencer, &mut entering, turn).await;
    fencer.fence();
    drop(release);
    let freed = eventually(&binding, || async move {
        matches!(claims_as(left, LEFT, REGAINED).await, Ok(Ok(())))
    });
    assert!(freed.await, "the claim granted while fenced still stands");
}

/// A message taken in for a grain retiring from a draining silo reaches the
/// grain on another silo, although the silo's last claim of it got no answer
/// and stood all the same.
pub async fn unanswered_claims_do_not_keep_a_grain_on_a_draining_silo<H: Harness>(
    binding: H::Binding,
) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let grain = GrainId::<CounterApi>::new(UNANSWERED);
    let busy = Busy {
        duration: RESPONSE_TIMEOUT,
    };
    let ending = right.request_local(&grain, busy).await.ok();
    running.fencer().fence();
    let (added, ()) = join(ask::<_, CounterApi, _>(right, UNANSWERED, Add(1)), async {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut entering).await,
            Some(UNANSWERED),
            "the grain was never claimed again"
        );
        drop(release);
    })
    .await;
    assert!(added.is_err(), "{added:?} without an answer to the claim");
    let (posted, ()) = join(
        async {
            binding.sleep(RESPONSE_TIMEOUT / 10).await;
            right.post_local(&grain, Add(1)).await.is_ok()
        },
        drain_fully(&running),
    )
    .await;
    assert_eq!(reply(ending).await, Err(CallError::NoReply));
    assert!(posted, "the one-way message was refused at once");
    assert!(settles_at(&binding, left, UNANSWERED, 1).await);
    assert_eq!(count(left, REFUSED).await, Ok(0));
}

/// The claim of an activation that ends while the directory is asked about
/// its grain again is given back, although that claim got no answer: while
/// the silo drains, another one may claim the grain.
pub async fn activations_ending_while_the_directory_is_asked_leave_no_claim<H: Harness>(
    binding: H::Binding,
) {
    let renew_every = Duration::from_millis(10);
    let ((left, silo, running), (mut entering, release)) =
        claiming_cluster::<H>(binding.clone(), renew_every, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let lasting = Busy {
        duration: RESPONSE_TIMEOUT * 4,
    };
    let other = GrainId::<CounterApi>::new(QUEUEING);
    let lasting = right.request_local(&other, lasting).await.ok();
    assert!(lasting.is_some(), "the drain has no turn to wait for");
    let turn = (UNANSWERED, RETIRING);
    let fencer = running.fencer();
    let ending =
        claim_beside_a_fenced_turn::<H>(&binding, right, &fencer, &mut entering, turn).await;
    assert_eq!(reply(ending).await, Err(CallError::NoReply));
    binding.sleep(RETIRING / 4).await;
    let mut draining = pin!(running.drain(DrainConfig::default()));
    let freed = async {
        binding.sleep(RETIRING / 4).await;
        drop(release);
        eventually(&binding, || async move {
            matches!(claims_as(left, LEFT, UNANSWERED).await, Ok(Ok(())))
        })
        .await
    };
    let freed = matches!(
        select(&mut draining, pin!(freed)).await,
        Either::Right((true, _))
    );
    assert!(freed, "the draining silo kept its claim");
    let _drained = draining.await;
}

/// A silo keeps the claim of a grain while a fenced activation of it still
/// runs a turn, although a drain started before the directory granted that
/// claim: no other silo runs the grain beside that turn, and the message that
/// caused the claim is served by the grain's next activation.
pub async fn draining_silos_keep_the_claims_of_fenced_turns<H: Harness>(binding: H::Binding) {
    let (saving, mut saves) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (let_save, held_save) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (claiming, mut claims) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (grant, granted) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saving = SaveGate {
        entered: saving,
        release: held_save,
    };
    let claiming = SaveGate {
        entered: claiming,
        release: granted,
    };
    let gates = (Some(saving), (None, None), None, Some(claiming), None);
    let roles = (Role::Host, Role::Host);
    let config = fenced_config(FENCE_MARGIN);
    let (left, silo, running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, Tuning::LOOSE, gates);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let grain = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let turn = right.request_local(&grain, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut saves).await,
        Some(HELD),
        "the turn never saved"
    );
    running.fencer().fence();
    let mut posting = pin!(right.post_local(&grain, Add(1)));
    let claimed_again = matches!(
        select(
            &mut posting,
            pin!(<H::Binding as Binding>::Channels::recv(&mut claims)),
        )
        .await,
        Either::Right((Some(HELD), _))
    );
    assert!(claimed_again, "the grain was never claimed again");
    let mut draining = pin!(running.drain(DrainConfig::default()));
    let started = select(&mut draining, ready(())).await;
    assert!(
        matches!(started, Either::Right(_)),
        "the drain did not wait for the turn"
    );
    drop(grant);
    assert!(posting.await.is_ok(), "the message was refused");
    assert_eq!(
        claims_as(left, LEFT, HELD).await,
        Ok(Err(Claimed(RIGHT))),
        "another silo may claim a grain whose turn still runs"
    );
    drop(let_save);
    assert_eq!(reply(turn).await, Err(CallError::NoReply));
    let drained = draining.await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
    assert!(settles_at(&binding, left, HELD, 2).await);
    assert_eq!(
        ask::<_, CounterApi, _>(left, HELD, Activations).await,
        Ok(2)
    );
}

/// A grain whose activation a fence retired is claimed again by its next
/// caller and served by a fresh activation, which starts from what the
/// fenced one saved last.
pub async fn fenced_grains_are_served_again_once_claimed<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), _gated) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, 12, Note { n: 1 }).await,
        Ok(1)
    );
    running.fencer().fence();
    assert!(eventually(&binding, || async move { count(right, 12).await == Ok(1) }).await);
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Activations).await, Ok(2));
}

/// An activation that finishes starting after its silo was fenced serves
/// nothing: neither its `Activated` turn nor the requests queued for it.
pub async fn activations_fenced_while_starting_serve_nothing<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    let starting = GrainId::<CounterApi>::new(STARTING);
    let adding = right.request_local(&starting, Add(1)).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(STARTING),
        "the activation never loaded its grain"
    );
    running.fencer().fence();
    let counted = count(right, STARTING).await;
    assert!(
        matches!(counted, Err(CallError::Refused | CallError::NoReply)),
        "{counted:?}"
    );
    drop(release);
    let added = match adding {
        Some(awaiting) => awaiting.reply().await,
        None => Ok(0),
    };
    assert!(
        matches!(added, Err(CallError::Refused | CallError::NoReply)),
        "{added:?}"
    );
    assert!(
        eventually(
            &binding,
            || async move { count(right, STARTING).await == Ok(0) }
        )
        .await
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, STARTING, Activations).await,
        Ok(1)
    );
}

/// A fence reaches the activators of a silo whose spawner and counter
/// activator have full mailboxes, and the silo serves nothing more.
pub async fn fences_pass_full_mailboxes<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let tuning = Tuning {
        tight: Tight {
            activator: Capacity::ONE,
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, silo, running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(Duration::from_millis(50)).await;
    while spawned_at_once(silo, Box::pin(async {})) {}
    let counter = GrainId::<CounterApi>::new(12);
    let asking = pin!(right.request_local(&counter, Get));
    let asked = asking.poll(&mut Context::from_waker(Waker::noop()));
    assert!(asked.is_pending(), "the activator was not asked");
    running.fencer().fence();
    assert_eq!(count(right, 12).await, Err(CallError::Refused));
}

/// A fenced activation serves the requests and one-way messages queued
/// behind the turn it is running, as long as its claims hold: the window
/// between the fence and the margin before they lapse.
pub async fn fenced_activations_serve_their_queue_within_the_window<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(right.request_local(&held, Add(1)).await.ok());
        assert!(right.post_local(&held, Add(10)).await.is_ok());
    }
    let window = RESPONSE_TIMEOUT / 2;
    let fenced = binding.now();
    running.fencer().fence_within(window);
    drop(release);
    assert_eq!(reply(plodding).await, Ok(()));
    for asked in queued {
        assert!(
            reply(asked).await.is_ok(),
            "a queued request was not served"
        );
    }
    assert!(
        binding.now() < fenced + window,
        "the queue was served only after the claims lapsed"
    );
    let total = 1 + QUEUED * 11;
    assert!(
        eventually(
            &binding,
            || async move { count(right, HELD).await == Ok(total) }
        )
        .await
    );
}

/// A fenced activation lets the reads it is running finish, as long as its
/// claims hold.
pub async fn fenced_activations_finish_their_reads_within_the_window<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), _gated) = gated_cluster::<H>(binding.clone());
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    let window = RESPONSE_TIMEOUT / 2;
    let slow = Slow {
        duration: window / 4,
    };
    let reading = right
        .request_local(&GrainId::<CounterApi>::new(12), slow)
        .await
        .ok();
    assert_eq!(count(right, 12).await, Ok(1));
    running.fencer().fence_within(window);
    assert_eq!(reply(reading).await, Ok(1));
}

/// A fenced activation serves what it queued only until the fence's
/// deadline, the margin before its claims lapse: the turn it runs then
/// finishes, and is answered as it does so before they lapse, and what is still
/// queued goes to the grain's next activation.
pub async fn fenced_activations_stop_serving_at_the_deadline<H: Harness>(binding: H::Binding) {
    let plod = Duration::from_millis(80);
    let margin = plod * 2;
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(margin)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (left, silo, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let right = Client::new(silo);
    advertised(&binding, Client::new(left)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    let counter = GrainId::<CounterApi>::new(12);
    let mut plodding = Vec::new();
    let mut surveyed = Vec::new();
    for _ in 0..4 {
        plodding.push(
            right
                .request_local(&counter, Plod { duration: plod })
                .await
                .ok(),
        );
        surveyed.push(right.request_local(&counter, Activations).await.ok());
    }
    running.fencer().fence_within(plod * 11 / 4 + margin);
    for asked in plodding {
        assert_eq!(reply(asked).await, Ok(()));
    }
    let mut served = Vec::new();
    for asked in surveyed {
        served.push(reply(asked).await);
    }
    assert_eq!(
        served,
        [Ok(1), Ok(1), Ok(2), Ok(2)],
        "which activation served each"
    );
    assert!(eventually(&binding, || async move { count(right, 12).await == Ok(5) }).await);
}

/// Key of a counter that a fence scenario activates on the fenced silo
/// next to the one it is about.
const NEAR: u32 = 902;

/// Wait until [`RIGHT`], fenced, let go of its counter `key`, which was
/// running no turn: by then the fence reached every activation of the
/// silo's counters.
async fn let_go<B: Binding>(binding: &B, left: Client<Kit<B>>, key: u32) {
    let free = eventually(binding, || async move {
        matches!(claims_as(left, LEFT, key).await, Ok(Ok(())))
    })
    .await;
    assert!(free, "the fenced silo never let go of a counter");
}

/// A write turn that a fenced silo saves only after its claims lapsed, and
/// after another silo took the grain over and loaded it, is not answered as
/// if it counted: the activation that serves the grain from then on does
/// not know of it. What it did is stored all the same.
pub async fn write_turns_saved_after_the_claims_lapsed_get_no_reply<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        gates,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let other = 20;
    assert_eq!(count(left, other).await, Ok(0));
    assert_eq!(count(right, NEAR).await, Ok(0));
    assert_eq!(ask::<_, CounterApi, _>(right, QUIET, Add(4)).await, Ok(4));
    assert_eq!(
        ask::<_, CounterApi, _>(right, QUIET, Stash { n: 1 }).await,
        Ok(5)
    );
    let poking = right
        .request_local(&GrainId::<CounterApi>::new(QUIET), Poke { other })
        .await
        .ok();
    let sending = <H::Binding as Binding>::Channels::recv(&mut frames).await;
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    let fenced = eventually(&binding, || async move {
        ask::<_, CounterApi, _>(right, NEAR, Activations).await == Ok(2)
    })
    .await;
    assert!(
        fenced,
        "the silo whose lease lapsed never fenced its grains"
    );
    assert_eq!(count(left, QUIET).await, Ok(4));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Err(CallError::NoReply));
    assert_eq!(stored(left, QUIET).await, Some(5), "the turn was not saved");
    assert_eq!(count(left, QUIET).await, Ok(4));
    assert!(
        eventually(
            &binding,
            || async move { count(left, other).await == Ok(1) }
        )
        .await
    );
}

/// The counter a late save scenario reaches from the silo whose save is
/// late, so that its links hold the turn before it saves.
const ELSEWHERE: u32 = 20;

/// A turn of [`QUIET`] on [`RIGHT`] that is about to save, held by the frame
/// it sends, while the directory let the silo's claims lapse without the silo
/// ever hearing of it, as if its process had stalled: the two silos, the
/// reply the turn's caller awaits, and what lets the frame go.
type Stalled<B> = (
    Client<Kit<B>>,
    Client<Kit<B>>,
    Option<teatro_silo::Awaiting<Kit<B>, ()>>,
    Option<<<B as Binding>::Channels as Channels>::Sender<bool>>,
);

/// The turn of a [`Stalled`] silo saves one more than `stored`, over what the
/// store holds: `stored`, or nothing when that is zero.
async fn stalled_before_its_save<H: Harness>(
    binding: &H::Binding,
    stored: u32,
) -> Stalled<H::Binding> {
    let (hold, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        Tuning::LOOSE,
        gates,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(binding, left).await;
    assert_eq!(count(left, ELSEWHERE).await, Ok(0));
    if stored > 0 {
        let added = ask::<_, CounterApi, _>(right, QUIET, Add(stored)).await;
        assert_eq!(added, Ok(stored));
    }
    assert_eq!(
        ask::<_, CounterApi, _>(right, QUIET, Stash { n: 1 }).await,
        Ok(stored + 1)
    );
    let poking = right
        .request_local(
            &GrainId::<CounterApi>::new(QUIET),
            Poke { other: ELSEWHERE },
        )
        .await
        .ok();
    let sending = <H::Binding as Binding>::Channels::recv(&mut frames).await;
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    (left, right, poking, sending)
}

/// A save that a silo which never learnt that its claims lapsed makes after
/// the grain's next activation saved is refused by the store: its caller
/// hears no success, and what the next activation saved stays.
pub async fn late_saves_after_the_next_activation_saved_are_refused<H: Harness>(
    binding: H::Binding,
) {
    let (left, _right, poking, sending) = stalled_before_its_save::<H>(&binding, 4).await;
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Add(10)).await, Ok(14));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Err(CallError::NoReply));
    assert_eq!(stored(left, QUIET).await, Some(14));
    assert_eq!(count(left, QUIET).await, Ok(14));
}

/// A save that a silo which never learnt that its claims lapsed makes after
/// the grain's next activation loaded it, but before it saved, is taken, and
/// answered as done. The next activation reads what it loaded until its own
/// save conflicts, whose caller hears no success; the grain is loaded again,
/// with the late change.
pub async fn late_saves_before_the_next_activation_saves_are_kept<H: Harness>(binding: H::Binding) {
    let (left, _right, poking, sending) = stalled_before_its_save::<H>(&binding, 4).await;
    assert_eq!(count(left, QUIET).await, Ok(4));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Ok(()));
    assert_eq!(count(left, QUIET).await, Ok(4));
    assert_eq!(
        ask::<_, CounterApi, _>(left, QUIET, Add(10)).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(left, QUIET).await, Ok(5));
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Add(10)).await, Ok(15));
    assert_eq!(stored(left, QUIET).await, Some(15));
}

/// A clear on an activation that found nothing stored is refused once such a
/// late save stored the grain: its caller hears no success. The grain is
/// loaded again with the late change, and a clear then deletes it.
pub async fn clears_after_a_late_first_save_are_refused<H: Harness>(binding: H::Binding) {
    let (left, _right, poking, sending) = stalled_before_its_save::<H>(&binding, 0).await;
    assert_eq!(count(left, QUIET).await, Ok(0));
    let _link_gone =
        sending.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(reply(poking).await, Ok(()));
    assert_eq!(
        ask::<_, CounterApi, _>(left, QUIET, Erase).await,
        Err(CallError::NoReply)
    );
    assert_eq!(count(left, QUIET).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(left, QUIET, Erase).await, Ok(1));
    assert_eq!(stored(left, QUIET).await, None);
}

/// A write turn whose clear the store answers only after the silo's claims
/// lapsed gets no reply, as one whose save it answers then.
pub async fn write_turns_cleared_after_the_claims_lapsed_get_no_reply<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let _let_through = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert_eq!(ask::<_, CounterApi, _>(right, HELD, Add(1)).await, Ok(1));
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD)
    );
    let erasing = right
        .request_local(&GrainId::<CounterApi>::new(HELD), Erase)
        .await
        .ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the erasing turn never cleared"
    );
    running.fencer().fence();
    let_go(&binding, left, NEAR).await;
    drop(release);
    assert_eq!(reply(erasing).await, Err(CallError::NoReply));
    assert_eq!(stored(left, HELD).await, None);
}

/// How long before its claims lapse a fenced silo stops serving in the
/// scenarios that look at the time between: far longer than they take.
const WIDE_MARGIN: Duration = Duration::from_secs(20);

/// A write turn that ends after the fence's deadline, but before the silo's
/// claims lapse, is answered: no other silo loaded the grain yet.
pub async fn write_turns_saved_within_the_fence_margin_are_answered<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) =
        gated_cluster_with::<H>(binding.clone(), fenced_config(WIDE_MARGIN));
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right
        .request_local(&GrainId::<CounterApi>::new(HELD), plod)
        .await
        .ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let ahead = Duration::from_millis(1);
    running.fencer().fence_within(WIDE_MARGIN + ahead);
    let_go(&binding, left, NEAR).await;
    binding.sleep(ahead).await;
    drop(release);
    assert_eq!(reply(plodding).await, Ok(()));
}

/// A turn that asks to be saved later is saved before its reply once its
/// silo is fenced: the save it would wait for might come only after the
/// silo's claims lapsed, when it may no longer count.
pub async fn fenced_activations_defer_no_more_turns<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) =
        gated_cluster_with::<H>(binding.clone(), fenced_config(WIDE_MARGIN));
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(count(right, NEAR).await, Ok(0));
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let noted = right.request_local(&held, Note { n: 1 }).await.ok();
    running.fencer().fence_within(WIDE_MARGIN * 2);
    let_go(&binding, left, NEAR).await;
    let _let_through = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert_eq!(reply(plodding).await, Ok(()));
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the deferring turn was never saved"
    );
    let mut noted = pin!(reply(noted));
    assert_eq!(
        futures_util::FutureExt::now_or_never(noted.as_mut()),
        None,
        "the turn was answered before its save"
    );
    drop(release);
    assert_eq!(noted.await, Ok(2));
}

/// Deferred turns that a fenced activation saves only after its silo's
/// claims lapsed count as lost, although the store took them: the grain's
/// next activation may have loaded it without them.
pub async fn drains_report_deferred_turns_saved_after_the_claims_lapsed<H: Harness>(
    binding: H::Binding,
) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    running.fencer().fence();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the fenced activation never saved its deferred turn"
    );
    let (drained, ()) = join(running.drain(DrainConfig::default()), async {
        drains_beside(&binding, left).await;
        drop(release);
    })
    .await;
    assert_eq!(
        drained,
        Drained {
            unsaved: 1,
            ..Drained::default()
        },
        "the turns saved too late went unreported"
    );
    assert_eq!(stored(left, HELD).await, Some(1));
}

/// What a fenced activation still queues when it must stop serving goes to
/// the grain's next activation, on the silo that took the grain over: each
/// request and one-way message once, and each request answered from there.
/// The fenced silo serves none of them, nor anything else once its claims
/// lapsed.
pub async fn leftovers_reach_the_next_activation_on_another_silo<H: Harness>(binding: H::Binding) {
    let ((l, silo, _running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(l), Client::new(silo));
    advertised(&binding, left).await;
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let mut queued = Vec::new();
    for _ in 0..QUEUED {
        queued.push(left.request_local(&held, Add(1)).await.ok());
        queued.push(right.request_local(&held, Add(1)).await.ok());
        assert!(right.post_local(&held, Add(10)).await.is_ok());
    }
    let surveyed = right.request_local(&held, Activations).await.ok();
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    claim_as(left, LEFT, HELD).await;
    let renewed = eventually(&binding, || async move {
        directory(left, Leases).await == Ok(2)
    })
    .await;
    assert!(renewed, "the silo whose lease lapsed never renewed it");
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    drop(release);
    assert_eq!(reply(plodding).await, Err(CallError::NoReply));
    for asked in queued {
        assert!(
            reply(asked).await.is_ok(),
            "a leftover request had no reply"
        );
    }
    assert_eq!(
        reply(surveyed).await,
        Ok(2),
        "a leftover was served by the fenced activation"
    );
    let total = 1 + QUEUED * 12;
    assert!(
        eventually(
            &binding,
            || async move { count(left, HELD).await == Ok(total) }
        )
        .await
    );
    binding.sleep(RESPONSE_TIMEOUT / 10).await;
    assert_eq!(count(left, HELD).await, Ok(total));
    assert_eq!(
        ask::<_, CounterApi, _>(left, HELD, Activations).await,
        Ok(2)
    );
}

/// A fenced silo that stays cut off from the directory gives up on what its
/// activations still queued once each message's own deadline passed: a
/// request is refused, unless its caller stopped waiting before, and the silo's
/// undelivered hooks hear of a one-way message.
pub async fn leftovers_given_up_while_cut_off_are_reported<H: Harness>(binding: H::Binding) {
    let ((left, silo, running), (mut entering, release)) = gated_cluster::<H>(binding.clone());
    let (left, right) = (Client::new(left), Client::new(silo));
    advertised(&binding, left).await;
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    let plodding = right.request_local(&held, plod).await.ok();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the plodding turn never saved"
    );
    let asked = right.request_local(&held, Add(1)).await.ok();
    assert!(right.post_local(&held, Add(10)).await.is_ok());
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    running.fencer().fence();
    drop(release);
    assert_eq!(reply(plodding).await, Err(CallError::NoReply));
    let asked = reply(asked).await;
    assert!(
        matches!(asked, Err(CallError::Refused | CallError::NoReply)),
        "{asked:?}"
    );
    let reported = eventually(&binding, || async move {
        ask::<_, TallyApi, _>(right, FENCED, Tallied).await == Ok(1)
    })
    .await;
    assert!(reported, "the one-way leftover was never reported");
}

/// Callers on a healthy silo never see the fence of the silo holding their
/// grain: what they send meanwhile waits until that silo's claims lapse,
/// then reaches the grain's next activation, on the silo that takes it
/// over.
pub async fn senders_wait_out_the_fence_of_the_silo_holding_their_grain<H: Harness>(
    binding: H::Binding,
) {
    let lease = Duration::from_millis(100);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_millis(40))
        .fence_margin(Duration::from_millis(10))
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(count(left, 12).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    let counter = GrainId::<CounterApi>::new(12);
    let started = binding.now();
    let mut asked = Vec::new();
    let mut sent = 0;
    while binding.now() < started + lease * 3 {
        asked.push(left.request_local(&counter, Add(1)).await.ok());
        assert!(
            left.post_local(&counter, Add(100)).await.is_ok(),
            "a one-way message was handed back"
        );
        sent += 1;
        binding.sleep(Duration::from_millis(10)).await;
    }
    for asked in asked {
        assert!(reply(asked).await.is_ok(), "a request had no reply");
    }
    let total = 1 + sent * 101;
    let all_arrived = eventually(
        &binding,
        || async move { count(left, 12).await == Ok(total) },
    )
    .await;
    assert!(all_arrived, "{:?} of {total}", count(left, 12).await);
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Activations).await, Ok(2));
}

/// How long a counter of the succession scenarios goes without a request
/// before it retires.
const IDLE: Duration = Duration::from_millis(20);

/// The counter of the scenarios fenced while their activator waits, whose
/// activation serves a queue meanwhile.
const QUEUEING: u32 = 12;

/// The counter the activator of the succession scenarios is about to
/// claim when a fence lands.
const UNCLAIMED: u32 = 71;

/// What [`succession`] sets up: the suite's two hosts; where the test
/// learns which save reached the counters' store, and lets each through;
/// where it asks the spawner of [`RIGHT`] to hold its next task, learns
/// that it holds one, and lets it go; and where it learns which claim
/// reached the directory of [`RIGHT`], and lets each through.
struct Succession<B: Binding> {
    left: &'static Kit<B>,
    right: &'static Kit<B>,
    running: Running<Kit<B>>,
    saves: Gated<B>,
    holds: <B::Channels as Channels>::Sender<()>,
    held: <B::Channels as Channels>::Receiver<()>,
    unhold: <B::Channels as Channels>::Sender<()>,
    claims: Gated<B>,
}

/// The suite's two hosts, with a lease that outlasts the scenario, fences
/// that stop serving and senders that ask again within a few
/// milliseconds; counters retiring after [`IDLE`] and deferring up to a
/// hundred turns, their store holding at a [`SaveGate`]; [`RIGHT`] with a
/// spawner whose mailbox holds `spawner` tasks and that holds them at a
/// [`SpawnGate`], and a view of the directory whose mailbox holds
/// `directory` requests and that holds its claims at a [`SaveGate`].
async fn succession<H: Harness>(
    binding: H::Binding,
    (spawner, directory): (Capacity, Capacity),
) -> Succession<H::Binding> {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let tuning = Tuning {
        tight: Tight {
            spawner,
            ..Tight::LOOSE
        },
        defer_turns: Capacity::from_const(100),
        directory,
        ..Tuning::LOOSE
    };
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let (claim_entered, claiming) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (claim, claimed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let claims = SaveGate {
        entered: claim_entered,
        release: claimed,
    };
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (spawn_entered, held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, spawn_released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered: spawn_entered,
        release: spawn_released,
    };
    let gates = (Some(saves), (None, None), None, Some(claims), Some(spawns));
    let roles = (Role::Host, Role::Host);
    let (left, right, running) =
        steered_cluster::<H>(binding.clone(), roles, Some(IDLE), config, tuning, gates);
    advertised(&binding, Client::new(left)).await;
    Succession {
        left,
        right,
        running,
        saves: (entering, release),
        holds,
        held,
        unhold,
        claims: (claiming, claim),
    }
}

/// Make the spawner of `silo`, whose mailbox holds one task, hold a task
/// as `holds` asks it to, and fill its mailbox, so that the next task
/// waits for room, or is refused when given without waiting.
async fn hold_the_spawner<B: Binding + SpawnLocal>(
    silo: &'static Kit<B>,
    holds: &<B::Channels as Channels>::Sender<()>,
    held: &mut <B::Channels as Channels>::Receiver<()>,
) {
    let idle = || -> LocalTask { Box::pin(async {}) };
    let _held = B::Channels::try_send(holds, ());
    assert!(spawned_at_once(silo, idle()), "the spawner took no task");
    assert_eq!(
        B::Channels::recv(held).await,
        Some(()),
        "the spawner never held its task"
    );
    assert!(
        spawned_at_once(silo, idle()),
        "the spawner had no room left"
    );
}

/// A gate whose holder is gone: nothing reaches it, and nothing is let
/// through.
fn closed_gate<B: Binding>() -> Gated<B> {
    let (_entered, entering) = B::Channels::channel(Capacity::ONE);
    let (release, _released) = B::Channels::channel(Capacity::ONE);
    (entering, release)
}

impl<B: Binding + SpawnLocal> Succession<B> {
    /// Retire counter [`HELD`] after a deferred turn, and hold its
    /// activation while it saves that turn, which holds the counters'
    /// store.
    async fn retire_held(&mut self) {
        assert_eq!(
            ask::<_, CounterApi, _>(Client::new(self.right), HELD, Note { n: 1 }).await,
            Ok(1)
        );
        assert_eq!(
            B::Channels::recv(&mut self.saves.0).await,
            Some(HELD),
            "the retiring activation never saved its deferred turn"
        );
    }

    /// Make the spawner of [`RIGHT`], whose mailbox holds one task, hold a
    /// task, and fill its mailbox, so that the next task waits for room.
    async fn hold_the_spawner(&mut self) {
        hold_the_spawner(self.right, &self.holds, &mut self.held).await;
    }

    /// Let the spawner of [`RIGHT`] go, and every save through.
    fn release(self) -> Running<Kit<B>> {
        let _let_go = B::Channels::try_send(&self.unhold, ());
        drop(self.saves);
        drop(self.claims);
        self.running
    }
}

/// A request that started an activation of [`HELD`] while the one before
/// it was still saving, and while a fence landed: served by an activation
/// started after the fence lifted when `lifted`, and served by none while
/// the silo stays cut off from the directory. The activation started
/// while the silo was fenced serves nothing: the counter is activated only
/// twice, and stores only what its first activation saved when the fence
/// stays.
async fn started_while_fenced<H: Harness>(binding: H::Binding, spawning: bool, lifted: bool) {
    let spawner = if spawning {
        Capacity::ONE
    } else {
        Capacity::Unbounded
    };
    let capacities = (spawner, Capacity::Unbounded);
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let (left, right) = (Client::new(succession.left), Client::new(succession.right));
    succession.retire_held().await;
    if !lifted {
        assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    }
    if spawning {
        succession.hold_the_spawner().await;
    }
    let fencer = succession.running.fencer();
    let (added, _running) = join(ask::<_, CounterApi, _>(right, HELD, Add(1)), async {
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        fencer.fence();
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        succession.release()
    })
    .await;
    if lifted {
        assert_eq!(added, Ok(2), "the request was not served once");
        assert!(
            eventually(
                &binding,
                || async move { count(right, HELD).await == Ok(2) }
            )
            .await
        );
        assert_eq!(
            ask::<_, CounterApi, _>(right, HELD, Activations).await,
            Ok(2)
        );
    } else {
        assert!(
            added.is_err(),
            "a fenced silo served the request: {added:?}"
        );
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        assert_eq!(stored(right, HELD).await, Some(1));
    }
}

/// An activation that the spawner starts only after a fence landed serves
/// nothing, not even the request that started it, while the silo stays cut
/// off from the directory.
pub async fn activations_started_while_fenced_serve_nothing<H: Harness>(binding: H::Binding) {
    started_while_fenced::<H>(binding, true, false).await;
}

/// A request that started an activation which the spawner starts only after
/// a fence landed is served once, by the grain's next activation, once the
/// fence lifted.
pub async fn requests_that_started_activations_while_fenced_are_served_once<H: Harness>(
    binding: H::Binding,
) {
    started_while_fenced::<H>(binding, true, true).await;
}

/// An activation following one that is still ending serves nothing once
/// a fence landed, while the silo stays cut off from the directory.
pub async fn activations_following_one_still_ending_serve_nothing_once_fenced<H: Harness>(
    binding: H::Binding,
) {
    started_while_fenced::<H>(binding, false, false).await;
}

/// A request queued for an activation that follows one still ending when a
/// fence lands is served once, by the grain's next activation, once the
/// fence lifted; never by two activations at once.
pub async fn requests_queued_behind_an_ending_activation_are_served_once_fenced<H: Harness>(
    binding: H::Binding,
) {
    started_while_fenced::<H>(binding, false, true).await;
}

/// A fence that lands while the activator of counters waits for room at
/// the spawner, when `spawning`, or at the directory, reaches the
/// activations at once: the one running a turn serves nothing queued
/// behind it, which the grain's next activation serves, and gets no reply,
/// as it is saved only after the silo's claims lapsed.
async fn fenced_while_the_activator_waits<H: Harness>(binding: H::Binding, spawning: bool) {
    let capacities = if spawning {
        (Capacity::ONE, Capacity::Unbounded)
    } else {
        (Capacity::Unbounded, Capacity::ONE)
    };
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let silo = succession.right;
    let right = Client::new(silo);
    assert_eq!(
        ask::<_, CounterApi, _>(right, QUEUEING, Add(1)).await,
        Ok(1)
    );
    let counter = GrainId::<CounterApi>::new(QUEUEING);
    let busy = RESPONSE_TIMEOUT / 2;
    let started = binding.now();
    let running = right
        .request_local(&counter, Busy { duration: busy })
        .await
        .ok();
    let mut surveyed = Vec::new();
    for _ in 0..QUEUED {
        assert!(right.post_local(&counter, Stash { n: 1 }).await.is_ok());
        surveyed.push(right.request_local(&counter, Activations).await.ok());
    }
    let mut unjam = None;
    let waiting: LocalTask = if spawning {
        succession.retire_held().await;
        succession.hold_the_spawner().await;
        Box::pin(async move {
            let _held = ask::<_, CounterApi, _>(right, HELD, Add(1)).await;
        })
    } else {
        let (mut claiming, claimed) =
            core::mem::replace(&mut succession.claims, closed_gate::<H::Binding>());
        let jammed = async move {
            assert_eq!(
                <H::Binding as Binding>::Channels::recv(&mut claiming).await,
                Some(CLAIMED),
                "the claim never reached the directory"
            );
            let locate = || Locate::new(Fingerprint::interface::<CounterApi>(), 1, counter_key(0));
            while posted_at_once::<_, DirectoryApi<Vec<u8>, KitPeer>, _>(right, (), locate()) {}
            let _unclaimed = ask::<_, CounterApi, _>(right, UNCLAIMED, Add(1)).await;
        };
        unjam = Some(claimed);
        Box::pin(async move {
            let _claimed = join(ask::<_, CounterApi, _>(right, CLAIMED, Add(1)), jammed).await;
        })
    };
    let fencer = succession.running.fencer();
    let saves = core::mem::replace(&mut succession.saves, closed_gate::<H::Binding>());
    let (_waited, _running) = join(waiting, async {
        binding.sleep(Duration::from_millis(10)).await;
        drop(saves);
        assert!(
            binding.now() < started + busy,
            "the busy turn ended before the fence"
        );
        fencer.fence();
        binding.sleep(busy).await;
        drop(unjam);
        succession.release()
    })
    .await;
    assert_eq!(reply(running).await, Err(CallError::NoReply));
    let mut served = Vec::new();
    for asked in surveyed {
        served.push(reply(asked).await);
    }
    assert_eq!(
        served,
        [Ok(2), Ok(2), Ok(2), Ok(2)],
        "which activation served each"
    );
    let total = 1 + QUEUED;
    assert!(
        eventually(&binding, || async move {
            count(right, QUEUEING).await == Ok(total)
        })
        .await
    );
}

/// A fence that lands while the activator waits for room at the spawner
/// reaches the activations at once.
pub async fn fences_reach_activations_while_their_activator_waits_for_the_spawner<H: Harness>(
    binding: H::Binding,
) {
    fenced_while_the_activator_waits::<H>(binding, true).await;
}

/// A fence that lands while the activator waits for room at the directory
/// reaches the activations at once.
pub async fn fences_reach_activations_while_their_activator_waits_for_the_directory<H: Harness>(
    binding: H::Binding,
) {
    fenced_while_the_activator_waits::<H>(binding, false).await;
}

/// A grain pooled on one silo, and one pinned there, answer callers on a
/// silo that reaches them remotely.
pub async fn pooled_and_pinned_grains_answer_other_silos<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let left = Client::new(left);
    advertised(&binding, left).await;
    let answered = eventually(&binding, || async {
        ask::<_, LendingApi, _>(left, POOL, Lend).await.is_ok()
    })
    .await;
    assert!(answered, "the pool on the other silo never answered");
    assert_eq!(ask::<_, KeeperApi, _>(left, KEPT, Kept).await, Ok(KEPT));
}

/// Capabilities pinned or pooled on a silo are never advertised to the
/// cluster.
pub async fn capabilities_are_never_advertised<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let left = Client::new(left);
    advertised(&binding, left).await;
    for interface in [
        Fingerprint::interface::<EchoApi>(),
        Fingerprint::interface::<BusApi>(),
        Fingerprint::interface::<PoolApi>(),
    ] {
        let located = directory(left, Locate::new(interface, 1, counter_key(BUS))).await;
        assert_eq!(located, Ok(Located::Nowhere));
    }
}

/// A message to a grain no silo of the cluster hosts is handed back.
pub async fn grains_no_silo_hosts_are_undelivered<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding, Role::Remote, Role::Remote, None);
    let left = Client::new(left);
    let sent = left
        .post_local(&GrainId::<CounterApi>::new(3), Add(1))
        .await;
    assert_eq!(
        sent.map_err(|undelivered| (undelivered.error(), undelivered.into_message())),
        Err((CallError::Refused, Add(1)))
    );
}

/// Frames on their way from a silo of the suite's cluster to another.
type KitInbox<B> = <<B as Binding>::Channels as Channels>::Receiver<(KitWired, KitReceipt<B>)>;

/// The suite's [`LEFT`] silo, hosting counters and started, and the
/// frames it sends to [`RIGHT`], which no silo reads.
fn lone<H: Harness>(binding: H::Binding) -> (&'static Kit<H::Binding>, KitInbox<H::Binding>) {
    let (left, right_frames, _) = watched::<H>(binding);
    (left, right_frames)
}

/// The suite's [`LEFT`] silo, the frames it sends to [`RIGHT`], and those
/// it sends to [`THIRD`].
type Watched<B> = (&'static Kit<B>, KitInbox<B>, KitInbox<B>);

/// [`lone`], also reaching [`THIRD`]: the frames [`LEFT`] sends to
/// [`RIGHT`], then those it sends to [`THIRD`], which no silo reads either.
fn watched<H: Harness>(binding: H::Binding) -> Watched<H::Binding> {
    watched_with::<H>(binding, Tuning::LOOSE, (None, None, None, None, None))
}

/// [`watched`], [`LEFT`] tuned as `tuning` says and holding at `gates`.
fn watched_with<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> Watched<H::Binding> {
    watched_in::<H>(binding, ClusterConfig::default(), tuning, gates)
}

/// [`watched_with`], [`LEFT`] joining its cluster as `config` says.
fn watched_in<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> Watched<H::Binding> {
    watched_as::<H>(binding, Role::Host, config, tuning, gates)
}

/// [`watched_in`], [`LEFT`] in role `role`.
fn watched_as<H: Harness>(
    binding: H::Binding,
    role: Role,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> Watched<H::Binding> {
    watched_draining::<H>(binding, role, config, tuning, gates).0
}

/// [`watched_as`], keeping the handle that drains [`LEFT`].
fn watched_draining<H: Harness>(
    binding: H::Binding,
    role: Role,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> (Watched<H::Binding>, Running<Kit<H::Binding>>) {
    watched_holding::<H>(binding, role, config, tuning, gates, None)
}

/// [`watched_draining`], the links of [`LEFT`] holding frames as `hold` says,
/// when given.
fn watched_holding<H: Harness>(
    binding: H::Binding,
    role: Role,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
    hold: Option<Holding<H::Binding>>,
) -> (Watched<H::Binding>, Running<Kit<H::Binding>>) {
    let (to_left, left_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_third, third_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third: Some(to_third),
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config,
        tuning,
        hold,
    };
    let (left, boot) = Kit::member(binding, LEFT, role, None, None, &joint, gates);
    let started = boot.start(left);
    assert!(started.is_ok(), "the binding refused a suite grain");
    let Ok(running) = started else {
        unreachable!("asserted above");
    };
    Kit::read(left, left_frames, None);
    ((left, right_frames, third_frames), running)
}

/// A frame from [`RIGHT`] of `kind` for counter `key`, as interface `I`
/// with message `message`, carrying `payload`.
fn raw<I: GrainInterface>(
    key: u32,
    message: Fingerprint,
    kind: Kind,
    payload: Vec<u8>,
) -> Frame<Vec<u8>, KitPeer> {
    Frame {
        header: Header {
            interface: Fingerprint::interface::<I>(),
            version: I::VERSION,
            message,
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: counter_key(key),
        payload,
        continuation: None,
        peer: None,
        id: None,
    }
}

/// Hand `frame` to `silo` as if [`RIGHT`] had sent it.
async fn from_right<B: Binding>(silo: &'static Kit<B>, frame: Frame<Vec<u8>, KitPeer>) {
    let received = Client::new(silo).receive_local(RIGHT, frame).await;
    assert!(received.is_ok(), "the ingress refused the frame");
}

/// A call whose message a silo cannot decode is refused, and reported
/// undecodable.
pub async fn undecodable_calls_are_refused<H: Harness>(binding: H::Binding) {
    let (left, mut to_right) = lone::<H>(binding.clone());
    let client = Client::new(left);
    let add = Fingerprint::message::<Add>();
    from_right(left, raw::<CounterApi>(31, add, Kind::Call(7), Vec::new())).await;
    let mut answers = Vec::new();
    let answered = eventually(&binding, || {
        while let Some((Receive { from, frame }, _)) =
            <<H::Binding as Binding>::Channels as Channels>::try_recv(&mut to_right)
        {
            answers.push((from, frame.header.kind));
        }
        ready(!answers.is_empty())
    })
    .await;
    assert!(answered, "the call was never answered");
    assert_eq!(answers, [(LEFT, Kind::NoReply(7, CallError::Refused))]);
    assert!(
        eventually(&binding, || async {
            count(client, UNDECODABLE).await == Ok(1)
        })
        .await
    );
    assert_eq!(count(client, 31).await, Ok(0));
}

/// Every grain a silo hosts, virtual or stateless, answers calls from
/// other silos.
pub async fn hosted_grains_answer_other_silos<H: Harness>(binding: H::Binding) {
    let (left, mut to_right) = lone::<H>(binding.clone());
    let peek = Fingerprint::message::<Peek>();
    from_right(left, raw::<MeterApi>(BUS, peek, Kind::Call(5), Vec::new())).await;
    let total = Fingerprint::message::<Total>();
    from_right(left, raw::<WorkerApi>(33, total, Kind::Call(6), Vec::new())).await;
    let mut answers = Vec::new();
    let answered = eventually(&binding, || {
        while let Some((Receive { from, frame }, _)) =
            <<H::Binding as Binding>::Channels as Channels>::try_recv(&mut to_right)
        {
            answers.push((from, frame.header.kind, u32::read(frame.payload.as_ref())));
        }
        ready(answers.len() == 2)
    })
    .await;
    assert!(answered, "{answers:?}");
    answers.sort_by_key(|&(_, kind, _)| match kind {
        Kind::Reply(id) | Kind::NoReply(id, _) | Kind::Call(id) => id,
        Kind::Send | Kind::Outcome | Kind::NoOutcome(_) | Kind::Moved => 0,
    });
    assert_eq!(
        answers,
        [
            (LEFT, Kind::Reply(5), Some(0)),
            (LEFT, Kind::Reply(6), Some(0))
        ]
    );
}

/// One-way frames a silo cannot decode, a timer's firing among them, or of an
/// interface it does not serve to other silos, are dropped and reported, and
/// nothing answers them.
pub async fn undecodable_one_way_frames_are_dropped<H: Harness>(binding: H::Binding) {
    let (left, mut to_right) = lone::<H>(binding.clone());
    let client = Client::new(left);
    let add = Fingerprint::message::<Add>();
    from_right(left, raw::<CounterApi>(32, add, Kind::Send, Vec::new())).await;
    let total = Fingerprint::message::<Total>();
    let mut firing = raw::<CounterApi>(32, total, Kind::Send, Vec::new());
    firing.continuation = Some(Continuation {
        interface: Fingerprint::interface::<CounterReminders>(),
        version: 1,
        key: counter_key(32),
        message: Fingerprint::message::<Fired>(),
        wanted: Wanted::Acknowledgement,
        context: Vec::new(),
    });
    from_right(left, firing).await;
    let get = Fingerprint::message::<Get>();
    from_right(left, raw::<NobodyApi>(32, get, Kind::Send, Vec::new())).await;
    let counted = || async {
        (
            count(client, UNDECODABLE).await,
            count(client, UNSERVED).await,
        )
    };
    assert!(
        eventually(&binding, || async { counted().await == (Ok(2), Ok(1)) }).await,
        "{:?}",
        counted().await
    );
    assert_eq!(count(client, 32).await, Ok(0));
    assert!(
        <<H::Binding as Binding>::Channels as Channels>::try_recv(&mut to_right).is_none(),
        "a one-way frame was answered"
    );
}

/// A silo of the suite's cluster that no link reaches.
const GONE: KitPeer = 3;

/// Have [`LEFT`] receive the one-way frame adding 1 to counter `key` that
/// it sent on, as its link to `from` hands it back for not reaching it.
async fn came_back<B: Binding>(silo: &'static Kit<B>, from: KitPeer, key: u32) {
    let mut payload = alloc::vec![0; 4];
    assert_eq!(Add(1).write(&mut payload), Some(4));
    let mut frame = raw::<CounterApi>(key, Fingerprint::message::<Add>(), Kind::Send, payload);
    frame.header.hops = 1;
    frame.peer = Some(LEFT);
    let received = Client::new(silo).receive_local(from, frame).await;
    assert!(received.is_ok(), "the ingress refused the frame");
}

/// A one-way frame that came back from the silo the directory still names
/// for its grain is reported lost by [`LEFT`] in role `role`, and not sent
/// there again.
async fn returned_from_the_holder<H: Harness>(binding: H::Binding, role: Role) {
    let (silo, right) = cluster::<H>(binding.clone(), role, Role::Host, None);
    let (left, right) = (Client::new(silo), Client::new(right));
    advertised(&binding, left).await;
    claim_as(right, RIGHT, 43).await;
    came_back(silo, RIGHT, 43).await;
    assert!(
        eventually(&binding, || async {
            count(left, NEVER_RECEIVED).await == Ok(1)
        })
        .await,
        "{:?}",
        count(left, NEVER_RECEIVED).await
    );
    assert_eq!(count(right, 43).await, Ok(0));
}

/// A one-way frame that came back from a silo the directory no longer
/// names for its grain goes to the silo it names, from [`LEFT`] in role
/// `role`.
async fn returned_from_a_former_holder<H: Harness>(binding: H::Binding, role: Role) {
    let (silo, right) = cluster::<H>(binding.clone(), role, Role::Host, None);
    let (left, right) = (Client::new(silo), Client::new(right));
    advertised(&binding, left).await;
    claim_as(right, RIGHT, 44).await;
    came_back(silo, GONE, 44).await;
    assert!(
        eventually(&binding, || async { count(right, 44).await == Ok(1) }).await,
        "{:?}",
        count(right, 44).await
    );
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// A one-way frame its link could not carry to the silo the directory
/// still names for its grain is reported lost by a silo not hosting the
/// grain's interface.
pub async fn one_way_frames_the_holder_never_received_are_lost<H: Harness>(binding: H::Binding) {
    returned_from_the_holder::<H>(binding, Role::Remote).await;
}

/// A one-way frame its link could not carry to the silo the directory
/// still names for its grain is reported lost by a silo hosting the
/// grain's interface.
pub async fn one_way_frames_the_holder_never_received_are_lost_by_hosts<H: Harness>(
    binding: H::Binding,
) {
    returned_from_the_holder::<H>(binding, Role::Host).await;
}

/// A one-way frame its link could not carry goes from a silo not hosting
/// the grain's interface to the silo the directory names now.
pub async fn undelivered_one_way_frames_reach_the_new_holder<H: Harness>(binding: H::Binding) {
    returned_from_a_former_holder::<H>(binding, Role::Remote).await;
}

/// A one-way frame its link could not carry goes from a silo hosting the
/// grain's interface to the silo the directory names now.
pub async fn undelivered_one_way_frames_reach_the_new_holder_from_hosts<H: Harness>(
    binding: H::Binding,
) {
    returned_from_a_former_holder::<H>(binding, Role::Host).await;
}

/// A call made with `call_into` whose frame came back from the silo the
/// directory still names for its grain reaches the caller as no outcome.
pub async fn calls_the_holder_never_received_answer_no_outcome<H: Harness>(binding: H::Binding) {
    let (silo, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (Client::new(silo), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 46, Add(1)).await, Ok(1));
    claim_as(right, RIGHT, 45).await;
    let mut frame = raw::<CounterApi>(45, Fingerprint::message::<Get>(), Kind::Send, Vec::new());
    frame.header.hops = 1;
    frame.peer = Some(LEFT);
    frame.continuation = Some(Continuation {
        interface: Fingerprint::interface::<CounterApi>(),
        version: CounterApi::VERSION,
        key: counter_key(46),
        message: Fingerprint::message::<Reported>(),
        context: counter_key(45),
        wanted: Wanted::Reply,
    });
    let received = left.receive_local(RIGHT, frame).await;
    assert!(received.is_ok(), "the ingress refused the frame");
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(right, 46, LastReport).await
                == Ok(Some(Err(CallError::NoReply)))
        })
        .await,
        "{:?}",
        ask::<_, CounterApi, _>(right, 46, LastReport).await
    );
    assert_eq!(count(right, 45).await, Ok(0));
}

/// A silo of the suite's cluster that only [`watched`] reaches, through a
/// wire the test reads.
const THIRD: KitPeer = 4;

/// A peer that sends the suite's silos frames nobody asked it for.
const HOSTILE: KitPeer = 5;

/// The frame of the next call [`LEFT`] sends down `right` or `third`,
/// within the response timeout, and the peer it went to: that peer takes
/// it.
async fn next_call<B: Binding>(
    binding: &B,
    right: &mut KitInbox<B>,
    third: &mut KitInbox<B>,
) -> Option<(KitPeer, KitFrame)> {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        for (peer, wire) in [(RIGHT, &mut *right), (THIRD, &mut *third)] {
            if let Some((Receive { frame, .. }, receipt)) = B::Channels::try_recv(wire) {
                let _sender_gone = B::Channels::try_send(&receipt, Ok(()));
                return Some((peer, frame));
            }
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    None
}

/// The reply `value` to the call in `call`, under its correlation id moved
/// on by `shift`; `None` when `call` is no call.
fn reply_to(call: &KitFrame, shift: u64, value: u32) -> Option<KitFrame> {
    let Kind::Call(id) = call.header.kind else {
        return None;
    };
    let mut payload = alloc::vec![0; 4];
    value.write(&mut payload)?;
    let kind = Kind::Reply(id.wrapping_add(shift));
    Some(Frame {
        header: Header {
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            ..call.header
        },
        key: Vec::new(),
        payload,
        continuation: None,
        peer: None,
        id: None,
    })
}

/// Answer the next call [`LEFT`] sends to [`RIGHT`] or [`THIRD`] with
/// `value`, from the peer it went to, and tell which peer that was.
async fn answer_next<B: Binding>(
    binding: &B,
    left: &'static Kit<B>,
    (right, third): (&mut KitInbox<B>, &mut KitInbox<B>),
    value: u32,
) -> Option<KitPeer> {
    let (peer, call) = next_call(binding, right, third).await?;
    let reply = reply_to(&call, 0, value)?;
    Client::new(left).receive_local(peer, reply).await.ok()?;
    Some(peer)
}

/// A call from `left` to counter `key`, which it knows to live on
/// [`RIGHT`], and the frame it crossed in.
async fn calling<B: Binding + SpawnLocal>(
    binding: &B,
    left: &'static Kit<B>,
    (right, third): (&mut KitInbox<B>, &mut KitInbox<B>),
    key: u32,
) -> (teatro_silo::Awaiting<Kit<B>, u32>, KitFrame) {
    let grain = GrainId::<CounterApi>::new(key);
    let requested = Client::new(left).request_local(&grain, Add(1));
    let (Ok(awaiting), Some((_, call))) = join(requested, next_call(binding, right, third)).await
    else {
        unreachable!("the call never left");
    };
    (awaiting, call)
}

/// The notice from `from` that counter `key` lives on `holder`, handed to
/// `silo`, and a moment for the silo to act on it.
async fn moved_notice<B: Binding>(
    binding: &B,
    silo: &'static Kit<B>,
    from: KitPeer,
    key: u32,
    holder: KitPeer,
) {
    let header =
        raw::<CounterApi>(key, Fingerprint::message::<Add>(), Kind::Send, Vec::new()).header;
    let notice = Frame::moved(header, counter_key(key), Vec::new(), holder);
    let received = Client::new(silo).receive_local(from, notice).await;
    assert!(received.is_ok(), "the ingress refused the notice");
    binding.sleep(Duration::from_millis(20)).await;
}

/// [`LEFT`] of [`watched`], having called counter `key` on [`RIGHT`], which
/// the directory names for it, so that it knows where the counter lives.
async fn located_on_right<B: Binding + SpawnLocal>(
    binding: &B,
    left: &'static Kit<B>,
    wires: (&mut KitInbox<B>, &mut KitInbox<B>),
    key: u32,
) {
    let client = Client::new(left);
    claim_as(client, RIGHT, key).await;
    let asked = ask::<_, CounterApi, _>(client, key, Add(1));
    let answered = answer_next(binding, left, wires, 7);
    assert_eq!(join(asked, answered).await, (Ok(7), Some(RIGHT)));
}

/// A notice that a grain moved, from a silo that was never asked about it,
/// changes nothing: the silo still places the grain itself.
pub async fn moved_notices_for_grains_never_asked_about_are_ignored<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    moved_notice(&binding, left, HOSTILE, 61, RIGHT).await;
    let asked = ask::<_, CounterApi, _>(Client::new(left), 61, Add(1));
    let answered = answer_next(&binding, left, (&mut right, &mut third), 7);
    assert_eq!(join(asked, answered).await, (Ok(1), None));
}

/// A notice that a grain moved, from a silo other than the one known to
/// hold it, changes nothing: calls still go to the holder.
pub async fn moved_notices_from_silos_not_holding_the_grain_are_ignored<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    located_on_right(&binding, left, (&mut right, &mut third), 62).await;
    moved_notice(&binding, left, THIRD, 62, THIRD).await;
    let asked = ask::<_, CounterApi, _>(Client::new(left), 62, Add(1));
    let answered = answer_next(&binding, left, (&mut right, &mut third), 8);
    assert_eq!(join(asked, answered).await, (Ok(8), Some(RIGHT)));
}

/// A notice that a grain moved, from the silo known to hold it, sends the
/// next calls to the silo it names.
pub async fn moved_notices_from_the_holder_redirect_calls<H: Harness>(binding: H::Binding) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    located_on_right(&binding, left, (&mut right, &mut third), 63).await;
    moved_notice(&binding, left, RIGHT, 63, THIRD).await;
    let asked = ask::<_, CounterApi, _>(Client::new(left), 63, Add(1));
    let answered = answer_next(&binding, left, (&mut right, &mut third), 8);
    assert_eq!(join(asked, answered).await, (Ok(8), Some(THIRD)));
}

/// What another silo tells of where a grain moved is trusted no longer than
/// what the directory told this silo: once that is too old, the directory
/// is asked again, however recent the notice.
pub async fn moved_notices_do_not_make_a_location_trusted_longer<H: Harness>(binding: H::Binding) {
    let ttl = Duration::from_millis(200);
    let tuning = Tuning {
        short_location_ttl: Some(ttl),
        ..Tuning::LOOSE
    };
    let (left, mut right, mut third) = watched_in::<H>(
        binding.clone(),
        ClusterConfig::default(),
        tuning,
        (None, None, None, None, None),
    );
    located_on_right(&binding, left, (&mut right, &mut third), 64).await;
    binding.sleep(ttl * 3 / 4).await;
    moved_notice(&binding, left, RIGHT, 64, THIRD).await;
    // Too old since the directory told, and not yet since the notice.
    binding.sleep(ttl * 2 / 5).await;
    let asked = ask::<_, CounterApi, _>(Client::new(left), 64, Add(1));
    let answered = answer_next(&binding, left, (&mut right, &mut third), 8);
    assert_eq!(join(asked, answered).await, (Ok(8), Some(RIGHT)));
}

/// Release every claim of counter `key` that `holder` made in the suite's
/// directory.
async fn release_as<B: Binding>(client: Client<Kit<B>>, holder: KitPeer, key: u32) {
    let release = Release {
        interface: Fingerprint::interface::<CounterApi>(),
        key: counter_key(key),
        number: ClaimNumber(u64::MAX),
    };
    let released = match client
        .request_local(&GrainId::<KitClaimsApi>::new(holder), release)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    };
    assert_eq!(released, Ok(()));
}

/// Wait, within the response timeout, for the next frame [`LEFT`] sends
/// down `wire`, and drop it unanswered, as a peer that never acknowledges
/// it: whether one came.
async fn unacknowledged<B: Binding>(binding: &B, wire: &mut KitInbox<B>) -> bool {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        if B::Channels::try_recv(wire).is_some() {
            return true;
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    false
}

/// A call that the silo known to hold its grain never acknowledges has its
/// caller forget where the grain lives: once the directory names another
/// silo, the next call goes there, and the unacknowledged call is not sent
/// again.
pub async fn calls_the_holder_never_acknowledged_ask_the_directory_again<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    located_on_right(&binding, left, (&mut right, &mut third), 65).await;
    let asked = ask::<_, CounterApi, _>(client, 65, Add(1));
    let dropped = unacknowledged(&binding, &mut right);
    assert_eq!(join(asked, dropped).await, (Err(CallError::NoReply), true));
    binding.sleep(Duration::from_millis(20)).await;
    release_as(client, RIGHT, 65).await;
    claim_as(client, THIRD, 65).await;
    let asked = ask::<_, CounterApi, _>(client, 65, Add(1));
    let answered = answer_next(&binding, left, (&mut right, &mut third), 9);
    assert_eq!(
        join(asked, answered).await,
        (Ok(9), Some(THIRD)),
        "the call went to the silo that never acknowledged the last one"
    );
    assert!(
        <H::Binding as Binding>::Channels::try_recv(&mut right).is_none(),
        "the unacknowledged call was sent again"
    );
}

/// A reply under a correlation id the silo awaits no call for is dropped:
/// the call awaiting another id still gets its own reply.
pub async fn replies_to_calls_never_made_are_dropped<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    claim_as(client, RIGHT, 64).await;
    let asked = ask::<_, CounterApi, _>(client, 64, Add(1));
    let answered = async {
        let mut nowhere = <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::ONE).1;
        let (_, call) = next_call(&binding, &mut right, &mut nowhere).await?;
        let stranger = reply_to(&call, 1, 99)?;
        Client::new(left)
            .receive_local(HOSTILE, stranger)
            .await
            .ok()?;
        binding.sleep(Duration::from_millis(20)).await;
        let reply = reply_to(&call, 0, 7)?;
        Client::new(left).receive_local(RIGHT, reply).await.ok()
    };
    assert_eq!(join(asked, answered).await, (Ok(7), Some(())));
}

/// The suite's two silos, [`RIGHT`] hosting counters whose mailboxes hold
/// `mailbox` requests, and [`LEFT`] reaching them with at most `in_flight`
/// requests on their way at once, and as many offered to a full one.
async fn narrow<H: Harness>(
    binding: H::Binding,
    mailbox: NonZeroUsize,
    in_flight: NonZeroUsize,
) -> (Client<Kit<H::Binding>>, Client<Kit<H::Binding>>) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::Bounded(in_flight))
        .offers(in_flight)
        .build();
    let mailbox = Capacity::Bounded(mailbox);
    let (left, right, _running) = tight_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        config,
        mailbox,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    (left, right)
}

/// One-way messages to a slow grain on another silo make their sender wait
/// for room, as they do on the grain's own silo, rather than being lost:
/// each arrives, none is reported undelivered, and the last sender is let
/// go only once few enough are left.
pub async fn remote_senders_wait_for_slow_grains<H: Harness>(binding: H::Binding) {
    const POSTS: u32 = 12;
    const MAILBOX: usize = 2;
    const IN_FLIGHT: usize = 2;
    let plod = Duration::from_millis(10);
    let (left, right) = narrow::<H>(
        binding.clone(),
        NonZeroUsize::new(MAILBOX).unwrap_or(NonZeroUsize::MIN),
        NonZeroUsize::new(IN_FLIGHT).unwrap_or(NonZeroUsize::MIN),
    )
    .await;
    let counter = GrainId::<CounterApi>::new(51);
    let started = binding.now();
    let posts =
        join_all((0..POSTS).map(|_| left.post_local(&counter, Plod { duration: plod }))).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        posts.iter().all(Result::is_ok),
        "a sender got its message back"
    );
    // Those given back before the queue began, and those offered since.
    let away = IN_FLIGHT * 2;
    let ahead = u32::try_from(away + MAILBOX + 1).unwrap_or(u32::MAX);
    assert!(
        waited >= plod * POSTS.saturating_sub(ahead + 1),
        "the senders waited {waited:?}"
    );
    assert!(
        eventually(&binding, || async { count(right, 51).await == Ok(POSTS) }).await,
        "{:?}",
        count(right, 51).await
    );
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(right, tally).await, Ok(0), "tally {tally}");
    }
}

/// One-way messages to a grain on another silo that stays busy are not
/// delivered once the response timeout passed, after their sender waited
/// for room: one that got no turn at the full grain is handed back to its
/// sender, as one to a full mailbox on the sender's silo is, and one that
/// the grain gave back is reported refused by the sender's silo. The suite's
/// hook counts that report with a message to the busy silo, which may itself
/// find no place, so at least one refusal is counted.
pub async fn remote_grains_that_stay_busy_hand_messages_back<H: Harness>(binding: H::Binding) {
    let (left, right) = narrow::<H>(binding.clone(), NonZeroUsize::MIN, NonZeroUsize::MIN).await;
    let counter = GrainId::<CounterApi>::new(52);
    let busy = Plod {
        duration: RESPONSE_TIMEOUT * 4,
    };
    assert!(
        left.post_local(&counter, busy).await.is_ok(),
        "the idle grain took the busy request"
    );
    binding.sleep(Duration::from_millis(20)).await;
    assert!(
        left.post_local(&counter, Add(1)).await.is_ok(),
        "the empty mailbox took a request"
    );
    assert!(
        left.post_local(&counter, Add(2)).await.is_ok(),
        "a request found a place on its way"
    );
    binding.sleep(Duration::from_millis(20)).await;
    let started = binding.now();
    let last = left.post_local(&counter, Add(4)).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited >= RESPONSE_TIMEOUT / 2,
        "the sender waited {waited:?}: {:?}",
        last.as_ref()
            .err()
            .map(|undelivered| *undelivered.message())
    );
    let last = last.map_err(teatro::Undelivered::into_message);
    assert!(matches!(last, Ok(()) | Err(Add(4))), "{last:?} came back");
    binding.sleep(RESPONSE_TIMEOUT * 4).await;
    assert!(
        eventually(&binding, || async { count(right, 52).await == Ok(2) }).await,
        "{:?}",
        count(right, 52).await
    );
    let refused = count(right, REFUSED).await;
    assert!(
        refused.is_ok_and(|refused| (1..=2).contains(&refused)),
        "{last:?}, {refused:?} refused"
    );
}

/// A request finds a place on its way to one peer while every place to
/// another is taken, and a place whose request was dropped comes back.
pub async fn places_are_kept_per_peer_and_come_back_when_dropped<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let ((left, _right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    advertised(&binding, Client::new(left)).await;
    claim_as(Client::new(left), GONE, TO_GONE).await;
    let held = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(held.is_some(), "the first request found no place");
    let elsewhere = lanes.board(TO_GONE, NO_PLACE).await;
    assert!(elsewhere.is_some(), "a full peer held up another one");
    let full = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(full.is_none(), "a second request found a place");
    drop(held);
    let again = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(again.is_some(), "the dropped place never came back");
}

/// A call to a grain on another silo takes no place among the requests on
/// their way there: it leaves while every place is taken, is answered and
/// handled once, and leaves the places to the requests holding them.
pub async fn calls_leave_while_every_place_to_their_peer_is_taken<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (Client::new(left), Client::new(right));
    advertised(&binding, client).await;
    let held = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(held.is_some(), "the first request found no place");
    let started = binding.now();
    let asked = ask::<_, CounterApi, _>(client, 53, Add(1));
    let replied = match select(pin!(asked), pin!(lanes.let_through(53))).await {
        Either::Left((replied, _)) => replied,
        Either::Right(((), asked)) => asked.await,
    };
    let waited = binding.now().saturating_sub(started);
    assert_eq!(replied, Ok(1), "the call while every place was taken");
    assert!(waited < RESPONSE_TIMEOUT / 2, "the call waited {waited:?}");
    assert_eq!(count(host, 53).await, Ok(1), "the call was handled twice");
    let full = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(full.is_none(), "the call gave back a place it never took");
    drop(held);
}

/// A call beyond those a silo may await is refused on its own silo at
/// once, and never handled, while the call before it is answered.
pub async fn calls_beyond_those_awaited_are_refused_locally<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::ONE)
        .pending_calls(Capacity::ONE)
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (Client::new(left), Client::new(right));
    advertised(&binding, client).await;
    let counter = GrainId::<CounterApi>::new(54);
    let duration = RESPONSE_TIMEOUT / 4;
    let slow = client.request_local(&counter, Plod { duration });
    let (slow, ()) = join(slow, lanes.let_through(54)).await;
    assert!(slow.is_ok(), "the first call did not leave");
    let started = binding.now();
    let beyond = client
        .request_local(
            &counter,
            Plod {
                duration: Duration::ZERO,
            },
        )
        .await;
    let waited = binding.now().saturating_sub(started);
    assert!(beyond.is_err(), "the call beyond the limit left");
    assert!(waited < RESPONSE_TIMEOUT / 8, "the refusal took {waited:?}");
    let place = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(place.is_some(), "the call refused took a place");
    drop(place);
    let replied = match slow {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused),
    };
    assert_eq!(replied, Ok(()), "the first call");
    assert_eq!(count(host, 54).await, Ok(1), "the call refused was handled");
}

/// What [`dropped_at_the_link`] sets up.
type DroppedAtTheLink<B> = (
    Lanes<B>,
    Client<Kit<B>>,
    Option<KitDecision<B>>,
    KitDecision<B>,
);

/// The suite's two silos, [`LEFT`] reaching the counters [`RIGHT`] hosts
/// with at most two requests on their way at once, through links that hold
/// each request until the test decides; the lanes of [`LEFT`]; one of those
/// places, held; a call to `counter` dropped while the link holds it; and
/// where the test decides whether the link takes it.
async fn dropped_at_the_link<H: Harness>(
    binding: &H::Binding,
    counter: u32,
) -> DroppedAtTheLink<H::Binding> {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (Client::new(left), Client::new(right));
    advertised(binding, client).await;
    let kept = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(kept.is_some(), "the first request found no place");
    let decide = {
        let id = GrainId::<CounterApi>::new(counter);
        let duration = Duration::ZERO;
        let call = client.request_local(&id, Plod { duration });
        match select(pin!(call), pin!(lanes.reached(counter))).await {
            Either::Right((decide, _)) => Some(decide),
            Either::Left(_) => None,
        }
    };
    let Some(decide) = decide else {
        unreachable!("the call never reached its link");
    };
    (lanes, host, kept, decide)
}

/// A call dropped while its link still decides whether to take its frame
/// holds no place meanwhile, and arrives once the link took it.
pub async fn calls_dropped_at_their_link_hold_no_place_and_arrive_once_taken<H: Harness>(
    binding: H::Binding,
) {
    let (mut lanes, host, kept, decide) = dropped_at_the_link::<H>(&binding, 55).await;
    let free = lanes.one_left().await;
    let taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
    assert!(taken.is_ok(), "the link stopped holding the call");
    assert!(
        eventually(&binding, || async { count(host, 55).await == Ok(1) }).await,
        "the call its link took never arrived: {:?}",
        count(host, 55).await
    );
    assert!(free, "a call its link still held took a place");
    assert!(
        lanes.one_left().await,
        "a place went missing once the call arrived"
    );
    drop(kept);
}

/// A call dropped while its link still decides whether to take its frame,
/// which the link then refuses, holds no place and is never handled.
pub async fn calls_dropped_at_their_link_hold_no_place_and_are_not_handled_once_refused<
    H: Harness,
>(
    binding: H::Binding,
) {
    let (mut lanes, host, kept, decide) = dropped_at_the_link::<H>(&binding, 56).await;
    let free = lanes.one_left().await;
    let refused = <H::Binding as Binding>::Channels::try_send(&decide, false);
    assert!(refused.is_ok(), "the link stopped holding the call");
    assert!(free, "a call its link still held took a place");
    assert!(
        lanes.one_left().await,
        "a place went missing once the call was refused"
    );
    assert_eq!(count(host, 56).await, Ok(0), "the refused call was handled");
    drop(kept);
}

/// The suite's two silos, [`LEFT`] reaching the counters [`RIGHT`] hosts
/// with at most two requests on their way at once, through links that hold
/// each request until the test decides; a request to add one to `counter`,
/// a call when `call`, whose link holds it past the response timeout and
/// then takes it. Checks that the sender of a one-way request got it back
/// and that a call got no reply, that while the link held it one place was free
/// for a one-way message and both for a call, which takes none, that exactly
/// one frame of it reached the link and was handled, and that every place was
/// free in the end.
async fn held_past_the_timeout<H: Harness>(binding: H::Binding, counter: u32, call: bool) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (Client::new(left), Client::new(right));
    advertised(&binding, client).await;
    let id = GrainId::<CounterApi>::new(counter);
    let sent = async {
        if call {
            match client.request_local(&id, Add(1)).await {
                Ok(awaiting) => awaiting.reply().await != Err(CallError::NoReply),
                Err(_handed_back) => true,
            }
        } else {
            let posted = client.post_local(&id, Add(1)).await;
            posted.map_err(|undelivered| undelivered.error()) != Err(CallError::NoReply)
        }
    };
    let waited = async {
        let decide = lanes.reached(counter).await;
        binding.sleep(RESPONSE_TIMEOUT * 2).await;
        let first = lanes.board(TO_RIGHT, NO_PLACE).await;
        let second = lanes.board(TO_RIGHT, NO_PLACE).await;
        (decide, first.is_some() && second.is_some() == call)
    };
    let (sent, (decide, kept_its_own)) = join(sent, waited).await;
    assert!(
        !sent,
        "the sender of a request its link never answered for was not told so"
    );
    assert!(
        kept_its_own,
        "the held request did not keep exactly the places it took"
    );
    let taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
    assert!(taken.is_ok(), "the link stopped holding the request");
    assert!(
        eventually(&binding, || async { count(host, counter).await == Ok(1) }).await,
        "the request its link took was not handled once: {:?}",
        count(host, counter).await
    );
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert_eq!(
        lanes.undecided(counter),
        0,
        "a second frame of the request reached its link"
    );
    assert_eq!(
        count(host, counter).await,
        Ok(1),
        "the request was handled twice"
    );
    let back = lanes.two_left().await;
    assert!(back, "the place of the held request never came back");
}

/// A call whose link does not answer before the response timeout gets no
/// reply and is never sent again, though the link may still take it, and
/// holds no place meanwhile.
pub async fn calls_held_by_their_link_past_the_timeout_leave_once<H: Harness>(binding: H::Binding) {
    held_past_the_timeout::<H>(binding, 57, true).await;
}

/// A one-way message whose link does not answer before the response
/// timeout is handed back to its sender and never sent again, though the
/// link may still take it, and its place comes back once the link settles
/// it.
pub async fn one_way_messages_held_by_their_link_past_the_timeout_leave_once<H: Harness>(
    binding: H::Binding,
) {
    held_past_the_timeout::<H>(binding, 58, false).await;
}

/// A one-way message whose link fails after it passed the frame on, long
/// before the response timeout, is handed back to its sender and never sent
/// again, though the sender's message had time left for another attempt.
pub async fn one_way_messages_whose_link_fails_after_taking_them_leave_once<H: Harness>(
    binding: H::Binding,
) {
    let (seen, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let holds = (Some(Holding::Failing(seen)), None);
    // A refused frame would be offered again within the post's time.
    let config = ClusterConfig::builder().fenced_retry(FENCE_MARGIN).build();
    let (left, right, _running) = linked_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        config,
        Tuning::LOOSE,
        (None, holds, None, None, None),
        (None, None, |_| {}),
    )
    .0;
    let (client, host) = (Client::new(left), Client::new(right));
    advertised(&binding, client).await;
    let counter = 59;
    let started = binding.now();
    let sent = client
        .post_local(&GrainId::<CounterApi>::new(counter), Add(1))
        .await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        eventually(&binding, || async { count(host, counter).await != Ok(0) }).await,
        "the frame its link passed on was not handled"
    );
    binding.sleep(RESPONSE_TIMEOUT).await;
    let frames =
        core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut frames)).count();
    assert_eq!(frames, 1, "a second frame of the message reached its link");
    assert_eq!(
        count(host, counter).await,
        Ok(1),
        "the message was handled more than once"
    );
    assert!(
        sent.is_err(),
        "the sender of a message its link never answered for was not told so"
    );
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "no time was left for a second attempt after {waited:?}"
    );
}

/// A one-way frame that came back from a silo the directory no longer
/// names for its grain, and that [`LEFT`] in role `role` sends on through
/// links that take it and never answer, is reported lost by [`LEFT`] and
/// not sent again.
async fn unconfirmed_on_its_way_to_the_holder<H: Harness>(
    binding: H::Binding,
    role: Role,
    key: u32,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (role, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let (silo, left, right) = (left, Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    claim_as(right, RIGHT, key).await;
    came_back(silo, GONE, key).await;
    let decide = <H::Binding as Binding>::Channels::recv(&mut decisions).await;
    let Some(decide) = decide else {
        unreachable!("the frame never reached its link");
    };
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    let taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
    assert!(taken.is_ok(), "the link stopped holding the frame");
    let observed = async {
        let settled = eventually(&binding, || async {
            count(left, NEVER_RECEIVED).await == Ok(1) && count(right, key).await == Ok(1)
        })
        .await;
        binding.sleep(RESPONSE_TIMEOUT).await;
        (
            settled,
            count(left, NEVER_RECEIVED).await,
            count(right, key).await,
        )
    };
    let granting = async {
        while let Some(decide) = <H::Binding as Binding>::Channels::recv(&mut decisions).await {
            let _taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
        }
    };
    let observed = match select(pin!(observed), pin!(granting)).await {
        Either::Left((observed, _)) => Some(observed),
        Either::Right(_) => None,
    };
    assert_eq!(
        observed,
        Some((true, Ok(1), Ok(1))),
        "the frame was not reported lost exactly once, or was sent again"
    );
}

/// A one-way frame its link took and never answered for, on its way from a
/// silo not hosting the grain's interface to the silo holding the grain, is
/// reported lost, and never sent again.
pub async fn one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost<H: Harness>(
    binding: H::Binding,
) {
    unconfirmed_on_its_way_to_the_holder::<H>(binding, Role::Remote, 61).await;
}

/// A one-way frame its link took and never answered for, on its way from a
/// silo hosting the grain's interface to the silo holding the grain, is
/// reported lost, and never sent again.
pub async fn one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost_by_hosts<H: Harness>(
    binding: H::Binding,
) {
    unconfirmed_on_its_way_to_the_holder::<H>(binding, Role::Host, 62).await;
}

/// A call whose link never confirms taking it, on its way to the silo known
/// to hold its grain, has its caller forget where the grain lives: once the
/// directory names no silo for the grain, the next call claims it within a
/// response timeout of the first, rather than going to the silo that never
/// answered, and the unconfirmed call is not sent again.
pub async fn calls_their_link_never_confirmed_ask_the_directory_again<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    claim_as(right, RIGHT, 66).await;
    let asked = ask::<_, CounterApi, _>(left, 66, Add(1));
    let granted = async {
        let decide = <H::Binding as Binding>::Channels::recv(&mut decisions).await?;
        <H::Binding as Binding>::Channels::try_send(&decide, true).ok()
    };
    assert_eq!(join(asked, granted).await, (Ok(1), Some(())));
    let started = binding.now();
    let asked = ask::<_, CounterApi, _>(left, 66, Add(1));
    let undecided = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let (asked, undecided) = join(asked, undecided).await;
    assert_eq!(asked, Err(CallError::NoReply));
    assert!(undecided.is_some(), "the call never reached its link");
    release_as(right, RIGHT, 66).await;
    let asked = ask::<_, CounterApi, _>(left, 66, Add(1));
    let again = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let claimed = match select(pin!(asked), pin!(again)).await {
        Either::Left((asked, _)) => Some(asked),
        Either::Right(_) => None,
    };
    assert_eq!(
        claimed,
        Some(Ok(2)),
        "the call went to the silo that never confirmed the last one"
    );
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited < RESPONSE_TIMEOUT * 2,
        "the grain was claimed {waited:?} after the unconfirmed call"
    );
    drop(undecided);
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert!(
        <H::Binding as Binding>::Channels::try_recv(&mut decisions).is_none(),
        "the unconfirmed call was sent again"
    );
    assert_eq!(
        count(right, 66).await,
        Ok(1),
        "the unconfirmed call arrived"
    );
}

/// Places given back while the mailbox of the silo's calls grain is full
/// all come back: here the senders of two one-way messages stop waiting
/// once each was granted a place, right after more calls than that mailbox
/// holds were registered there.
pub async fn places_given_back_to_a_full_calls_grain_come_back<H: Harness>(binding: H::Binding) {
    const CALLS: u32 = 4;
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .calls_mailbox(Capacity::from_const(2))
        .build();
    let ((left, _right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let client = Client::new(left);
    advertised(&binding, client).await;
    let known = lanes.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
    assert!(known.is_some(), "the first request found no place");
    drop(known);
    let grain = GrainId::<CounterApi>::new(TO_RIGHT);
    let mut unsent: Vec<_> = (0..2)
        .map(|_| Box::pin(client.post_local(&grain, Add(1))))
        .collect();
    // The first turn asks where the grain lives, the second for a place.
    for _ in 0..2 {
        for posting in &mut unsent {
            assert!(once(posting).await.is_pending(), "a message left");
        }
        binding.sleep(Duration::from_millis(10)).await;
    }
    let full = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(full.is_none(), "the messages were granted no place");
    let mut calls: Vec<_> = (0..CALLS)
        .map(|_| Box::pin(client.request_local(&grain, Add(1))))
        .collect();
    for call in &mut calls {
        assert!(once(call).await.is_pending(), "a call left");
    }
    binding.sleep(Duration::from_millis(10)).await;
    for call in &mut calls {
        assert!(once(call).await.is_pending(), "a call left");
    }
    drop(unsent);
    drop(calls);
    assert!(
        lanes.two_left().await,
        "a place given back to a full calls grain was lost"
    );
}

/// The suite's two silos, [`LEFT`] reaching the counters [`RIGHT`] hosts,
/// whose mailboxes hold two requests, with at most two requests on their
/// way at once, behind a calls grain whose mailbox holds two.
async fn crowded<H: Harness>(
    binding: &H::Binding,
) -> (Client<Kit<H::Binding>>, Client<Kit<H::Binding>>) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .calls_mailbox(Capacity::from_const(2))
        .build();
    let (left, right, _running) = tight_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        config,
        Capacity::from_const(2),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(binding, left).await;
    (left, right)
}

/// More one-way messages than there are places among the requests on their
/// way to another silo wait for a place, and each is handled once: none is
/// lost, refused or handled twice.
pub async fn senders_beyond_every_place_wait_and_are_served_once<H: Harness>(binding: H::Binding) {
    const POSTS: u32 = 16;
    let (left, right) = crowded::<H>(&binding).await;
    let counter = GrainId::<CounterApi>::new(64);
    let posts = join_all((0..POSTS).map(|_| left.post_local(&counter, Add(1)))).await;
    assert!(
        posts.iter().all(Result::is_ok),
        "a sender got its message back"
    );
    assert!(
        eventually(&binding, || async { count(right, 64).await == Ok(POSTS) }).await,
        "{:?} of {POSTS}",
        count(right, 64).await
    );
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(right, tally).await, Ok(0), "tally {tally}");
    }
}

/// More calls at once than a grain on another silo has room for wait for it on
/// their own silo, and each is handled once and answered long before the
/// response timeout.
pub async fn calls_beyond_the_room_of_a_grain_elsewhere_are_all_served_once<H: Harness>(
    binding: H::Binding,
) {
    const CALLS: u32 = 16;
    let (left, right) = crowded::<H>(&binding).await;
    let started = binding.now();
    let calls = join_all((0..CALLS).map(|_| ask::<_, CounterApi, _>(left, 69, Add(1)))).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the callers waited {waited:?}"
    );
    let mut counts = calls;
    counts.sort_unstable_by_key(|count| count.unwrap_or_default());
    assert_eq!(counts, (1..=CALLS).map(Ok).collect::<Vec<_>>());
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert_eq!(
        count(right, 69).await,
        Ok(CALLS),
        "a call was handled twice"
    );
}

/// [`LEFT`] calls a counter on [`RIGHT`] whose mailbox, of room for one
/// request, holds one behind a turn that lasts twice the response timeout:
/// what the call got and how long it took, and the counter's count once
/// the turn and the request behind it were handled.
async fn called_while_busy<H: Harness>(
    binding: H::Binding,
    key: u32,
) -> (Result<u32, CallError>, Duration, Result<u32, CallError>) {
    let (left, right) = narrow::<H>(binding.clone(), NonZeroUsize::MIN, NonZeroUsize::MIN).await;
    let counter = GrainId::<CounterApi>::new(key);
    let busy = Plod {
        duration: RESPONSE_TIMEOUT * 2,
    };
    assert!(left.post_local(&counter, busy).await.is_ok());
    binding.sleep(Duration::from_millis(20)).await;
    assert!(left.post_local(&counter, Add(1)).await.is_ok());
    binding.sleep(Duration::from_millis(20)).await;
    let started = binding.now();
    let called = ask::<_, CounterApi, _>(left, key, Add(1)).await;
    let waited = binding.now().saturating_sub(started);
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    let handled = eventually(&binding, || async { count(right, key).await == Ok(2) }).await;
    binding.sleep(RESPONSE_TIMEOUT / 2).await;
    let total = count(right, key).await;
    assert!(
        handled,
        "the busy turn and the request behind it: {total:?}"
    );
    (called, waited, total)
}

/// A call to a grain on another silo whose mailbox stays full is reported
/// refused at the response timeout, as one to a grain here is handed back.
pub async fn calls_to_a_full_grain_elsewhere_are_refused_at_the_response_timeout<H: Harness>(
    binding: H::Binding,
) {
    let (called, waited, _) = called_while_busy::<H>(binding, 70).await;
    assert_eq!(
        called,
        Err(CallError::Refused),
        "the call to the full grain"
    );
    assert!(
        (RESPONSE_TIMEOUT..RESPONSE_TIMEOUT * 3 / 2).contains(&waited),
        "the refusal took {waited:?}"
    );
}

/// A call refused by a grain on another silo whose mailbox was full is
/// never handled there later.
pub async fn calls_refused_by_a_full_grain_elsewhere_are_never_handled<H: Harness>(
    binding: H::Binding,
) {
    let (called, _, total) = called_while_busy::<H>(binding, 71).await;
    assert_eq!(
        called,
        Err(CallError::Refused),
        "the call to the full grain"
    );
    assert_eq!(total, Ok(2), "the refused call was handled");
}

/// A call to a grain on the caller's silo whose mailbox stays full is
/// handed back with its message, and never handled later.
pub async fn calls_to_a_full_grain_here_are_handed_back_and_never_handled<
    B: Binding + SpawnLocal,
>(
    binding: B,
) {
    let tight = Tight {
        mailbox: Capacity::ONE,
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let client = Client::new(silo);
    let counter = GrainId::<CounterApi>::new(1);
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    assert!(client.post_local(&counter, busy).await.is_ok());
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert!(client.post_local(&counter, Add(1)).await.is_ok());
    let called = client.request_local(&counter, Add(2)).await;
    assert_eq!(
        called.map(drop).map_err(teatro::Undelivered::into_message),
        Err(Add(2)),
        "the call to the full grain"
    );
    silo.binding().sleep(RESPONSE_TIMEOUT * 2).await;
    assert_eq!(
        count(client, 1).await,
        Ok(1),
        "the refused call was handled"
    );
}

/// A turn that calls a capability its silo does not have learns that the
/// call was refused.
pub async fn calls_to_a_capability_the_silo_lacks_are_refused<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let lacking = ask::<_, EchoApi, _>(client, 1, Feel { bus: BUS + 1 }).await;
    assert_eq!(lacking, Ok(Err(CallError::Refused)));
    let reached = ask::<_, EchoApi, _>(client, 1, Feel { bus: BUS }).await;
    assert_eq!(reached, Ok(Ok(BUS * 10)));
}

/// The next call [`LEFT`] sends down `wire`, within the response timeout,
/// which its peer answers with `taken`, or never when that is `None`.
async fn meet_call<B: Binding>(
    binding: &B,
    wire: &mut KitInbox<B>,
    taken: Option<Result<(), Declined>>,
) -> Option<KitFrame> {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        if let Some((Receive { frame, .. }, receipt)) = B::Channels::try_recv(wire) {
            if let Some(taken) = taken {
                let _sender_gone = B::Channels::try_send(&receipt, taken);
            }
            return Some(frame);
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    None
}

/// A call whose peer never told whether it took it got no reply, rather
/// than being refused: the peer may have handled it.
pub async fn calls_lost_on_their_way_get_no_reply<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    claim_as(client, RIGHT, 80).await;
    let asked = ask::<_, CounterApi, _>(client, 80, Add(1));
    let met = meet_call(&binding, &mut right, None);
    let (asked, met) = join(asked, met).await;
    assert!(met.is_some(), "the call never left");
    assert_eq!(asked, Err(CallError::NoReply));
}

/// A call that a fenced peer sent back, and that found no room once it was
/// sent again, was refused: neither attempt ran.
pub async fn calls_refused_once_sent_again_are_refused<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(10))
        .build();
    let (left, mut right, _third) = watched_in::<H>(
        binding.clone(),
        config,
        Tuning::LOOSE,
        (None, None, None, None, None),
    );
    let client = Client::new(left);
    claim_as(client, RIGHT, 81).await;
    let asked = ask::<_, CounterApi, _>(client, 81, Add(1));
    let met = async {
        let fenced = Declined::Fenced(Duration::ZERO);
        let first = meet_call(&binding, &mut right, Some(Err(fenced))).await;
        let again = meet_call(&binding, &mut right, Some(Err(Declined::Busy))).await;
        (first.is_some(), again.is_some())
    };
    let (asked, met) = join(asked, met).await;
    assert_eq!(met, (true, true), "the call was not sent again");
    assert_eq!(asked, Err(CallError::Refused));
}

/// A call [`LEFT`] sent on for a third silo to the silo holding the grain,
/// which had no room for it, is answered to that third silo as refused,
/// long before it stops waiting; a call [`LEFT`] awaits itself under the
/// same correlation id is left alone, and gets its own reply.
pub async fn calls_sent_on_and_then_refused_answer_their_first_sender<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    claim_as(client, RIGHT, 82).await;
    claim_as(client, RIGHT, 83).await;
    let asked = ask::<_, CounterApi, _>(client, 82, Add(1));
    let met = async {
        let own = meet_call(&binding, &mut right, Some(Ok(()))).await?;
        let mut payload = alloc::vec![0; 4];
        Add(1).write(&mut payload)?;
        let add = Fingerprint::message::<Add>();
        let sent_on = raw::<CounterApi>(83, add, own.header.kind, payload);
        client.receive_local(THIRD, sent_on).await.ok()?;
        meet_call(&binding, &mut right, Some(Err(Declined::Busy))).await?;
        let mut told = meet_call(&binding, &mut third, Some(Ok(()))).await?;
        if told.header.kind == Kind::Moved {
            told = meet_call(&binding, &mut third, Some(Ok(()))).await?;
        }
        client
            .receive_local(RIGHT, reply_to(&own, 0, 7)?)
            .await
            .ok()?;
        Some((own.header.kind, told.header.kind))
    };
    let (asked, met) = join(asked, met).await;
    let Some((Kind::Call(id), told)) = met else {
        unreachable!("a frame never came: {met:?}, {asked:?}");
    };
    let refused = Kind::NoReply(id, CallError::Refused);
    assert_eq!(told, refused, "what the first sender was told");
    assert_eq!(asked, Ok(7), "the call under the same id");
}

/// The outcome of a call whose link never told whether it took it comes as
/// no reply to the grain it is for, rather than the call being handed back
/// as if it had never left.
pub async fn outcomes_of_calls_their_link_never_confirmed_come_as_no_reply<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    claim_as(right, RIGHT, 84).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 85, Add(1)).await, Ok(1));
    let (to, reply_to) = (GrainId::new(84), GrainId::new(85));
    let mut client = left;
    let called = LocalCallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut client,
        &to,
        Get,
        &reply_to,
        84,
    );
    let undecided = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let (called, undecided) = join(called, undecided).await;
    assert!(undecided.is_some(), "the call never reached its link");
    assert!(called.is_ok(), "the call was handed back");
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(left, 85, LastReport).await == Ok(Some(Err(CallError::NoReply)))
    })
    .await;
    assert!(reported, "the outcome never came");
}

/// The most places a silo hands out among the requests on their way to
/// all its peers together, when its binding bounds them closely enough to
/// fill: what its channels hold.
const FILLABLE: usize = 1024;

/// Places among the requests on their way to all peers together are
/// capped by what the binding's channels hold, whatever `in_flight` allows
/// each peer beyond that: with every place out, a request to any peer waits,
/// and a place that comes back from one peer goes to a request waiting for
/// another. A binding whose channels hold more than `FILLABLE` values
/// caps nothing a silo can reach, and has nothing to check.
pub async fn places_to_all_peers_together_are_capped_and_shared<H: Harness>(binding: H::Binding) {
    let (probe, _probed) =
        <H::Binding as Binding>::Channels::channel::<KitPeer>(Capacity::Unbounded);
    let room = <H::Binding as Binding>::Channels::room(&probe);
    let Some(total) = room.filter(|room| *room <= FILLABLE) else {
        return;
    };
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(FILLABLE * 2))
        .build();
    let ((left, _right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    advertised(&binding, Client::new(left)).await;
    claim_as(Client::new(left), GONE, TO_GONE).await;
    let mut held = Vec::new();
    for at in 0..total {
        let key = if at == 0 { TO_GONE } else { TO_RIGHT };
        held.push(lanes.board(key, NO_PLACE).await);
    }
    assert!(
        held.iter().all(Option::is_some),
        "a place within the cap was refused"
    );
    assert!(
        lanes.board(TO_GONE, NO_PLACE).await.is_none(),
        "a request found a place beyond the cap"
    );
    let (seated, ()) = join(lanes.board(TO_GONE, RESPONSE_TIMEOUT / 2), async {
        binding.sleep(Duration::from_millis(20)).await;
        drop(held.pop());
    })
    .await;
    assert!(
        seated.is_some(),
        "a place that came back from one peer never went to a request for another"
    );
}

/// The reply to a call crosses back to its caller's silo while every place
/// among the requests on their way there is taken: replies take no place,
/// so it arrives once, and the places stay with the requests holding them.
pub async fn replies_cross_full_lanes_back_to_their_caller<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), true, config);
    let (client, host) = (Client::new(left), Client::new(right));
    advertised(&binding, client).await;
    claim_as(client, LEFT, TO_LEFT).await;
    let first = lanes.board(TO_LEFT, NO_PLACE).await;
    let second = lanes.board(TO_LEFT, NO_PLACE).await;
    assert!(
        first.is_some() && second.is_some(),
        "the requests back to the caller found no place"
    );
    assert_eq!(ask::<_, CounterApi, _>(client, 65, Add(1)).await, Ok(1));
    assert_eq!(count(host, 65).await, Ok(1), "the call was handled twice");
    assert!(
        lanes.board(TO_LEFT, NO_PLACE).await.is_none(),
        "the reply gave a place back it never took"
    );
    drop((first, second));
}

/// One-way messages from [`LEFT`], sent in bursts while every request to
/// [`RIGHT`] must wait for the only place on its way there, keep coming
/// while [`RIGHT`], cut off from the directory, fences itself and its
/// claims lapse: each reaches the grain once, on [`RIGHT`] until its
/// fence's deadline and on [`LEFT`] once it took the grain over, none is
/// reported undelivered, and no sender gets its message back.
pub async fn senders_waiting_for_a_place_to_a_silo_that_stays_fenced_reach_the_next_holder<
    H: Harness,
>(
    binding: H::Binding,
) {
    const BURST: u32 = 3;
    let lease = Duration::from_millis(100);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_millis(40))
        .fence_margin(Duration::from_millis(10))
        .fenced_retry(FENCE_MARGIN)
        .in_flight(Capacity::ONE)
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 67, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    let counter = GrainId::<CounterApi>::new(67);
    let started = binding.now();
    let mut sent = 0;
    while binding.now() < started + lease * 3 {
        let burst = join_all((0..BURST).map(|_| left.post_local(&counter, Add(1)))).await;
        assert!(
            burst.iter().all(Result::is_ok),
            "a sender got its message back"
        );
        sent += BURST;
        binding.sleep(Duration::from_millis(10)).await;
    }
    let total = 1 + sent;
    let all_arrived = eventually(
        &binding,
        || async move { count(left, 67).await == Ok(total) },
    )
    .await;
    assert!(all_arrived, "{:?} of {total}", count(left, 67).await);
    assert_eq!(ask::<_, CounterApi, _>(left, 67, Activations).await, Ok(2));
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(left, tally).await, Ok(0), "tally {tally}");
    }
    assert_eq!(
        ask::<_, TallyApi, _>(left, FENCED, Tallied).await,
        Ok(0),
        "a message was given up for the fence"
    );
}

/// One-way messages from [`LEFT`] waiting for the only place on their way
/// to a busy counter on [`RIGHT`] while [`RIGHT`] drains all reach the
/// grain once, on the silo that takes it over, and none is reported
/// undelivered. Open: the draining silo declines what it can no longer
/// serve, and [`LEFT`] reports it refused.
pub async fn senders_waiting_for_a_place_to_a_draining_silo_lose_nothing<H: Harness>(
    binding: H::Binding,
) {
    const POSTS: u32 = 4;
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let (left, right, running) = tight_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        config,
        Capacity::ONE,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 66, Add(1)).await, Ok(1));
    let counter = GrainId::<CounterApi>::new(66);
    let busy = RESPONSE_TIMEOUT / 4;
    assert!(
        left.post_local(&counter, Busy { duration: busy })
            .await
            .is_ok()
    );
    binding.sleep(Duration::from_millis(10)).await;
    assert!(left.post_local(&counter, Add(1)).await.is_ok());
    let (posts, ()) = join(
        join_all((0..POSTS).map(|_| left.post_local(&counter, Add(1)))),
        async {
            binding.sleep(Duration::from_millis(20)).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert!(
        posts.iter().all(Result::is_ok),
        "a sender got its message back"
    );
    let total = 2 + POSTS;
    let arrived = eventually(&binding, || async { stored(left, 66).await == Some(total) }).await;
    assert!(
        arrived,
        "{:?} of {total} stored, {:?} reported refused",
        stored(left, 66).await,
        count(left, REFUSED).await,
    );
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(left, tally).await, Ok(0), "tally {tally}");
    }
}

/// A request to a grain no silo holds yet is served while the silo's
/// spawner has no room: the directory's answer to the grain's claim still
/// reaches the activator.
pub async fn claims_answered_while_the_spawner_is_full_are_not_lost<H: Harness>(
    binding: H::Binding,
) {
    let capacities = (Capacity::ONE, Capacity::Unbounded);
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let right = Client::new(succession.right);
    succession.hold_the_spawner().await;
    let (added, _running) = join(ask::<_, CounterApi, _>(right, UNCLAIMED, Add(1)), async {
        binding.sleep(RESPONSE_TIMEOUT / 10).await;
        succession.release()
    })
    .await;
    assert_eq!(added, Ok(1), "the request was not served");
}

/// How long the counters of the spawner scenarios stay busy, so that they
/// do not idle out while the spawner of [`RIGHT`] is held.
const HOLDING: Duration = Duration::from_millis(50);

/// The outcome of a call reaches the grain that made it while the silo's
/// spawner has no room.
pub async fn outcomes_answered_while_the_spawner_is_full_are_not_lost<H: Harness>(
    binding: H::Binding,
) {
    let capacities = (Capacity::ONE, Capacity::Unbounded);
    let mut succession = succession::<H>(binding.clone(), capacities).await;
    let right = Client::new(succession.right);
    let (key, other) = (72, 73);
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, other, Add(3)).await, Ok(3));
    for counter in [key, other] {
        let busy = Busy { duration: HOLDING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(counter), busy)
            .await;
        assert!(posted.is_ok(), "counter {counter} took no busy turn");
    }
    succession.hold_the_spawner().await;
    let surveyed = right
        .request_local(&GrainId::<CounterApi>::new(key), Survey { other })
        .await
        .ok();
    binding.sleep(HOLDING * 2).await;
    let _running = succession.release();
    assert_eq!(reply(surveyed).await, Ok(()));
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(right, key, LastReport).await == Ok(Some(Ok(3)))
    })
    .await;
    assert!(
        reported,
        "the outcome never reached the grain: {:?}",
        ask::<_, CounterApi, _>(right, key, LastReport).await
    );
}

/// A gate for the spawner of a silo, and the test's ends of it: where it asks
/// the spawner to hold its next task, learns that it holds one, and lets it go.
fn spawn_gate<B: Binding>() -> (SpawnGate<B>, SpawnHold<B>) {
    let (holds, held_next) = B::Channels::channel(Capacity::Unbounded);
    let (entered, held) = B::Channels::channel(Capacity::Unbounded);
    let (unhold, release) = B::Channels::channel(Capacity::Unbounded);
    let gate = SpawnGate {
        holds: held_next,
        entered,
        release,
    };
    (gate, (holds, held, unhold))
}

/// The test's ends of a [`spawn_gate`].
type SpawnHold<B> = (
    <<B as Binding>::Channels as Channels>::Sender<()>,
    <<B as Binding>::Channels as Channels>::Receiver<()>,
    <<B as Binding>::Channels as Channels>::Sender<()>,
);

/// Silos whose spawner's mailbox holds one task.
const TIGHT_SPAWNER: Tuning = Tuning {
    tight: Tight {
        spawner: Capacity::ONE,
        ..Tight::LOOSE
    },
    ..Tuning::LOOSE
};

/// A call from another silo is answered while the spawner of the silo
/// holding its grain has no room.
pub async fn replies_to_other_silos_while_the_spawner_is_full_are_answered<H: Harness>(
    binding: H::Binding,
) {
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<H::Binding>();
    let (left, right, _running) = steered_cluster::<H>(
        binding,
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        TIGHT_SPAWNER,
        (None, (None, None), None, None, Some(spawns)),
    );
    let key = 74;
    let added = ask::<_, CounterApi, _>(Client::new(right), key, Add(1)).await;
    assert_eq!(added, Ok(1));
    hold_the_spawner(right, &holds, &mut held).await;
    let added = ask::<_, CounterApi, _>(Client::new(left), key, Add(1)).await;
    drop(unhold);
    assert_eq!(added, Ok(2), "the call from another silo was not answered");
}

/// A reply that found its silo's spawner full, and waits for room at a full
/// link, holds up none of the frames its silo takes in: a call it cannot take
/// is declined meanwhile, and the reply leaves as soon as the link has room.
pub async fn replies_waiting_at_a_full_link_hold_up_no_refusal<H: Harness>(binding: H::Binding) {
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<H::Binding>();
    let (offer, mut handed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        links: Capacity::ONE,
        ..TIGHT_SPAWNER
    };
    let ((left, mut to_right, _third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        tuning,
        (None, None, Some(spawns), None, None),
        Some(Holding::InTurn(offer, true)),
    );
    let client = Client::new(left);
    let key = 75;
    // No grain needs the spawner once it is held, not even the counter that
    // hears of the refused calls.
    for counter in [key, UNSERVED] {
        assert_eq!(count(client, counter).await, Ok(0));
    }
    hold_the_spawner(left, &holds, &mut held).await;
    // The ingress reads the queue of its peers and the silo's own in turn, so
    // the second frame it takes in finds everything queued before both done.
    let settled = || async {
        for _ in 0..2 {
            from_right(left, add_one(key, Kind::Reply(u64::MAX))).await;
        }
    };
    // The link holds the first reply, the second fills its mailbox, and the
    // third waits for room there.
    from_right(left, add_one(key, Kind::Call(1))).await;
    let first = <H::Binding as Binding>::Channels::recv(&mut handed).await;
    assert!(first.is_some(), "the link was handed no frame");
    for id in [2, 3] {
        from_right(left, add_one(key, Kind::Call(id))).await;
        assert_eq!(count(client, key).await, Ok(u32::try_from(id).unwrap_or(0)));
        settled().await;
    }
    let get = Fingerprint::message::<Get>();
    let unserved = raw::<NobodyApi>(1, get, Kind::Call(4), Vec::new());
    let declined = pin!(client.receive_local(RIGHT, unserved));
    let too_long = pin!(binding.sleep(RESPONSE_TIMEOUT / 2));
    let declined = select(declined, too_long).await;
    assert!(
        matches!(declined, Either::Left((Err(Declined::Busy), _))),
        "a waiting reply held up the call behind it"
    );
    let mut answers = Vec::new();
    let answered = async {
        let mut next = first;
        while let Some(decide) = next {
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
            let sent = <H::Binding as Binding>::Channels::recv(&mut to_right).await;
            let Some((Receive { frame, .. }, receipt)) = sent else {
                return;
            };
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(()));
            answers.push(frame.header.kind);
            if answers.len() == 3 {
                return;
            }
            next = <H::Binding as Binding>::Channels::recv(&mut handed).await;
        }
    };
    let _gave_up = select(pin!(answered), pin!(binding.sleep(RESPONSE_TIMEOUT * 4))).await;
    drop(unhold);
    assert_eq!(answers, [1, 2, 3].map(Kind::Reply));
}

/// A call from another silo to an interface this silo does not serve is
/// declined at once, even while the silo's spawner has no
/// room.
pub async fn calls_nobody_here_serves_are_declined_while_the_spawner_is_full<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (spawn_entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (unhold, spawn_released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered: spawn_entered,
        release: spawn_released,
    };
    let (left, _right, _third) = watched_with::<H>(
        binding.clone(),
        tuning,
        (None, None, Some(spawns), None, None),
    );
    hold_the_spawner(left, &holds, &mut held).await;
    let get = Fingerprint::message::<Get>();
    let call = raw::<NobodyApi>(1, get, Kind::Call(9), Vec::new());
    let declined = Client::new(left).receive_local(RIGHT, call).await;
    assert_eq!(declined, Err(Declined::Busy));
    drop(unhold);
}

/// Expands one `#[test]` per conformance scenario for a [`Harness`].
///
/// `($harness:ty)` expands every group. A test binary too big to compile with
/// all of them names one instead, `($harness:ty, local)`, `cluster`, `room`,
/// `queues` or `recovery`, and other binaries take the rest. A new list goes
/// inside one of these groups: a new group would have to be named by every
/// such binary.
#[macro_export]
macro_rules! conformance_tests {
    ($harness:ty) => {
        $crate::conformance_tests!($harness, local);
        $crate::conformance_tests!($harness, cluster);
        $crate::conformance_tests!($harness, room);
        $crate::conformance_tests!($harness, queues);
        $crate::conformance_tests!($harness, recovery);
    };
    ($harness:ty, local) => {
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
            cleared_grains_leave_no_stored_value,
            clearing_cleared_grains_again_replies,
            saves_after_a_clear_store_the_grain_again,
            clears_supersede_deferred_turns,
            deferred_turns_after_a_clear_store_the_grain_again,
            failed_clears_are_reported_like_failed_saves,
            draining_saves_deferred_turns,
            draining_handles_queued_requests,
            draining_outlasts_the_response_timeout,
            drained_grains_refuse_requests,
            draining_twice_returns,
            draining_after_an_abandoned_drain_waits,
            unreadable_grains_are_never_activated,
            conflicting_saves_discard_the_turn,
            reads_interleave,
            reads_join_a_batch_until_a_write,
            overlapping_reads_know_their_grain,
            pools_take_one_request_per_member,
            pool_members_outlast_failed_turns,
            pools_start_members_again_after_failed_starts,
            lone_silos_hear_of_messages_no_pool_member_started_for,
            expired_requests_are_never_handled,
            calls_to_a_full_grain_here_are_handed_back_and_never_handled,
            calls_to_a_capability_the_silo_lacks_are_refused,
            replies_time_out,
            one_way_messages_arrive,
            outcomes_arrive_as_messages,
            lone_silos_hear_of_items_they_give_up,
            lone_silos_hear_of_messages_that_expired,
            lone_silos_hear_of_writes_to_stateless_grains,
            lone_silos_hear_of_outcomes_a_full_grain_did_not_take,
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
            full_spawners_refuse_tasks,
            many_activations_start_at_once,
            abandoned_activations_end_under_load,
        );
    };
    ($harness:ty, cluster) => {
        $crate::conformance_tests!(@cluster $harness;
            calls_reach_grains_on_other_silos,
            one_way_messages_reach_other_silos,
            failed_turns_on_other_silos_answer_no_reply,
            grains_have_one_activation_across_silos,
            retired_grains_move_to_their_next_caller,
            drained_silos_hand_their_grains_over,
            memory_stored_grains_start_fresh_after_their_silo_drained,
            per_silo_stored_grains_may_start_fresh_after_idling_out,
            calls_from_other_silos_during_a_drain_get_their_reply,
            pinned_grains_reach_moved_grains_while_their_silo_drains,
            last_turns_of_a_draining_silo_reach_their_grains_elsewhere,
            requests_to_a_retiring_grain_wait_for_its_next_activation,
            draining_the_last_host_fails_only_at_the_deadline,
            one_way_messages_from_a_draining_silo_reach_grains_remembered_on_it,
            callers_on_other_silos_of_the_last_host_fail_only_at_the_deadline,
            new_callers_of_a_draining_last_host_fail_only_at_the_deadline,
            senders_waiting_out_a_drain_fail_only_at_the_deadline,
            messages_waiting_out_a_drain_reach_the_next_host_once,
            calls_a_draining_silo_declined_wait_until_their_deadline,
            calls_a_draining_silo_declined_wait_on_silos_hosting_nothing,
            calls_a_fenced_silo_declined_wait_for_a_drain_on_silos_hosting_nothing,
            calls_a_fenced_silo_declined_fail_once_it_left,
            calls_a_fenced_silo_declined_fail_on_silos_hosting_nothing,
            calls_a_fenced_silo_declined_fail_without_a_directory,
            hosts_not_advertised_yet_take_the_grains_they_may_host,
            new_callers_of_a_drained_last_host_fail_at_once,
            senders_to_grains_nothing_ever_hosted_fail_at_once,
            frames_from_peers_to_grains_nothing_hosts_are_declined_at_once,
            senders_fail_at_once_while_the_directory_does_not_answer,
            senders_to_a_crashed_last_host_fail_once_the_directory_forgets_it,
            senders_to_a_last_host_that_crashed_while_draining_fail_once_it_is_forgotten,
            callers_wait_out_an_unreachable_holder_the_directory_still_names,
            drains_return_once_their_waiting_senders_are_answered,
            last_turns_sending_to_their_own_grain_reach_its_next_activation,
            replies_of_the_last_turns_leave_before_the_drain_returns,
            replies_of_the_last_reads_leave_before_the_drain_returns,
            replies_of_the_last_turns_leave_before_a_second_drain_returns,
            failures_of_the_last_turns_leave_before_the_drain_returns,
            outcomes_of_the_last_turns_leave_before_the_drain_returns,
            drains_give_up_replies_their_link_never_answers_for,
            drains_past_their_window_leave_unanswered_replies,
            drains_report_replies_their_link_refused,
            drains_report_outcomes_their_link_refused,
            drains_do_not_report_replies_lost_before_them,
            requests_queued_as_a_drain_ends_are_handed_on_before_it_returns,
            calls_waiting_for_the_ingress_as_a_drain_ends_are_not_lost_unseen,
            calls_to_a_full_ingress_are_refused_at_once,
            messages_to_send_again_as_a_drain_ends_leave_before_it_returns,
            calls_to_send_again_as_a_drain_ends_leave_before_it_returns,
            one_way_frames_beyond_a_full_ingress_leave_before_a_drain_returns,
            losses_reported_to_a_full_ingress_are_heard_before_a_drain_returns,
            outcomes_meeting_a_full_ingress_are_not_lost,
            silos_hear_of_outcomes_a_full_grain_did_not_take,
            silos_hear_of_outcomes_they_cannot_encode,
            replies_on_their_way_as_a_drain_begins_leave_before_it_returns,
            writes_behind_a_failed_save_are_answered_before_the_drain_returns,
            replies_of_activations_fenced_before_a_drain_leave_before_it_returns,
            outcomes_for_a_retiring_grain_leave_before_the_drain_returns,
            outcomes_between_drained_grains_leave_before_the_drain_returns,
            drains_wait_for_outcomes_sent_on_for_a_retiring_grain,
            local_requests_to_a_grain_retiring_from_a_draining_silo_come_back,
            outcomes_for_a_grain_retiring_from_a_draining_silo_reach_its_next_activation,
            drains_past_their_window_answer_waiting_senders,
            drains_report_failed_final_saves,
            drains_report_turns_lost_to_a_refused_save,
            drains_report_turns_lost_to_a_refused_clear,
            drains_report_turns_lost_to_a_refused_flush,
            drains_do_not_report_refused_turns_without_deferred_ones,
            drains_dropped_early_lose_nothing,
            drains_dropped_while_handing_on_lose_nothing,
            messages_beyond_a_retiring_grains_mailbox_arrive_once,
            drains_past_their_window_give_up_what_they_still_hand_on,
            drains_of_the_last_host_give_parked_messages_up_together,
            stale_locations_are_forwarded,
            calls_leave_a_hung_holder_once_its_location_lapsed,
            drained_silos_are_named_no_more,
            drains_during_a_directory_outage_leave_once_it_answers,
            drains_begun_during_a_directory_outage_show_once_it_answers,
            drains_past_their_window_still_leave_the_directory,
            silos_that_lose_their_lease_fence_their_grains,
            silos_whose_lease_lapsed_fence_at_once,
            silos_whose_lease_lapsed_fence_before_they_advertise,
            silos_that_miss_the_answer_about_a_lapse_fence_with_the_next,
            superseded_silos_stay_fenced_until_the_later_run_left,
            drains_of_superseded_silos_end,
            silos_whose_renewals_hang_fence_in_time,
            draining_silos_whose_directory_hangs_fence_in_time,
            drains_past_their_window_stop_asking_a_directory_that_hangs,
            draining_silos_renew_their_lease_while_the_word_of_it_hangs,
            silos_renewing_as_their_lease_ends_serve_again,
            silos_renew_their_lease_while_advertisements_hang,
            draining_silos_renew_their_lease_while_advertisements_hang,
            silos_whose_lease_lapsed_are_found_again_at_once,
            drains_return_while_the_word_of_them_hangs,
            fenced_silos_serve_nothing_more,
            fenced_silos_claim_again_before_following_closed_activations,
            fenced_activations_hand_their_queued_requests_on,
            fenced_activations_finish_reads_and_save_deferred_turns,
            fenced_activations_finish_the_reads_they_run,
            claims_answered_after_a_fence_are_made_again,
            grains_claimed_again_outlive_a_late_release,
            grains_claimed_twice_are_given_back,
            answers_to_an_earlier_claim_settle_nothing,
            claims_granted_while_fenced_are_given_back,
            unanswered_claims_do_not_keep_a_grain_on_a_draining_silo,
            activations_ending_while_the_directory_is_asked_leave_no_claim,
            draining_silos_keep_the_claims_of_fenced_turns,
            fenced_grains_are_served_again_once_claimed,
            activations_fenced_while_starting_serve_nothing,
            fences_pass_full_mailboxes,
            fenced_activations_serve_their_queue_within_the_window,
            fenced_activations_finish_their_reads_within_the_window,
            fenced_activations_stop_serving_at_the_deadline,
            write_turns_saved_after_the_claims_lapsed_get_no_reply,
            write_turns_cleared_after_the_claims_lapsed_get_no_reply,
            write_turns_saved_within_the_fence_margin_are_answered,
            late_saves_after_the_next_activation_saved_are_refused,
            late_saves_before_the_next_activation_saves_are_kept,
            clears_after_a_late_first_save_are_refused,
            fenced_activations_defer_no_more_turns,
            drains_report_deferred_turns_saved_after_the_claims_lapsed,
            leftovers_reach_the_next_activation_on_another_silo,
            leftovers_given_up_while_cut_off_are_reported,
            senders_wait_out_the_fence_of_the_silo_holding_their_grain,
            activations_started_while_fenced_serve_nothing,
            requests_that_started_activations_while_fenced_are_served_once,
            activations_following_one_still_ending_serve_nothing_once_fenced,
            requests_queued_behind_an_ending_activation_are_served_once_fenced,
            fences_reach_activations_while_their_activator_waits_for_the_spawner,
            fences_reach_activations_while_their_activator_waits_for_the_directory,
            grains_no_silo_hosts_are_undelivered,
            pooled_and_pinned_grains_answer_other_silos,
            capabilities_are_never_advertised,
            frames_forwarded_too_often_are_reported,
            outcomes_cross_silos,
            calls_into_grains_that_cannot_start_elsewhere_are_refused,
            outcomes_reach_grains_on_other_silos,
            timers_reach_grains_on_other_silos,
            timers_follow_their_grain_to_another_silo,
            periodic_timers_reach_grains_on_other_silos,
            stopped_timers_stay_silent_across_silos,
            a_timer_started_again_after_a_move_fires_once,
            a_timer_stopped_from_another_silo_stops,
            a_timer_started_again_replaces_the_schedule,
            a_timer_started_again_after_its_silo_drained_fires_once,
            stopped_timers_leave_no_grain_no_claim_no_stored_value,
            fired_one_shots_leave_nothing,
            stops_from_another_silo_miss_timers_kept_in_per_silo_stores,
            stops_from_another_silo_win_with_a_shared_store,
            timers_whose_due_finds_their_silo_drained_still_fire,
            one_shots_armed_on_a_drained_silo_fire_once,
            periodic_timers_keep_their_schedule_across_a_drain,
            timers_firing_while_their_silo_drains_keep_firing,
            stops_sent_after_a_drain_win,
            timers_of_many_grains_all_move_at_a_drain,
            timers_armed_as_their_silo_drains_fire_once,
            timers_of_a_drained_silo_with_its_own_store_are_lost,
            timers_of_a_drain_cut_short_still_fire_once,
            timers_whose_hand_over_waits_past_the_window_still_fire,
            last_silos_drain_while_timers_are_armed,
            timers_of_a_silo_cut_off_for_good_fire_elsewhere,
            last_silos_drain_cleanly_as_a_timer_fires,
            last_silos_tell_of_the_timers_that_end_with_them,
            silos_joining_as_the_last_one_drains_take_its_timers,
            drains_keep_timers_while_the_directory_is_silent,
            drains_count_the_wait_for_a_silo_from_when_the_directory_answers,
            drains_free_grains_whose_release_was_lost,
            last_silos_drain_although_a_release_was_lost,
            last_silos_left_fenced_drain_while_timers_are_armed,
            timers_of_many_grains_move_through_a_narrow_directory,
            stops_from_another_silo_win_while_the_timer_s_grain_is_busy,
            stops_win_while_the_timer_s_grain_is_busy_elsewhere,
            one_shots_given_up_are_reported,
            firings_whose_turn_fails_are_delivered_again,
            firings_whose_turn_fails_elsewhere_are_delivered_again,
            timers_moved_onto_a_full_clock_still_fire,
            timers_due_while_their_silo_is_fenced_fire_once,
            timers_due_while_their_silo_stays_fenced_past_the_response_timeout_fire_once,
            periodic_timers_keep_firing_across_a_fence,
            subscribers_hear_items_from_other_silos,
            items_for_unknown_subscribers_are_handed_over_again_when_lost,
            items_for_unknown_subscribers_are_handed_over_again_when_refused,
            items_for_remote_subscribers_are_handed_over_again_when_lost,
            items_for_unknown_subscribers_are_given_up_after_every_attempt,
            undecodable_calls_are_refused,
            hosted_grains_answer_other_silos,
            undecodable_one_way_frames_are_dropped,
            one_way_frames_the_holder_never_received_are_lost,
            one_way_frames_the_holder_never_received_are_lost_by_hosts,
            undelivered_one_way_frames_reach_the_new_holder,
            undelivered_one_way_frames_reach_the_new_holder_from_hosts,
            calls_the_holder_never_received_answer_no_outcome,
            moved_notices_for_grains_never_asked_about_are_ignored,
            moved_notices_from_silos_not_holding_the_grain_are_ignored,
            moved_notices_from_the_holder_redirect_calls,
            moved_notices_do_not_make_a_location_trusted_longer,
            calls_the_holder_never_acknowledged_ask_the_directory_again,
            replies_to_calls_never_made_are_dropped,
            remote_senders_wait_for_slow_grains,
            remote_grains_that_stay_busy_hand_messages_back,
            places_are_kept_per_peer_and_come_back_when_dropped,
            calls_leave_while_every_place_to_their_peer_is_taken,
            calls_beyond_those_awaited_are_refused_locally,
            calls_dropped_at_their_link_hold_no_place_and_arrive_once_taken,
            calls_dropped_at_their_link_hold_no_place_and_are_not_handled_once_refused,
            places_given_back_to_a_full_calls_grain_come_back,
            calls_held_by_their_link_past_the_timeout_leave_once,
            one_way_messages_held_by_their_link_past_the_timeout_leave_once,
            one_way_messages_whose_link_fails_after_taking_them_leave_once,
            one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost,
            one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost_by_hosts,
            calls_their_link_never_confirmed_ask_the_directory_again,
            senders_beyond_every_place_wait_and_are_served_once,
            calls_beyond_the_room_of_a_grain_elsewhere_are_all_served_once,
            calls_to_a_full_grain_elsewhere_are_refused_at_the_response_timeout,
            calls_refused_by_a_full_grain_elsewhere_are_never_handled,
            calls_lost_on_their_way_get_no_reply,
            calls_refused_once_sent_again_are_refused,
            calls_sent_on_and_then_refused_answer_their_first_sender,
            outcomes_of_calls_their_link_never_confirmed_come_as_no_reply,
            places_to_all_peers_together_are_capped_and_shared,
            replies_cross_full_lanes_back_to_their_caller,
            senders_waiting_for_a_place_to_a_silo_that_stays_fenced_reach_the_next_holder,
            senders_waiting_for_a_place_to_a_draining_silo_lose_nothing,
            silos_drawing_the_same_call_ids_answer_each_other,
            claims_answered_while_the_spawner_is_full_are_not_lost,
            outcomes_answered_while_the_spawner_is_full_are_not_lost,
            replies_to_other_silos_while_the_spawner_is_full_are_answered,
            replies_waiting_at_a_full_link_hold_up_no_refusal,
            calls_nobody_here_serves_are_declined_while_the_spawner_is_full,
        );
    };
    ($harness:ty, room) => {
        $crate::conformance_tests!(@executor $harness;
            tasks_the_executor_has_no_room_for_run_later,
            grains_the_executor_has_no_room_for_are_activated_later,
            items_the_executor_has_no_room_for_are_delivered_later,
            outcomes_the_executor_has_no_room_for_arrive_later,
            outcomes_reach_pinned_grains_without_a_task,
            lone_silos_hear_of_outcomes_nothing_takes,
            calls_handed_back_have_no_outcome,
            calls_without_room_for_their_task_are_refused,
            frames_whose_task_ends_unheard_may_have_been_taken,
            calls_the_executor_has_no_room_for_are_answered_later,
            drains_return_although_the_executor_is_gone,
            drivers_queue_waiting_tasks_or_hand_them_back,
            replies_nobody_has_room_to_decode_arrive,
            refusals_waiting_at_a_full_link_hold_up_no_frame,
            outcomes_nobody_has_room_to_carry_arrive_later,
            items_a_full_spawner_has_no_room_for_are_delivered_once,
            items_offered_again_before_a_late_turn_are_heard_once,
            items_for_unknown_types_offered_again_before_a_late_turn_are_heard_once,
            items_the_spawner_takes_no_task_for_are_reported_refused,
            items_an_unknown_type_declines_are_reported_refused,
            items_a_remote_type_declines_are_reported_refused,
            items_a_subscriber_declines_are_reported_refused,
            items_that_may_have_reached_an_unknown_type_are_reported_lost,
            items_that_may_have_reached_a_remote_type_are_reported_lost,
            items_that_may_have_reached_a_subscriber_are_reported_lost,
            items_that_cannot_be_encoded_are_reported,
            hosted_subscribers_the_fanout_does_not_know_hear_items,
            items_a_fence_holds_back_are_reported_fenced,
        );
    };
    ($harness:ty, queues) => {
        $crate::conformance_tests!(@answers $harness;
            calls_given_up_tell_their_first_sender_whether_they_ran,
            outcomes_of_calls_given_up_come_once,
            grains_hear_what_became_of_calls_their_peer_did_not_take,
            silos_that_decline_a_call_give_no_outcome,
            drains_wait_for_the_outcome_of_a_call_a_peer_declines,
            leftovers_their_link_never_confirmed_are_lost,
            expired_calls_are_refused_by_every_kind_of_grain,
        );
        $crate::conformance_tests!(@full $harness;
            calls_to_a_full_grain_are_told_so,
            calls_a_silo_cannot_take_are_told_so,
            calls_to_a_grain_that_never_starts_are_told_so,
            calls_that_meet_a_closed_mailbox_reach_the_next_activation,
            calls_sent_on_are_refused_while_their_caller_still_waits,
            calls_sent_on_unconfirmed_get_no_reply_in_time,
            calls_queued_as_their_caller_stops_waiting_still_run,
            messages_pass_while_their_silo_sends_others_on,
            messages_a_silo_could_not_send_on_are_refused_once,
            calls_tell_how_long_their_caller_waits,
            calls_handed_over_tell_how_long_their_caller_waits,
            calls_nobody_takes_over_are_refused_while_their_caller_waits,
            calls_that_waited_for_a_link_say_what_is_left_of_their_wait,
            calls_that_waited_for_a_link_say_what_is_left_of_their_time_to_live,
            items_no_task_can_hand_to_unknown_subscribers_are_reported_refused,
        );
        $crate::conformance_tests!(@held_back $harness;
            posts_peers_decline_are_reported_by_the_last_answer,
            messages_sent_on_are_reported_by_the_last_answer,
            outcomes_peers_decline_are_reported_by_the_last_answer,
            outcomes_of_calls_answered_here_are_reported_for_what_kept_them,
            losses_keep_their_name_while_the_directory_is_silent,
            frames_first_sent_on_during_a_drain_are_reported_for_it,
            items_for_unknown_types_wait_out_a_fence_of_their_silo,
            items_for_unknown_types_wait_out_a_drain_of_their_last_host,
        );
        $crate::conformance_tests!(@queues $harness;
            calls_to_a_full_grain_elsewhere_are_served_once_it_has_room,
            calls_shorter_than_the_margin_are_served_once_there_is_room,
            calls_to_a_grain_elsewhere_that_stays_full_are_refused_at_the_end,
            calls_refused_as_room_appears_never_run,
            full_grains_hold_up_no_idle_grain_of_their_silo,
            grains_that_call_each_other_while_full_go_on_after_their_deadline,
            calls_waiting_for_a_full_grain_follow_it_home_from_a_drained_silo,
            calls_to_a_full_grain_take_turns_in_order,
            attempts_to_a_full_grain_elsewhere_take_no_turn,
            calls_that_time_out_hear_whether_they_were_away,
            offered_calls_a_fence_holds_back_are_refused_and_never_sent,
            waiting_calls_follow_a_grain_a_fenced_silo_lost,
            waiting_calls_wait_for_room_at_home_too,
            calls_waiting_for_a_grain_whose_silo_crashed_end_in_time,
            offers_whose_receipts_are_lost_keep_their_turns,
            calls_nobody_waits_for_get_no_turn,
            calls_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them,
            drains_wait_for_calls_kept_for_a_full_grain,
            drains_wait_for_offers_whose_receipt_is_late,
            offers_a_link_refuses_keep_their_place,
            own_offers_a_link_refuses_free_their_turn,
            own_offers_a_link_refuses_keep_their_place,
            offers_refused_once_their_caller_left_free_their_turn,
            offers_taken_once_their_caller_left_keep_their_turn,
            sends_to_a_full_grain_hold_up_no_idle_grain,
            sends_to_a_full_grain_take_turns_with_calls,
            senders_that_leave_the_queue_take_no_turn,
            waiting_sends_follow_a_grain_a_fenced_silo_lost,
            sends_waiting_for_a_full_grain_follow_it_home_from_a_drained_silo,
            waiting_sends_wait_for_room_at_home_too,
            drains_wait_for_sends_to_a_full_grain,
            drains_give_up_firings_that_wait_for_a_full_grain,
            sends_whose_receipt_is_late_are_reported_once,
            offered_sends_that_come_back_keep_their_end,
            sends_that_waited_for_a_place_keep_their_end,
            sends_with_time_left_outlast_a_fence_after_a_full_grain,
            drains_wait_for_sends_their_links_still_have,
            outcomes_for_a_full_grain_wait_there,
            calls_into_a_grain_that_stays_full_end_refused,
            offers_answered_with_an_outcome_give_their_turn_back,
            sends_wait_one_response_timeout_in_all,
            sends_sent_on_to_a_full_grain_wait_on_the_silo_that_sent_them,
            sends_given_up_as_room_appears_never_arrive,
            requests_past_the_limit_of_an_ingress_wait_or_are_refused,
            requests_sent_on_count_until_they_left,
            outcomes_past_the_limit_of_an_ingress_hold_up_no_request,
            sends_past_the_limit_of_an_ingress_end_with_their_time,
            messages_let_through_by_an_ingress_wait_one_response_timeout_in_all,
            messages_let_through_to_another_silo_leave_within_one_response_timeout,
            offers_past_the_limit_of_an_ingress_arrive_once,
            drains_lose_nothing_past_the_limit_of_an_ingress,
            messages_past_the_limit_of_an_ingress_leave_with_its_drain,
            drains_give_up_firings_past_the_limit_of_their_ingress,
            firings_a_full_grain_elsewhere_refuses_are_reported_once,
        );
        $crate::conformance_tests!(@delivery $harness;
            messages_outlast_activations_that_idle_out,
            messages_missing_idle_activations_end_at_the_deadline,
            grains_that_never_start_refuse_after_every_attempt,
        );
        $crate::conformance_tests!(@timeouts $harness;
            calls_that_waited_for_room_here_end_after_one_timeout,
            calls_their_link_took_late_end_after_one_timeout,
            replies_that_overtake_their_links_answer_are_heard,
            items_for_unknown_types_are_given_up_after_one_timeout,
        );
        $crate::conformance_tests!(@firings $harness;
            one_shots_whose_reply_exceeds_the_frame_limit_fire_once,
            firings_whose_turn_outlasts_the_response_timeout_run_once,
            firings_that_may_still_run_are_not_repeated_before_the_ack_wait,
            firings_nobody_hears_of_are_repeated_after_the_ack_wait,
            firings_that_expire_on_another_silo_are_not_handled,
            timers_started_from_another_silo_expire,
            messages_a_silo_cannot_decode_wait_for_one_that_can,
            timers_given_up_are_reported_by_silos_that_cannot_decode_them,
            silos_that_only_reach_a_grain_never_hold_its_timers,
            drains_end_when_only_silos_that_reach_a_grain_are_left,
            starts_for_grains_no_silo_hosts_are_refused,
            grains_placed_as_others_live_only_where_those_may,
        );
        $crate::conformance_tests!(@refusals $harness;
            requests_behind_a_refused_save_run_once,
            requests_behind_a_refused_clear_run_once,
            requests_behind_a_refused_flush_run_once,
            messages_for_a_grain_that_cannot_be_loaded_are_reported,
            messages_for_a_grain_that_cannot_be_activated_are_reported,
            requests_behind_a_save_lost_to_a_takeover_reach_the_new_holder,
            messages_handed_on_and_never_confirmed_are_reported_lost,
            drains_wait_for_what_a_refused_save_left_behind,
            drains_of_a_lone_silo_give_up_what_a_refused_save_left,
            repeated_drains_wait_for_what_a_refused_save_left_behind,
            messages_a_fence_keeps_after_a_refused_save_are_reported_fenced,
            requests_behind_a_refused_save_outlast_activations_that_never_start,
            bursts_for_grains_that_cannot_be_loaded_are_all_reported,
        );
    };
    ($harness:ty, recovery) => {
        $crate::conformance_tests!(@replay $harness;
            entries_run_in_order_and_share_saves,
            entries_stay_settled_after_a_reset,
            entries_stay_settled_after_a_clear,
            grains_that_settled_nothing_are_cleared,
            entries_that_clear_their_grain_are_settled,
            entries_that_change_nothing_are_settled,
            attempts_run_beside_no_other_read,
            drains_end_attempts_between_entries,
            channels_settle_apart,
            attempts_save_what_was_deferred_before,
            entries_behind_a_refused_save_run_again,
            entries_that_fail_are_settled,
            expired_entries_end_their_attempt,
            attempts_given_up_pass_no_expired_entry,
            undecodable_entries_hold_up_only_those_behind,
            fences_end_attempts_between_entries,
            entries_saved_late_are_not_claimed_as_settled,
            attempts_end_at_their_limit,
            attempts_behind_a_refused_save_are_not_handed_on,
            attempts_for_a_grain_that_cannot_be_loaded_end,
            attempts_at_a_drain_are_not_run_elsewhere,
            attempts_for_a_grain_that_a_drain_moves_run_there,
            unsaved_entries_are_not_lost_by_a_drain,
            attempts_for_grains_elsewhere_settle,
            attempts_whose_answer_is_lost_settle_once,
            attempts_slower_than_a_reply_run_once,
            attempts_follow_a_grain_that_moved,
            attempts_queued_at_a_drain_elsewhere_run_once,
            attempts_for_a_silo_that_drained_find_the_next,
            attempts_from_elsewhere_that_waited_too_long_run_nothing,
            attempts_nobody_serves_are_not_reported,
            attempts_from_a_former_holder_run,
            attempts_without_an_answer_look_for_their_grain,
            attempts_a_link_refuses_leave_nothing,
            attempts_too_large_for_a_link_do_not_leave,
            grains_that_settle_nothing_say_why,
            attempts_that_waited_too_long_run_nothing,
            attempts_from_elsewhere_run_and_are_answered,
            unreadable_attempts_are_answered_and_not_reported,
            attempts_are_not_sent_on,
            attempts_from_elsewhere_wait_for_room,
            drains_answer_attempts_from_elsewhere,
            fenced_silos_answer_attempts_at_once,
        );
        $crate::conformance_tests!(@channel $harness;
            stored_messages_run_in_order,
            refused_saves_run_stored_messages_again,
            a_next_life_runs_what_a_crash_left,
            a_held_message_waits_until_it_is_deleted,
            a_newer_silo_runs_what_an_older_one_held,
            a_next_life_repeats_deferred_turns,
            a_lost_answer_repeats_no_message,
            a_slow_turn_runs_once,
            a_message_that_is_never_saved_holds_up_its_grain_alone,
            messages_for_a_full_grain_elsewhere_are_stored,
            stored_messages_cross_small_frames,
            a_message_too_large_for_a_frame_is_held,
            a_failing_log_tells_what_it_stored,
            a_next_life_runs_no_expired_message,
            a_message_that_expires_behind_another_does_not_run,
            a_silo_without_a_wall_clock_stores_nothing_that_expires,
            messages_out_of_a_drained_mailbox_run_once,
            messages_out_of_a_fenced_mailbox_take_effect_once,
            a_full_line_refuses_the_next_message,
            a_drained_silo_has_its_messages_run_elsewhere,
            a_drain_waits_for_messages_run_elsewhere,
            a_drained_silo_keeps_what_no_other_can_run,
            a_held_message_cuts_no_drain_short,
            a_silent_log_holds_up_no_drain,
            a_drain_does_not_vouch_for_an_unread_log,
            channels_that_cannot_work_start_no_silo,
        );
        $crate::conformance_tests!(@topics $harness;
            delisted_types_cost_items_nothing,
            delisted_types_are_heard_again_once_one_subscribes,
            silos_delist_types_they_do_not_reach,
        );
        $crate::conformance_tests!(@drains $harness;
            drains_wait_for_turns_nobody_awaits,
            drains_outlast_slow_turns_while_others_finish,
            drains_end_at_their_window_while_an_activator_waits,
            drains_wait_for_what_pinned_grains_queue,
            drains_past_their_window_report_what_pinned_grains_queue,
            drains_report_what_pinned_grains_send_after_they_counted,
            idle_silos_drain_cleanly,
            drains_wait_until_peers_took_what_links_carry,
            drains_send_again_what_peers_decline_meanwhile,
            drains_are_cut_short_by_frames_no_link_settles,
            drains_are_cut_short_when_their_time_passes_as_a_message_leaves,
            drains_return_although_an_activator_was_busy_as_a_grain_retired,
            drains_send_again_the_outcomes_peers_decline,
            drains_wait_for_outcomes_the_spawner_had_no_room_for,
            outcomes_beyond_the_mailbox_of_the_spawner_arrive,
            outcomes_reach_pinned_grains_past_a_full_spawner,
            drains_wait_for_outcomes_beyond_the_mailbox_of_the_spawner,
            drains_wait_for_replies_the_spawner_had_no_room_for,
            drains_are_cut_short_by_outcomes_given_up_on_their_way,
            outcomes_wait_behind_no_request_in_flight,
            drains_wait_for_outcomes_of_the_last_turns_of_pinned_grains,
            drains_past_their_window_keep_the_claims_of_running_turns,
            drains_past_their_window_withdraw_what_they_advertise,
            grains_whose_turn_outlasts_a_drain_move_once_their_claim_lapsed,
            drains_past_their_window_fence_without_their_directory,
            drains_after_one_that_a_turn_outlasted_wait_for_it,
            drains_are_cut_short_by_messages_no_silo_takes,
            drains_are_cut_short_by_calls_no_silo_takes,
            drains_give_up_acknowledgements_no_silo_takes_without_waiting,
            drains_give_up_acknowledgement_frames_their_last_host_declined,
            drains_give_up_dues_no_silo_takes_without_waiting,
            drains_give_up_firings_no_silo_takes_without_waiting,
            drains_wait_for_messages_taken_in_as_a_firing_is,
            calls_into_for_a_retiring_grain_run_on_its_next_silo,
            outcomes_wait_out_a_drain_on_silos_that_do_not_know_their_grain,
            acknowledgements_wait_out_the_drain_of_another_silo,
            drains_give_up_firings_their_last_host_fenced,
            drains_give_up_firings_their_last_host_had_no_room_for,
            drains_give_up_dues_their_last_host_declined,
            drains_give_up_acknowledgement_frames_no_silo_takes,
            drains_hand_acknowledgements_to_the_silo_of_their_grain,
            fenced_drains_wait_for_the_lookups_they_asked,
            fenced_drains_ask_again_for_a_lookup_without_an_answer,
        );
        $crate::conformance_tests!(@losses $harness;
            drains_at_once_both_tell_of_a_message_given_up,
            drains_wait_for_what_an_earlier_one_hands_on,
            drains_at_once_that_lose_nothing_end_cleanly,
            drains_outwait_the_window_of_an_earlier_one,
            drains_outwait_the_lookups_an_earlier_one_leaves,
            drains_tell_of_turns_lost_before_their_first_poll,
            drains_tell_of_messages_behind_a_refused_save,
            drains_tell_of_messages_to_a_grain_that_does_not_load,
            drains_do_not_tell_of_firings_for_a_grain_that_does_not_load,
            drains_tell_of_messages_to_a_grain_whose_first_save_is_refused,
            drains_do_not_tell_of_messages_given_up_before_them,
            drains_hand_on_for_more_grains_than_a_channel_holds,
            drains_count_more_unsaved_grains_than_a_channel_holds,
        );
        $crate::conformance_tests!(@elsewhere $harness;
            silos_pinning_a_grain_reach_those_pinned_elsewhere,
            outcomes_reach_grains_pinned_elsewhere,
            outcomes_leave_a_silo_without_a_spawner,
            timers_reach_grains_pinned_elsewhere,
            items_reach_grains_pinned_elsewhere,
            grains_nobody_pins_are_refused_alike,
            capabilities_pinned_elsewhere_are_not_looked_for,
            lone_silos_refuse_grains_they_do_not_pin_at_once,
            silos_naming_each_other_for_a_grain_end_its_messages,
            grains_remembered_on_a_silo_that_pins_others_are_found,
            senders_wait_for_a_grain_whose_silo_drains,
            silos_that_reached_grains_pinned_elsewhere_drain_cleanly,
        );
        $crate::conformance_tests!(@leaving $harness;
            callers_of_stateless_grains_move_on_from_a_silo_that_drains,
            callers_of_stateless_grains_are_served_by_the_last_silo_hosting_them,
            callers_of_stateless_grains_are_served_despite_a_silent_directory,
            requests_of_peers_start_one_activation_on_a_full_spawner,
            one_way_messages_after_a_drain_wait_for_the_next_host,
            one_way_messages_after_a_drain_are_reported_at_their_deadline,
            drains_end_clean_under_a_stream_of_one_way_messages,
            outcomes_reach_a_silo_until_its_drain_ends,
            silos_take_no_one_way_messages_after_a_drain_cut_short,
            silos_take_no_one_way_messages_after_a_dropped_drain,
            silos_that_drained_send_on_what_lives_elsewhere,
            messages_sent_on_are_tried_until_their_deadline,
            drains_wait_for_what_no_silo_hosts_yet,
        );
        $crate::conformance_tests!(@open $harness;
            calls_are_answered_only_to_their_sender =>
                "open: a call's answer goes to the silo its Frame::peer names (router lane 2 strips it at the border)",
            replies_come_only_from_the_peer_called =>
                "open: any peer that saw a call's id can answer it (router lane 2 re-mints ids at the border)",
            outcomes_nobody_awaits_are_dropped =>
                "open: an outcome frame reaches a grain that made no call (router lane 2 takes outcomes only under tokens it minted)",
            continuations_of_strangers_are_not_followed =>
                "open: a peer's continuation sends one grain's reply to another (router lane 2 re-mints continuations at the border)",
            replayed_frames_run_once =>
                "open by design: a frame sent twice runs twice among members, who trust each other; the router refuses transports that allow replay",
            messages_taken_in_as_a_window_passes_are_all_accounted_for =>
                "open: cannot be made deterministic: a sender holding reserved room when a drain gives its mailbox up is only possible across threads, which no harness here runs",
            messages_to_a_retired_grain_keep_their_order =>
                "open: a message sent once the activation ended overtakes those still handed on (an accepted limit)",
        );
    };
    (@open $harness:ty; $($scenario:ident => $reason:literal),* $(,)?) => {
        $(
            #[test]
            #[ignore = $reason]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::$scenario::<$harness>,
                );
            }
        )*
    };
    (@executor $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::executor::$scenario::<$harness>,
                );
            }
        )*
    };
    (@answers $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::answers::$scenario::<$harness>,
                );
            }
        )*
    };
    (@full $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::full::$scenario::<$harness>,
                );
            }
        )*
    };
    (@held_back $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::held_back::$scenario::<$harness>,
                );
            }
        )*
    };
    (@queues $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::queues::$scenario::<$harness>,
                );
            }
        )*
    };
    (@delivery $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::delivery::$scenario::<$harness>,
                );
            }
        )*
    };
    (@timeouts $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::timeouts::$scenario::<$harness>,
                );
            }
        )*
    };
    (@firings $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::firings::$scenario::<$harness>,
                );
            }
        )*
    };
    (@refusals $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::refusals::$scenario::<$harness>,
                );
            }
        )*
    };
    (@replay $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::replay::$scenario::<$harness>,
                );
            }
        )*
    };
    (@channel $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::replay::channel::$scenario::<$harness>,
                );
            }
        )*
    };
    (@topics $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::topics::$scenario::<$harness>,
                );
            }
        )*
    };
    (@drains $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::drains::$scenario::<$harness>,
                );
            }
        )*
    };
    (@losses $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::losses::$scenario::<$harness>,
                );
            }
        )*
    };
    (@elsewhere $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::elsewhere::$scenario::<$harness>,
                );
            }
        )*
    };
    (@leaving $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::elsewhere::leaving::$scenario::<$harness>,
                );
            }
        )*
    };
    (@cluster $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::$scenario::<$harness>,
                );
            }
        )*
    };
    (@tests $harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::$scenario,
                );
            }
        )*
    };
}

/// A call from a peer naming a third silo in [`Frame::peer`] is answered
/// to that peer, not to the third silo, which never called.
pub async fn calls_are_answered_only_to_their_sender<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let mut call = raw::<CounterApi>(70, Fingerprint::message::<Get>(), Kind::Call(7), Vec::new());
    call.peer = Some(RIGHT);
    let received = Client::new(left).receive_local(HOSTILE, call).await;
    assert!(received.is_ok());
    let mut nowhere = <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::ONE).1;
    let seen = next_call(&binding, &mut right, &mut nowhere).await;
    assert_eq!(
        seen.map(|(peer, frame)| (peer, frame.header.kind)),
        None,
        "a reply reached RIGHT, which never called"
    );
}

/// A reply from a peer that was never called, under the id of a pending
/// call, does not complete it: the reply of the peer called does.
pub async fn replies_come_only_from_the_peer_called<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    claim_as(client, RIGHT, 71).await;
    let asked = ask::<_, CounterApi, _>(client, 71, Add(1));
    let answered = async {
        let mut nowhere = <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::ONE).1;
        let (_, call) = next_call(&binding, &mut right, &mut nowhere).await?;
        let forged = reply_to(&call, 0, 99)?;
        Client::new(left)
            .receive_local(HOSTILE, forged)
            .await
            .ok()?;
        binding.sleep(Duration::from_millis(20)).await;
        let reply = reply_to(&call, 0, 7)?;
        Client::new(left).receive_local(RIGHT, reply).await.ok()
    };
    assert_eq!(
        join(asked, answered).await,
        (Ok(7), Some(())),
        "a forged reply completed the call"
    );
}

/// The continuation naming counter `key`'s `Reported`, with `context`.
fn reported_to(key: u32, context: u32) -> Continuation<Vec<u8>> {
    Continuation {
        interface: Fingerprint::interface::<CounterApi>(),
        version: CounterApi::VERSION,
        key: counter_key(key),
        message: Fingerprint::message::<Reported>(),
        context: counter_key(context),
        wanted: Wanted::Reply,
    }
}

/// An outcome frame from a peer reaches no grain that made no call.
pub async fn outcomes_nobody_awaits_are_dropped<H: Harness>(binding: H::Binding) {
    let (left, _right, _third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    assert_eq!(count(client, 72).await, Ok(0));
    let mut payload = alloc::vec![0; 4];
    assert_eq!(42_u32.write(&mut payload), Some(4));
    let mut frame = raw::<CounterApi>(
        72,
        Fingerprint::message::<Reported>(),
        Kind::Outcome,
        payload,
    );
    frame.continuation = Some(reported_to(72, 73));
    let received = client.receive_local(HOSTILE, frame).await;
    assert!(received.is_ok());
    binding.sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<_, CounterApi, _>(client, 72, LastReport).await,
        Ok(None),
        "a forged outcome reached counter 72"
    );
}

/// A one-way frame from a peer with a continuation does not make the silo
/// deliver one grain's reply to another grain as an outcome.
pub async fn continuations_of_strangers_are_not_followed<H: Harness>(binding: H::Binding) {
    let (left, _right, _third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    assert_eq!(ask::<_, CounterApi, _>(client, 74, Add(3)).await, Ok(3));
    assert_eq!(count(client, 75).await, Ok(0));
    let mut frame = raw::<CounterApi>(74, Fingerprint::message::<Get>(), Kind::Send, Vec::new());
    frame.continuation = Some(reported_to(75, 74));
    let received = client.receive_local(HOSTILE, frame).await;
    assert!(received.is_ok());
    binding.sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<_, CounterApi, _>(client, 75, LastReport).await,
        Ok(None),
        "counter 74's count reached counter 75"
    );
}

/// A frame a peer sends twice runs once: a one-way message, and a call.
pub async fn replayed_frames_run_once<H: Harness>(binding: H::Binding) {
    let (left, _right, _third) = watched::<H>(binding.clone());
    let client = Client::new(left);
    let mut payload = alloc::vec![0; 4];
    assert_eq!(Add(1).write(&mut payload), Some(4));
    let add = Fingerprint::message::<Add>();
    let send = raw::<CounterApi>(76, add, Kind::Send, payload.clone());
    let call = raw::<CounterApi>(77, add, Kind::Call(9), payload);
    for frame in [send.clone(), send, call.clone(), call] {
        assert!(client.receive_local(HOSTILE, frame).await.is_ok());
    }
    binding.sleep(Duration::from_millis(50)).await;
    assert_eq!(
        (count(client, 76).await, count(client, 77).await),
        (Ok(1), Ok(1)),
        "frames sent twice ran twice"
    );
}
