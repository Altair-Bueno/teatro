//! The grains of the suite.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::any::Any;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::time::Duration;

use derive_where::derive_where;
use teatro::Activated;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::NextTo;
use teatro::NoReply;
use teatro::Persist;
use teatro::Persistence;
use teatro::Pinned;
use teatro::Refusal;
use teatro::SameAs;
use teatro::SiloOnly;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::LocalSetReminder;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::TopicApi;
use teatro_silo::Binding;
use teatro_silo::Channels;
use teatro_silo::Cx;
use teatro_silo::PoolConfig;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use crate::Activations;
use crate::Add;
use crate::Arm;
use crate::Busy;
use crate::Chime;
use crate::CounterApi;
use crate::CounterChimes;
use crate::Erase;
use crate::Expiring;
use crate::Fail;
use crate::Get;
use crate::Heard;
use crate::Kit;
use crate::LastReport;
use crate::Lasting;
use crate::Listen;
use crate::Note;
use crate::Plod;
use crate::Poke;
use crate::QUIET;
use crate::Reported;
use crate::Ring;
use crate::Slow;
use crate::Stash;
use crate::Survey;
use crate::Swell;
use crate::Tap;
use crate::Ticks;
use crate::Unlisten;

/// State of a counter.
#[derive(Debug, Default, Clone, PartialEq, Eq, teatro::LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi, CounterChimes)]
pub struct Counter {
    pub(crate) count: u32,
    activations: u32,
    pub(crate) report: Option<Result<u32, CallError>>,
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
        let refused = Err(CallError::Refused(Refusal::Other));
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

/// The counter whose turns that hear an item all fail: it never answers.
pub(crate) const MUTE: u32 = 911;
/// The counter whose turns that hear an item fail until its count reaches
/// [`OPENED`]: it holds the item back until a test adds that much to it.
pub(crate) const RELUCTANT: u32 = 912;
/// The count from which [`RELUCTANT`] hears its items, more than the items of
/// a scenario add up to.
pub(crate) const OPENED: u32 = 1000;
/// The counter that, as it hears an item, subscribes to [`REACTOR_NEXT`],
/// unsubscribes from [`REACTOR_STREAM`] and publishes the item on
/// [`REACTOR_OUT`].
pub(crate) const REACTOR: u32 = 913;
pub(crate) const REACTOR_STREAM: u32 = 41;
pub(crate) const REACTOR_NEXT: u32 = 42;
pub(crate) const REACTOR_OUT: u32 = 43;

impl<B: Binding + SpawnLocal> LocalHandle<Heard, Cx<Kit<B>, CounterApi>> for Counter {
    async fn handle(
        &mut self,
        Heard { item, .. }: Heard,
        cx: &mut Cx<Kit<B>, CounterApi>,
    ) -> Result<(), ()> {
        let key = *cx.id().key();
        if key == MUTE || (key == RELUCTANT && self.count < OPENED) {
            return Err(());
        }
        if key == REACTOR {
            react(cx, item).await?;
        }
        self.count += item;
        Ok(())
    }
}

/// What [`REACTOR`] does in the turn that hears `item`.
async fn react<B: Binding + SpawnLocal>(
    cx: &mut Cx<Kit<B>, CounterApi>,
    item: u32,
) -> Result<(), ()> {
    let me = cx.id().clone();
    LocalSubscriptions::<Ticks, CounterApi, Heard>::subscribe(cx, &REACTOR_NEXT, &me, REACTOR)
        .await
        .map_err(|_| ())?;
    LocalSubscriptions::<Ticks, CounterApi, Heard>::unsubscribe(cx, &REACTOR_STREAM, &me)
        .await
        .map_err(|_| ())?;
    let out = GrainId::<TopicApi<Ticks>>::new(REACTOR_OUT);
    let publishing = LocalCaller::call(cx, &out, Publish(item))
        .await
        .map_err(|_| ())?;
    publishing.await.map_err(|_| ())
}

/// The publisher of [`Ticks`] whose items a source outside the cluster keeps:
/// it puts each item into the source, which a test plays at the other end of
/// its channel, and answers once it is kept.
#[derive(teatro::LocalDispatch)]
pub(crate) struct SourcePublisher<B: Binding> {
    source: <B::Channels as Channels>::Sender<(u32, u32)>,
}

impl<B: Binding> SourcePublisher<B> {
    pub(crate) const fn new(source: <B::Channels as Channels>::Sender<(u32, u32)>) -> Self {
        Self { source }
    }
}

impl<B: Binding> fmt::Debug for SourcePublisher<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SourcePublisher")
    }
}

impl<B: Binding> Grain for SourcePublisher<B> {
    type Interface = TopicApi<Ticks>;
    type Error = ();
}

impl<B: Binding> Pinned for SourcePublisher<B> {}

impl<B, C> LocalQuery<Publish<Ticks>, C> for SourcePublisher<B>
where
    B: Binding,
    C: teatro::Activation<Interface = TopicApi<Ticks>>,
{
    fn query(
        &self,
        Publish(item): Publish<Ticks>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), ()>> {
        let kept = <B::Channels as Channels>::try_send(&self.source, (*cx.id().key(), item));
        ready(kept.map_err(|_| ()))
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
    #[silo_only]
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
    #[silo_only]
    fn bump();
    /// Suite message `kit.tally.tallied`.
    #[query]
    #[silo_only]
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
    #[silo_only]
    fn name(after: Duration) -> u32;
    /// Suite message `kit.echo.relay`: send counter `to` [`Add`] of `n`
    /// one way, answering whether it left.
    #[silo_only]
    fn relay(to: u32, n: u32) -> bool;
    /// Suite message `kit.echo.feel`: what bus `bus` of this silo answers.
    #[silo_only]
    fn feel(bus: u32) -> Result<u32, CallError>;
    /// Suite message `kit.echo.visit`: add `n` to counter `to`, and answer its
    /// count and what bus `bus` of this silo answers.
    #[silo_only]
    fn visit(to: u32, n: u32, bus: u32) -> Result<(u32, u32), CallError>;
}

/// Answers [`Name`] with its key, after a while, in read turns, relays
/// [`Relay`] to its counter, [`Feel`] to its bus, and [`Visit`] to both.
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
        Ok(LocalOnSilo::<BusApi, Sense>::call_on_silo(cx, &bus, Sense).await)
    }
}

/// Bounded by what it sends alone, as the handlers of an application are.
impl<C> LocalHandle<Visit, C> for Echo
where
    C: LocalCaller<CounterApi, Add> + LocalOnSilo<BusApi, Sense>,
{
    async fn handle(
        &mut self,
        Visit { to, n, bus }: Visit,
        cx: &mut C,
    ) -> Result<Result<(u32, u32), CallError>, Infallible> {
        let count = cx.grain::<CounterApi>(to).add(Add(n)).await;
        let sensed = cx.grain::<BusApi>(bus).sense().await;
        Ok(count.and_then(|count| Ok((count, sensed?))))
    }
}

/// Key of the suite's pools.
pub(crate) const POOL: u32 = 1;

/// Members of each of the suite's pools.
pub(crate) const MEMBERS: NonZeroUsize = NonZeroUsize::new(2).expect("two is not zero");

/// The counter whose count lets members of [`FlakyPoolApi`] start.
pub(crate) const SWITCH: u32 = 900;

/// How long a scenario gives a pool to break a rule before checking it
/// did not.
pub(crate) const SETTLE: Duration = Duration::from_millis(20);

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
    #[silo_only]
    fn wait(request: usize, gate: Gate) -> u32;
    /// Suite message `kit.pool.count`: answer the same, at once.
    #[silo_only]
    fn count() -> u32;
    /// Suite message `kit.pool.refuse`: fail the turn, which still counts.
    #[silo_only]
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
    #[silo_only]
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
    /// Suite message `kit.keeper.kept`: answer `KEPT`.
    #[query]
    fn kept() -> u32;
}

/// A pinned grain that answers `KEPT`, but only once it was activated.
#[derive(Debug, Default, teatro::LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub struct Keeper {
    open: bool,
}

impl Grain for Keeper {
    type Interface = KeeperApi;
    type Error = NoReply;
}

impl Pinned for Keeper {}

impl<C> LocalHandle<Activated, C> for Keeper {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.open = true;
        ready(Ok(()))
    }
}

impl<C> LocalQuery<Kept, C> for Keeper {
    fn query(&self, Kept: Kept, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(self.open.then_some(KEPT).ok_or(NoReply))
    }
}

/// The key of the suite's [`Keeper`], and what it answers.
pub(crate) const KEPT: u32 = 21;

/// The settings of the suite's pools.
pub(crate) fn pool_config() -> PoolConfig {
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
