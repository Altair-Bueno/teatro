//! Scenarios for silos that stop, on a silo of their own: its grains tell the
//! test when they are dropped, and a turn there ends when the test says so, or
//! never.

use alloc::boxed::Box;
use alloc::rc::Rc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use futures_channel::oneshot;
use futures_util::future::Either;
use futures_util::future::LocalBoxFuture;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::SiloOnly;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::system::Claimed;
use teatro::system::Fate;
use teatro::system::OneWayId;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Awaiting;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::MemoryStore;
use teatro_silo::PoolConfig;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::Sends;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use crate::Add;
use crate::CLAIMED;
use crate::CounterApi;
use crate::Ear;
use crate::Get;
use crate::HELD;
use crate::Harness;
use crate::LEFT;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::Tuning;
use crate::add_one;
use crate::ask;
use crate::claim_as;
use crate::claiming_cluster;
use crate::claims_as;
use crate::count;
use crate::drain_fully;
use crate::ended_within;
use crate::held_turn;
use crate::leased_cluster;
use crate::queues::comes;
use crate::queues::offering;
use crate::queues::told;
use crate::reply;
use crate::started;
use crate::watched_draining;

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;
type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// What a silo and its grains tell the test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Told {
    /// The turn of this act began.
    Began(u32),
    /// The grain that played this act, and its turn, are gone.
    Dropped(u32),
    /// The silo gave a one-way message up.
    Lost,
}

/// What reaches the [`Log`] of the test.
enum Said {
    Told(Told),
    /// A grain that played this act keeps the other end until it is dropped.
    Keeps(u32, oneshot::Receiver<Infallible>),
}

/// Tells the test, without naming the binding.
type Tell = Rc<dyn Fn(Said)>;

/// What a grain keeps, whose drop the test sees. Unlike a [`Tell`] it may
/// cross threads, as the state of a grain does on its way to a store.
type Trace = oneshot::Sender<Infallible>;

/// Where the test reads what it is told.
struct Log<B: Binding> {
    said: Receiver<B, Said>,
    kept: Vec<(u32, oneshot::Receiver<Infallible>)>,
}

impl<B: Binding> Log<B> {
    fn read(&mut self, said: Said) -> Option<Told> {
        match said {
            Said::Told(told) => Some(told),
            Said::Keeps(act, kept) => {
                self.kept.push((act, kept));
                None
            }
        }
    }

    /// Wait for the next word that is not of a drop.
    async fn next(&mut self) -> Option<Told> {
        loop {
            let said = B::Channels::recv(&mut self.said).await?;
            if let Some(told) = self.read(said) {
                return Some(told);
            }
        }
    }

    /// What was told since the last call, in its order, then the grains
    /// dropped since.
    fn told(&mut self) -> Vec<Told> {
        let mut told = Vec::new();
        while let Some(said) = B::Channels::try_recv(&mut self.said) {
            told.extend(self.read(said));
        }
        self.kept.retain_mut(|(act, kept)| {
            let keeps = kept.try_recv().is_ok();
            if !keeps {
                told.push(Told::Dropped(*act));
            }
            keeps
        });
        told
    }
}

/// Suite message `kit.stage.play`: have the grain keep a [`Trace`], tell that
/// its turn began, and end it as `until` does.
#[derive(Message)]
#[message(name = "kit.stage.play", reply = u32)]
struct Play {
    act: u32,
    until: LocalBoxFuture<'static, ()>,
    tell: Tell,
}

impl Play {
    fn trace(&self) -> Trace {
        let (trace, kept) = oneshot::channel();
        (self.tell)(Said::Keeps(self.act, kept));
        trace
    }

    async fn run(self) -> Result<u32, NoReply> {
        (self.tell)(Said::Told(Told::Began(self.act)));
        self.until.await;
        Ok(self.act)
    }
}

/// Suite message `kit.stage.watch`: play an act beside other reads, without a
/// [`Trace`].
#[derive(Message)]
#[message(name = "kit.stage.watch", reply = u32)]
struct Watch(Play);

/// Virtual grains.
#[teatro::interface(name = "kit.stage.star", version = 1, key = u32, placement = Anywhere)]
trait StarApi {
    #[accepts]
    fn play(_: Play);
    #[accepts]
    #[query]
    fn watch(_: Watch);
}

/// Stateless grains.
#[teatro::interface(name = "kit.stage.extra", version = 1, key = u32, placement = Worker)]
trait ExtraApi {
    #[accepts]
    #[query]
    fn play(_: Play);
}

/// Grains pinned per key.
#[teatro::interface(name = "kit.stage.lead", version = 1, key = u32, placement = SiloOnly)]
trait LeadApi {
    #[accepts]
    #[silo_only]
    fn play(_: Play);
    #[accepts]
    #[query]
    #[silo_only]
    fn watch(_: Watch);
}

/// Pools of one member.
#[teatro::interface(name = "kit.stage.chorus", version = 1, key = u32, placement = SiloOnly)]
trait ChorusApi {
    #[accepts]
    #[silo_only]
    fn play(_: Play);
}

#[derive(Default, teatro::Dispatch)]
struct Star {
    kept: Vec<Trace>,
}

/// The store keeps clones, which are not the grain.
impl Clone for Star {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl Grain for Star {
    type Interface = StarApi;
    type Error = NoReply;
}

impl Virtual for Star {}

impl<C> Handle<Play, C> for Star {
    fn handle(&mut self, play: Play, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.kept.push(play.trace());
        play.run()
    }
}

impl<C> Query<Watch, C> for Star {
    fn query(&self, watch: Watch, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        watch.0.run()
    }
}

#[derive(Default, teatro::Dispatch)]
struct Lead {
    kept: Vec<Trace>,
}

impl Grain for Lead {
    type Interface = LeadApi;
    type Error = NoReply;
}

impl Pinned for Lead {}

impl<C> Handle<Play, C> for Lead {
    fn handle(&mut self, play: Play, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.kept.push(play.trace());
        play.run()
    }
}

impl<C> Query<Watch, C> for Lead {
    fn query(&self, watch: Watch, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        watch.0.run()
    }
}

#[derive(Default, teatro::Dispatch)]
struct Chorus {
    kept: Vec<Trace>,
}

impl Grain for Chorus {
    type Interface = ChorusApi;
    type Error = NoReply;
}

impl Pinned for Chorus {}

impl<C> Handle<Play, C> for Chorus {
    fn handle(&mut self, play: Play, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.kept.push(play.trace());
        play.run()
    }
}

/// A stateless grain, which only reads: it keeps each [`Trace`] in a channel
/// whose both ends it holds.
#[derive(teatro::Dispatch)]
struct Extra<B: Binding> {
    keep: Sender<B, Trace>,
    _kept: Receiver<B, Trace>,
}

impl<B: Binding> Default for Extra<B> {
    fn default() -> Self {
        let (keep, kept) = B::Channels::channel(Capacity::ONE);
        Self { keep, _kept: kept }
    }
}

impl<B: Binding> Grain for Extra<B> {
    type Interface = ExtraApi;
    type Error = NoReply;
}

impl<B: Binding> Stateless for Extra<B> {}

impl<B: Binding> Query<Play, Cx<Stage<B>, ExtraApi>> for Extra<B> {
    fn query(
        &self,
        play: Play,
        _: &mut Cx<Stage<B>, ExtraApi>,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        let _full = B::Channels::try_send(&self.keep, play.trace());
        play.run()
    }
}

/// A silo without a network that hosts one kind of grain each.
struct Stage<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    stars: Host<StarApi, Self>,
    store: Host<StoreApi<Star>, Self>,
    extras: Host<ExtraApi, Self>,
    leads: Host<LeadApi, Self>,
    choruses: Host<ChorusApi, Self>,
    told: Sender<B, Said>,
}

impl<B: Binding> fmt::Debug for Stage<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Stage")
    }
}

impl<B: Binding> Silo for Stage<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn undelivered(silo: &SiloHandle<Self>, _: &Undeliverable<Infallible>) {
        let _test_gone = B::Channels::try_send(&silo.told, Said::Told(Told::Lost));
    }
}

teatro_silo::routes!(impl<B: Binding> Stage<B> {
    SpawnApi<LocalTask> => spawner,
    StarApi => stars,
    StoreApi<Star> => store,
    ExtraApi => extras,
    LeadApi => leads,
    ChorusApi => choruses,
});

/// The key of every grain of a [`Stage`].
const HERE: u32 = 1;

/// Which grain of a [`Stage`] a scenario sends to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Virtual,
    Stateless,
    Pinned,
    Pooled,
}

impl Kind {
    const ALL: [Self; 4] = [Self::Virtual, Self::Stateless, Self::Pinned, Self::Pooled];

    /// The grains that run one turn at a time, the others waiting.
    const SERIAL: [Self; 3] = [Self::Virtual, Self::Pinned, Self::Pooled];
}

/// How long the drain of a stop may take that a turn outlasts.
const WINDOW: DrainConfig = DrainConfig {
    window: Some(RESPONSE_TIMEOUT.checked_div(10).unwrap()),
};

/// The test's side of a [`Stage`].
struct House<B: Binding> {
    client: Client<Stage<B>>,
    running: Running<Stage<B>>,
    tell: Tell,
    log: Log<B>,
}

/// What is left to the test of a [`Stage`] that stopped.
struct Closed<B: Binding> {
    client: Client<Stage<B>>,
    tell: Tell,
    log: Log<B>,
}

/// A turn that never ends.
fn forever() -> LocalBoxFuture<'static, ()> {
    Box::pin(pending())
}

/// A turn that ends at once.
fn at_once() -> LocalBoxFuture<'static, ()> {
    Box::pin(ready(()))
}

async fn sent<B, I, M>(
    client: &Client<Stage<B>>,
    msg: M,
) -> Result<Awaiting<Stage<B>, u32>, CallError>
where
    B: Binding + SpawnLocal,
    Stage<B>: Route<I>,
    I: Accepts<M>
        + GrainInterface<Key = u32, Placement: Sends<Stage<B>, I, M> + Awaits<Stage<B>, I, M>>,
    M: Message<Reply = u32>,
{
    let grain = GrainId::<I>::new(HERE);
    let sent = client.request_local(&grain, msg).await;
    sent.map_err(|_handed_back| CallError::Refused(Refusal::Other))
}

/// Call the grain of `kind`; `Err` when it handed the call back.
async fn call<B: Binding + SpawnLocal>(
    client: &Client<Stage<B>>,
    kind: Kind,
    play: Play,
) -> Result<Awaiting<Stage<B>, u32>, CallError> {
    match kind {
        Kind::Virtual => sent::<B, StarApi, _>(client, play).await,
        Kind::Stateless => sent::<B, ExtraApi, _>(client, play).await,
        Kind::Pinned => sent::<B, LeadApi, _>(client, play).await,
        Kind::Pooled => sent::<B, ChorusApi, _>(client, play).await,
    }
}

/// Send the grain of `kind` a message nobody awaits, and say whether it was
/// taken.
async fn post<B: Binding + SpawnLocal>(client: &Client<Stage<B>>, kind: Kind, play: Play) -> bool {
    match kind {
        Kind::Virtual => client
            .post_local(&GrainId::<StarApi>::new(HERE), play)
            .await
            .is_ok(),
        Kind::Stateless => client
            .post_local(&GrainId::<ExtraApi>::new(HERE), play)
            .await
            .is_ok(),
        Kind::Pinned => client
            .post_local(&GrainId::<LeadApi>::new(HERE), play)
            .await
            .is_ok(),
        Kind::Pooled => client
            .post_local(&GrainId::<ChorusApi>::new(HERE), play)
            .await
            .is_ok(),
    }
}

/// What became of a call of the grain of `kind`.
async fn asked<B: Binding + SpawnLocal>(
    client: &Client<Stage<B>>,
    kind: Kind,
    play: Play,
) -> Result<u32, CallError> {
    call(client, kind, play).await?.reply().await
}

impl<B: Binding + SpawnLocal> House<B> {
    fn open(binding: B) -> Self {
        Self::with_room(binding, Capacity::Unbounded)
    }

    /// [`open`](Self::open), each grain queueing as many messages as `mailbox`
    /// says.
    fn with_room(binding: B, mailbox: Capacity) -> Self {
        let mut boot = Boot::new();
        let config = || HostConfig::builder().mailbox(mailbox).build();
        let pool = PoolConfig::builder()
            .members(NonZeroUsize::MIN)
            .mailbox(mailbox)
            .build();
        let (telling, said) = B::Channels::channel(Capacity::Unbounded);
        let silo = Stage {
            binding,
            config: SiloConfig::builder()
                .response_timeout(RESPONSE_TIMEOUT)
                .build(),
            spawner: local::spawner(&mut boot, HostConfig::default()),
            stars: local::host_virtual::<Star, _>(&mut boot, config()),
            store: local::pin_all(&mut boot, HostConfig::default(), MemoryStore::default()),
            extras: local::host_stateless::<Extra<B>, _>(&mut boot, config()),
            leads: local::pin(&mut boot, config(), [(HERE, Lead::default())]),
            choruses: local::pool::<Chorus, _>(&mut boot, pool, [HERE]),
            told: telling.clone(),
        };
        let running = started(boot.start(silo));
        Self {
            client: running.client(),
            running,
            tell: Rc::new(move |said| {
                let _test_gone = B::Channels::try_send(&telling, said);
            }),
            log: Log {
                said,
                kept: Vec::new(),
            },
        }
    }

    fn play(&self, act: u32, until: LocalBoxFuture<'static, ()>) -> Play {
        Play {
            act,
            until,
            tell: Rc::clone(&self.tell),
        }
    }

    /// Have the grain of `kind` begin act `act`, which never ends.
    async fn hold(&mut self, kind: Kind, act: u32) -> Awaiting<Stage<B>, u32> {
        let play = self.play(act, forever());
        let Ok(held) = call(&self.client, kind, play).await else {
            unreachable!("the {kind:?} grain took no call");
        };
        assert_eq!(self.log.next().await, Some(Told::Began(act)));
        held
    }

    /// [`hold`](Self::hold) with a message nobody awaits, which a drain waits
    /// for in every kind of grain.
    async fn occupy(&mut self, kind: Kind, act: u32) {
        assert!(post(&self.client, kind, self.play(act, forever())).await);
        assert_eq!(self.log.next().await, Some(Told::Began(act)));
    }

    /// Have each kind of grain play the act of its place in [`Kind::ALL`].
    async fn play_all(&self) {
        for (kind, act) in Kind::ALL.into_iter().zip(1..) {
            let played = asked(&self.client, kind, self.play(act, at_once())).await;
            assert_eq!(played, Ok(act), "{kind:?}");
        }
    }

    async fn stop(self, config: DrainConfig) -> (Drained, Closed<B>) {
        let drained = self.running.stop(config).await;
        let closed = Closed {
            client: self.client,
            tell: self.tell,
            log: self.log,
        };
        (drained, closed)
    }
}

/// The acts whose grain was dropped, in the order of their numbers.
fn dropped(told: &[Told]) -> Vec<u32> {
    let mut acts: Vec<_> = told
        .iter()
        .filter_map(|told| match told {
            Told::Dropped(act) => Some(*act),
            Told::Began(_) | Told::Lost => None,
        })
        .collect();
    acts.sort_unstable();
    acts
}

fn lost(told: &[Told]) -> usize {
    told.iter().filter(|told| **told == Told::Lost).count()
}

/// A stop without anything left to do reports nothing lost, and by the time it
/// returns the silo dropped each grain it ran, of every kind, once.
pub async fn clean_stops_drop_every_grain<H: Harness>(binding: H::Binding) {
    let house = House::open(binding);
    house.play_all().await;
    let (drained, mut closed) = house.stop(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    let told = closed.log.told();
    assert_eq!(dropped(&told), [1, 2, 3, 4]);
    assert_eq!(lost(&told), 0);
}

/// A turn that never ends is dropped once the window of the stop passed, and
/// its caller gets no reply. What waited behind it never runs: a call is
/// refused, and the silo hears once of a message nobody awaits.
pub async fn stops_drop_turns_that_never_end<H: Harness>(binding: H::Binding) {
    for kind in Kind::SERIAL {
        let mut house = House::open(binding.clone());
        let held = house.hold(kind, 1).await;
        let Ok(behind) = call(&house.client, kind, house.play(2, at_once())).await else {
            unreachable!("the {kind:?} grain queued no call");
        };
        assert!(post(&house.client, kind, house.play(3, at_once())).await);
        let (drained, mut closed) = house.stop(WINDOW).await;
        assert!(drained.cut_short, "{kind:?}: {drained:?}");
        let counted = usize::from(kind != Kind::Virtual);
        assert_eq!(drained.unfinished, counted, "{kind:?}: {drained:?}");
        let told = closed.log.told();
        assert_eq!(dropped(&told), [1], "{kind:?}: {told:?}");
        assert_eq!(lost(&told), 1, "{kind:?}: {told:?}");
        assert_eq!(told.len(), 2, "{kind:?}: {told:?}");
        assert_eq!(held.reply().await, Err(CallError::NoReply), "{kind:?}");
        assert_eq!(
            behind.reply().await,
            Err(CallError::Refused(Refusal::Other)),
            "{kind:?}"
        );
    }
}

/// The turn of a stateless grain that never ends is dropped as any other. The
/// report tells of a message nobody awaits, and the caller of a call hears that
/// it gets no reply.
pub async fn stops_drop_reads_that_never_end<H: Harness>(binding: H::Binding) {
    let mut house = House::open(binding.clone());
    let held = house.hold(Kind::Stateless, 1).await;
    let (_, mut closed) = house.stop(WINDOW).await;
    assert_eq!(closed.log.told(), [Told::Dropped(1)]);
    assert_eq!(held.reply().await, Err(CallError::NoReply));

    let mut house = House::open(binding);
    house.occupy(Kind::Stateless, 1).await;
    let (drained, mut closed) = house.stop(WINDOW).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(drained.unfinished, 1, "{drained:?}");
    assert_eq!(closed.log.told(), [Told::Dropped(1)]);
}

/// A write that a grain took and holds back until its reads end is refused, or
/// the silo hears once that it was lost, when a read never ends.
pub async fn stops_refuse_writes_held_behind_reads<H: Harness>(binding: H::Binding) {
    for (kind, awaited) in [
        (Kind::Virtual, true),
        (Kind::Virtual, false),
        (Kind::Pinned, true),
        (Kind::Pinned, false),
    ] {
        let case = if awaited { "a call" } else { "a post" };
        let mut house = House::open(binding.clone());
        let watch = Watch(house.play(1, forever()));
        let watched = if kind == Kind::Virtual {
            sent::<_, StarApi, _>(&house.client, watch).await
        } else {
            sent::<_, LeadApi, _>(&house.client, watch).await
        };
        let Ok(watched) = watched else {
            unreachable!("the {kind:?} grain took no read");
        };
        assert_eq!(house.log.next().await, Some(Told::Began(1)));
        let write = house.play(2, at_once());
        let behind = if awaited {
            let Ok(behind) = call(&house.client, kind, write).await else {
                unreachable!("the {kind:?} grain queued no call");
            };
            Some(behind)
        } else {
            assert!(post(&house.client, kind, write).await);
            None
        };
        let (drained, mut closed) = house.stop(WINDOW).await;
        assert!(drained.cut_short, "{kind:?}, {case}: {drained:?}");
        let counted = usize::from(kind == Kind::Pinned && !awaited);
        assert_eq!(drained.unfinished, counted, "{kind:?}, {case}: {drained:?}");
        let expected: &[Told] = if awaited { &[] } else { &[Told::Lost] };
        assert_eq!(closed.log.told(), expected, "{kind:?}, {case}");
        assert_eq!(watched.reply().await, Err(CallError::NoReply), "{kind:?}");
        if let Some(behind) = behind {
            assert_eq!(
                behind.reply().await,
                Err(CallError::Refused(Refusal::Other)),
                "{kind:?}"
            );
        }
    }
}

/// Whoever sends to a grain of a silo that stopped learns so at once: a call is
/// refused, and a message nobody awaits is handed back.
pub async fn stopped_silos_refuse_their_clients<H: Harness>(binding: H::Binding) {
    let house = House::open(binding.clone());
    house.play_all().await;
    let (_, mut closed) = house.stop(DrainConfig::default()).await;
    let _before = closed.log.told();
    for kind in Kind::ALL {
        let play = |act| Play {
            act,
            until: at_once(),
            tell: Rc::clone(&closed.tell),
        };
        let answer = asked(&closed.client, kind, play(5));
        let answer = ended_within(&binding, RESPONSE_TIMEOUT / 2, answer).await;
        assert_eq!(
            answer,
            Some(Err(CallError::Refused(Refusal::Other))),
            "{kind:?}"
        );
        let taken = post(&closed.client, kind, play(6));
        let taken = ended_within(&binding, RESPONSE_TIMEOUT / 2, taken).await;
        assert_eq!(taken, Some(false), "{kind:?}");
    }
    assert_eq!(
        closed.log.told(),
        [],
        "a stopped silo ran or lost something"
    );
}

/// Calls that wait for room in a full mailbox as their silo stops are refused.
/// The drain makes room for a few of them, so there are more than that, and at
/// least one of them never got any.
pub async fn stops_refuse_callers_waiting_for_room<H: Harness>(binding: H::Binding) {
    for kind in Kind::SERIAL {
        let mut house = House::with_room(binding.clone(), Capacity::ONE);
        let _held = house.hold(kind, 1).await;
        let _queued = call(&house.client, kind, house.play(2, at_once())).await;
        let client = &house.client.clone();
        let waiting = (3..=18).map(|act| {
            let play = house.play(act, at_once());
            async move {
                match call(client, kind, play).await {
                    Ok(queued) => (true, queued.reply().await),
                    Err(refused) => (false, Err(refused)),
                }
            }
        });
        let waiting = join_all(waiting);
        let waiting = ended_within(&binding, RESPONSE_TIMEOUT * 2, waiting);
        let (ended, (drained, _)) = join(waiting, house.stop(WINDOW)).await;
        let Some(ended) = ended else {
            unreachable!("a caller of the {kind:?} grain still waits");
        };
        assert!(
            ended.iter().any(|(queued, _)| !queued),
            "every caller of the {kind:?} grain got room"
        );
        for (_, answer) in ended {
            assert_eq!(answer, Err(CallError::Refused(Refusal::Other)), "{kind:?}");
        }
        assert!(drained.cut_short, "{kind:?}: {drained:?}");
    }
}

/// A call whose silo stops while the directory has not answered the claim of
/// its grain is refused.
pub async fn stops_refuse_callers_waiting_for_a_claim<H: Harness>(binding: H::Binding) {
    let ((_left, silo, running), (mut claiming, _claim)) =
        claiming_cluster::<H>(binding.clone(), Duration::from_millis(10), None);
    let client = &Client::new(&silo);
    let waiting = ask::<_, CounterApi, _>(client, CLAIMED, Get);
    let waiting = ended_within(&binding, RESPONSE_TIMEOUT * 2, waiting);
    let stopping = async {
        assert_eq!(
            <H::Binding as Binding>::Channels::recv(&mut claiming).await,
            Some(CLAIMED)
        );
        running.stop(WINDOW).await
    };
    let (refused, _drained) = join(waiting, stopping).await;
    assert_eq!(refused, Some(Err(CallError::Refused(Refusal::Other))));
}

/// A silo stops as well after a drain that nobody waited for to its end, whose
/// turn never ends.
pub async fn silos_stop_after_an_abandoned_drain<H: Harness>(binding: H::Binding) {
    for kind in Kind::ALL {
        let mut house = House::open(binding.clone());
        house.occupy(kind, 1).await;
        {
            let drain = pin!(house.running.drain(DrainConfig::default()));
            let enough = pin!(binding.sleep(RESPONSE_TIMEOUT / 10));
            let Either::Right(_) = select(drain, enough).await else {
                unreachable!("the drain waited for no turn of the {kind:?} grain");
            };
        }
        let (drained, mut closed) = house.stop(WINDOW).await;
        assert!(!drained.is_clean(), "{kind:?}: {drained:?}");
        assert_eq!(closed.log.told(), [Told::Dropped(1)], "{kind:?}");
    }
}

/// A silo that was drained stops cleanly, and then drops what it still had.
pub async fn silos_stop_after_a_drain<H: Harness>(binding: H::Binding) {
    let house = House::open(binding);
    house.play_all().await;
    drain_fully(&house.running).await;
    let (drained, mut closed) = house.stop(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    assert_eq!(dropped(&closed.log.told()), [1, 2, 3, 4]);
}

/// Two silos may share a binding, each with a clone of it: one that stops takes
/// nothing from the other.
pub async fn silos_that_stop_leave_others_on_their_binding<H: Harness>(binding: H::Binding) {
    let first = House::open(binding.clone());
    let mut second = House::open(binding);
    first.play_all().await;
    second.play_all().await;
    let (drained, mut closed) = first.stop(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    assert_eq!(dropped(&closed.log.told()), [1, 2, 3, 4]);
    // A stateless grain is gone after its turn.
    let mut told = second.log.told();
    let gone = dropped(&told);
    assert!(gone.iter().all(|act| *act == 2), "silo 2 lost {gone:?}");
    second.play_all().await;
    let (drained, mut closed) = second.stop(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    told.extend(closed.log.told());
    assert_eq!(dropped(&told), [1, 1, 2, 2, 3, 3, 4, 4]);
}

/// How many silos run one after the other.
const SILOS: usize = 100;

/// Silos started one after the other on one binding, each once the last one
/// stopped, each work and drop their grains.
pub async fn silos_start_where_others_stopped<H: Harness>(binding: H::Binding) {
    for silo in 0..SILOS {
        let house = House::open(binding.clone());
        house.play_all().await;
        let (drained, mut closed) = house.stop(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default(), "silo {silo}");
        assert_eq!(dropped(&closed.log.told()), [1, 2, 3, 4], "silo {silo}");
    }
}

/// How many clients call a grain at once as its silo stops.
const CLIENTS: usize = 4;

/// What a client sent until it was refused.
struct Sending {
    /// The messages nobody awaits that the grain took.
    posted: Vec<u32>,
    called: Vec<(u32, Result<u32, CallError>)>,
}

/// Call the grain of `kind` until it refuses, playing the acts from `first` on
/// that no other client plays. A grain whose lost messages a report counts one
/// by one is sent one that nobody awaits before each call.
async fn call_until_refused<B: Binding + SpawnLocal>(
    client: &Client<Stage<B>>,
    kind: Kind,
    tell: &Tell,
    first: u32,
) -> Sending {
    let play = |act| Play {
        act,
        until: at_once(),
        tell: Rc::clone(tell),
    };
    let mut sending = Sending {
        posted: Vec::new(),
        called: Vec::new(),
    };
    for act in (first..).step_by(CLIENTS * 2) {
        let posts = matches!(kind, Kind::Pinned | Kind::Pooled);
        if posts && post(client, kind, play(act)).await {
            sending.posted.push(act);
        }
        let act = act + 1;
        let answer = asked(client, kind, play(act)).await;
        let refused = answer.is_err();
        sending.called.push((act, answer));
        if refused {
            break;
        }
    }
    sending
}

/// A silo that stops while clients go on calling it answers each: a call ran,
/// or was refused. The silo hears of each message nobody awaits that a pinned
/// grain or a pool took and did not run, and the report counts it.
pub async fn stops_answer_everyone_who_calls_meanwhile<H: Harness>(binding: H::Binding) {
    for kind in Kind::ALL {
        let House {
            ref client,
            running,
            tell,
            mut log,
        } = House::open(binding.clone());
        let clients = (1..).step_by(2).take(CLIENTS);
        let clients = clients.map(|first| call_until_refused(client, kind, &tell, first));
        let mut told = Vec::new();
        let (sendings, drained) = {
            let stopping = pin!(join(join_all(clients), running.stop(WINDOW)));
            // A binding may bound what the log holds.
            let reading = pin!(async {
                while let Some(word) = log.next().await {
                    told.push(word);
                }
            });
            let Either::Left((ended, _)) = select(stopping, reading).await else {
                unreachable!("the test keeps its end of the log");
            };
            ended
        };
        told.extend(log.told());
        let began = |act| told.contains(&Told::Began(act));
        for (act, answer) in sendings.iter().flat_map(|sending| &sending.called) {
            let expected = if began(*act) {
                Ok(*act)
            } else {
                Err(CallError::Refused(Refusal::Other))
            };
            assert_eq!(*answer, expected, "{kind:?}, call {act}");
        }
        let posted = sendings.iter().flat_map(|sending| &sending.posted);
        let never_ran = posted.filter(|act| !began(**act)).count();
        assert_eq!(lost(&told), never_ran, "{kind:?}: {drained:?}");
        if matches!(kind, Kind::Pinned | Kind::Pooled) {
            assert!(never_ran > 0, "{kind:?}: the stop lost no message");
            assert_eq!(drained.unfinished, never_ran, "{kind:?}: {drained:?}");
        }
    }
}

/// How long the leases hold of silos whose claims lapse while a scenario
/// watches, and how often they renew them.
const LEASE: (Duration, Duration) = (
    RESPONSE_TIMEOUT.checked_div(2).unwrap(),
    RESPONSE_TIMEOUT.checked_div(10).unwrap(),
);

/// A silo that stops while an activation outlasts its window gives up no claim,
/// as nobody can tell what its turn did: another silo takes the grain once the
/// lease ran out.
pub async fn stops_cut_short_let_their_claims_lapse<H: Harness>(binding: H::Binding) {
    let (lease, renew_every) = LEASE;
    let ((left, silo, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, lease, renew_every).await;
    let left = &Client::new(&left);
    let held = held_turn(&binding, &Client::new(&silo), &mut entering).await;
    let began = binding.now();
    let drained = running.stop(WINDOW).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(reply(held).await, Err(CallError::NoReply));
    assert_eq!(
        claims_as(left, LEFT, HELD).await,
        Ok(Err(Claimed(RIGHT))),
        "the silo gave up the claim of a turn it cut off"
    );
    drop(release);
    crate::let_go(&binding, left, HELD).await;
    // The silo renewed its lease until it stopped.
    let lapsed = binding.now().saturating_sub(began);
    assert!(lapsed >= lease / 2, "the claim ended after {lapsed:?}");
    assert!(count(left, HELD).await.is_ok(), "the grain never moved");
}

/// A silo that stops cleanly gives its claims up, so another takes its grains
/// at once. Clients of the stopped silo are refused, wherever their grain
/// lives.
pub async fn clean_stops_free_their_grains_at_once<H: Harness>(binding: H::Binding) {
    const MOVED: u32 = 61;
    const ELSEWHERE: u32 = 62;
    const UNKNOWN: u32 = 63;
    let long = Duration::from_secs(60);
    let ((left, silo, running), _gate) = leased_cluster::<H>(&binding, long, long / 3).await;
    let (left, right) = (&Client::new(&left), &Client::new(&silo));
    let add = |client, key| ask::<_, CounterApi, _>(client, key, Add(2));
    assert_eq!(add(right, MOVED).await, Ok(2));
    assert_eq!(add(left, ELSEWHERE).await, Ok(2));
    assert_eq!(add(right, ELSEWHERE).await, Ok(4));
    let drained = running.stop(DrainConfig::default()).await;
    assert!(drained.is_clean(), "{drained:?}");
    assert_eq!(claims_as(left, LEFT, MOVED).await, Ok(Ok(())));
    for key in [MOVED, ELSEWHERE, UNKNOWN] {
        let answer = ended_within(&binding, RESPONSE_TIMEOUT / 2, add(right, key)).await;
        assert_eq!(
            answer,
            Some(Err(CallError::Refused(Refusal::Other))),
            "counter {key}"
        );
    }
    assert_eq!(count(left, ELSEWHERE).await, Ok(4));
}

/// A one-way message that the full grain of another silo gave back, and that
/// waits here for room there, is lost as its silo stops: the silo hears of it
/// once, and the report counts it.
pub async fn stops_give_up_messages_kept_for_a_full_grain_once<H: Harness>(binding: H::Binding) {
    const FULL: u32 = 64;
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, None, None, Some(Ear::Told(ear)), None);
    let ((left, mut right, _third), running) = watched_draining::<H>(
        binding.clone(),
        Role::Host,
        offering(1),
        Tuning::LOOSE,
        gates,
    );
    let left = &Client::new(&left);
    claim_as(left, RIGHT, FULL).await;
    let full = GrainId::<CounterApi>::new(FULL);
    assert!(left.post_local(&full, Add(1)).await.is_ok());
    // It comes once, and again with leave to wait for room. Given back then, it
    // stays with its silo until its time ends, long after the window.
    for _ in 0..2 {
        told::<H::Binding>(comes(&binding, &mut right).await, Err(Declined::Full));
    }
    let drained = running.stop(WINDOW).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(drained.unfinished, 1, "{drained:?}");
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert_eq!(lost.map(|lost| lost.loss), Some(Loss::Full));
    let again = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert!(again.is_none(), "it was reported twice: {again:?}");
}

/// A link that hears only after its silo stopped that a grain was full gives
/// the message back to that silo, which keeps nothing any more, and hears once
/// that it is lost.
pub async fn messages_a_stopped_silo_gets_back_are_reported_once<H: Harness>(binding: H::Binding) {
    const FULL: u32 = 65;
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, None, None, Some(Ear::Told(ear)), None);
    let ((left, _right, _third), running) = watched_draining::<H>(
        binding.clone(),
        Role::Host,
        offering(1),
        Tuning::LOOSE,
        gates,
    );
    let drained = running.stop(DrainConfig::default()).await;
    assert!(drained.is_clean(), "{drained:?}");
    let mut late = add_one(FULL, teatro::system::Kind::Send);
    late.id = Some(OneWayId {
        id: u64::MAX,
        until: Duration::MAX,
    });
    let client = Client::new(&left);
    let settling = client.settle_local(RIGHT, late, Fate::Full, Duration::ZERO);
    let settled = ended_within(&binding, RESPONSE_TIMEOUT / 2, settling).await;
    assert_eq!(settled, Some(()), "the link waits for the stopped silo");
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert_eq!(lost.map(|lost| lost.loss), Some(Loss::Full));
    let again = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert!(again.is_none(), "it was reported twice: {again:?}");
}
