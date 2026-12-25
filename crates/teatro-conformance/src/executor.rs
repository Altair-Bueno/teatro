//! Scenarios for silos whose executor takes few tasks at a time, on a
//! [`Narrow`] binding.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::iter::from_fn;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallError;
use teatro::CallInto;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Enlist;
use teatro::system::Fate;
use teatro::system::Kind;
use teatro::system::OneWayId;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::Unsubscribe;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalDriver;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::Undeliverable;
use teatro_silo::local;

use super::Add;
use super::CounterApi;
use super::Ear;
use super::FENCED;
use super::Get;
use super::HELD;
use super::Hang;
use super::Harness;
use super::Heard;
use super::Kit;
use super::KitFrame;
use super::KitInbox;
use super::LOST;
use super::LastReport;
use super::Listen;
use super::Mishap;
use super::NEVER_RECEIVED;
use super::NO_PLACE;
use super::NobodyApi;
use super::REFUSED;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Reported;
use super::Role;
use super::SaveGate;
use super::SpawnGate;
use super::Steer;
use super::Survey;
use super::THIRD;
use super::TIGHT_SPAWNER;
use super::Tallied;
use super::TallyApi;
use super::TickCounters;
use super::TickLayout;
use super::Ticks;
use super::Tight;
use super::Tuning;
use super::UNCLAIMED;
use super::UNDECODABLE;
use super::UNSERVED;
use super::UNWRITABLE;
use super::add_one;
use super::advertised;
use super::ask;
use super::calling;
use super::claim_as;
use super::claims_of;
use super::cluster;
use super::count;
use super::directory;
use super::ended_within;
use super::eventually;
use super::from_right;
use super::handing_over;
use super::hold_the_spawner;
use super::in_time;
use super::located_on_right;
use super::once;
use super::raw;
use super::reply_to;
use super::spawn_gate;
use super::spawned_at_once;
use super::started;
use super::steered_cluster;
use super::tick;
use super::watched_holding;
use super::watched_in;
use super::watched_with;

/// How many tasks a [`Narrow`] binding queues.
const ROOM: usize = 4;

/// How many tasks the scenarios have a silo start at once: more than
/// [`ROOM`], and few enough for one mailbox of any binding of the suite.
const BURST: u32 = 40;

/// The counter, and the grain of [`NobodyApi`], that [`overdue`] frames are
/// for.
const OVERDUE: u32 = 84;

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// `B` with an executor that takes only a few tasks at a time.
///
/// The tasks it is handed before it first runs, such as those a silo
/// starts with, all fit; later ones wait in a queue with room for four of
/// them, which hands further ones back.
pub struct Narrow<B: Binding> {
    inner: B,
    /// Closed once the executor first ran.
    starting: Sender<B, ()>,
    first: LocalDriver<B::Channels>,
    driver: LocalDriver<B::Channels>,
}

impl<B: Binding + Clone> Clone for Narrow<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            starting: self.starting.clone(),
            first: self.first.clone(),
            driver: self.driver.clone(),
        }
    }
}

impl<B: Binding> fmt::Debug for Narrow<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Narrow")
    }
}

impl<B: Binding> Narrow<B> {
    /// Hand over `task`, unless the executor ran before.
    fn start_with(&self, task: LocalTask) -> Result<(), LocalTask> {
        if B::Channels::room(&self.starting).is_some() {
            self.first.spawn(task)
        } else {
            Err(task)
        }
    }
}

impl<B: Binding + SpawnLocal> Narrow<B> {
    /// `inner`, taking few tasks at a time.
    pub fn new(inner: B) -> Self {
        Self::until(inner, pending())
    }

    /// [`new`](Self::new), whose queue, and every task that went through
    /// it, is dropped once `gone` completes. The tasks handed over before
    /// the executor first ran go on.
    fn until(inner: B, gone: impl Future<Output = ()> + 'static) -> Self {
        let (starting, started) = B::Channels::channel(Capacity::ONE);
        let (first, started_with) = LocalDriver::new(Capacity::Unbounded);
        let (driver, tasks) = LocalDriver::new(Capacity::from_const(ROOM));
        let running: LocalTask = Box::pin(async move {
            drop(started);
            let later = async move {
                select(pin!(tasks.run()), pin!(gone)).await;
            };
            join(started_with.run(), later).await;
        });
        assert!(
            inner.spawn_local(running).is_ok(),
            "the binding refused the narrow executor"
        );
        Self {
            inner,
            starting,
            first,
            driver,
        }
    }
}

impl<B: Binding> Binding for Narrow<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    /// The task of `inner` that runs them all goes on for the clones.
    async fn end(&self) {
        join(self.first.end(), self.driver.end()).await;
    }
}

impl<B: Binding + SpawnLocal> SpawnLocal for Narrow<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.start_with(task)
            .or_else(|task| self.driver.spawn(task))
    }

    async fn offer_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        match self.start_with(task) {
            Ok(()) => Ok(()),
            Err(task) => self.driver.offer(task).await,
        }
    }
}

/// `H`, running each scenario on a [`Narrow`] binding.
#[derive_where(Debug)]
pub struct Narrowed<H>(PhantomData<fn() -> H>);

impl<H: Harness> Harness for Narrowed<H> {
    type Binding = Narrow<H::Binding>;

    fn seed() -> teatro_silo::Seed {
        H::seed()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        H::run(|binding| test(Narrow::new(binding)));
    }
}

/// Every task the spawner took runs, although the executor has room for a
/// few of them only.
pub async fn tasks_the_executor_has_no_room_for_run_later<H: Harness>(binding: H::Binding) {
    let silo = Kit::start(Narrow::new(binding.clone()), None);
    let (ran, mut runs) = <H::Binding as Binding>::Channels::channel::<u32>(Capacity::Unbounded);
    for n in 0..BURST {
        let ran = ran.clone();
        let task: LocalTask = Box::pin(async move {
            let _test_gone = <H::Binding as Binding>::Channels::try_send(&ran, n);
        });
        assert!(spawned_at_once(&silo, task), "the spawner took no task");
    }
    drop(ran);
    let mut seen = 0;
    while <H::Binding as Binding>::Channels::recv(&mut runs)
        .await
        .is_some()
    {
        seen += 1;
    }
    assert_eq!(seen, BURST, "tasks were lost");
}

/// Requests to more grains than the executor has room to activate at once
/// are all served, by one activation each.
pub async fn grains_the_executor_has_no_room_for_are_activated_later<H: Harness>(
    binding: H::Binding,
) {
    let client = &Client::new(&Kit::start(Narrow::new(binding), None));
    let added = join_all((0..BURST).map(|key| ask::<_, CounterApi, _>(client, key + 100, Add(1))));
    for (key, added) in added.await.into_iter().enumerate() {
        assert_eq!(added, Ok(1), "counter {key}");
    }
}

/// Items on more streams than the executor has room to hand out at once
/// reach their subscribers without being offered again.
pub async fn items_the_executor_has_no_room_for_are_delivered_later<H: Harness>(
    binding: H::Binding,
) {
    let client = &Client::new(&Kit::start(Narrow::new(binding.clone()), None));
    for key in 0..BURST {
        assert_eq!(
            ask::<_, CounterApi, _>(client, key + 100, Listen { stream: key + 100 }).await,
            Ok(true)
        );
    }
    join_all((0..BURST).map(|key| tick(client, key + 100, 3))).await;
    let heard = || async {
        let counts = join_all((0..BURST).map(|key| count(client, key + 100))).await;
        counts.into_iter().filter(|count| *count == Ok(3)).count()
    };
    let all = usize::try_from(BURST).unwrap_or(usize::MAX);
    assert!(
        eventually(&binding, || async { heard().await == all }).await,
        "{} of {BURST} heard",
        heard().await
    );
}

/// The outcomes of more calls than the executor has room to hand on at
/// once all reach the grains that made them.
pub async fn outcomes_the_executor_has_no_room_for_arrive_later<H: Harness>(binding: H::Binding) {
    let client = &Client::new(&Kit::start(Narrow::new(binding.clone()), None));
    let other = 99;
    assert_eq!(ask::<_, CounterApi, _>(client, other, Add(5)).await, Ok(5));
    for key in 0..BURST {
        assert_eq!(count(client, key + 100).await, Ok(0));
    }
    let surveys = join_all(
        (0..BURST).map(|key| ask::<_, CounterApi, _>(client, key + 100, Survey { other })),
    );
    assert!(surveys.await.iter().all(Result::is_ok));
    let reported = || async {
        let reports =
            join_all((0..BURST).map(|key| ask::<_, CounterApi, _>(client, key + 100, LastReport)));
        let reports = reports.await.into_iter();
        reports.filter(|report| *report == Ok(Some(Ok(5)))).count()
    };
    let all = usize::try_from(BURST).unwrap_or(usize::MAX);
    assert!(
        eventually(&binding, || async { reported().await == all }).await,
        "{} of {BURST} reported",
        reported().await
    );
}

/// A pinned grain that tells what it was called, and keeps what another
/// call came to.
#[teatro::interface(
    name = "kit.namesake",
    version = 1,
    key = u32,
    placement = Anywhere,
)]
trait NamesakeApi {
    /// The grain's key.
    fn name() -> u32;
    #[outcome(Name)]
    fn named(name: Result<u32, CallError>);
    /// The last outcome that came.
    fn last_named() -> Option<Result<u32, CallError>>;
}

impl Outcome<Name> for Named {
    type Context = ();
}

impl From<((), Result<u32, CallError>)> for Named {
    fn from(((), name): ((), Result<u32, CallError>)) -> Self {
        Self { name }
    }
}

#[derive(Debug, Default, Clone, Dispatch)]
struct Namesake {
    named: Option<Result<u32, CallError>>,
}

impl Grain for Namesake {
    type Interface = NamesakeApi;
    type Error = NoReply;
}

impl Pinned for Namesake {}

impl<C: Activation<Interface = NamesakeApi>> Handle<Name, C> for Namesake {
    fn handle(&mut self, Name: Name, cx: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(*cx.id().key()))
    }
}

impl<C> Handle<Named, C> for Namesake {
    fn handle(
        &mut self,
        Named { name }: Named,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.named = Some(name);
        ready(Ok(()))
    }
}

impl<C> Handle<LastNamed, C> for Namesake {
    fn handle(
        &mut self,
        LastNamed: LastNamed,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Result<u32, CallError>>, NoReply>> {
        ready(Ok(self.named))
    }
}

/// A standalone silo without a spawner, so that nothing on it ever starts a
/// task to carry an outcome.
struct Spawnless<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    namesakes: Host<NamesakeApi, Self>,
    /// Where the test hears of the messages the silo gave up, when it asked.
    told: Option<<B::Channels as Channels>::Sender<Undeliverable<Infallible>>>,
}

impl<B: Binding> fmt::Debug for Spawnless<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Spawnless")
    }
}

impl<B: Binding> Silo for Spawnless<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn undelivered(silo: &SiloHandle<Self>, lost: &Undeliverable<Infallible>) {
        if let Some(told) = &silo.told {
            let _test_gone = B::Channels::try_send(told, lost.clone());
        }
    }
}

teatro_silo::routes!(impl<B: Binding> Spawnless<B> {
    SpawnApi<LocalTask> => spawner,
    NamesakeApi => namesakes,
});

/// A [`Spawnless`] silo with two namesakes, `1` and `2`, started.
fn spawnless<B: Binding + SpawnLocal>(
    binding: B,
    told: Option<<B::Channels as Channels>::Sender<Undeliverable<Infallible>>>,
) -> Client<Spawnless<B>> {
    let mut boot = Boot::new();
    let silo = Spawnless {
        binding,
        config: SiloConfig::default(),
        told,
        spawner: Host::nothing(),
        namesakes: local::pin(
            &mut boot,
            HostConfig::default(),
            [(1, Namesake::default()), (2, Namesake::default())],
        ),
    };
    started(boot.start(silo)).client()
}

/// The outcome of a call reaches a pinned grain of the same silo although no
/// task can carry it there, on a silo without a network too.
pub async fn outcomes_reach_pinned_grains_without_a_task<H: Harness>(binding: H::Binding) {
    let client = &spawnless(binding.clone(), None);
    let (named, asker) = (GrainId::new(1), GrainId::new(2));
    let called = CallInto::<NamesakeApi, Name, NamesakeApi, Named>::call_into(
        &mut client.clone(),
        &named,
        Name,
        &asker,
        (),
    )
    .await;
    assert!(called.is_ok(), "the call was handed back");
    let arrived = eventually(&binding, || async {
        match client.request_local(&asker, LastNamed).await {
            Ok(awaiting) => awaiting.reply().await == Ok(Some(Ok(1))),
            Err(_) => false,
        }
    })
    .await;
    assert!(arrived, "the outcome never reached the grain");
}

/// A silo without a network tells of an outcome that nothing took, with no
/// task to carry it: no grain of the silo serves its key.
pub async fn lone_silos_hear_of_outcomes_nothing_takes<H: Harness>(binding: H::Binding) {
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let client = &spawnless(binding, Some(ear));
    let (named, asker) = (GrainId::new(1), GrainId::new(3));
    let called = CallInto::<NamesakeApi, Name, NamesakeApi, Named>::call_into(
        &mut client.clone(),
        &named,
        Name,
        &asker,
        (),
    )
    .await;
    assert!(called.is_ok(), "the call was handed back");
    // The namesake's next turn comes after the one the call queued, whose
    // outcome is dropped as that turn ends.
    let next = client.request_local(&named, LastNamed).await;
    let Ok(next) = next else {
        unreachable!("the namesake takes requests");
    };
    assert_eq!(next.reply().await, Ok(None));
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    let lost = lost.map(|lost| (lost.header.interface, lost.header.kind, lost.loss));
    let namesake = Fingerprint::interface::<NamesakeApi>();
    assert_eq!(lost, Some((namesake, Kind::Outcome, Loss::Refused)));
}

/// A call that comes back to its sender has no outcome besides.
pub async fn calls_handed_back_have_no_outcome<H: Harness>(binding: H::Binding) {
    let client = &spawnless(binding, None);
    let (nobody, asker) = (GrainId::new(3), GrainId::new(2));
    let mut from = client.clone();
    let called = CallInto::<NamesakeApi, Name, NamesakeApi, Named>::call_into(
        &mut from,
        &nobody,
        Name,
        &asker,
        (),
    )
    .await;
    let error = called.map_err(|undelivered| undelivered.error());
    assert_eq!(error, Err(CallError::Refused(Refusal::Other)));
    let heard = match client.request_local(&asker, LastNamed).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    };
    assert_eq!(heard, Ok(None), "the call came back and failed too");
}

/// A call or one-way message from another silo that finds no room for the
/// task that would deliver it is declined, and its sender tells whoever waits.
pub async fn calls_without_room_for_their_task_are_refused<H: Harness>(binding: H::Binding) {
    let (gone, mut going) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::ONE);
    let narrow = Narrow::until(binding, async move {
        <H::Binding as Binding>::Channels::recv(&mut going).await;
    });
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (_unhold, release) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release,
    };
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let gates = (None, None, Some(spawns), None, None);
    let (left, _right, _third) = watched_with::<Narrowed<H>>(narrow.clone(), tuning, gates);
    hold_the_spawner(&left, &holds, &mut held).await;
    drop(gone);
    let refuses = || async { narrow.spawn_local(Box::pin(ready(()))).is_err() };
    assert!(eventually(&narrow, refuses).await, "the executor runs on");
    for kind in [Kind::Call(9), Kind::Send] {
        let frame = add_one(101, kind);
        let received = Client::new(&left).receive_local(RIGHT, frame).await;
        assert_eq!(received, Err(Declined::Busy), "{kind:?}");
    }
}

/// A frame whose task ends with the executor, while it waits for room in its
/// grain's mailbox, may have been taken: its sender does not hear that the silo
/// had no room, which would tell a caller that its call never ran.
pub async fn frames_whose_task_ends_unheard_may_have_been_taken<H: Harness>(binding: H::Binding) {
    let (gone, mut going) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::ONE);
    let narrow = Narrow::until(binding, async move {
        <H::Binding as Binding>::Channels::recv(&mut going).await;
    });
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (_release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let gates = (Some(saves), None, None, None, None);
    let (left, _right, _third) = watched_with::<Narrowed<H>>(narrow, tuning, gates);
    let client = &Client::new(&left);
    let held = GrainId::<CounterApi>::new(HELD);
    assert!(client.post_local(&held, Add(1)).await.is_ok());
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the turn never saved");
    assert!(client.post_local(&held, Add(1)).await.is_ok());
    let mut waiting = add_one(HELD, Kind::Send);
    waiting.header.leave = Some(RESPONSE_TIMEOUT);
    let receiving = client.receive_local(THIRD, waiting);
    // The ingress starts the task of the frame before that of a later one.
    let ending = async {
        let later = client.receive_local(THIRD, add_one(102, Kind::Send)).await;
        drop(gone);
        later
    };
    let (received, later) = join(receiving, ending).await;
    assert_eq!(later, Ok(()));
    assert_eq!(received, Err(Declined::Unknown));
}

/// More calls from another silo than the executor has room for at once are
/// all delivered and answered.
pub async fn calls_the_executor_has_no_room_for_are_answered_later<H: Harness>(
    binding: H::Binding,
) {
    let narrow = Narrow::new(binding);
    let (left, _right) = cluster::<Narrowed<H>>(narrow.clone(), Role::Remote, Role::Host, None);
    let left = &Client::new(&left);
    advertised(&narrow, left).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 100, Add(1)).await, Ok(1));
    let calls = join_all((0..BURST).map(|_| ask::<_, CounterApi, _>(left, 100, Add(1))));
    let mut counts: Vec<_> = calls.await.into_iter().collect();
    counts.sort_unstable_by_key(|count| count.unwrap_or(0));
    let expected: Vec<_> = (0..BURST).map(|n| Ok(n + 2)).collect();
    assert_eq!(counts, expected);
}

/// A silo whose executor is gone for good refuses what needs a task, and
/// still drains, without waiting for room that never comes.
pub async fn drains_return_although_the_executor_is_gone<H: Harness>(binding: H::Binding) {
    let (gone, mut going) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::ONE);
    let narrow = Narrow::until(binding, async move {
        <H::Binding as Binding>::Channels::recv(&mut going).await;
    });
    let config = HostConfig::default;
    let (silo, running) = Kit::running(narrow.clone(), config(), config());
    let client = &Client::new(&silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let (alive, mut dropped) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::ONE);
    let held: LocalTask = Box::pin(async move {
        pending::<()>().await;
        drop(alive);
    });
    assert!(narrow.offer_local(held).await.is_ok());
    drop(gone);
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut dropped).await,
        None
    );
    assert!(
        matches!(
            ask::<_, CounterApi, _>(client, 200, Add(1)).await,
            Err(CallError::Refused(_) | CallError::NoReply)
        ),
        "a grain was activated without an executor"
    );
    let _report = running
        .drain(
            DrainConfig::builder()
                .window(Some(RESPONSE_TIMEOUT))
                .build(),
        )
        .await;
}

/// `B` with an executor that takes no more tasks while `open` is full, as a
/// test has it by `shut`, and never again once the test dropped
/// its other end.
pub struct Shutting<B: Binding> {
    inner: B,
    open: Sender<B, ()>,
    /// Hears of each task it did not take.
    turned_away: Sender<B, ()>,
}

impl<B: Binding + Clone> Clone for Shutting<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            open: self.open.clone(),
            turned_away: self.turned_away.clone(),
        }
    }
}

impl<B: Binding> fmt::Debug for Shutting<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Shutting")
    }
}

impl<B: Binding> Shutting<B> {
    /// `inner`, what ends its room once dropped, or makes room again by
    /// receiving, and what hears of each task that is spawned once it is
    /// dropped.
    pub(super) fn new(inner: B) -> (Self, Receiver<B, ()>, Receiver<B, ()>) {
        let (open, shut) = B::Channels::channel(Capacity::ONE);
        let (turned_away, turns_away) = B::Channels::channel(Capacity::Unbounded);
        let binding = Self {
            inner,
            open,
            turned_away,
        };
        (binding, shut, turns_away)
    }

    /// Leave no room, until the test makes some.
    pub(super) fn shut(&self) {
        let _shut_already = B::Channels::try_send(&self.open, ());
    }

    /// Wait until `turned_away` hears of a task, and make room again by `open`
    /// a response timeout later, when what the task carries may be overdue.
    pub(super) async fn reopen_late(
        &self,
        open: &mut Receiver<B, ()>,
        turned_away: &mut Receiver<B, ()>,
    ) {
        let away = in_time(self, "handing over a task", B::Channels::recv(turned_away)).await;
        assert!(away.is_some(), "the binding is gone");
        self.sleep(RESPONSE_TIMEOUT).await;
        let reopened = B::Channels::try_recv(open);
        assert!(reopened.is_some(), "the executor was open");
    }

    fn is_open(&self) -> bool {
        B::Channels::try_reserve(&self.open).is_some()
    }
}

impl<B: Binding> Binding for Shutting<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: Binding + SpawnLocal> SpawnLocal for Shutting<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        if self.is_open() {
            self.inner.spawn_local(task)
        } else {
            let _nobody_counts = B::Channels::try_send(&self.turned_away, ());
            Err(task)
        }
    }

    async fn offer_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        let open = B::Channels::reserve(&self.open).await.is_some();
        if open {
            self.inner.offer_local(task).await
        } else {
            pending().await
        }
    }
}

/// `H`, running each scenario on a [`Shutting`] binding that stays open.
#[derive_where(Debug)]
pub struct Shuttable<H>(PhantomData<fn() -> H>);

impl<H: Harness> Harness for Shuttable<H> {
    type Binding = Shutting<H::Binding>;

    fn seed() -> teatro_silo::Seed {
        H::seed()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        H::run(|binding| {
            let (binding, open, _turned_away) = Shutting::new(binding);
            let test = test(binding);
            async move {
                test.await;
                drop(open);
            }
        });
    }
}

/// The reply to a call reaches its caller although neither the executor nor
/// the silo's spawner has room for a task that reads it.
pub async fn replies_nobody_has_room_to_decode_arrive<H: Harness>(binding: H::Binding) {
    let (binding, open, _turned_away) = Shutting::new(binding);
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (_unhold, release) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release,
    };
    let (left, mut right, mut third) = watched_with::<Shuttable<H>>(
        binding.clone(),
        tuning,
        (None, None, Some(spawns), None, None),
    );
    located_on_right(&binding, &left, (&mut right, &mut third), 82).await;
    // The suite's links start a task per frame, so the call leaves first.
    let (awaiting, call) = calling(&binding, &left, (&mut right, &mut third), 82).await;
    let Some(reply) = reply_to(&call, 0, 9) else {
        unreachable!("the frame is a call");
    };
    hold_the_spawner(&left, &holds, &mut held).await;
    drop(open);
    assert!(
        binding.spawn_local(Box::pin(async {})).is_err(),
        "the executor has room"
    );
    assert!(
        !spawned_at_once(&left, Box::pin(async {})),
        "the spawner has room"
    );
    from_right(&left, reply).await;
    assert_eq!(awaiting.reply().await, Ok(9));
}

/// What a frame became whose task waited in the spawner's mailbox until its
/// time was over: how the silo answered the peer that sent it, unless this
/// silo had sent it itself, how often its message ran here, what the
/// undelivered hook heard, and the kinds of the frames that left for
/// [`RIGHT`] and for [`THIRD`].
#[derive(Debug, Default, PartialEq, Eq)]
struct Overdue {
    received: Option<Result<(), Declined>>,
    ran: u32,
    heard: Vec<Loss>,
    to_right: Vec<Kind>,
    to_third: Vec<Kind>,
}

/// Every kind of frame that waits in `wire`.
fn kinds<B: Binding>(wire: &mut KitInbox<B>) -> Vec<Kind> {
    from_fn(|| B::Channels::try_recv(wire))
        .map(|(received, _)| received.frame.header.kind)
        .collect()
}

/// Hand the suite's [`LEFT`](super::LEFT) silo `frame` while its executor takes no task,
/// from [`RIGHT`], or as one that `returned` from [`THIRD`], and let the
/// executor take tasks again once the frame's response timeout is over.
/// Counter [`OVERDUE`] lives there and heard nothing by then, and the silo
/// [`THIRD`] holds the grain of [`NobodyApi`] with that key.
async fn overdue<H: Harness>(binding: H::Binding, frame: KitFrame, returned: bool) -> Overdue {
    let (binding, mut open, mut turned_away) = Shutting::new(binding);
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, mut right, mut third) = watched_in::<Shuttable<H>>(
        binding.clone(),
        ClusterConfig::builder()
            .fenced_retry(Duration::from_millis(10))
            .build(),
        Tuning::LOOSE,
        (None, None, None, Some(Ear::Told(ear)), None),
    );
    let client = &Client::new(&left);
    assert_eq!(count(client, OVERDUE).await, Ok(0));
    let interface = Fingerprint::interface::<NobodyApi>();
    let claimed = claims_of(client, THIRD, interface, OVERDUE).await;
    assert_eq!(claimed, Ok(Ok(())));
    binding.shut();

    let handing = async {
        if returned {
            let fate = Fate::Unreachable;
            client
                .settle_local(THIRD, frame, fate, Duration::ZERO)
                .await;
            None
        } else {
            Some(client.receive_local(RIGHT, frame).await)
        }
    };
    let waiting = binding.reopen_late(&mut open, &mut turned_away);
    let (received, ()) = join(handing, waiting).await;

    // Declined frames are heard of by their sender alone.
    let first = if received == Some(Err(Declined::Busy)) {
        None
    } else {
        let hears = <H::Binding as Binding>::Channels::recv(&mut hearing);
        ended_within(&binding, RESPONSE_TIMEOUT, hears)
            .await
            .flatten()
    };
    binding.sleep(NO_PLACE).await;
    let Ok(ran) = count(client, OVERDUE).await else {
        unreachable!("the counter lives here");
    };
    let more = from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut hearing));
    Overdue {
        received,
        ran,
        heard: first
            .into_iter()
            .chain(more)
            .map(|lost| lost.loss)
            .collect(),
        to_right: kinds::<Shutting<H::Binding>>(&mut right),
        to_third: kinds::<Shutting<H::Binding>>(&mut third),
    }
}

/// `frame`, which expires after a response timeout.
pub(super) const fn expiring(mut frame: KitFrame) -> KitFrame {
    frame.header.ttl = Some(RESPONSE_TIMEOUT);
    frame
}

/// `frame`, a one-way message that this silo knows by an id and gives up only
/// as it expires.
const fn known(mut frame: KitFrame) -> KitFrame {
    let until = Duration::MAX;
    frame.id = Some(OneWayId { id: 1, until });
    frame
}

/// A frame of a peer whose task gets to run only once its message expired, or
/// once its caller stopped waiting, is declined and reaches no grain.
pub async fn frames_overdue_in_the_spawner_reach_no_grain<H: Harness>(binding: H::Binding) {
    let mut unawaited = add_one(OVERDUE, Kind::Call(2));
    unawaited.header.waits = Some(RESPONSE_TIMEOUT);
    let mut became = Vec::new();
    for frame in [
        expiring(add_one(OVERDUE, Kind::Send)),
        expiring(add_one(OVERDUE, Kind::Call(1))),
        unawaited,
    ] {
        became.push(overdue::<H>(binding.clone(), frame, false).await);
    }
    let declined = || Overdue {
        received: Some(Err(Declined::Busy)),
        ..Overdue::default()
    };
    assert_eq!(became, [declined(), declined(), declined()]);
}

/// A frame that came back to the silo, and whose next task gets to run only
/// once its message expired, reaches no grain: the silo's hook hears of it
/// once, and so does whoever called.
pub async fn returned_frames_overdue_in_the_spawner_reach_no_grain<H: Harness>(
    binding: H::Binding,
) {
    let mut call = expiring(add_one(OVERDUE, Kind::Call(1)));
    call.peer = Some(RIGHT);
    let mut became = Vec::new();
    for frame in [
        expiring(add_one(OVERDUE, Kind::Send)),
        known(expiring(add_one(OVERDUE, Kind::Send))),
        call,
    ] {
        became.push(overdue::<H>(binding.clone(), frame, true).await);
    }
    let given_up = || Overdue {
        heard: alloc::vec![Loss::Unreachable],
        ..Overdue::default()
    };
    let answered = Overdue {
        to_right: alloc::vec![Kind::NoReply(1, CallError::Refused(Refusal::Other))],
        ..given_up()
    };
    assert_eq!(became, [given_up(), given_up(), answered]);
}

/// A frame that this silo sends on for a grain it does not serve does not
/// leave once its message expired while its task waited: a peer's is
/// declined, and the silo's hook hears once of one that came back.
pub async fn frames_overdue_in_the_spawner_are_not_sent_on<H: Harness>(binding: H::Binding) {
    let frame = || {
        let get = Fingerprint::message::<Get>();
        expiring(raw::<NobodyApi>(OVERDUE, get, Kind::Send, Vec::new()))
    };
    let mut became = Vec::new();
    for (frame, returned) in [(frame(), false), (frame(), true), (known(frame()), true)] {
        became.push(overdue::<H>(binding.clone(), frame, returned).await);
    }
    let declined = Overdue {
        received: Some(Err(Declined::Busy)),
        ..Overdue::default()
    };
    let given_up = || Overdue {
        heard: alloc::vec![Loss::Unreachable],
        ..Overdue::default()
    };
    assert_eq!(became, [declined, given_up(), given_up()]);
}

/// A call of another silo that this one sent on, and that comes back while
/// neither the executor nor the spawner has room, is refused. The refusal
/// waits for room at the full link of the silo that made the call, and holds
/// up none of the frames behind it.
pub async fn refusals_waiting_at_a_full_link_hold_up_no_frame<H: Harness>(binding: H::Binding) {
    let (binding, open, mut turned_away) = Shutting::new(binding);
    let (spawns, (holds, mut held, _unhold)) = spawn_gate::<Shutting<H::Binding>>();
    let (offer, mut handed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        links: Capacity::ONE,
        ..TIGHT_SPAWNER
    };
    let ((left, mut to_right, _third), _running) = watched_holding::<Shuttable<H>>(
        binding.clone(),
        Role::Host,
        ClusterConfig::builder()
            .fenced_retry(Duration::from_millis(10))
            .build(),
        tuning,
        (None, None, Some(spawns), None, None),
        Some(super::Holding::InTurn(offer, true)),
    );
    let client = &Client::new(&left);
    let key = 75;
    // None of these needs a task once there is no room for one.
    for counter in [key, UNSERVED] {
        assert_eq!(count(client, counter).await, Ok(0));
    }
    claim_as(client, THIRD, UNCLAIMED).await;
    hold_the_spawner(&left, &holds, &mut held).await;
    // The link holds the first reply, and its mailbox the second once the
    // ingress took in what is queued behind it.
    from_right(&left, add_one(key, Kind::Call(1))).await;
    let first = <H::Binding as Binding>::Channels::recv(&mut handed).await;
    assert!(first.is_some(), "the link was handed no frame");
    from_right(&left, add_one(key, Kind::Call(2))).await;
    assert_eq!(count(client, key).await, Ok(2));
    for _ in 0..2 {
        from_right(&left, add_one(key, Kind::Reply(u64::MAX))).await;
    }
    drop(open);

    let mut sent_on = add_one(UNCLAIMED, Kind::Call(3));
    sent_on.header.hops = 1;
    sent_on.peer = Some(RIGHT);
    client
        .settle_local(THIRD, sent_on, Fate::Unreachable, Duration::ZERO)
        .await;
    // Its task, and then the one that counts it as lost.
    for _ in 0..2 {
        let turned_away = <H::Binding as Binding>::Channels::recv(&mut turned_away);
        let turned_away = in_time(&binding, "the end of the call", turned_away).await;
        assert!(turned_away.is_some());
    }
    let get = Fingerprint::message::<Get>();
    let unserved = raw::<NobodyApi>(1, get, Kind::Call(4), Vec::new());
    let declined = client.receive_local(RIGHT, unserved);
    let declined = ended_within(&binding, RESPONSE_TIMEOUT / 2, declined).await;
    assert_eq!(
        declined,
        Some(Err(Declined::Busy)),
        "the waiting refusal held up the call behind it"
    );

    // A link that took a frame would need a task to settle it.
    let mut next = first;
    for takes in [false, false, true] {
        let Some(decide) = next else {
            unreachable!("the link outlives the scenario");
        };
        let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, takes);
        next = if takes {
            None
        } else {
            in_time(
                &binding,
                "the next frame",
                <H::Binding as Binding>::Channels::recv(&mut handed),
            )
            .await
        };
    }
    let answer = <H::Binding as Binding>::Channels::recv(&mut to_right);
    let answer = in_time(&binding, "the refusal", answer).await;
    assert_eq!(
        answer.map(|(received, _)| received.frame.header.kind),
        Some(Kind::NoReply(3, CallError::Refused(Refusal::Other)))
    );
}

/// The outcomes of calls answered while neither the executor nor the silo's
/// spawner has room for a task arrive once both have: at a virtual grain of
/// the silo, and at one that lives elsewhere.
pub async fn outcomes_nobody_has_room_to_carry_arrive_later<H: Harness>(binding: H::Binding) {
    let (binding, mut open, _turned_away) = Shutting::new(binding);
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<Shutting<H::Binding>>();
    let gates = (None, None, Some(spawns), None, None);
    let (left, mut right, mut third) =
        watched_with::<Shuttable<H>>(binding.clone(), TIGHT_SPAWNER, gates);
    let (here, other, away) = (80, 81, 82);
    let client = &Client::new(&left);
    assert_eq!(ask::<_, CounterApi, _>(client, other, Add(3)).await, Ok(3));
    assert_eq!(count(client, here).await, Ok(0));
    located_on_right(&binding, &left, (&mut right, &mut third), away).await;
    let mut calls = Vec::new();
    for _ in 0..3 {
        let (awaiting, call) = calling(&binding, &left, (&mut right, &mut third), away).await;
        let Some(reply) = reply_to(&call, 0, 9) else {
            unreachable!("the frame is a call");
        };
        calls.push((awaiting, reply));
    }
    hold_the_spawner(&left, &holds, &mut held).await;
    binding.shut();
    assert!(
        binding.spawn_local(Box::pin(async {})).is_err(),
        "the executor has room"
    );
    assert!(
        !spawned_at_once(&left, Box::pin(async {})),
        "the spawner has room"
    );
    for asker in [here, away] {
        let mut from = client.clone();
        let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
            &mut from,
            &GrainId::new(other),
            Get,
            &GrainId::new(asker),
            other,
        )
        .await;
        assert!(called.is_ok(), "the counter took no call");
    }
    // The turn that answers this ends after those that led to the outcomes.
    assert_eq!(count(client, other).await, Ok(3));
    // The ingress reads what peers and the silo itself send it in turns, so
    // whatever of the two outcomes the silo queued there is read by the last.
    for (awaiting, reply) in calls {
        from_right(&left, reply).await;
        assert_eq!(awaiting.reply().await, Ok(9));
    }
    let room = <H::Binding as Binding>::Channels::try_recv(&mut open);
    assert_eq!(room, Some(()), "the executor was not shut");
    let _held_gone = <H::Binding as Binding>::Channels::try_send(&unhold, ());
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(client, here, LastReport).await == Ok(Some(Ok(3)))
    });
    assert!(reported.await, "no outcome reached the grain on the silo");
    let left_for_right = pin!(async {
        while let Some((wired, _)) = <H::Binding as Binding>::Channels::recv(&mut right).await {
            if wired.frame.header.kind == Kind::Outcome {
                return true;
            }
        }
        false
    });
    let patience = pin!(binding.sleep(RESPONSE_TIMEOUT));
    let Either::Left((true, _)) = select(left_for_right, patience).await else {
        unreachable!("no outcome left for the other silo");
    };
}

/// A task waiting for room in a [`LocalDriver`] is queued once the runner
/// picks others up, and handed back once the runner is gone.
pub async fn drivers_queue_waiting_tasks_or_hand_them_back<H: Harness>(_binding: H::Binding) {
    let (driver, tasks) = LocalDriver::<<H::Binding as Binding>::Channels>::new(Capacity::ONE);
    let (ran, mut runs) = <H::Binding as Binding>::Channels::channel::<u32>(Capacity::Unbounded);
    let task = |n: u32| -> LocalTask {
        let ran = ran.clone();
        Box::pin(async move {
            let _test_gone = <H::Binding as Binding>::Channels::try_send(&ran, n);
            pending::<()>().await;
        })
    };
    assert!(driver.offer(task(1)).await.is_ok());
    assert!(driver.spawn(task(2)).is_err());
    let mut running = Box::pin(tasks.run());
    let waiting = pin!(driver.offer(task(3)));
    let Either::Left((offered, _)) = select(waiting, &mut running).await else {
        unreachable!("the runner ended before its driver");
    };
    assert!(offered.is_ok(), "the runner was there");
    let seen = pin!(async {
        let first = <H::Binding as Binding>::Channels::recv(&mut runs).await;
        (
            first,
            <H::Binding as Binding>::Channels::recv(&mut runs).await,
        )
    });
    let Either::Left((seen, _)) = select(seen, &mut running).await else {
        unreachable!("the runner ended before its driver");
    };
    assert_eq!(seen, (Some(1), Some(3)));

    assert!(driver.spawn(task(4)).is_ok());
    let leaving = async move { drop(running) };
    let (offered, ()) = join(driver.offer(task(5)), leaving).await;
    assert!(offered.is_err(), "a runner that is gone took a task");
}

/// Reports `number` once dropped, as the task that holds it is.
struct Dropped<B: Binding> {
    told: Sender<B, u32>,
    number: u32,
}

impl<B: Binding> Drop for Dropped<B> {
    fn drop(&mut self) {
        let _test_gone = B::Channels::try_send(&self.told, self.number);
    }
}

/// What the tasks of a scenario tell the test: which of them ran again, and
/// which were dropped.
struct Watch<B: Binding> {
    ran: Sender<B, u32>,
    runs: Receiver<B, u32>,
    told: Sender<B, u32>,
    drops: Receiver<B, u32>,
}

impl<B: Binding> Watch<B> {
    fn new() -> Self {
        let (ran, runs) = B::Channels::channel(Capacity::Unbounded);
        let (told, drops) = B::Channels::channel(Capacity::Unbounded);
        Self {
            ran,
            runs,
            told,
            drops,
        }
    }

    /// A task that says `number` as it starts and at each value it receives,
    /// and once the other end of `wakes` is gone, and never ends. It drops
    /// `held` with itself.
    fn task(
        &self,
        number: u32,
        mut wakes: Receiver<B, ()>,
        held: impl Sized + 'static,
    ) -> LocalTask {
        let ran = self.ran.clone();
        let dropped = Dropped::<B> {
            told: self.told.clone(),
            number,
        };
        Box::pin(async move {
            let _dropped_with_it = (dropped, held);
            let _test_gone = B::Channels::try_send(&ran, number);
            while B::Channels::recv(&mut wakes).await.is_some() {
                let _test_gone = B::Channels::try_send(&ran, number);
            }
            let _test_gone = B::Channels::try_send(&ran, number);
            pending::<()>().await;
        })
    }

    /// A [`task`](Self::task), and what wakes it.
    fn woken(&self, number: u32) -> (Sender<B, ()>, LocalTask) {
        let (wake, wakes) = B::Channels::channel(Capacity::ONE);
        let task = self.task(number, wakes, ());
        (wake, task)
    }

    /// Wait until task `number` ran.
    async fn ran(&mut self, number: u32) {
        assert_eq!(B::Channels::recv(&mut self.runs).await, Some(number));
    }

    /// The tasks dropped by now, in order.
    fn dropped(&mut self) -> Vec<u32> {
        let mut dropped: Vec<_> = from_fn(|| B::Channels::try_recv(&mut self.drops)).collect();
        dropped.sort_unstable();
        dropped
    }

    /// The tasks that ran since this was last asked.
    fn runs(&mut self) -> Vec<u32> {
        from_fn(|| B::Channels::try_recv(&mut self.runs)).collect()
    }
}

/// The end of a binding's tasks drops those that would never end, those that
/// did not start yet included, before it completes.
pub async fn ended_bindings_drop_tasks_that_never_end<H: Harness>(binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let (_wake, first) = watch.woken(1);
    assert!(binding.spawn_local(first).is_ok());
    watch.ran(1).await;
    let (_wake, second) = watch.woken(2);
    assert!(binding.offer_local(second).await.is_ok());
    in_time(&binding, "ending the tasks", binding.end()).await;
    assert_eq!(watch.dropped(), [1, 2]);
    assert_eq!(watch.runs(), [], "a task ran after its end");
}

/// A task that the drop of another wakes does not run again: each of these
/// waits for a channel whose other end the one before it holds.
pub async fn tasks_woken_by_the_drop_of_another_do_not_run_again<H: Harness>(binding: H::Binding) {
    const RING: u32 = 8;
    let mut watch = Watch::<H::Binding>::new();
    let (first, mut wakes) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let mut first = Some(first);
    for number in 0..RING {
        let (wake, next) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
        let wake = if number + 1 == RING {
            first.take()
        } else {
            Some(wake)
        };
        let task = watch.task(number, wakes, wake);
        wakes = next;
        assert!(binding.spawn_local(task).is_ok());
        watch.ran(number).await;
    }
    in_time(&binding, "ending the tasks", binding.end()).await;
    assert_eq!(watch.runs(), [], "a task saw another go");
    assert_eq!(watch.dropped(), Vec::from_iter(0..RING));
}

/// A task that is due to run as the end is asked for does not run any more,
/// also where a task that runs just before it asks.
pub async fn tasks_due_as_their_end_is_asked_do_not_run_again<H: Harness>(binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let asking = binding.clone();
    let (ask, mut asked) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (ended, mut ends) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let (wake, task) = watch.woken(1);
    let (hand, mut handed) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let asks: LocalTask = Box::pin(async move {
        let binding: Option<H::Binding> =
            <H::Binding as Binding>::Channels::recv(&mut handed).await;
        let _go = <H::Binding as Binding>::Channels::recv(&mut asked).await;
        let _woken = <H::Binding as Binding>::Channels::try_send(&wake, ());
        if let Some(binding) = binding {
            binding.end().await;
        }
        let _test_gone = <H::Binding as Binding>::Channels::try_send(&ended, ());
        pending::<()>().await;
    });
    assert!(asking.spawn_local(asks).is_ok());
    let ending = binding.clone();
    assert!(ending.spawn_local(task).is_ok());
    watch.ran(1).await;
    assert!(<H::Binding as Binding>::Channels::try_send(&hand, ending).is_ok());
    assert!(<H::Binding as Binding>::Channels::try_send(&ask, ()).is_ok());
    let ends = <H::Binding as Binding>::Channels::recv(&mut ends);
    assert_eq!(in_time(&binding, "ending the task", ends).await, Some(()));
    assert_eq!(watch.runs(), [], "a task ran after its end");
    assert_eq!(watch.dropped(), [1]);
}

/// The end of a binding's tasks leaves those of its clones, which go on
/// taking others, and so does the drop of a clone leave its own.
pub async fn tasks_of_other_clones_go_on<H: Harness>(binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let (ending, other, leaving) = (binding.clone(), binding.clone(), binding.clone());
    let mut wakes = Vec::new();
    for (number, binding) in [(1, &ending), (2, &other), (3, &leaving)] {
        let (wake, task) = watch.woken(number);
        wakes.push(wake);
        assert!(binding.spawn_local(task).is_ok());
        watch.ran(number).await;
    }
    drop(leaving);
    in_time(&binding, "ending the tasks", ending.end()).await;
    assert_eq!(watch.dropped(), [1]);
    for (number, wake) in (1..).zip(&wakes).skip(1) {
        assert!(<H::Binding as Binding>::Channels::try_send(wake, ()).is_ok());
        in_time(&binding, "a task that goes on", watch.ran(number)).await;
    }
    let (_wake, task) = watch.woken(4);
    assert!(other.spawn_local(task).is_ok());
    in_time(&binding, "a task handed over later", watch.ran(4)).await;
}

/// A task handed over after the end never runs, and is dropped.
pub async fn tasks_handed_over_after_the_end_never_run<H: Harness>(binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let ending = binding.clone();
    in_time(&binding, "ending no task", ending.end()).await;
    let (_wake, task) = watch.woken(1);
    drop(ending.spawn_local(task));
    let (_wake, task) = watch.woken(2);
    let offered = in_time(&binding, "offering a task", ending.offer_local(task)).await;
    drop(offered);
    binding.sleep(Duration::from_millis(5)).await;
    assert_eq!(watch.runs(), [], "a task ran after its end");
    assert_eq!(watch.dropped(), [1, 2]);
}

/// The end may be asked for twice, at once and later, and whoever asks and
/// then does not wait has not taken it back.
pub async fn ends_asked_for_twice_or_not_waited_for_hold<H: Harness>(binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let twice = binding.clone();
    let (_wake, task) = watch.woken(1);
    assert!(twice.spawn_local(task).is_ok());
    watch.ran(1).await;
    in_time(&binding, "ending twice", join(twice.end(), twice.end())).await;
    assert_eq!(watch.dropped(), [1]);
    in_time(&binding, "ending again", twice.end()).await;

    let once_only = binding.clone();
    let (wake, task) = watch.woken(2);
    assert!(once_only.spawn_local(task).is_ok());
    watch.ran(2).await;
    assert!(once(&mut pin!(once_only.end())).await.is_pending());
    let _gone = <H::Binding as Binding>::Channels::try_send(&wake, ());
    let dropped = <H::Binding as Binding>::Channels::recv(&mut watch.drops);
    assert_eq!(in_time(&binding, "a drop", dropped).await, Some(2));
    assert_eq!(watch.runs(), [], "a task ran after its end");
}

/// A closed channel hands out what is still sent into room that was taken
/// before, and ends once none of it is left. It asks for channels whose senders
/// go to other threads: a binding that has such names it itself.
///
/// # Panics
///
/// When a contract is broken.
pub async fn closed_channels_wait_for_room_taken_before<H>(_binding: H::Binding)
where
    H: Harness,
    <<H::Binding as Binding>::Channels as Channels>::Sender<u32>: Send,
{
    let (sender, mut receiver) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let used = <H::Binding as Binding>::Channels::try_reserve(&sender);
    let dropped = <H::Binding as Binding>::Channels::try_reserve(&sender);
    let (Some(used), Some(dropped)) = (used, dropped) else {
        unreachable!("a new channel has no room");
    };
    <H::Binding as Binding>::Channels::close(&mut receiver);
    assert!(<H::Binding as Binding>::Channels::try_reserve(&sender).is_none());

    let mut next = pin!(<H::Binding as Binding>::Channels::recv(&mut receiver));
    assert!(once(&mut next).await.is_pending());
    <H::Binding as Binding>::Channels::send(used, 7);
    assert_eq!(next.await, Some(7));

    let last = async { drop(dropped) };
    let ended = <H::Binding as Binding>::Channels::recv(&mut receiver);
    assert_eq!(join(ended, last).await.0, None);
}

/// Tasks end although the queue of their [`LocalDriver`] has no room to say
/// so, and none runs meanwhile, neither one that is due nor one still queued.
pub async fn drivers_end_tasks_while_their_queue_is_full<H: Harness>(_binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let (driver, tasks) = LocalDriver::<<H::Binding as Binding>::Channels>::new(Capacity::ONE);
    let mut running = Box::pin(tasks.run());
    let (wake, running_task) = watch.woken(1);
    assert!(driver.spawn(running_task).is_ok());
    assert!(once(&mut running).await.is_pending());
    assert_eq!(watch.runs(), [1]);
    let (_wake, queued) = watch.woken(2);
    assert!(driver.spawn(queued).is_ok());
    let (_wake, turned_away) = watch.woken(3);
    assert!(driver.spawn(turned_away).is_err(), "the queue has room");
    assert_eq!(watch.dropped(), [3]);
    assert!(<H::Binding as Binding>::Channels::try_send(&wake, ()).is_ok());
    {
        let mut end = pin!(driver.end());
        assert!(once(&mut end).await.is_pending());
        // Nobody else has the driver, so its runner ends as well.
        assert!(once(&mut running).await.is_ready());
        assert_eq!(watch.runs(), [], "a task ran after its end");
        assert_eq!(watch.dropped(), [1, 2]);
        drop(running);
        assert!(once(&mut end).await.is_ready());
    }
    let (_wake, late) = watch.woken(4);
    assert!(
        driver.spawn(late).is_err(),
        "a runner that is gone took a task"
    );
}

/// A [`LocalDriver`] dropped while another may hand over a task takes no room
/// in their queue, which that one may have been promised.
pub fn dropped_drivers_take_no_room_from_others<H: Harness>(
    _binding: H::Binding,
) -> impl Future<Output = ()> {
    let watch = Watch::<H::Binding>::new();
    let (driver, _tasks) = LocalDriver::<<H::Binding as Binding>::Channels>::new(Capacity::ONE);
    drop(driver.clone());
    let (_wake, task) = watch.woken(1);
    assert!(driver.spawn(task).is_ok(), "the queue has no room");
    ready(())
}

/// The runner of [`LocalDriver`]s goes on while one of them may hand it a
/// task or has one that runs, and ends as the last is dropped, which wakes it.
pub async fn runners_end_with_their_last_driver<H: Harness>(binding: H::Binding) {
    let mut watch = Watch::<H::Binding>::new();
    let (first, tasks) = LocalDriver::<<H::Binding as Binding>::Channels>::new(Capacity::ONE);
    let (second, third) = (first.clone(), first.clone());
    let (over, mut overs) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let running: LocalTask = Box::pin(async move {
        tasks.run().await;
        let _test_gone = <H::Binding as Binding>::Channels::try_send(&over, ());
    });
    assert!(binding.spawn_local(running).is_ok());
    let (finish, mut finished) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::ONE);
    let short: LocalTask = Box::pin(async move {
        let _finish = <H::Binding as Binding>::Channels::recv(&mut finished).await;
    });
    assert!(third.offer(short).await.is_ok());
    in_time(&binding, "ending no task", first.end()).await;
    let (_wake, task) = watch.woken(1);
    assert!(second.offer(task).await.is_ok());
    in_time(&binding, "a task of another driver", watch.ran(1)).await;
    in_time(&binding, "ending a task", second.end()).await;
    drop(third);
    binding.sleep(Duration::from_millis(5)).await;
    let early = <H::Binding as Binding>::Channels::try_recv(&mut overs);
    assert_eq!(early, None, "the runner left a task");
    drop(finish);
    let over = <H::Binding as Binding>::Channels::recv(&mut overs);
    assert_eq!(in_time(&binding, "the runner's end", over).await, Some(()));

    let (last, tasks) = LocalDriver::<<H::Binding as Binding>::Channels>::new(Capacity::ONE);
    let (over, mut overs) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let running: LocalTask = Box::pin(async move {
        tasks.run().await;
        let _test_gone = <H::Binding as Binding>::Channels::try_send(&over, ());
    });
    assert!(binding.spawn_local(running).is_ok());
    let ended = last.clone();
    in_time(&binding, "ending no task", ended.end()).await;
    binding.sleep(Duration::from_millis(5)).await;
    let early = <H::Binding as Binding>::Channels::try_recv(&mut overs);
    assert_eq!(early, None, "the runner left a driver");
    drop(last);
    let over = <H::Binding as Binding>::Channels::recv(&mut overs);
    assert_eq!(in_time(&binding, "the runner's end", over).await, Some(()));
}

/// Where the test of a [`crowded`] cluster steers the spawner of `RIGHT`:
/// each value on the first has it hold its next task, and each on the
/// second lets a held one go.
type Holding<B> = (Sender<B, ()>, Sender<B, ()>);

/// The suite's cluster, its counters and tick grains on `RIGHT`, whose
/// spawner has room for one task, delivers an item to one subscriber per
/// task and waits `patience` for that room; counters `keys` listen to
/// stream 21.
async fn crowded<H: Harness>(
    binding: H::Binding,
    keys: core::ops::Range<u32>,
    patience: Duration,
) -> (
    SiloHandle<Kit<H::Binding>>,
    Holding<H::Binding>,
    Receiver<H::Binding, ()>,
) {
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        deliveries: (Capacity::ONE, patience),
        ..Tuning::LOOSE
    };
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release: released,
    };
    let (_left, right, _running) = steered_cluster::<H>(
        binding,
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, Some(spawns)),
    );
    let client = &Client::new(&right);
    for key in keys {
        assert_eq!(
            ask::<_, CounterApi, _>(client, key, Listen { stream: 21 }).await,
            Ok(true)
        );
    }
    (right, (holds, release), held)
}

/// An item for more subscribers than the spawner has room to start tasks
/// for reaches each of them once: those whose task it does not take do not
/// wait for it, nor have the item offered again to the others.
pub async fn items_a_full_spawner_has_no_room_for_are_delivered_once<H: Harness>(
    binding: H::Binding,
) {
    let patience = Duration::from_millis(10);
    let (right, (holds, release), _held) = crowded::<H>(binding.clone(), 100..106, patience).await;
    let client = &Client::new(&right);
    // The spawner starts the fanout's task and the one its subscribers'
    // grain hands out, and holds the next.
    for _task in 0..3 {
        let _held = <H::Binding as Binding>::Channels::try_send(&holds, ());
    }
    for _task in 0..2 {
        let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    }
    tick(client, 21, 3).await;
    let heard = || async {
        let counts = join_all((100..106).map(|key| count(client, key))).await;
        counts.into_iter().filter(|count| *count != Ok(0)).count()
    };
    assert!(
        eventually(&binding, || async { heard().await == 4 }).await,
        "{} heard while the spawner held one task and queued another",
        heard().await
    );
    let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert!(
        eventually(&binding, || async { heard().await == 6 }).await,
        "{} of 6 heard",
        heard().await
    );
    for key in 100..106 {
        assert_eq!(count(client, key).await, Ok(3), "counter {key}");
    }
}

/// Wait until the suite's silos told their undelivered hooks of one item
/// given up, counted in counter `tally`, and assert that they told them of
/// nothing else.
async fn reported<B: Binding + SpawnLocal>(binding: &B, right: &Client<Kit<B>>, tally: u32) {
    assert!(
        eventually(binding, || async { count(right, tally).await == Ok(1) }).await,
        "counter {tally} counts {:?}",
        count(right, tally).await
    );
    for other in [UNSERVED, UNDECODABLE, REFUSED, NEVER_RECEIVED, LOST] {
        let expected = u32::from(other == tally);
        assert_eq!(count(right, other).await, Ok(expected), "counter {other}");
    }
}

/// An item the spawner takes no task for is reported once, as refused.
pub async fn items_the_spawner_takes_no_task_for_are_reported_refused<H: Harness>(
    binding: H::Binding,
) {
    let patience = Duration::from_millis(10);
    let (right, (holds, release), mut held) =
        crowded::<H>(binding.clone(), 100..101, patience).await;
    let client = &Client::new(&right);
    // Activated while the spawner still starts activations.
    for tally in [UNSERVED, UNDECODABLE, REFUSED, NEVER_RECEIVED, LOST] {
        assert_eq!(count(client, tally).await, Ok(0));
    }
    hold_the_spawner(&right, &holds, &mut held).await;
    tick(client, 21, 3).await;
    reported(&binding, client, REFUSED).await;
    let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    assert_eq!(count(client, 100).await, Ok(0));
}

/// Offer an item from `LEFT` to the counters' [`TickCounters`] grain on
/// `RIGHT`, laid out as `ticks` says, each attempt meeting the next of
/// `mishaps`, and assert that it is reported once, in `tally`.
async fn missed_by_subscribers<H: Harness>(
    binding: H::Binding,
    ticks: TickLayout,
    mishaps: &[Mishap],
    tally: u32,
) {
    let (ref left, ref right, plan, _seen) =
        handing_over::<H>(binding.clone(), ticks, mishaps.len()).await;
    for mishap in mishaps {
        assert!(<H::Binding as Binding>::Channels::try_send(&plan, *mishap).is_ok());
    }
    tick(left, 21, 3).await;
    reported(&binding, right, tally).await;
    assert_eq!(count(right, 61).await, Ok(0));
}

/// Offer an item from the [`TickCounters`] grain on `LEFT` to counter 61 on
/// `RIGHT`, each attempt meeting the next of `mishaps`, and assert that it
/// is reported once, in `tally`.
async fn missed_by_a_subscriber<H: Harness>(binding: H::Binding, mishaps: &[Mishap], tally: u32) {
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, _seen) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        interface: Fingerprint::interface::<CounterApi>(),
        unfollowed: false,
        plans,
        seen,
    };
    let tuning = Tuning {
        delivery_attempts: Capacity::from_const(mishaps.len()),
        ..Tuning::LOOSE
    };
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), Some(steer), None, None),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    // The first silo to call the grain keeping the subscribers holds it.
    let nobody = Unsubscribe { subscriber: 0 };
    let settled = left
        .request_local(&GrainId::<TickCounters>::new(21), nobody)
        .await;
    assert!(settled.is_ok(), "the subscribers' grain was not reached");
    if let Ok(settled) = settled {
        assert_eq!(settled.reply().await, Ok(()));
    }
    assert_eq!(
        ask::<_, CounterApi, _>(right, 61, Listen { stream: 21 }).await,
        Ok(true)
    );
    for mishap in mishaps {
        assert!(<H::Binding as Binding>::Channels::try_send(&plan, *mishap).is_ok());
    }
    tick(left, 21, 3).await;
    reported(&binding, right, tally).await;
    assert_eq!(count(right, 61).await, Ok(0));
}

/// An item that the silo hosting the subscribers of a type, unknown to the
/// publishing silo, declines at every attempt is reported once, as refused.
pub async fn items_an_unknown_type_declines_are_reported_refused<H: Harness>(binding: H::Binding) {
    let ticks = TickLayout::SubscribersUnknownLeft;
    missed_by_subscribers::<H>(binding, ticks, &[Mishap::Refuse; 2], REFUSED).await;
}

/// [`items_an_unknown_type_declines_are_reported_refused`], for a type the
/// publishing silo knows but does not host.
pub async fn items_a_remote_type_declines_are_reported_refused<H: Harness>(binding: H::Binding) {
    let ticks = TickLayout::SubscribersRight;
    missed_by_subscribers::<H>(binding, ticks, &[Mishap::Refuse; 2], REFUSED).await;
}

/// An item that the silo of a subscriber declines at every attempt is
/// reported once, as refused.
pub async fn items_a_subscriber_declines_are_reported_refused<H: Harness>(binding: H::Binding) {
    missed_by_a_subscriber::<H>(binding, &[Mishap::Refuse; 2], REFUSED).await;
}

/// An item for a type unknown to the publishing silo is reported once, as
/// lost, when any attempt may have delivered it, whatever stopped the last.
pub async fn items_that_may_have_reached_an_unknown_type_are_reported_lost<H: Harness>(
    binding: H::Binding,
) {
    let mishaps = [Mishap::Lose, Mishap::Refuse];
    let ticks = TickLayout::SubscribersUnknownLeft;
    missed_by_subscribers::<H>(binding, ticks, &mishaps, NEVER_RECEIVED).await;
}

/// [`items_that_may_have_reached_an_unknown_type_are_reported_lost`], for a
/// type the publishing silo knows but does not host.
pub async fn items_that_may_have_reached_a_remote_type_are_reported_lost<H: Harness>(
    binding: H::Binding,
) {
    let mishaps = [Mishap::Lose, Mishap::Refuse];
    let ticks = TickLayout::SubscribersRight;
    missed_by_subscribers::<H>(binding, ticks, &mishaps, NEVER_RECEIVED).await;
}

/// An item for one subscriber is reported once, as lost, when any attempt
/// may have delivered it, whatever stopped the last.
pub async fn items_that_may_have_reached_a_subscriber_are_reported_lost<H: Harness>(
    binding: H::Binding,
) {
    let mishaps = [Mishap::Lose, Mishap::Refuse];
    missed_by_a_subscriber::<H>(binding, &mishaps, NEVER_RECEIVED).await;
}

/// The suite's cluster, every silo hosting [`TickCounters`] that no fanout
/// knows and offering items once, with counter 61 on `RIGHT` listening to
/// stream 21: a client of `RIGHT`, where all of them live.
async fn unknown_everywhere<H: Harness>(binding: H::Binding) -> Client<Kit<H::Binding>> {
    let tuning = Tuning {
        ticks: TickLayout::SubscribersUnknown,
        delivery_attempts: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let (_left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, None),
    );
    let right = &Client::new(&right);
    advertised(&binding, right).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, 61, Listen { stream: 21 }).await,
        Ok(true)
    );
    right.clone()
}

/// An item that must cross encoded, as its type is unknown to the fanout,
/// but cannot be encoded is reported once, as such.
pub async fn items_that_cannot_be_encoded_are_reported<H: Harness>(binding: H::Binding) {
    let right = &unknown_everywhere::<H>(binding.clone()).await;
    tick(right, 21, UNWRITABLE).await;
    reported(&binding, right, UNDECODABLE).await;
    assert_eq!(count(right, 61).await, Ok(0));
}

/// Subscribers of a type that the publishing silo hosts, but its fanout
/// does not know, hear items as they would if another silo hosted them.
pub async fn hosted_subscribers_the_fanout_does_not_know_hear_items<H: Harness>(
    binding: H::Binding,
) {
    let right = &unknown_everywhere::<H>(binding.clone()).await;
    tick(right, 21, 3).await;
    assert!(
        eventually(&binding, || async { count(right, 61).await == Ok(3) }).await,
        "{:?}",
        count(right, 61).await
    );
    // The one attempt is reported lost once its reply is this late.
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    for tally in [UNSERVED, UNDECODABLE, REFUSED, NEVER_RECEIVED, LOST] {
        assert_eq!(count(right, tally).await, Ok(0), "counter {tally}");
    }
    assert_eq!(count(right, 61).await, Ok(3));
}

/// An item given up because the silo of the grain that missed it stays
/// fenced is reported once, as fenced: here the task handing it out starts
/// only once the silo was fenced.
pub async fn items_a_fence_holds_back_are_reported_fenced<H: Harness>(binding: H::Binding) {
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release: released,
    };
    let tuning = Tuning {
        delivery_attempts: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let (left, right, running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, Some(spawns)),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let enlisted = right
        .request_local(
            &GrainId::<StreamApi<Ticks>>::new(21),
            Enlist(SubscriberType::of::<Ticks, CounterApi, Heard>()),
        )
        .await;
    assert_eq!(super::reply(enlisted.ok()).await, Ok(()));
    let _held = <H::Binding as Binding>::Channels::try_send(&holds, ());
    tick(right, 21, 3).await;
    let handing = <H::Binding as Binding>::Channels::recv(&mut held).await;
    assert_eq!(handing, Some(()), "the spawner never held the task");
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    running.fencer().fence();
    let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    let tallied = || async { ask::<_, TallyApi, _>(right, FENCED, Tallied).await };
    // The one attempt waits this long for the fence to lift.
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert!(
        eventually(&binding, || async { tallied().await == Ok(1) }).await,
        "{:?} reported",
        tallied().await
    );
}

/// An item offered again because the turn of the grain keeping the
/// subscribers started only once the first offer's caller had given up,
/// its activation waiting for the spawner, with the tick grains laid out as
/// `ticks` says: the first offer expired, so each subscriber hears the item
/// once.
async fn offered_again_before_the_turn<H: Harness>(binding: H::Binding, ticks: TickLayout) {
    let (_plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, mut offers) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        interface: Fingerprint::interface::<TickCounters>(),
        unfollowed: false,
        plans,
        seen,
    };
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release: released,
    };
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning {
            ticks,
            ..Tuning::LOOSE
        },
        (None, (None, None), Some(steer), None, Some(spawns)),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let listeners = 100..104;
    for key in listeners.clone() {
        assert_eq!(count(right, key).await, Ok(0));
    }
    let enlisted = left
        .request_local(
            &GrainId::<StreamApi<Ticks>>::new(21),
            Enlist(SubscriberType::of::<Ticks, CounterApi, Heard>()),
        )
        .await;
    assert_eq!(super::reply(enlisted.ok()).await, Ok(()));
    // The spawner starts the task claiming the grain, and holds the
    // activation.
    for _task in 0..2 {
        let _held = <H::Binding as Binding>::Channels::try_send(&holds, ());
    }
    let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    for key in listeners.clone() {
        let subscribe = Subscribe {
            subscriber: key,
            context: key,
        };
        let subscribers = GrainId::<TickCounters>::new(21);
        assert!(right.post_local(&subscribers, subscribe).await.is_ok());
    }
    for _task in 0..2 {
        let held = <H::Binding as Binding>::Channels::recv(&mut held).await;
        assert_eq!(held, Some(()), "the spawner never held the activation");
    }
    tick(left, 21, 3).await;
    for _offer in 0..2 {
        let offered = <H::Binding as Binding>::Channels::recv(&mut offers).await;
        assert!(offered.is_some(), "the reader stopped");
    }
    let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());
    let all = |heard: u32| {
        let listeners = listeners.clone();
        async move {
            let counts = join_all(listeners.map(|key| count(right, key))).await;
            counts
                .into_iter()
                .all(|count| count.is_ok_and(|count| count >= heard))
        }
    };
    assert!(eventually(&binding, || all(3)).await, "the item was lost");
    // Whatever the first offer handed out was handed out before this item.
    tick(left, 21, 100).await;
    assert!(eventually(&binding, || all(103)).await, "an item was lost");
    for key in listeners {
        assert_eq!(count(right, key).await, Ok(103), "counter {key}");
    }
}

/// An offer that expired before the turn it waited for hands nothing out,
/// for a type the publishing silo knows.
pub async fn items_offered_again_before_a_late_turn_are_heard_once<H: Harness>(
    binding: H::Binding,
) {
    offered_again_before_the_turn::<H>(binding, TickLayout::SubscribersRight).await;
}

/// [`items_offered_again_before_a_late_turn_are_heard_once`], for a type the
/// publishing silo does not know.
pub async fn items_for_unknown_types_offered_again_before_a_late_turn_are_heard_once<H: Harness>(
    binding: H::Binding,
) {
    offered_again_before_the_turn::<H>(binding, TickLayout::SubscribersUnknownLeft).await;
}
