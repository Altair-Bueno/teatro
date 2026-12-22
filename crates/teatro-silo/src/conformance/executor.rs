//! Scenarios for silos whose executor takes few tasks at a time, on a
//! [`Narrow`] binding.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Enlist;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;

use super::Add;
use super::CounterApi;
use super::Harness;
use super::Heard;
use super::Kit;
use super::LastReport;
use super::Listen;
use super::RESPONSE_TIMEOUT;
use super::Role;
use super::SpawnGate;
use super::Steer;
use super::Survey;
use super::TickCounters;
use super::TickLayout;
use super::Ticks;
use super::Tight;
use super::Tuning;
use super::advertised;
use super::ask;
use super::cluster;
use super::count;
use super::eventually;
use super::steered_cluster;
use super::tick;
use crate::Binding;
use crate::Capacity;
use crate::Channels;
use crate::Client;
use crate::ClusterConfig;
use crate::DrainConfig;
use crate::HostConfig;
use crate::LocalDriver;
use crate::LocalTask;
use crate::SpawnLocal;

/// How many tasks a [`Narrow`] binding queues.
const ROOM: usize = 4;

/// How many tasks the scenarios have a silo start at once: more than
/// [`ROOM`], and few enough for one mailbox of any binding of the suite.
const BURST: u32 = 40;

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// `B` with an executor that takes only a few tasks at a time.
///
/// The tasks it is handed before it first runs, such as those a silo
/// starts with, all fit; later ones wait in a queue with room for four of
/// them, which hands further ones back.
pub struct Narrow<B: Binding> {
    inner: B,
    starting: Sender<B, LocalTask>,
    driver: LocalDriver<B::Channels>,
}

impl<B: Binding + Clone> Clone for Narrow<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            starting: self.starting.clone(),
            driver: self.driver.clone(),
        }
    }
}

impl<B: Binding> fmt::Debug for Narrow<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Narrow")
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
        let (starting, mut started) = B::Channels::channel::<LocalTask>(Capacity::Unbounded);
        let (driver, tasks) = LocalDriver::new(Capacity::from_const(ROOM));
        let running: LocalTask = Box::pin(async move {
            let first = FuturesUnordered::new();
            while let Some(task) = B::Channels::try_recv(&mut started) {
                first.push(task);
            }
            drop(started);
            let later = async move {
                select(pin!(tasks.run()), pin!(gone)).await;
            };
            join(first.collect::<()>(), later).await;
        });
        assert!(
            inner.spawn_local(running).is_ok(),
            "the binding refused the narrow executor"
        );
        Self {
            inner,
            starting,
            driver,
        }
    }
}

impl<B: Binding> Binding for Narrow<B> {
    type Channels = B::Channels;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }
}

impl<B: Binding + SpawnLocal> SpawnLocal for Narrow<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        B::Channels::try_send(&self.starting, task).or_else(|task| self.driver.spawn(task))
    }

    async fn offer_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        match B::Channels::try_send(&self.starting, task) {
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

    fn seed() -> crate::Seed {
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
        assert!(
            crate::spawner::spawn_detached(silo, task),
            "the spawner took no task"
        );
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
    let client = Client::new(Kit::start(Narrow::new(binding), None));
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
    let client = Client::new(Kit::start(Narrow::new(binding.clone()), None));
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
    let client = Client::new(Kit::start(Narrow::new(binding.clone()), None));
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

/// More calls from another silo than the executor has room for at once are
/// all delivered and answered.
pub async fn calls_the_executor_has_no_room_for_are_answered_later<H: Harness>(
    binding: H::Binding,
) {
    let narrow = Narrow::new(binding);
    let (left, _right) = cluster::<Narrowed<H>>(narrow.clone(), Role::Remote, Role::Host, None);
    let left = Client::new(left);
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
    let client = Client::new(silo);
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
            Err(CallError::Refused | CallError::NoReply)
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
    let Either::Left((offered, _)) = select(waiting, &mut running).await;
    assert!(offered.is_ok(), "the runner was there");
    let seen = pin!(async {
        let first = <H::Binding as Binding>::Channels::recv(&mut runs).await;
        (
            first,
            <H::Binding as Binding>::Channels::recv(&mut runs).await,
        )
    });
    let Either::Left((seen, _)) = select(seen, &mut running).await;
    assert_eq!(seen, (Some(1), Some(3)));

    assert!(driver.spawn(task(4)).is_ok());
    let leaving = async move { drop(running) };
    let (offered, ()) = join(driver.offer(task(5)), leaving).await;
    assert!(offered.is_err(), "a runner that is gone took a task");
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
    &'static Kit<H::Binding>,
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
    let client = Client::new(right);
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
    let client = Client::new(right);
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
    let (left, right) = (Client::new(left), Client::new(right));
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
