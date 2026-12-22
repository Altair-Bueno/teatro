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

use super::Add;
use super::CounterApi;
use super::Harness;
use super::Kit;
use super::LastReport;
use super::Listen;
use super::RESPONSE_TIMEOUT;
use super::Role;
use super::Survey;
use super::advertised;
use super::ask;
use super::cluster;
use super::count;
use super::eventually;
use super::tick;
use crate::Binding;
use crate::Capacity;
use crate::Channels;
use crate::Client;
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
