//! Scenarios for silos that start on a binding that runs only a few tasks.

use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::time::Duration;

use futures_util::future::lazy;
use teatro::Grain;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Stateless;
use teatro::Worker;
use teatro::system::SpawnApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::NotStarted;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::local;

use crate::Harness;
use crate::Lender;
use crate::LendingApi;

const ONE: NonZeroUsize = NonZeroUsize::MIN;
const TWO: NonZeroUsize = ONE.saturating_add(1);

/// `B`, which takes as many tasks as [`new`](Self::new) says and no more, as
/// one that runs each in a slot of its own does while none ends.
struct Rationed<B: Binding> {
    inner: B,
    /// Holds one for every task taken, as nothing reads the other end.
    slots: <B::Channels as Channels>::Sender<()>,
}

/// The other end of the slots: with it gone, a [`Rationed`] binding takes no
/// task at all.
type Slots<B> = <<B as Binding>::Channels as Channels>::Receiver<()>;

impl<B: Binding> Rationed<B> {
    fn new(inner: B, tasks: NonZeroUsize) -> (Self, Slots<B>) {
        let (slots, taken) = B::Channels::channel(Capacity::Bounded(tasks));
        (Self { inner, slots }, taken)
    }
}

impl<B: Binding> fmt::Debug for Rationed<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rationed")
    }
}

impl<B: Binding> Binding for Rationed<B> {
    type Channels = B::Channels;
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

impl<B: SpawnLocal> SpawnLocal for Rationed<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        match B::Channels::try_send(&self.slots, ()) {
            Ok(()) => self.inner.spawn_local(task),
            Err(()) => Err(task),
        }
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        ready(self.spawn_local(task))
    }
}

/// Stateless grains.
#[teatro::interface(name = "kit.starting.usher", version = 1, key = u32, placement = Worker)]
trait UsherApi {
    #[query]
    fn seat();
}

/// A stateless grain.
#[derive(Debug, Default, teatro::LocalDispatch)]
struct Usher;

impl Grain for Usher {
    type Interface = UsherApi;
    type Error = NoReply;
}

impl Stateless for Usher {}

impl<C> LocalQuery<Seat, C> for Usher {
    fn query(&self, Seat: Seat, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

/// A silo without a network that hosts what a scenario has it start with.
struct Booth<B: SpawnLocal> {
    binding: Rationed<B>,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    lenders: Host<LendingApi, Self>,
    ushers: Host<UsherApi, Self>,
}

impl<B: SpawnLocal> fmt::Debug for Booth<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Booth")
    }
}

impl<B: SpawnLocal> Silo for Booth<B> {
    type Binding = Rationed<B>;
    type Flavor = Local;
    type Cluster = Standalone;

    fn binding(&self) -> &Rationed<B> {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(impl<B: SpawnLocal> Booth<B> {
    SpawnApi<LocalTask> => spawner,
    LendingApi => lenders,
    UsherApi => ushers,
});

/// Two grains pinned per key start on a silo without a network whose binding
/// runs two tasks: such a silo looks for no grain elsewhere, so it runs
/// nothing that would.
pub fn lone_silos_run_no_task_to_find_grains_elsewhere<H: Harness>(
    binding: H::Binding,
) -> impl Future<Output = ()> {
    lazy(move |_| {
        let (binding, _slots) = Rationed::new(binding, TWO);
        let mut boot = Boot::new();
        let pinned = [(1, Lender::default()), (2, Lender::default())];
        let silo: &'static Booth<H::Binding> = Box::leak(Box::new(Booth {
            binding,
            config: SiloConfig::default(),
            spawner: Host::nothing(),
            lenders: local::pin(&mut boot, HostConfig::default(), pinned),
            ushers: Host::nothing(),
        }));
        let started = boot.start(silo).map(drop);
        assert_eq!(started, Ok(()), "a silo with a task for each of its grains");
    })
}

/// A silo does not start when its binding has no room for the task that
/// starts its stateless grains, which nobody would reach, and does with room
/// for one more.
pub fn silos_without_room_for_an_activator_do_not_start<H: Harness>(
    binding: H::Binding,
) -> impl Future<Output = ()> {
    lazy(move |_| {
        let start = |tasks| {
            let (binding, _slots) = Rationed::new(binding.clone(), tasks);
            let mut boot = Boot::new();
            let silo: &'static Booth<H::Binding> = Box::leak(Box::new(Booth {
                binding,
                config: SiloConfig::default(),
                spawner: local::spawner(&mut boot, HostConfig::default()),
                lenders: Host::nothing(),
                ushers: local::host_stateless::<Usher, _>(&mut boot, HostConfig::default()),
            }));
            boot.start(silo).map(drop)
        };
        assert_eq!(
            start(ONE),
            Err(NotStarted::Refused),
            "with room for the spawner alone"
        );
        assert_eq!(start(TWO), Ok(()), "with room for both");
    })
}

/// Tells the test that it runs.
struct Runs<B: Binding>(<B::Channels as Channels>::Sender<()>);

impl<B: Binding, S: Silo> Companion<S, Local> for Runs<B> {
    fn run(self, silo: Accompanied<S>) -> Pin<Box<dyn Future<Output = CompanionResult>>> {
        Box::pin(async move {
            let _test_gone = B::Channels::try_send(&self.0, ());
            silo.drained().await;
            Ok(())
        })
    }
}

/// A silo does not start when its binding has no room for a task beside it,
/// which then never runs, and does with room for one more.
pub async fn silos_without_room_for_a_task_beside_them_do_not_start<H: Harness>(
    binding: H::Binding,
) {
    let refused = Err(NotStarted::Refused);
    for (tasks, starts, runs) in [(ONE, refused, None), (TWO, Ok(()), Some(()))] {
        let (binding, _slots) = Rationed::new(binding.clone(), tasks);
        let (tells, mut told) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
        let mut boot = Boot::new();
        local::accompany(&mut boot, Runs::<H::Binding>(tells));
        let silo: &'static Booth<H::Binding> = Box::leak(Box::new(Booth {
            binding,
            config: SiloConfig::default(),
            spawner: local::spawner(&mut boot, HostConfig::default()),
            lenders: Host::nothing(),
            ushers: Host::nothing(),
        }));
        assert_eq!(boot.start(silo).map(drop), starts, "room for {tasks}");
        let ran = <H::Binding as Binding>::Channels::recv(&mut told).await;
        assert_eq!(ran, runs, "room for {tasks}");
    }
}
