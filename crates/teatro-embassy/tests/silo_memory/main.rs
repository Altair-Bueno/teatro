//! What a stopped silo still holds: a silo of a few grains starts and stops
//! again and again on one executor, under an allocator that counts what is
//! allocated and not freed.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test fixtures fail loudly"
)]

#[path = "../harness/clock.rs"]
mod clock;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use std::sync::mpsc;
use std::sync::mpsc::Sender;

use dhat::Alloc;
use dhat::HeapStats;
use dhat::Profiler;
use embassy_executor::Executor;
use embassy_executor::Spawner;
use embassy_time::Timer;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::grain::Grain;
use teatro::grain::LocalHandle;
use teatro::grain::Pinned;
use teatro::grain::Virtual;
use teatro::interface;
use teatro::messaging::NoReply;
use teatro::placement::Anywhere;
use teatro::placement::SiloOnly;
use teatro::system::spawn::SpawnApi;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::drive;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStores;
use teatro_silo::PoolConfig;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::local;

#[global_allocator]
static ALLOCATOR: Alloc = Alloc;

/// Silos started and stopped before counting, so that what the process
/// allocates once does not count.
const WARMUP: usize = 5;

/// Silos started and stopped while counting.
const RESTARTS: usize = 100;

/// An upper bound on the bytes each restart leaves allocated, as measured on
/// a 64-bit host with every feature of the workspace, which is how all tests
/// run together. With this crate's features alone it is 11,300. Item 202 of
/// the backlog is to bring it to zero.
const HELD_PER_RESTART_AT_MOST: usize = 16_180;

#[interface(name = "memory.lamp", version = 1, key = u8, placement = Anywhere, derive(Debug))]
trait LampApi {
    fn switch(on: bool);
}

#[derive(Clone, Default, LocalDispatch)]
struct Lamp(bool);

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl Virtual for Lamp {}

impl<C> LocalHandle<Switch, C> for Lamp {
    fn handle(
        &mut self,
        Switch { on }: Switch,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.0 = on;
        ready(Ok(()))
    }
}

#[interface(name = "memory.bell", version = 1, key = u8, placement = SiloOnly, derive(Debug))]
trait BellApi {
    #[silo_only]
    fn ring();
}

/// The pinned grain.
#[derive(LocalDispatch)]
struct Bell;

impl Grain for Bell {
    type Interface = BellApi;
    type Error = Infallible;
}

impl Pinned for Bell {}

impl<C> LocalHandle<Ring, C> for Bell {
    fn handle(&mut self, Ring: Ring, _: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        ready(Ok(()))
    }
}

#[interface(name = "memory.desk", version = 1, key = u8, placement = SiloOnly, derive(Debug))]
trait DeskApi {
    #[silo_only]
    fn serve();
}

/// A member of the pool.
#[derive(Default, LocalDispatch)]
struct Desk;

impl Grain for Desk {
    type Interface = DeskApi;
    type Error = Infallible;
}

impl Pinned for Desk {}

impl<C> LocalHandle<Serve, C> for Desk {
    fn handle(&mut self, Serve: Serve, _: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        ready(Ok(()))
    }
}

struct Node {
    binding: Embassy,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    lamps: Stored<Lamp, Self>,
    bells: Host<BellApi, Self>,
    desks: Host<DeskApi, Self>,
}

impl Silo for Node {
    type Binding = Embassy;
    type Cluster = Standalone;
    type Flavor = teatro_silo::binding::Local;

    fn binding(&self) -> &Embassy {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<LocalTask> => spawner,
    stored LampApi = Lamp => lamps,
    BellApi => bells,
    DeskApi => desks,
});

#[embassy_executor::task]
async fn silo(tasks: Tasks, returned: Sender<()>) {
    drive(tasks).await;
    returned.send(()).unwrap();
}

/// Starts a silo, has each of its grains run a turn, and stops it.
async fn restart(spawner: Spawner) {
    let (binding, tasks) = Embassy::new();
    let binding = binding.with_since_epoch(clock::SINCE_EPOCH);
    let (returning, returned) = mpsc::channel();
    spawner.spawn(silo(tasks, returning).expect("the last silo's task still runs"));
    let mut boot = Boot::new();
    let members = NonZeroUsize::new(2).unwrap();
    let node: &'static Node = Box::leak(Box::new(Node {
        spawner: local::spawner(&mut boot, HostConfig::default()),
        lamps: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        bells: local::pin_all(&mut boot, HostConfig::default(), Bell),
        desks: local::pool::<Desk, _>(
            &mut boot,
            PoolConfig::builder().members(members).build(),
            [1],
        ),
        config: SiloConfig::default(),
        binding,
    }));
    let running = boot.start(node).unwrap();
    let client = Client::new(node);
    let lamp = GrainId::<LampApi>::new(1);
    let asked = client.request_local(&lamp, Switch { on: true }).await;
    assert_eq!(asked.unwrap().reply().await, Ok(()));
    let bell = GrainId::<BellApi>::new(1);
    let asked = client.request_local(&bell, Ring).await;
    assert_eq!(asked.unwrap().reply().await, Ok(()));
    let desk = GrainId::<DeskApi>::new(1);
    let asked = client.request_local(&desk, Serve).await;
    assert_eq!(asked.unwrap().reply().await, Ok(()));
    let drained = running.stop(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    Timer::after(clock::STEP).await;
    assert_eq!(returned.try_recv(), Ok(()), "the silo is still driven");
}

#[embassy_executor::task]
async fn scenario(spawner: Spawner, done: Sender<Vec<usize>>) {
    for _ in 0..WARMUP {
        restart(spawner).await;
    }
    // Allocated before the first count, so that it is in every one of them.
    let mut held = Vec::with_capacity(RESTARTS + 1);
    held.push(HeapStats::get().curr_bytes);
    for _ in 0..RESTARTS {
        restart(spawner).await;
        held.push(HeapStats::get().curr_bytes);
    }
    done.send(held).unwrap();
}

#[test]
fn a_stopped_silo_holds_no_more_than_measured() {
    let _profiler = Profiler::builder().testing().build();
    let (done, finished) = mpsc::channel();
    let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
    let mut held = None;
    executor.run_until(
        |spawner| spawner.spawn(scenario(spawner, done).unwrap()),
        || {
            held = finished.try_recv().ok();
            if held.is_none() {
                clock::advance();
            }
            held.is_some()
        },
    );
    let held: Vec<usize> = held.unwrap();
    let grown: Vec<usize> = held
        .array_windows()
        .map(|[before, after]| after.saturating_sub(*before))
        .collect();
    let first = *grown.first().unwrap();
    println!(
        "{first} bytes stay allocated per restart, the silo's struct being {} of them",
        size_of::<Node>()
    );
    assert!(
        grown.iter().all(|&bytes| bytes == first),
        "the restarts differ: {grown:?}"
    );
    assert!(
        first <= HELD_PER_RESTART_AT_MOST,
        "{first} bytes per restart"
    );
}
