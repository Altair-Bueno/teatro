//! One silo whose grains run on two executors: how to do it, and proof that it
//! works.
//!
//! [`Cores`] is all it takes: a binding that is [`Tokio`] for `Send` grains,
//! and spawns the others on the [`LocalSet`] of the thread that starts the
//! silo. Build the silo and call [`Boot::start`] on that thread, inside the
//! set, and keep driving the set for as long as the silo runs. Then:
//!
//! - grains hosted with [`shared`], or with a [`Part`] for [`Shared`], run on
//!   the runtime, on any of its threads;
//! - grains hosted with [`local::pin`], [`local::pin_all`] or [`local::pool`],
//!   or in a field of `silo!` that says `on local`, run on the second thread.
//!   Their state need not be `Send`, and a turn there may block without
//!   stopping the runtime.
//!
//! They reach each other through their mailboxes, as any two grains of a silo
//! do: nothing is encoded, and there is one lease and one drain.
//!
//! A turn that awaits a grain on the slower executor runs at that executor's
//! speed. So a turn that blocks the second thread holds up the other grains
//! there, every grain on the runtime that awaits one of them, and the callers
//! of those, on other silos too. It also holds up the silo's drain, which that
//! thread drives.
//!
//! Only pinned and pooled grains placed [`SiloOnly`] can run on the second
//! thread. Virtual and stateless grains there, and pinned ones placed
//! elsewhere, need a route for `SpawnApi<LocalTask>`. Its mailbox carries tasks
//! that are not `Send`, so the silo is no longer `Sync` and can host nothing on
//! the runtime. Put a `Send` grain in front instead, as [`Gauge`] is for
//! [`Sensor`]: it can be virtual, and other silos can reach it.
//!
//! A grain on the second thread can use [`LocalCallInto`](teatro::LocalCallInto):
//! the silo names the flavour of its spawner, which runs the task that brings
//! the outcome. That goes to a grain other silos could reach, as always, so not
//! to one placed [`SiloOnly`].
//!
//! For heavy work that is `Send`, or for several slow threads, use a second
//! runtime rather than the second thread: a turn spawns the work there through
//! a [`Handle`](runtime::Handle) and awaits it, as [`Cruncher`] does.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use alloc::rc::Rc;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;
use std::thread::ThreadId;

use futures_util::future::join_all;
use teatro::Accepts;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalCaller;
use teatro::LocalDispatch;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::NextTo;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Refusal;
use teatro::SiloOnly;
use teatro::Virtual;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Work;
use teatro::system::Worked;
use teatro_silo::Awaiting;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::binding::Shared;
use teatro_silo::local;
use teatro_silo::part;
use teatro_silo::part::MakesTask;
use teatro_silo::part::Part;
use teatro_silo::part::VirtualJob;
use teatro_silo::shared;
use teatro_silo::store::MemoryStores;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::runtime;
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::LocalSet;

/// Runs `Send` grains on a runtime, and the others on the [`LocalSet`] of the
/// thread that starts the silo.
struct Cores(Tokio);

impl Binding for Cores {
    type Channels = TokioChannels;
    type Sleep = <Tokio as Binding>::Sleep;

    fn now(&self) -> Duration {
        self.0.now()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.0.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.0.since_epoch()
    }

    fn block(&self, work: Work) -> impl Future<Output = Option<Worked>> + Send {
        self.0.block(work)
    }

    /// The tasks on the [`LocalSet`] are the test's, and go with that set.
    fn end(&self) -> impl Future<Output = ()> {
        self.0.end()
    }
}

impl Spawn for Cores {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        Spawn::spawn(&self.0, task)
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        self.0.offer(task)
    }
}

impl SpawnLocal for Cores {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        let _detached = tokio::task::spawn_local(task);
        Ok(())
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        ready(SpawnLocal::spawn_local(self, task))
    }
}

/// How long a blocked [`Sensor`] waits to be released: only a test that fails
/// waits this long.
const GIVE_UP: Duration = Duration::from_secs(10);

/// What a [`Sensor`] measured, and on which thread.
#[derive(Debug, Clone, Copy)]
struct Measured {
    value: u32,
    thread: ThreadId,
}

#[teatro::interface(
    name = "test.executors.sensor",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug),
)]
trait SensorApi {
    /// Scale `raw`.
    fn measure(raw: u32) -> Measured;
    /// Ask `gauge`, which runs on the runtime, how many readings it took.
    fn survey(gauge: u32) -> u32;
    /// Block the thread until released: `false` when nobody did.
    fn block(entered: oneshot::Sender<()>, release: mpsc::Receiver<()>) -> bool;
    /// Keep the grain busy, without blocking its thread, until released.
    fn hold(release: oneshot::Receiver<()>);
}

/// Stands for a driver that must stay on one thread: its state is not `Send`.
#[derive(Debug, LocalDispatch)]
struct Sensor {
    scale: Rc<u32>,
}

impl Grain for Sensor {
    type Interface = SensorApi;
    type Error = NoReply;
}

impl Pinned for Sensor {}

impl<C> LocalHandle<Measure, C> for Sensor {
    async fn handle(&mut self, Measure { raw }: Measure, _: &mut C) -> Result<Measured, NoReply> {
        let scale = Rc::clone(&self.scale);
        tokio::task::yield_now().await;
        Ok(Measured {
            value: raw * *scale,
            thread: thread::current().id(),
        })
    }
}

impl<C: LocalCaller<GaugeApi, Count>> LocalHandle<Survey, C> for Sensor {
    async fn handle(&mut self, Survey { gauge }: Survey, cx: &mut C) -> Result<u32, NoReply> {
        match cx.call(&GrainId::new(gauge), Count).await {
            Ok(pending) => Ok(pending.await?),
            Err(_undelivered) => Err(NoReply),
        }
    }
}

impl<C> LocalHandle<Block, C> for Sensor {
    fn handle(
        &mut self,
        Block { entered, release }: Block,
        _: &mut C,
    ) -> impl Future<Output = Result<bool, NoReply>> {
        let released = entered.send(()).is_ok() && release.recv_timeout(GIVE_UP).is_ok();
        ready(Ok(released))
    }
}

impl<C> LocalHandle<Hold, C> for Sensor {
    async fn handle(&mut self, Hold { release }: Hold, _: &mut C) -> Result<(), NoReply> {
        release.await.map_err(|_| NoReply)
    }
}

/// What a [`Gauge`] read, how often it has, and where it and its sensor ran.
#[derive(Debug, Clone, Copy)]
struct Reading {
    value: u32,
    reads: u32,
    gauge: ThreadId,
    sensor: ThreadId,
}

#[teatro::interface(
    name = "test.executors.gauge",
    version = 1,
    key = u32,
    placement = NextTo<SensorApi>,
    derive(Debug, Clone, Copy),
)]
trait GaugeApi {
    /// Have the sensor scale `raw`.
    fn read(raw: u32) -> Reading;
    /// How many readings were taken, without asking the sensor.
    fn count() -> u32;
}

/// A virtual grain in front of the [`Sensor`] of its key.
#[derive(Debug, Default, Clone, LocalDispatch)]
struct Gauge {
    reads: u32,
}

impl Grain for Gauge {
    type Interface = GaugeApi;
    type Error = NoReply;
}

impl Virtual for Gauge {}

impl<C: LocalForKey<SensorApi, Measure>> LocalHandle<Read, C> for Gauge {
    async fn handle(&mut self, Read { raw }: Read, cx: &mut C) -> Result<Reading, NoReply> {
        let measured = cx.call_colocated(Measure { raw }).await?;
        self.reads += 1;
        Ok(Reading {
            value: measured.value,
            reads: self.reads,
            gauge: thread::current().id(),
            sensor: measured.thread,
        })
    }
}

impl<C> LocalHandle<Count, C> for Gauge {
    fn handle(&mut self, Count: Count, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.reads))
    }
}

/// The sum of a job, how many jobs its [`Cruncher`] has done, and the runtimes
/// the grain and the work ran on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Crunched {
    sum: u32,
    jobs: u32,
    grain: runtime::Id,
    work: runtime::Id,
}

#[teatro::interface(
    name = "test.executors.cruncher",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug, Clone),
)]
trait CruncherApi {
    /// Add `numbers` up on the slow runtime.
    fn crunch(numbers: Vec<u32>) -> Crunched;
}

/// Hands heavy work to another runtime, and keeps its own state.
#[derive(Debug, Dispatch)]
struct Cruncher {
    slow: runtime::Handle,
    jobs: u32,
}

impl Grain for Cruncher {
    type Interface = CruncherApi;
    type Error = NoReply;
}

impl Pinned for Cruncher {}

impl<C: Send> Handle<Crunch, C> for Cruncher {
    async fn handle(&mut self, Crunch { numbers }: Crunch, _: &mut C) -> Result<Crunched, NoReply> {
        let work = self.slow.spawn(async move {
            let sum = numbers.iter().sum();
            (sum, runtime::Handle::current().id())
        });
        let (sum, work) = work.await.map_err(|_| NoReply)?;
        self.jobs += 1;
        Ok(Crunched {
            sum,
            jobs: self.jobs,
            grain: runtime::Handle::current().id(),
            work,
        })
    }
}

struct Node {
    binding: Cores,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    sensors: Host<SensorApi, Self>,
    gauges: Host<GaugeApi, Self>,
    store: Host<StoreApi<Gauge>, Self>,
    crunchers: Host<CruncherApi, Self>,
}

impl Silo for Node {
    type Binding = Cores;
    type Flavor = Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Cores {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    SensorApi => sensors,
    GaugeApi => gauges,
    StoreApi<Gauge> => store,
    CruncherApi => crunchers,
});

/// The gauges have local handlers, so the silo sees that their tasks are
/// `Send`.
impl MakesTask<VirtualJob<Gauge, Self>, Shared> for Node {
    fn task(job: VirtualJob<Gauge, Self>) -> SendTask {
        Box::pin(job.run())
    }
}

/// What every sensor multiplies by.
const SCALE: u32 = 3;

/// Start a silo running its sensors on this thread, whose [`LocalSet`] must be
/// entered, and its other grains on `fast`.
fn start(
    fast: runtime::Handle,
    slow: runtime::Handle,
    draining: tokio::sync::mpsc::UnboundedSender<()>,
) -> (&'static Node, Running<Node>) {
    let mut boot = Boot::new();
    boot.on_drain(move |_| {
        let draining = draining.clone();
        async move { draining.send(()).unwrap() }
    });
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: Cores(Tokio::new(fast)),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        sensors: local::pin_all(
            &mut boot,
            HostConfig::default(),
            Sensor {
                scale: Rc::new(SCALE),
            },
        ),
        gauges: Part::<Node, Shared>::open(part::Virtual::default(), &mut boot),
        store: shared::pin_all(
            &mut boot,
            HostConfig::default(),
            MemoryStore::<Gauge>::default(),
        ),
        crunchers: shared::pin_all(&mut boot, HostConfig::default(), Cruncher { slow, jobs: 0 }),
    }));
    let running = boot.start(silo).unwrap();
    (silo, running)
}

/// A silo running on two executors, as a test sees it.
struct Started {
    client: Client<Node>,
    /// The thread the sensors run on.
    second: ThreadId,
    fast: runtime::Id,
    slow: runtime::Id,
    /// Starts the drain. Dropping it stops the second thread without one.
    drain: oneshot::Sender<()>,
    /// Hears that the drain began.
    draining: tokio::sync::mpsc::UnboundedReceiver<()>,
    drained: oneshot::Receiver<Drained>,
}

fn runtime(workers: usize) -> Runtime {
    runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
}

/// Run `scenario` against a silo on a runtime of `workers` threads and on one
/// more thread, with another runtime at hand for heavy work.
fn on_two_executors<F: Future<Output = ()>>(workers: usize, scenario: impl FnOnce(Started) -> F) {
    let (fast, slow) = (runtime(workers), runtime(2));
    let (fast_handle, slow_handle) = (fast.handle().clone(), slow.handle().clone());
    let (started, starting) = oneshot::channel();
    thread::scope(|scope| {
        scope.spawn(move || {
            let (drain, asked) = oneshot::channel();
            let (began, draining) = tokio::sync::mpsc::unbounded_channel();
            let (report, drained) = oneshot::channel();
            let (fast, slow) = (fast_handle.id(), slow_handle.id());
            let serving = async {
                let (silo, running) = start(fast_handle.clone(), slow_handle, began);
                let handed = started.send(Started {
                    client: Client::new(silo),
                    second: thread::current().id(),
                    fast,
                    slow,
                    drain,
                    draining,
                    drained,
                });
                assert!(handed.is_ok(), "the test is gone");
                if asked.await.is_ok() {
                    report
                        .send(running.drain(DrainConfig::default()).await)
                        .unwrap();
                }
            };
            fast_handle.block_on(LocalSet::new().run_until(serving));
        });
        fast.block_on(async { scenario(starting.await.unwrap()).await });
    });
}

async fn ask<I, M>(client: Client<Node>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    Node: teatro_silo::Route<I>,
    I: Accepts<M> + teatro::GrainInterface<Key = u32>,
    I::Placement: teatro_silo::Sends<Node, I, M> + teatro_silo::Awaits<Node, I, M>,
    M: teatro::Message<Reply: Send>,
{
    let awaiting = client
        .request_local(&GrainId::<I>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

teatro_silo::silo! {
    /// [`Cores`] spawns both ways, so the silo says how its grains run.
    struct Described on shared Cores {
        sensors: pinned SensorApi => Sensor on local,
        gauges: stored GaugeApi => Gauge in MemoryStores,
    }
}

#[test]
fn a_described_silo_runs_on_two_executors() {
    let fast = runtime(1);
    let described = Described {
        sensors: part::Pinned::new(Sensor {
            scale: Rc::new(SCALE),
        }),
        gauges: part::Stored::new(MemoryStores),
    };
    fast.block_on(LocalSet::new().run_until(async {
        let binding = Cores(Tokio::new(fast.handle().clone()));
        let running = described.start(binding).unwrap();
        let gauge = GrainId::<GaugeApi>::new(1);
        let asked = running.client().request_local(&gauge, Read { raw: 2 });
        let Ok(awaiting) = asked.await else {
            panic!("the silo hosts gauges");
        };
        let reading = awaiting.reply().await.unwrap();
        assert_eq!(reading.value, 2 * SCALE);
        assert_eq!(reading.sensor, thread::current().id());
        assert_ne!(reading.gauge, reading.sensor);
        assert!(running.drain(DrainConfig::default()).await.is_clean());
    }));
}

teatro_silo::silo! {
    /// Keeps every grain on the second thread, although [`Cores`] spawns both
    /// ways.
    struct Still on local Cores {
        sensors: pinned SensorApi => Sensor,
        gauges: remote GaugeApi,
    }
}

#[test]
fn a_described_silo_can_keep_its_grains_on_one_of_two_executors() {
    let fast = runtime(1);
    let scale = Rc::new(SCALE);
    let still = Still {
        sensors: part::Pinned::new(Sensor { scale }),
        gauges: part::Remote::default(),
    };
    fast.block_on(LocalSet::new().run_until(async {
        let binding = Cores(Tokio::new(fast.handle().clone()));
        let running = still.start(binding).unwrap();
        let sensor = GrainId::<SensorApi>::new(1);
        let asked = running.client().request_local(&sensor, Measure { raw: 2 });
        let Ok(awaiting) = asked.await else {
            panic!("the silo hosts sensors");
        };
        let measured = awaiting.reply().await.unwrap();
        assert_eq!(measured.value, 2 * SCALE);
        assert_eq!(measured.thread, thread::current().id());
        assert!(running.drain(DrainConfig::default()).await.is_clean());
    }));
}

#[test]
fn grains_on_the_two_executors_call_each_other() {
    const KEYS: u32 = 8;
    const ROUNDS: u32 = 16;
    on_two_executors(4, async |silo| {
        let raws = 0..KEYS * ROUNDS;
        let asked = raws
            .clone()
            .map(|raw| ask::<GaugeApi, _>(silo.client, raw % KEYS, Read { raw }));
        let readings: Vec<_> = join_all(asked)
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect();
        for (raw, reading) in raws.zip(&readings) {
            assert_eq!(reading.value, raw * SCALE);
            assert_eq!(reading.sensor, silo.second);
            assert_ne!(reading.gauge, silo.second);
            assert_ne!(reading.gauge, thread::current().id());
        }
        let mut reads: Vec<_> = readings.iter().map(|reading| reading.reads).collect();
        reads.sort_unstable();
        let each_once_per_key = (1..=ROUNDS).flat_map(|read| (0..KEYS).map(move |_| read));
        assert!(reads.into_iter().eq(each_once_per_key));
        for gauge in 0..KEYS {
            let surveyed = ask::<SensorApi, _>(silo.client, 0, Survey { gauge }).await;
            assert_eq!(surveyed, Ok(ROUNDS));
        }
    });
}

/// The runtime has a single worker, so a sensor blocking it would stop every
/// gauge.
#[test]
fn a_grain_blocking_its_thread_holds_up_none_on_the_runtime() {
    on_two_executors(1, async |silo| {
        let (entered, blocked) = oneshot::channel();
        let (release, released) = mpsc::channel();
        let block = Block {
            entered,
            release: released,
        };
        let blocking = silo
            .client
            .request_local(&GrainId::<SensorApi>::new(0), block)
            .await
            .unwrap();
        blocked.await.unwrap();
        let counts = (0..8).map(|key| ask::<GaugeApi, _>(silo.client, key, Count));
        assert_eq!(join_all(counts).await, [Ok(0); 8]);
        release
            .send(())
            .expect("the sensor gave up before the gauges answered");
        assert_eq!(blocking.reply().await, Ok(true));
    });
}

#[test]
fn a_turn_hands_heavy_work_to_another_runtime_and_keeps_its_state() {
    on_two_executors(2, async |silo| {
        for jobs in 1..=3 {
            let numbers = vec![jobs; 100];
            assert_eq!(
                ask::<CruncherApi, _>(silo.client, 0, Crunch { numbers }).await,
                Ok(Crunched {
                    sum: jobs * 100,
                    jobs,
                    grain: silo.fast,
                    work: silo.slow,
                })
            );
        }
        assert_ne!(silo.fast, silo.slow);
    });
}

#[test]
fn drains_wait_for_turns_that_still_need_the_other_executor() {
    const QUEUED: u32 = 8;
    on_two_executors(2, async |mut silo| {
        let (release, released) = oneshot::channel();
        let hold = Hold { release: released };
        let holding = silo
            .client
            .request_local(&GrainId::<SensorApi>::new(0), hold)
            .await
            .unwrap();
        let mut queued = Vec::new();
        for raw in 0..QUEUED {
            let gauge = GrainId::<GaugeApi>::new(0);
            queued.push(
                silo.client
                    .request_local(&gauge, Read { raw })
                    .await
                    .unwrap(),
            );
        }
        silo.drain.send(()).unwrap();
        silo.draining.recv().await.unwrap();
        release.send(()).unwrap();
        assert_eq!(holding.reply().await, Ok(()));
        let replies = join_all(queued.into_iter().map(Awaiting::reply)).await;
        let values: Vec<_> = replies
            .into_iter()
            .map(|reply| reply.map(|reading| reading.value))
            .collect();
        let expected: Vec<_> = (0..QUEUED).map(|raw| Ok(raw * SCALE)).collect();
        assert_eq!(values, expected);
        let drained = silo.drained.await.unwrap();
        assert!(drained.is_clean(), "{drained:?}");
    });
}
