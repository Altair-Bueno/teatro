//! The grains of the delivery benchmarks, all on one silo: counters that are
//! virtual with a memory store, pinned or stateless, a driver grain that calls
//! them from a turn, and a silo of the multi-threaded tokio binding to host
//! them.

#![expect(
    missing_docs,
    missing_debug_implementations,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    reason = "fixtures that fail loudly, with grains the interface macro generates"
)]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Caller;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::Message;
use teatro::Messenger;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Query;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::system::SpawnApi;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::ReminderHosts;
use teatro_silo::RemindersConfig;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStores;
use teatro_tokio::Tokio;
use tokio::runtime::Runtime;

use crate::BenchConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.poke", reply = ())]
pub struct Poke;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.ping", reply = u64)]
pub struct Ping(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.bump", reply = (u64, u64))]
pub struct Bump;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.read", reply = u64)]
pub struct Read;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.hold", reply = u64)]
pub struct Hold(pub Duration);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.pause", reply = u64)]
pub struct Pause(pub Duration);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    Stored,
    Pinned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.drive", reply = u64)]
pub struct Drive {
    pub target: Target,
    pub ops: u64,
    pub depth: u64,
    pub one_way: bool,
}

#[teatro::interface(
    name = "bench.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait CounterApi {
    #[accepts]
    fn poke(_: Poke);
    #[accepts]
    fn ping(_: Ping);
    #[accepts]
    fn pause(_: Pause);
    #[accepts]
    #[query]
    fn read(_: Read);
    #[accepts]
    #[query]
    fn hold(_: Hold);
}

#[teatro::interface(
    name = "bench.pinned",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
pub trait PinnedApi {
    #[accepts]
    fn poke(_: Poke);
    #[accepts]
    fn ping(_: Ping);
    #[accepts]
    fn pause(_: Pause);
    #[accepts]
    #[query]
    fn read(_: Read);
    #[accepts]
    #[query]
    fn hold(_: Hold);
    #[outcome(Ping)]
    #[message(name = "bench.ponged")]
    fn ponged(n: u64, ponged: Result<u64, CallError>);
}

#[teatro::interface(
    name = "bench.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait TallyApi {
    #[accepts]
    fn bump(_: Bump);
}

#[teatro::interface(
    name = "bench.worker",
    version = 1,
    key = u32,
    placement = Worker,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait WorkerApi {
    #[accepts]
    #[query]
    fn read(_: Read);
}

#[teatro::interface(
    name = "bench.driver",
    version = 1,
    key = u32,
    placement = Worker,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait DriverApi {
    #[accepts]
    #[query]
    fn drive(_: Drive);
}

#[derive(Debug, Default, Clone, Dispatch)]
pub struct Counter {
    count: u64,
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl Virtual for Counter {}

#[derive(Debug, Default, Dispatch)]
pub struct Fixed {
    count: u64,
}

impl Grain for Fixed {
    type Interface = PinnedApi;
    type Error = Infallible;
}

impl Pinned for Fixed {}

macro_rules! counter_turns {
    ($grain:ty, $error:ty) => {
        impl<C> Handle<Poke, C> for $grain {
            fn handle(
                &mut self,
                _: Poke,
                _: &mut C,
            ) -> impl Future<Output = Result<(), $error>> + Send {
                self.count += 1;
                ready(Ok(()))
            }
        }

        impl<C> Handle<Ping, C> for $grain {
            fn handle(
                &mut self,
                Ping(n): Ping,
                _: &mut C,
            ) -> impl Future<Output = Result<u64, $error>> + Send {
                self.count += 1;
                ready(Ok(n))
            }
        }

        impl<C: Send> Handle<Pause, C> for $grain {
            async fn handle(&mut self, Pause(wait): Pause, _: &mut C) -> Result<u64, $error> {
                tokio::time::sleep(wait).await;
                self.count += 1;
                Ok(self.count)
            }
        }

        impl<C> Query<Read, C> for $grain {
            fn query(
                &self,
                _: Read,
                _: &mut C,
            ) -> impl Future<Output = Result<u64, $error>> + Send {
                ready(Ok(self.count))
            }
        }

        impl<C: Send> Query<Hold, C> for $grain {
            async fn query(&self, Hold(wait): Hold, _: &mut C) -> Result<u64, $error> {
                tokio::time::sleep(wait).await;
                Ok(self.count)
            }
        }
    };
}

counter_turns!(Counter, NoReply);
counter_turns!(Fixed, Infallible);

impl Outcome<Ping> for Ponged {
    type Context = u64;
}

impl From<(u64, Result<u64, CallError>)> for Ponged {
    fn from((n, ponged): (u64, Result<u64, CallError>)) -> Self {
        Self { n, ponged }
    }
}

impl<C> Handle<Ponged, C> for Fixed {
    fn handle(
        &mut self,
        Ponged { n, ponged }: Ponged,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.count += u64::from(ponged == Ok(n));
        ready(Ok(()))
    }
}

#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub struct Tally {
    bumps: u64,
    activations: u64,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C> Handle<Bump, C> for Tally {
    fn handle(
        &mut self,
        _: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<(u64, u64), NoReply>> + Send {
        self.bumps += 1;
        ready(Ok((self.bumps, self.activations)))
    }
}

impl<C> Handle<Activated, C> for Tally {
    fn handle(
        &mut self,
        _: Activated,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.activations += 1;
        ready(Ok(()))
    }
}

#[derive(Debug, Default, Dispatch)]
pub struct Reader;

impl Grain for Reader {
    type Interface = WorkerApi;
    type Error = Infallible;
}

impl Stateless for Reader {}

impl<C> Query<Read, C> for Reader {
    fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<u64, Infallible>> + Send {
        ready(Ok(7))
    }
}

#[derive(Debug, Default, Dispatch)]
pub struct Driver;

impl Grain for Driver {
    type Interface = DriverApi;
    type Error = NoReply;
}

impl Stateless for Driver {}

pub type DriverCx = Cx<Node, DriverApi>;

macro_rules! drive_through {
    ($cx:expr, $api:ty, $drive:expr) => {{
        let cx: &mut DriverCx = $cx;
        let Drive {
            ops,
            depth,
            one_way,
            ..
        } = $drive;
        let id = GrainId::<$api>::new(0);
        let mut done = 0;
        if one_way {
            for _ in 0..ops {
                Messenger::<$api, Poke>::send(cx, &id, Poke)
                    .await
                    .map_err(|_| NoReply)?;
                done += 1;
            }
            let sentinel = Caller::<$api, Ping>::call(cx, &id, Ping(u64::MAX))
                .await
                .map_err(|_| NoReply)?;
            if sentinel.await? != u64::MAX {
                return Err(NoReply);
            }
        } else {
            while done < ops {
                let burst = depth.min(ops - done);
                let mut pending = Vec::new();
                for n in done..done + burst {
                    let call = Caller::<$api, Ping>::call(cx, &id, Ping(n))
                        .await
                        .map_err(|_| NoReply)?;
                    pending.push((n, call));
                }
                for (n, call) in pending {
                    if call.await? != n {
                        return Err(NoReply);
                    }
                    done += 1;
                }
            }
        }
        Ok::<u64, NoReply>(done)
    }};
}

impl Query<Drive, DriverCx> for Driver {
    async fn query(&self, drive: Drive, cx: &mut DriverCx) -> Result<u64, NoReply> {
        match drive.target {
            Target::Stored => drive_through!(cx, CounterApi, drive),
            Target::Pinned => drive_through!(cx, PinnedApi, drive),
        }
    }
}

pub struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Stored<Counter, Self>,
    tallies: Stored<Tally, Self>,
    fixed: Host<PinnedApi, Self>,
    readers: Host<WorkerApi, Self>,
    drivers: Host<DriverApi, Self>,
    reminders: ReminderHosts<PinnedApi, Self>,
    clock: Host<ClockApi<Shared>, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored CounterApi = Counter => counters,
    stored TallyApi as Tally => tallies,
    PinnedApi => fixed,
    WorkerApi => readers,
    DriverApi => drivers,
    SetReminderApi<PinnedApi> => reminders,
    ClockApi<Shared> => clock,
});
teatro_silo::tasks!(Node {
    virtual Counter,
    virtual Tally,
    pinned Fixed,
    stateless Reader,
    stateless Driver,
});

#[must_use]
pub fn multi_thread(workers: usize) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .unwrap()
}

#[must_use]
pub fn current_thread() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[must_use]
pub fn key(n: usize) -> u32 {
    u32::try_from(n).unwrap()
}

pub struct Rig {
    pub runtime: Runtime,
    pub client: Client<Node>,
}

impl Rig {
    pub fn start(config: &BenchConfig, tally_idle: Option<Duration>) -> Self {
        Self::start_on(multi_thread(config.workers.get()), config, tally_idle)
    }

    pub fn start_on(runtime: Runtime, config: &BenchConfig, tally_idle: Option<Duration>) -> Self {
        let binding = Tokio::new(runtime.handle().clone());
        let pinned_keys = key(config.grains.iter().copied().max().unwrap_or(1).max(1));
        let mut boot = Boot::new();
        let tallies = StoredConfig::builder()
            .grains(HostConfig::builder().idle(tally_idle).build())
            .build();
        let node: &'static Node = Box::leak(Box::new(Node {
            binding,
            config: SiloConfig::default(),
            spawner: shared::spawner(&mut boot, HostConfig::default()),
            counters: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
            tallies: shared::host_stored(&mut boot, tallies, MemoryStores),
            fixed: shared::pin(
                &mut boot,
                HostConfig::default(),
                (0..pinned_keys).map(|key| (key, Fixed::default())),
            ),
            readers: shared::host_stateless::<Reader, _>(&mut boot, HostConfig::default()),
            drivers: shared::host_stateless::<Driver, _>(&mut boot, HostConfig::default()),
            reminders: shared::host_reminders(&mut boot, RemindersConfig::default(), MemoryStores),
            clock: shared::clock(&mut boot, ClockConfig::default()),
        }));
        assert!(boot.start(node).is_ok(), "the binding refused a grain");
        Self {
            runtime,
            client: Client::new(node),
        }
    }

    pub fn inside<F>(&self, future: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.runtime.block_on(self.runtime.spawn(future)).unwrap()
    }
}

macro_rules! verbs {
    ($module:ident, $api:ty) => {
        pub struct $module;

        impl $module {
            pub async fn ping(client: Client<Node>, key: u32, n: u64) {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Ping(n))
                    .await
                    .unwrap();
                assert_eq!(asked.reply().await, Ok(n));
            }

            pub async fn poke(client: Client<Node>, key: u32) {
                client.post(&GrainId::<$api>::new(key), Poke).await.unwrap();
            }

            pub async fn read(client: Client<Node>, key: u32) -> u64 {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Read)
                    .await
                    .unwrap();
                asked.reply().await.unwrap()
            }

            pub async fn hold(client: Client<Node>, key: u32, wait: Duration) {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Hold(wait))
                    .await
                    .unwrap();
                assert!(asked.reply().await.is_ok());
            }

            pub async fn pause(client: Client<Node>, key: u32, wait: Duration) {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Pause(wait))
                    .await
                    .unwrap();
                assert!(asked.reply().await.is_ok());
            }

            pub async fn read_all(client: Client<Node>, key: u32, count: usize) {
                let mut asking = Vec::with_capacity(count);
                for _ in 0..count {
                    let asked = client
                        .request(&GrainId::<$api>::new(key), Read)
                        .await
                        .unwrap();
                    asking.push(asked);
                }
                for asked in asking {
                    assert!(asked.reply().await.is_ok());
                }
            }

            pub async fn ping_all(client: Client<Node>, key: u32, count: usize, from: u64) {
                let mut asking = Vec::with_capacity(count);
                for n in from..from + u64::try_from(count).unwrap() {
                    let asked = client
                        .request(&GrainId::<$api>::new(key), Ping(n))
                        .await
                        .unwrap();
                    asking.push((n, asked));
                }
                for (n, asked) in asking {
                    assert_eq!(asked.reply().await, Ok(n));
                }
            }
        }
    };
}

verbs!(ViaStored, CounterApi);
verbs!(ViaPinned, PinnedApi);
