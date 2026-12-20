//! What a silo does for local grains on the multi-threaded tokio binding:
//! delivery from outside the runtime, from a task in it and from another
//! grain, contention, read turns against write turns, activation, and the
//! spawner grain.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;
use std::time::Instant;

use criterion::BenchmarkGroup;
use criterion::Criterion;
use criterion::Throughput;
use criterion::measurement::WallTime;
use futures_util::future::join_all;
use teatro::Activated;
use teatro::Anywhere;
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
use teatro::Pinned;
use teatro::Query;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro_bench::BenchConfig;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStores;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;
use tokio::runtime::Runtime;

const BINDING: &str = "tokio_multi_thread";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.poke", reply = ())]
struct Poke;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.ping", reply = u64)]
struct Ping(u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.bump", reply = (u64, u64))]
struct Bump;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.read", reply = u64)]
struct Read;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.hold", reply = u64)]
struct Hold(Duration);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.pause", reply = u64)]
struct Pause(Duration);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    Stored,
    Pinned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "bench.drive", reply = u64)]
struct Drive {
    target: Target,
    ops: u64,
    depth: u64,
    one_way: bool,
}

#[teatro::interface(
    name = "bench.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
trait CounterApi {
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
    mailbox(derive(Debug)),
)]
trait PinnedApi {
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
    name = "bench.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
trait TallyApi {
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
trait WorkerApi {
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
trait DriverApi {
    #[accepts]
    #[query]
    fn drive(_: Drive);
}

#[derive(Debug, Default, Clone, Dispatch)]
struct Counter {
    count: u64,
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl Virtual for Counter {}

#[derive(Debug, Default, Dispatch)]
struct Fixed {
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

#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(LifecycleApi)]
struct Tally {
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
struct Reader;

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
struct Driver;

impl Grain for Driver {
    type Interface = DriverApi;
    type Error = NoReply;
}

impl Stateless for Driver {}

type DriverCx = Cx<Node, DriverApi>;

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

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Stored<Counter, Self>,
    tallies: Stored<Tally, Self, <Tally as Interfaces>::Mailbox>,
    fixed: Host<PinnedApi, Self>,
    readers: Host<WorkerApi, Self>,
    drivers: Host<DriverApi, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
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
});

struct Rig {
    runtime: Runtime,
    client: Client<Node>,
}

impl Rig {
    fn start(config: &BenchConfig, tally_idle: Option<Duration>) -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.workers.get())
            .enable_all()
            .build()
            .unwrap();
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
        }));
        assert!(boot.start(node).is_ok(), "the binding refused a grain");
        Self {
            runtime,
            client: Client::new(node),
        }
    }

    fn inside<F>(&self, future: F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.runtime.block_on(self.runtime.spawn(future)).unwrap()
    }
}

macro_rules! verbs {
    ($module:ident, $api:ty) => {
        struct $module;

        impl $module {
            async fn ping(client: Client<Node>, key: u32, n: u64) {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Ping(n))
                    .await
                    .unwrap();
                assert_eq!(asked.reply().await, Ok(n));
            }

            async fn poke(client: Client<Node>, key: u32) {
                client.post(&GrainId::<$api>::new(key), Poke).await.unwrap();
            }

            async fn read(client: Client<Node>, key: u32) -> u64 {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Read)
                    .await
                    .unwrap();
                asked.reply().await.unwrap()
            }

            async fn hold(client: Client<Node>, key: u32, wait: Duration) {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Hold(wait))
                    .await
                    .unwrap();
                assert!(asked.reply().await.is_ok());
            }

            async fn pause(client: Client<Node>, key: u32, wait: Duration) {
                let asked = client
                    .request(&GrainId::<$api>::new(key), Pause(wait))
                    .await
                    .unwrap();
                assert!(asked.reply().await.is_ok());
            }

            async fn read_all(client: Client<Node>, key: u32, count: usize) {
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

            async fn ping_all(client: Client<Node>, key: u32, count: usize, from: u64) {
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

fn key(n: usize) -> u32 {
    u32::try_from(n).unwrap()
}

fn elements(group: &mut BenchmarkGroup<'_, WallTime>, n: usize) {
    group.throughput(Throughput::Elements(u64::try_from(n).unwrap()));
}

macro_rules! kind_benches {
    ($group:expr, $rig:expr, $name:literal, $module:ident, $target:expr) => {{
        let rig: &Rig = $rig;
        let client = rig.client;
        let group: &mut BenchmarkGroup<'_, WallTime> = $group;
        rig.inside(async move { $module::ping(client, 0, 0).await });
        group.bench_function(concat!($name, "/request_reply/outside"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.runtime.block_on(async {
                    let started = Instant::now();
                    for n in 0..iters {
                        $module::ping(client, 0, n).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/request_reply/inside_client"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let started = Instant::now();
                    for n in 0..iters {
                        $module::ping(client, 0, n).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/request_reply/grain_to_grain"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let drive = Drive {
                        target: $target,
                        ops: iters,
                        depth: 1,
                        one_way: false,
                    };
                    let started = Instant::now();
                    let asked = client
                        .request(&GrainId::<DriverApi>::new(0), drive)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(iters));
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/query/outside"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.runtime.block_on(async {
                    let expected = $module::read(client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        assert_eq!($module::read(client, 0).await, expected);
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/query/inside_client"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let expected = $module::read(client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        assert_eq!($module::read(client, 0).await, expected);
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/one_way/outside"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.runtime.block_on(async {
                    let before = $module::read(client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        $module::poke(client, 0).await;
                    }
                    $module::ping(client, 0, 0).await;
                    let elapsed = started.elapsed();
                    assert_eq!($module::read(client, 0).await, before + iters + 1);
                    elapsed
                })
            });
        });
        group.bench_function(concat!($name, "/one_way/inside_client"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let before = $module::read(client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        $module::poke(client, 0).await;
                    }
                    $module::ping(client, 0, 0).await;
                    let elapsed = started.elapsed();
                    assert_eq!($module::read(client, 0).await, before + iters + 1);
                    elapsed
                })
            });
        });
        group.bench_function(concat!($name, "/one_way/grain_to_grain"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let before = $module::read(client, 0).await;
                    let drive = Drive {
                        target: $target,
                        ops: iters,
                        depth: 1,
                        one_way: true,
                    };
                    let started = Instant::now();
                    let asked = client
                        .request(&GrainId::<DriverApi>::new(0), drive)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(iters));
                    let elapsed = started.elapsed();
                    assert_eq!($module::read(client, 0).await, before + iters + 1);
                    elapsed
                })
            });
        });
    }};
}

fn local_delivery(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let client = rig.client;
    let mut group = criterion.benchmark_group(format!("local/{BINDING}"));
    group.throughput(Throughput::Elements(1));
    kind_benches!(
        &mut group,
        &rig,
        "virtual_stored",
        ViaStored,
        Target::Stored
    );
    kind_benches!(&mut group, &rig, "pinned", ViaPinned, Target::Pinned);
    group.bench_function("stateless/request_reply/outside", |bencher| {
        bencher.iter_custom(|iters| {
            rig.runtime.block_on(async {
                let started = Instant::now();
                for _ in 0..iters {
                    let asked = client
                        .request(&GrainId::<WorkerApi>::new(0), Read)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(7));
                }
                started.elapsed()
            })
        });
    });
    group.bench_function("stateless/request_reply/inside_client", |bencher| {
        bencher.iter_custom(|iters| {
            rig.inside(async move {
                let started = Instant::now();
                for _ in 0..iters {
                    let asked = client
                        .request(&GrainId::<WorkerApi>::new(0), Read)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(7));
                }
                started.elapsed()
            })
        });
    });
    group.finish();
}

macro_rules! contention_benches {
    ($group:expr, $rig:expr, $config:expr, $name:literal, $module:ident) => {{
        let rig: &Rig = $rig;
        let config: &BenchConfig = $config;
        let client = rig.client;
        let group: &mut BenchmarkGroup<'_, WallTime> = $group;
        for &senders in &config.senders {
            group.throughput(Throughput::Elements(1));
            group.bench_function(
                format!("{}/many_senders_one_grain/{senders}_senders", $name),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        rig.inside(async move {
                            let senders = u64::try_from(senders).unwrap();
                            let started = Instant::now();
                            let tasks = (0..senders).map(|sender| {
                                let share = iters / senders + u64::from(sender < iters % senders);
                                tokio::spawn(async move {
                                    for n in 0..share {
                                        $module::ping(client, 0, n).await;
                                    }
                                })
                            });
                            for task in tasks.collect::<Vec<_>>() {
                                task.await.unwrap();
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
        for &grains in &config.grains {
            group.throughput(Throughput::Elements(1));
            let window = config.in_flight.get();
            rig.inside(async move {
                join_all((0..grains).map(|grain| $module::ping(client, key(grain), 0))).await
            });
            group.bench_function(
                format!("{}/one_sender_many_grains/{grains}_grains", $name),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        rig.inside(async move {
                            let started = Instant::now();
                            let mut sent = 0;
                            while sent < iters {
                                let burst = u64::try_from(window).unwrap().min(iters - sent);
                                join_all((sent..sent + burst).map(|n| {
                                    $module::ping(
                                        client,
                                        key(usize::try_from(n).unwrap() % grains),
                                        n,
                                    )
                                }))
                                .await;
                                sent += burst;
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
        for &depth in &config.pipeline {
            group.throughput(Throughput::Elements(u64::try_from(depth).unwrap()));
            group.bench_function(
                format!("{}/pipeline_one_grain/{depth}_in_flight", $name),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        rig.inside(async move {
                            let started = Instant::now();
                            for round in 0..iters {
                                $module::ping_all(client, 0, depth, round).await;
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
    }};
}

fn contention(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let mut group = criterion.benchmark_group(format!("contention/{BINDING}"));
    contention_benches!(&mut group, &rig, config, "virtual_stored", ViaStored);
    contention_benches!(&mut group, &rig, config, "pinned", ViaPinned);
    group.finish();
}

macro_rules! turn_benches {
    ($group:expr, $rig:expr, $config:expr, $name:literal, $module:ident) => {{
        let rig: &Rig = $rig;
        let config: &BenchConfig = $config;
        let client = rig.client;
        let group: &mut BenchmarkGroup<'_, WallTime> = $group;
        let turns = config.turns_in_flight.get();
        let wait = config.turn_wait;
        elements(group, turns);
        rig.inside(async move { $module::ping(client, 0, 0).await });
        group.bench_function(concat!($name, "/cheap/read"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let started = Instant::now();
                    for _ in 0..iters {
                        $module::read_all(client, 0, turns).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/cheap/write"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let started = Instant::now();
                    for round in 0..iters {
                        $module::ping_all(client, 0, turns, round).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/wait/read"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let started = Instant::now();
                    for _ in 0..iters {
                        join_all((0..turns).map(|_| $module::hold(client, 0, wait))).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/wait/write"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(async move {
                    let started = Instant::now();
                    for _ in 0..iters {
                        join_all((0..turns).map(|_| $module::pause(client, 0, wait))).await;
                    }
                    started.elapsed()
                })
            });
        });
    }};
}

fn turns(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let mut group = criterion.benchmark_group(format!("turns/{BINDING}"));
    group.sample_size(config.slow_sample_size);
    turn_benches!(&mut group, &rig, config, "virtual_stored", ViaStored);
    turn_benches!(&mut group, &rig, config, "pinned", ViaPinned);
    group.finish();
}

async fn bump_all(client: Client<Node>, keys: core::ops::Range<u32>, round: u64) {
    let mut asking = Vec::new();
    for key in keys {
        let asked = client
            .request(&GrainId::<TallyApi>::new(key), Bump)
            .await
            .unwrap();
        asking.push(asked);
    }
    for asked in asking {
        let (bumps, activations) = asked.reply().await.unwrap();
        assert_eq!(bumps, round, "a grain lost state");
        assert!(activations >= 1);
    }
}

async fn bump_each(
    client: Client<Node>,
    keys: core::ops::Range<u32>,
    round: u64,
    activations: Option<u64>,
) {
    for key in keys {
        let asked = client
            .request(&GrainId::<TallyApi>::new(key), Bump)
            .await
            .unwrap();
        let (bumps, activated) = asked.reply().await.unwrap();
        assert_eq!(bumps, round, "a grain lost state");
        if let Some(expected) = activations {
            assert_eq!(activated, expected, "a grain was not activated as expected");
        }
    }
}

fn activation(criterion: &mut Criterion, config: &BenchConfig) {
    let batch = config.activations.get();
    let batch_keys = key(batch);
    let idle = config.idle;
    let retire_wait = config.retire_wait;
    let mut group = criterion.benchmark_group(format!("activation/{BINDING}"));
    group.sample_size(config.slow_sample_size);
    elements(&mut group, batch);

    let warm = Rig::start(config, None);
    let client = warm.client;
    warm.inside(async move { bump_all(client, 0..batch_keys, 1).await });
    let mut round = 1;
    group.bench_function(format!("warm/{batch}_grains"), |bencher| {
        bencher.iter_custom(|iters| {
            let rounds = round..round + iters;
            round += iters;
            warm.inside(async move {
                let started = Instant::now();
                for round in rounds {
                    bump_each(client, 0..batch_keys, round + 1, Some(1)).await;
                }
                started.elapsed()
            })
        });
    });

    let fresh = Rig::start(config, Some(idle));
    let client = fresh.client;
    let mut next = 0;
    group.bench_function(format!("cold_new/{batch}_grains"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                let keys = next..next + batch_keys;
                next += batch_keys;
                elapsed += fresh.inside(async move {
                    let started = Instant::now();
                    bump_each(client, keys, 1, Some(1)).await;
                    started.elapsed()
                });
            }
            elapsed
        });
    });

    let reloading = Rig::start(config, Some(idle));
    let client = reloading.client;
    reloading.inside(async move { bump_all(client, 0..batch_keys, 1).await });
    let sentinel = batch_keys;
    reloading.inside(async move { bump_each(client, sentinel..sentinel + 1, 1, Some(1)).await });
    let (mut round, mut probes, mut probed_activations) = (1, 1, 1);
    group.bench_function(format!("cold_reload/{batch}_grains"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                loop {
                    std::thread::sleep(retire_wait);
                    probes += 1;
                    let expected = probes;
                    let activations = reloading.inside(async move {
                        let asked = client
                            .request(&GrainId::<TallyApi>::new(sentinel), Bump)
                            .await
                            .unwrap();
                        let (bumps, activations) = asked.reply().await.unwrap();
                        assert_eq!(bumps, expected, "the sentinel lost state");
                        activations
                    });
                    let retired = activations == probed_activations + 1;
                    probed_activations = activations;
                    if retired {
                        break;
                    }
                }
                round += 1;
                let expected = round;
                elapsed += reloading.inside(async move {
                    let started = Instant::now();
                    bump_each(client, 0..batch_keys, expected, Some(expected)).await;
                    started.elapsed()
                });
            }
            elapsed
        });
    });
    group.finish();
}

fn task(sink: <StdChannels as teatro_silo::Channels>::Sender<()>) -> SendTask {
    Box::pin(async move {
        let _receiver_gone = StdChannels::try_send(&sink, ());
    })
}

type Completions = <StdChannels as teatro_silo::Channels>::Receiver<()>;

async fn completed(receiver: &mut Completions, count: usize) {
    for _ in 0..count {
        let next = poll_fn(|cx| StdChannels::poll_recv(receiver, cx)).await;
        assert_eq!(next, Some(()));
    }
}

fn spawner(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let client = rig.client;
    let binding = Tokio::new(rig.runtime.handle().clone());
    let batch = config.spawns.get();
    let mut group = criterion.benchmark_group(format!("spawner/{BINDING}"));
    elements(&mut group, batch);
    let (sink, receiver) = StdChannels::channel::<()>(Capacity::Unbounded);
    let mut receiver = Some(receiver);
    let spawner = GrainId::<SpawnApi<SendTask>>::new(());
    group.bench_function(format!("via_grain/{batch}_tasks"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut inbox = receiver.take().unwrap();
            let sink = sink.clone();
            let spawner = spawner.clone();
            let (elapsed, inbox) = rig.inside(async move {
                let started = Instant::now();
                for _ in 0..iters {
                    for _ in 0..batch {
                        client
                            .post(&spawner, Spawn(task(sink.clone())))
                            .await
                            .unwrap();
                    }
                    completed(&mut inbox, batch).await;
                }
                (started.elapsed(), inbox)
            });
            receiver = Some(inbox);
            elapsed
        });
    });
    group.bench_function(format!("direct/{batch}_tasks"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut inbox = receiver.take().unwrap();
            let sink = sink.clone();
            let binding = binding.clone();
            let (elapsed, inbox) = rig.inside(async move {
                let started = Instant::now();
                for _ in 0..iters {
                    for _ in 0..batch {
                        drop(binding.spawn(task(sink.clone())));
                    }
                    completed(&mut inbox, batch).await;
                }
                (started.elapsed(), inbox)
            });
            receiver = Some(inbox);
            elapsed
        });
    });
    group.finish();
}

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    local_delivery(&mut criterion, &config);
    contention(&mut criterion, &config);
    turns(&mut criterion, &config);
    activation(&mut criterion, &config);
    spawner(&mut criterion, &config);
    criterion.final_summary();
}
