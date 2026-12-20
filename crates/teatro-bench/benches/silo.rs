//! Delivery to a local grain and topic fan-out, on the multi-threaded tokio
//! binding, the thread-pool binding and the single-threaded tokio binding.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]
#![expect(
    clippy::too_many_lines,
    reason = "the grains and silo of each binding are generated in one function"
)]

use core::future::Future;

use criterion::Criterion;
use teatro_bench::BenchConfig;
use teatro_bench::adapters::AsyncChannel;
use teatro_bench::adapters::Emulated;
use teatro_bench::adapters::Loole;
use teatro_bench::adapters::Rechanneled;

macro_rules! flavour {
    (
        $module:ident,
        $name:literal,
        $binding:ty,
        $env:ty,
        $task:ty,
        $flavor:ident,
        $handle:ident,
        $subscriptions:ident,
        $request:ident,
        $post:ident,
        $start:path,
        $drive:path,
        { $($routes:tt)* } $(,)?
    ) => {
        fn $module(criterion: &mut Criterion, config: &BenchConfig) {
            use core::future::Future;
            use core::future::ready;
            use std::time::Instant;

            use criterion::Throughput;
            use futures_util::future::join_all;
            use teatro::Activation as _;
            use teatro::GrainId;
            use teatro::NoReply;
            use teatro::system::$subscriptions;
            use teatro::system::Publish;
            use teatro::Anywhere;
            use teatro::Dispatch;
            use teatro::Grain;
            use teatro::LocalDispatch;
            use teatro::system::Delivery;
            use teatro::system::Topic;
            use teatro::system::SpawnApi;
            use teatro::system::SubscribersApi;
            use teatro::system::TopicApi;
            use teatro_silo::Boot;
            use teatro_silo::Capacity;
            use teatro_silo::Channels as _;
            use teatro_silo::Client;
            use teatro_silo::Host;
            use teatro_silo::HostConfig;
            use teatro_silo::Silo;
            use teatro_silo::SiloConfig;
            use teatro_silo::Standalone;
            use teatro_silo::Stored;
            use teatro_silo::StoredConfig;
            use teatro_silo::Subscribers;
            use teatro_silo::TopicConfig;
            use teatro_silo::TopicHosts;
            use teatro_silo::$flavor;
            use teatro_tokio::MemoryStore;
            use teatro_tokio::StdChannels;
            use teatro::$handle;


            enum Chatter {}

            impl Topic for Chatter {
                const NAMESPACE: &'static str = "bench.chatter";
                type Key = u32;
                type Item = u32;
            }

            #[teatro::interface(
                name = "bench.listener",
                version = 1,
                key = u32,
                placement = Anywhere,
                derive(Debug, Clone, PartialEq, Eq),
                mailbox(derive(Debug)),
            )]
            trait ListenerApi {
                fn listen(stream: u32) -> bool;
                #[callback]
                fn heard(context: u32, item: u32);
            }

            impl From<(u32, u32)> for Heard {
                fn from((context, item): (u32, u32)) -> Self {
                    Self { context, item }
                }
            }

            impl Delivery<Chatter> for Heard {
                type Context = u32;
            }

            #[derive(Debug, Default, Clone, Dispatch, LocalDispatch)]
            struct Listener;

            impl Grain for Listener {
                type Interface = ListenerApi;
                type Error = NoReply;
            }

            impl teatro::Virtual for Listener {}

            #[teatro::interface(
                name = "bench.echo",
                version = 1,
                key = u32,
                placement = Anywhere,
                derive(Debug, Clone, Copy, PartialEq, Eq),
                mailbox(derive(Debug)),
            )]
            trait EchoApi {
                fn poke();
                fn ping(n: u64) -> u64;
            }

            #[derive(Debug, Default, Clone, Dispatch, LocalDispatch)]
            struct Echo;

            impl Grain for Echo {
                type Interface = EchoApi;
                type Error = NoReply;
            }

            impl teatro::Virtual for Echo {}


            type Sink = <StdChannels as teatro_silo::Channels>::Sender<()>;
            type ListenerCx = teatro_silo::Cx<Node, ListenerApi>;

            impl $handle<Listen, ListenerCx> for Listener {
                async fn handle(
                    &mut self,
                    Listen { stream }: Listen,
                    cx: &mut ListenerCx,
                ) -> Result<bool, NoReply> {
                    let me = cx.id().clone();
                    let context = me.key() * 10;
                    let subscribed = $subscriptions::<Chatter, ListenerApi, Heard>::subscribe(
                        cx, &stream, &me, context,
                    )
                    .await;
                    Ok(subscribed.is_ok())
                }
            }

            impl $handle<Heard, ListenerCx> for Listener {
                fn handle(
                    &mut self,
                    _: Heard,
                    cx: &mut ListenerCx,
                ) -> impl Future<Output = Result<(), NoReply>> {
                    let _receiver_gone = StdChannels::try_send(&cx.silo().sink, ());
                    ready(Ok(()))
                }
            }

            impl<C> $handle<Poke, C> for Echo {
                fn handle(&mut self, _: Poke, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
                    ready(Ok(()))
                }
            }

            impl<C> $handle<Ping, C> for Echo {
                fn handle(
                    &mut self,
                    Ping { n }: Ping,
                    _: &mut C,
                ) -> impl Future<Output = Result<u64, NoReply>> {
                    ready(Ok(n))
                }
            }

            struct Node {
                binding: $binding,
                config: SiloConfig,
                sink: Sink,
                spawner: Host<SpawnApi<$task>, Self>,
                echoes: Stored<Echo, Self>,
                listeners: Stored<Listener, Self>,
                chatter: TopicHosts<Chatter, Self>,
                listening: Stored<Subscribers<Chatter, ListenerApi, Heard>, Self>,
            }

            impl Silo for Node {
                type Binding = $binding;
                type Cluster = Standalone;

                fn binding(&self) -> &$binding {
                    &self.binding
                }

                fn config(&self) -> &SiloConfig {
                    &self.config
                }
            }

            teatro_silo::routes!(Node {
                SpawnApi<$task> => spawner,
                stored EchoApi = Echo => echoes,
                stored ListenerApi = Listener => listeners,
                $($routes)*
            });

            fn start_node(binding: $binding, sink: Sink) -> &'static Node {
                let mut boot = Boot::new();
                let (chatter, listening) =
                    $flavor::topic_for::<Chatter, ListenerApi, Heard, Node, _, _>(
                        &mut boot,
                        TopicConfig::default(),
                        StoredConfig::default(),
                        MemoryStore::default(),
                        MemoryStore::default(),
                    );
                let node: &'static Node = Box::leak(Box::new(Node {
                    binding,
                    config: SiloConfig::default(),
                    sink,
                    spawner: $flavor::spawner(&mut boot, HostConfig::default()),
                    echoes: $flavor::host_stored(&mut boot, StoredConfig::default(), MemoryStore::default()),
                    listeners: $flavor::host_stored(
                        &mut boot,
                        StoredConfig::default(),
                        MemoryStore::default(),
                    ),
                    chatter,
                    listening,
                }));
                assert!(boot.start(node).is_ok(), "the binding refused a grain");
                node
            }

            async fn ping(client: Client<Node>, key: u32, n: u64) {
                let asked = client
                    .$request(&GrainId::<EchoApi>::new(key), Ping { n })
                    .await
                    .unwrap();
                assert_eq!(asked.reply().await, Ok(n));
            }

            async fn listen(client: Client<Node>, key: u32, stream: u32) {
                let asked = client
                    .$request(&GrainId::<ListenerApi>::new(key), Listen { stream })
                    .await
                    .unwrap();
                assert_eq!(asked.reply().await, Ok(true));
            }

            async fn publish(client: Client<Node>, stream: u32, item: u32) {
                let asked = client
                    .$request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
                    .await
                    .unwrap();
                assert_eq!(asked.reply().await, Ok(()));
            }

            async fn heard(receiver: &mut <StdChannels as teatro_silo::Channels>::Receiver<()>, n: usize) {
                for _ in 0..n {
                    let received = core::future::poll_fn(|cx| StdChannels::poll_recv(receiver, cx)).await;
                    assert_eq!(received, Some(()));
                }
            }

            fn delivery(criterion: &mut Criterion, config: &BenchConfig, binding: &$binding, env: &$env) {
                let (sink, receiver) = StdChannels::channel::<()>(Capacity::Unbounded);
                let node = start_node(binding.clone(), sink);
                let client = Client::new(node);

                let mut delivery = criterion.benchmark_group(concat!("delivery/", $name));
                delivery.measurement_time(config.measurement_time);
                delivery.throughput(Throughput::Elements(1));
                $drive(env, binding, ping(client, 0, 0));
                delivery.bench_function("round_trip", |bencher| {
                    bencher.iter_custom(|iters| {
                        $drive(env, binding, async {
                            let started = Instant::now();
                            for i in 0..iters {
                                ping(client, 0, i).await;
                            }
                            started.elapsed()
                        })
                    });
                });
                delivery.bench_function("one_way", |bencher| {
                    bencher.iter_custom(|iters| {
                        $drive(env, binding, async {
                            let id = GrainId::<EchoApi>::new(0);
                            let started = Instant::now();
                            for _ in 0..iters {
                                client.$post(&id, Poke {}).await.unwrap();
                            }
                            ping(client, 0, 0).await;
                            started.elapsed()
                        })
                    });
                });
                let in_flight = config.in_flight.get();
                delivery.throughput(Throughput::Elements(u64::try_from(in_flight).unwrap()));
                delivery.bench_function(format!("round_trip/{in_flight}_in_flight"), |bencher| {
                    bencher.iter_custom(|iters| {
                        $drive(env, binding, async {
                            let started = Instant::now();
                            for i in 0..iters {
                                let keys = 0..u32::try_from(in_flight).unwrap();
                                join_all(keys.map(|key| ping(client, key, i))).await;
                            }
                            started.elapsed()
                        })
                    });
                });
                delivery.finish();
                drop(receiver);
            }

            fn fanout(criterion: &mut Criterion, config: &BenchConfig, binding: &$binding, env: &$env) {
                let mut fanout = criterion.benchmark_group(concat!("fanout/", $name));
                fanout.measurement_time(config.measurement_time);
                for &subscribers in &config.subscribers {
                    let (sink, mut receiver) = StdChannels::channel::<()>(Capacity::Unbounded);
                    let node = start_node(binding.clone(), sink);
                    let client = Client::new(node);
                    $drive(env, binding, async {
                        for key in 0..u32::try_from(subscribers).unwrap() {
                            listen(client, key, 1).await;
                        }
                        publish(client, 1, 0).await;
                        heard(&mut receiver, subscribers).await;
                    });
                    fanout.throughput(Throughput::Elements(u64::try_from(subscribers).unwrap()));
                    fanout.bench_function(format!("{subscribers}_subscribers"), |bencher| {
                        bencher.iter_custom(|iters| {
                            $drive(env, binding, async {
                                let started = Instant::now();
                                for i in 0..iters {
                                    publish(client, 1, u32::try_from(i & 0xffff).unwrap()).await;
                                    heard(&mut receiver, subscribers).await;
                                }
                                started.elapsed()
                            })
                        });
                    });
                }
                fanout.finish();
            }

            let (binding, env) = $start(config);
            delivery(criterion, config, &binding, &env);
            fanout(criterion, config, &binding, &env);
        }
    };
}

fn start_tokio(config: &BenchConfig) -> (teatro_tokio::Tokio, tokio::runtime::Runtime) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.workers.get())
        .enable_all()
        .build()
        .unwrap();
    (teatro_tokio::Tokio::new(runtime.handle().clone()), runtime)
}

fn drive_tokio<F: Future>(
    runtime: &tokio::runtime::Runtime,
    _: &teatro_tokio::Tokio,
    future: F,
) -> F::Output {
    runtime.block_on(future)
}

fn start_local(_: &BenchConfig) -> (teatro_tokio::TokioLocal, tokio::runtime::Runtime) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    (
        teatro_tokio::TokioLocal::new(runtime.handle().clone()),
        runtime,
    )
}

fn drive_local<F: Future>(
    runtime: &tokio::runtime::Runtime,
    binding: &teatro_tokio::TokioLocal,
    future: F,
) -> F::Output {
    runtime.block_on(binding.clone().run_until(future))
}

type TokioAsyncChannel = Rechanneled<teatro_tokio::Tokio, Emulated<AsyncChannel>>;
type TokioLoole = Rechanneled<teatro_tokio::Tokio, Emulated<Loole>>;
type LocalAsyncChannel = Rechanneled<teatro_tokio::TokioLocal, Emulated<AsyncChannel>>;
type LocalLoole = Rechanneled<teatro_tokio::TokioLocal, Emulated<Loole>>;

fn start_tokio_with<C: teatro_silo::Channels>(
    config: &BenchConfig,
) -> (Rechanneled<teatro_tokio::Tokio, C>, tokio::runtime::Runtime) {
    let (binding, runtime) = start_tokio(config);
    (Rechanneled::new(binding), runtime)
}

fn drive_tokio_with<C, F: Future>(
    runtime: &tokio::runtime::Runtime,
    _: &Rechanneled<teatro_tokio::Tokio, C>,
    future: F,
) -> F::Output {
    runtime.block_on(future)
}

fn start_local_with<C: teatro_silo::Channels>(
    config: &BenchConfig,
) -> (
    Rechanneled<teatro_tokio::TokioLocal, C>,
    tokio::runtime::Runtime,
) {
    let (binding, runtime) = start_local(config);
    (Rechanneled::new(binding), runtime)
}

fn drive_local_with<C, F: Future>(
    runtime: &tokio::runtime::Runtime,
    binding: &Rechanneled<teatro_tokio::TokioLocal, C>,
    future: F,
) -> F::Output {
    runtime.block_on(binding.inner().clone().run_until(future))
}

fn start_threads(config: &BenchConfig) -> (teatro_std::Threads, futures_executor::ThreadPool) {
    let pool = futures_executor::ThreadPool::builder()
        .pool_size(config.workers.get())
        .create()
        .unwrap();
    (teatro_std::Threads::new(pool.clone()), pool)
}

fn drive_threads<F: Future>(
    _: &futures_executor::ThreadPool,
    _: &teatro_std::Threads,
    future: F,
) -> F::Output {
    teatro_std::block_on(future)
}

flavour!(
    tokio_multi_thread,
    "tokio_multi_thread",
    teatro_tokio::Tokio,
    tokio::runtime::Runtime,
    teatro_silo::SendTask,
    shared,
    Handle,
    Subscriptions,
    request,
    post,
    start_tokio,
    drive_tokio,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

flavour!(
    std_threads,
    "std_threads",
    teatro_std::Threads,
    futures_executor::ThreadPool,
    teatro_silo::SendTask,
    shared,
    Handle,
    Subscriptions,
    request,
    post,
    start_threads,
    drive_threads,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

flavour!(
    tokio_current_thread,
    "tokio_current_thread",
    teatro_tokio::TokioLocal,
    tokio::runtime::Runtime,
    teatro_silo::LocalTask,
    local,
    LocalHandle,
    LocalSubscriptions,
    request_local,
    post_local,
    start_local,
    drive_local,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

flavour!(
    tokio_multi_thread_async_channel,
    "tokio_multi_thread_async_channel_emulated_reserve",
    TokioAsyncChannel,
    tokio::runtime::Runtime,
    teatro_silo::SendTask,
    shared,
    Handle,
    Subscriptions,
    request,
    post,
    start_tokio_with::<Emulated<AsyncChannel>>,
    drive_tokio_with,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

flavour!(
    tokio_multi_thread_loole,
    "tokio_multi_thread_loole_emulated_reserve",
    TokioLoole,
    tokio::runtime::Runtime,
    teatro_silo::SendTask,
    shared,
    Handle,
    Subscriptions,
    request,
    post,
    start_tokio_with::<Emulated<Loole>>,
    drive_tokio_with,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

flavour!(
    tokio_current_thread_async_channel,
    "tokio_current_thread_async_channel_emulated_reserve",
    LocalAsyncChannel,
    tokio::runtime::Runtime,
    teatro_silo::LocalTask,
    local,
    LocalHandle,
    LocalSubscriptions,
    request_local,
    post_local,
    start_local_with::<Emulated<AsyncChannel>>,
    drive_local_with,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

flavour!(
    tokio_current_thread_loole,
    "tokio_current_thread_loole_emulated_reserve",
    LocalLoole,
    tokio::runtime::Runtime,
    teatro_silo::LocalTask,
    local,
    LocalHandle,
    LocalSubscriptions,
    request_local,
    post_local,
    start_local_with::<Emulated<Loole>>,
    drive_local_with,
    {
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
);

fn main() {
    let config = BenchConfig::default();
    let mut criterion = Criterion::default().configure_from_args();
    tokio_multi_thread(&mut criterion, &config);
    std_threads(&mut criterion, &config);
    tokio_current_thread(&mut criterion, &config);
    tokio_multi_thread_async_channel(&mut criterion, &config);
    tokio_multi_thread_loole(&mut criterion, &config);
    tokio_current_thread_async_channel(&mut criterion, &config);
    tokio_current_thread_loole(&mut criterion, &config);
    criterion.final_summary();
}
