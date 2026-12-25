//! Delivery between two silos of one process: through channel links with
//! frames encoded by postcard, and through gRPC on loopback. Each is
//! measured against delivery to a grain on the silo that asks, so that the
//! difference is the cost of crossing a link.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use criterion::BenchmarkGroup;
use criterion::Criterion;
use criterion::Throughput;
use criterion::measurement::WallTime;
use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro::Stateless;
use teatro::Worker;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::SpawnApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_bench::BenchConfig;
use teatro_bench::links::Bump;
use teatro_bench::links::Links;
use teatro_bench::links::TallyApi;
use teatro_bench::links::bump;
use teatro_bench::links::counted;
use teatro_bench::links::echo;
use teatro_bench::links::payload;
use teatro_bench::links::read;
use teatro_bench::on_silo::multi_thread;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::runtime::Runtime;

fn links(criterion: &mut Criterion, config: &BenchConfig) {
    let links = Links::start(config);
    let runtime = &links.runtime;
    let (asks_remote, asks_on_silo) = (links.remote, links.on_silo);

    let (poll_every, poll_timeout) = (config.poll_every, config.poll_timeout);
    let mut group = criterion.benchmark_group("cluster_channels/tokio_multi_thread");
    group.throughput(Throughput::Elements(1));
    for (name, client) in [("local", asks_on_silo), ("remote", asks_remote)] {
        group.bench_function(format!("{name}/request_reply/small"), |bencher| {
            bencher.iter_custom(|iters| {
                runtime
                    .block_on(runtime.spawn(async move {
                        let before = read(client, 0).await.0;
                        let started = Instant::now();
                        for _ in 0..iters {
                            bump(client, 0, 1).await;
                        }
                        let elapsed = started.elapsed();
                        assert_eq!(
                            read(client, 0).await.0,
                            before + u32::try_from(iters).unwrap()
                        );
                        elapsed
                    }))
                    .unwrap()
            });
        });
        group.bench_function(format!("{name}/one_way/small"), |bencher| {
            bencher.iter_custom(|iters| {
                runtime
                    .block_on(runtime.spawn(async move {
                        let id = GrainId::<TallyApi>::new(0);
                        let before = read(client, 0).await.0;
                        let started = Instant::now();
                        for _ in 0..iters {
                            client.post(&id, Bump(1)).await.unwrap();
                        }
                        bump(client, 0, 1).await;
                        let elapsed = started.elapsed();
                        counted(
                            client,
                            0,
                            before + u32::try_from(iters).unwrap() + 1,
                            poll_every,
                            poll_timeout,
                        )
                        .await;
                        elapsed
                    }))
                    .unwrap()
            });
        });
        for &len in &config.payloads {
            let bytes = payload(len);
            group.throughput(Throughput::Bytes(u64::try_from(len).unwrap()));
            group.bench_function(
                format!("{name}/request_reply/echo_{len}_bytes"),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        let bytes = bytes.clone();
                        runtime
                            .block_on(runtime.spawn(async move {
                                let started = Instant::now();
                                for _ in 0..iters {
                                    echo(client, 0, &bytes).await;
                                }
                                started.elapsed()
                            }))
                            .unwrap()
                    });
                },
            );
        }
        group.throughput(Throughput::Elements(1));
    }
    group.finish();
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.grpc.echo", reply = Vec<u8>)]
struct Blob(Vec<u8>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.grpc.double", reply = u32)]
struct Double(u32);

#[teatro::interface(name = "bench.grpc.doubler", version = 1, key = u32, placement = Worker)]
trait DoublerApi {
    #[accepts]
    #[query]
    fn double(_: Double);
    #[accepts]
    #[query]
    fn blob(_: Blob);
}

#[derive(Debug, Default, LocalDispatch, Dispatch)]
struct Doubler;

impl Grain for Doubler {
    type Interface = DoublerApi;
    type Error = Infallible;
}

impl Stateless for Doubler {}

duplicate! {
    [
        query_trait maybe_send;
        [LocalQuery] [];
        [Query] [+ Send];
    ]
    impl<C> query_trait<Double, C> for Doubler {
        fn query(
            &self,
            Double(value): Double,
            _: &mut C,
        ) -> impl Future<Output = Result<u32, Infallible>> maybe_send {
            ready(Ok(value * 2))
        }
    }

    impl<C> query_trait<Blob, C> for Doubler {
        fn query(
            &self,
            Blob(bytes): Blob,
            _: &mut C,
        ) -> impl Future<Output = Result<Vec<u8>, Infallible>> maybe_send {
            ready(Ok(bytes))
        }
    }
}

#[derive(Debug, LocalDispatch, Dispatch)]
#[dispatch(writes)]
struct Always(Option<Peer>);

impl Grain for Always {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for Always {}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<C> handle_trait<Renew, C> for Always {
        fn handle(
            &mut self,
            _: Renew,
            _: &mut C,
        ) -> impl Future<Output = Result<Result<Term, Superseded>, Infallible>> maybe_send {
            ready(Ok(Ok(Term::OPENING)))
        }
    }

    impl<C> handle_trait<Leave, C> for Always {
        fn handle(
            &mut self,
            _: Leave,
            _: &mut C,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Advertise<Bytes>, C> for Always {
        fn handle(
            &mut self,
            _: Advertise<Bytes>,
            _: &mut C,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Claim<Bytes, Peer>, C> for Always {
        fn handle(
            &mut self,
            _: Claim<Bytes, Peer>,
            _: &mut C,
        ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, Infallible>> maybe_send {
            ready(Ok(Ok(())))
        }
    }

    impl<C> handle_trait<Release<Bytes>, C> for Always {
        fn handle(
            &mut self,
            _: Release<Bytes>,
            _: &mut C,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Locate<Bytes, Peer>, C> for Always {
        fn handle(
            &mut self,
            _: Locate<Bytes, Peer>,
            _: &mut C,
        ) -> impl Future<Output = Result<Located<Peer>, Infallible>> maybe_send {
            let holder = self.0.clone();
            ready(Ok(holder.map_or(Located::Nowhere, Located::At)))
        }
    }
}

enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

struct Node {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    doublers: Host<DoublerApi, Self>,
    network: Network<Self>,
}

impl Silo for Node {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Grpc;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }
}

teatro_silo::routes!(Node {
    SpawnApi<LocalTask> => spawner,
    DoublerApi => doublers,
});

fn start(
    binding: &TokioLocal,
    elsewhere: Option<Peer>,
    response_timeout: Duration,
) -> (Peer, Client<Node>) {
    let settings = TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build();
    let listener = Listener::bind(&settings, teatro_tokio::seed().unwrap()).unwrap();
    let me = listener.me().clone();
    let config = || HostConfig::builder().location_ttl(None).build();
    let mut boot = Boot::new();
    let doublers = if elsewhere.is_some() {
        local::host_remote(&mut boot, config())
    } else {
        local::host_stateless::<Doubler, _>(&mut boot, config())
    };
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: local::pin_all(&mut boot, config(), TonicLink::new(me.clone(), &settings)),
        directory: local::pin_all(&mut boot, config(), Always(elsewhere)),
    };
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: binding.clone(),
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        network: local::network(&mut boot, joining),
        spawner: local::spawner(&mut boot, config()),
        doublers,
    }));
    let _running = boot.start(silo).unwrap();
    binding.spawn_local(async move {
        let _served = listener.serve_local(silo, core::future::pending()).await;
    });
    (me, Client::new(silo))
}

async fn double(client: Client<Node>, value: u32) {
    let asked = client
        .request_local(&GrainId::<DoublerApi>::new(1), Double(value))
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(value * 2));
}

async fn blob(client: Client<Node>, payload: &[u8]) {
    let asked = client
        .request_local(&GrainId::<DoublerApi>::new(1), Blob(payload.to_vec()))
        .await
        .unwrap();
    assert_eq!(asked.reply().await.as_deref(), Ok(payload));
}

fn grpc(criterion: &mut Criterion, config: &BenchConfig) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let binding = TokioLocal::new(runtime.handle().clone());
    let (host, serves_itself) = start(&binding, None, config.response_timeout);
    let (_, asks_remote) = start(&binding, Some(host), config.response_timeout);
    let mut group: BenchmarkGroup<'_, WallTime> =
        criterion.benchmark_group("cluster_grpc/tokio_current_thread");
    group.throughput(Throughput::Elements(1));
    runtime.block_on(binding.run_until(async {
        double(asks_remote, 21).await;
        double(serves_itself, 21).await;
    }));
    for (name, client) in [("local", serves_itself), ("remote", asks_remote)] {
        group.bench_function(format!("{name}/request_reply/small"), |bencher| {
            bencher.iter_custom(|iters| {
                runtime.block_on(binding.run_until(async {
                    let started = Instant::now();
                    for n in 0..iters {
                        double(client, u32::try_from(n % 1000).unwrap()).await;
                    }
                    started.elapsed()
                }))
            });
        });
        group.bench_function(format!("{name}/request_reply_in_task/small"), |bencher| {
            bencher.iter_custom(|iters| {
                runtime.block_on(binding.run_until(async {
                    let calls = binding.spawn_local(async move {
                        let started = Instant::now();
                        for n in 0..iters {
                            double(client, u32::try_from(n % 1000).unwrap()).await;
                        }
                        started.elapsed()
                    });
                    calls.await.unwrap()
                }))
            });
        });
        for &len in &config.payloads {
            let bytes = payload(len);
            group.throughput(Throughput::Bytes(u64::try_from(len).unwrap()));
            group.bench_function(
                format!("{name}/request_reply/echo_{len}_bytes"),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        runtime.block_on(binding.run_until(async {
                            let started = Instant::now();
                            for _ in 0..iters {
                                blob(client, &bytes).await;
                            }
                            started.elapsed()
                        }))
                    });
                },
            );
        }
        group.throughput(Throughput::Elements(1));
    }
    group.finish();
}

struct SharedNode {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    doublers: Host<DoublerApi, Self>,
    network: Network<Self>,
}

impl Silo for SharedNode {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Grpc;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }
}

teatro_silo::routes!(SharedNode {
    SpawnApi<SendTask> => spawner,
    DoublerApi => doublers,
});
teatro_silo::tasks!(SharedNode {
    stateless Doubler,
    pinned TonicLink,
    pinned Always,
});

/// [`start`], for a silo whose grains are `Send`.
fn start_shared(
    runtime: &Runtime,
    elsewhere: Option<Peer>,
    response_timeout: Duration,
) -> (Peer, Client<SharedNode>) {
    let settings = TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build();
    let listener = Listener::bind(&settings, teatro_tokio::seed().unwrap()).unwrap();
    let me = listener.me().clone();
    let config = || HostConfig::builder().location_ttl(None).build();
    let mut boot = Boot::new();
    let doublers = if elsewhere.is_some() {
        shared::host_remote(&mut boot, config())
    } else {
        shared::host_stateless::<Doubler, _>(&mut boot, config())
    };
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: shared::pin_all(&mut boot, config(), TonicLink::new(me.clone(), &settings)),
        directory: shared::pin_all(&mut boot, config(), Always(elsewhere)),
    };
    let silo: &'static SharedNode = Box::leak(Box::new(SharedNode {
        binding: Tokio::new(runtime.handle().clone()),
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        network: shared::network(&mut boot, joining),
        spawner: shared::spawner(&mut boot, config()),
        doublers,
    }));
    let _running = boot.start(silo).unwrap();
    runtime.spawn(async move {
        let _served = listener.serve(silo, core::future::pending()).await;
    });
    (me, Client::new(silo))
}

async fn double_shared(client: Client<SharedNode>, value: u32) {
    let asked = client
        .request(&GrainId::<DoublerApi>::new(1), Double(value))
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(value * 2));
}

async fn blob_shared(client: Client<SharedNode>, payload: &[u8]) {
    let asked = client
        .request(&GrainId::<DoublerApi>::new(1), Blob(payload.to_vec()))
        .await
        .unwrap();
    assert_eq!(asked.reply().await.as_deref(), Ok(payload));
}

fn grpc_multi_thread(criterion: &mut Criterion, config: &BenchConfig) {
    let runtime = multi_thread(config.workers.get());
    let (host, serves_itself) = start_shared(&runtime, None, config.response_timeout);
    let (_, asks_remote) = start_shared(&runtime, Some(host), config.response_timeout);
    let mut group = criterion.benchmark_group("cluster_grpc/tokio_multi_thread");
    group.throughput(Throughput::Elements(1));
    runtime.block_on(async {
        double_shared(asks_remote, 21).await;
        double_shared(serves_itself, 21).await;
    });
    for (name, client) in [("local", serves_itself), ("remote", asks_remote)] {
        group.bench_function(format!("{name}/request_reply/small"), |bencher| {
            bencher.iter_custom(|iters| {
                runtime.block_on(async {
                    let started = Instant::now();
                    for n in 0..iters {
                        double_shared(client, u32::try_from(n % 1000).unwrap()).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(format!("{name}/request_reply_in_task/small"), |bencher| {
            bencher.iter_custom(|iters| {
                let calls = runtime.spawn(async move {
                    let started = Instant::now();
                    for n in 0..iters {
                        double_shared(client, u32::try_from(n % 1000).unwrap()).await;
                    }
                    started.elapsed()
                });
                runtime.block_on(calls).unwrap()
            });
        });
        for &len in &config.payloads {
            let bytes = payload(len);
            group.throughput(Throughput::Bytes(u64::try_from(len).unwrap()));
            group.bench_function(
                format!("{name}/request_reply/echo_{len}_bytes"),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        runtime.block_on(async {
                            let started = Instant::now();
                            for _ in 0..iters {
                                blob_shared(client, &bytes).await;
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
        group.throughput(Throughput::Elements(1));
    }
    group.finish();
}

teatro_bench::use_jemalloc!();

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    links(&mut criterion, &config);
    grpc(&mut criterion, &config);
    grpc_multi_thread(&mut criterion, &config);
    criterion.final_summary();
}
