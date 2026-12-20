//! Delivery between two silos of one process: through channel links with
//! frames encoded by postcard, and through gRPC on loopback. Each is
//! measured against delivery to a grain on the silo that asks, so that the
//! difference is the cost of crossing a link.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]
#![expect(
    clippy::too_many_lines,
    reason = "both silos of a benchmark are wired in one function"
)]

use core::convert::Infallible;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use criterion::BenchmarkGroup;
use criterion::Criterion;
use criterion::Throughput;
use criterion::measurement::WallTime;
use serde::Deserialize;
use serde::Serialize;
use teatro::Activated;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Postcard;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Lapsed;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Receive;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_bench::BenchConfig;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Exposed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::conformance::KitClaims;
use teatro_silo::conformance::KitClaimsApi;
use teatro_silo::conformance::KitDirectory;
use teatro_silo::conformance::KitLink;
use teatro_silo::conformance::KitPeer;
use teatro_silo::local;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;

const LEFT: KitPeer = 1;
const RIGHT: KitPeer = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.cluster.bump", reply = u32)]
struct Bump(u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.cluster.read", reply = (u32, u32))]
struct Read;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.cluster.echo", reply = Vec<u8>)]
struct Echo(Vec<u8>);

#[teatro::interface(
    name = "bench.cluster.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait TallyApi {
    #[accepts]
    fn bump(_: Bump);
    #[accepts]
    #[query]
    fn read(_: Read);
    #[accepts]
    #[query]
    fn echo(_: Echo);
}

#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(LifecycleApi)]
struct Tally {
    count: u32,
    activations: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C> Handle<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump(by): Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.count += by;
        ready(Ok(self.count))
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

impl<C> Query<Read, C> for Tally {
    fn query(
        &self,
        _: Read,
        _: &mut C,
    ) -> impl Future<Output = Result<(u32, u32), NoReply>> + Send {
        ready(Ok((self.count, self.activations)))
    }
}

impl<C> Query<Echo, C> for Tally {
    fn query(
        &self,
        Echo(bytes): Echo,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<u8>, NoReply>> + Send {
        ready(Ok(bytes))
    }
}

enum PoolCluster {}

impl Cluster for PoolCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

struct Pool {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self, <Tally as Interfaces>::Mailbox>,
    store: Host<StoreApi<Tally>, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Pool {
    type Binding = Tokio;
    type Cluster = PoolCluster;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(Pool {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    KitClaimsApi => claims,
});

type Receipt = <StdChannels as Channels>::Sender<bool>;
type Frames = <StdChannels as Channels>::Sender<(Receive<Vec<u8>, KitPeer>, Receipt)>;
type Inbox = <StdChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, Receipt)>;

fn member(
    binding: Tokio,
    me: KitPeer,
    hosts: bool,
    shared_with: Option<&'static Pool>,
    peers: Vec<(KitPeer, Frames)>,
    response_timeout: Duration,
) -> (&'static Pool, Boot<Pool>) {
    let mut boot = Boot::new();
    let config = || HostConfig::builder().location_ttl(None).build();
    let store = shared_with
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), MemoryStore::<Tally>::default()));
    let claims = shared_with
        .and_then(|other| other.claims.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), KitClaims::default()));
    let links = shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, config(), KitDirectory::new(me));
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, config())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, config())
    };
    let mut exposed = Exposed::new();
    if hosts {
        shared::expose::<TallyApi, Pool>(&mut exposed);
    }
    let joining = Joining {
        me,
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining, exposed);
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        claims,
        network: Some(network),
    }));
    (silo, boot)
}

fn read_frames(runtime: &tokio::runtime::Runtime, silo: &'static Pool, mut frames: Inbox) {
    runtime.spawn(async move {
        while let Some((Receive { from, frame }, receipt)) =
            poll_fn(|cx| StdChannels::poll_recv(&mut frames, cx)).await
        {
            tokio::spawn(async move {
                let taken = Client::new(silo).receive(from, frame).await.is_ok();
                let _sender_gone = StdChannels::try_send(&receipt, taken);
            });
        }
    });
}

async fn advertised(client: Client<Pool>, config: &BenchConfig) -> bool {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &0, &mut buf).unwrap();
    let key = buf[..written].to_vec();
    let started = Instant::now();
    while started.elapsed() < config.poll_timeout {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, key.clone());
        let found = match client
            .request(&GrainId::<KitClaimsApi>::new(LEFT), locate)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        };
        if matches!(found, Ok(Some(_))) {
            return true;
        }
        tokio::time::sleep(config.poll_every).await;
    }
    false
}

async fn bump(client: Client<Pool>, key: u32, by: u32) -> u32 {
    let asked = client
        .request(&GrainId::<TallyApi>::new(key), Bump(by))
        .await
        .unwrap();
    asked.reply().await.unwrap()
}

async fn read(client: Client<Pool>, key: u32) -> (u32, u32) {
    let asked = client
        .request(&GrainId::<TallyApi>::new(key), Read)
        .await
        .unwrap();
    asked.reply().await.unwrap()
}

async fn echo(client: Client<Pool>, key: u32, payload: &[u8]) {
    let asked = client
        .request(&GrainId::<TallyApi>::new(key), Echo(payload.to_vec()))
        .await
        .unwrap();
    assert_eq!(asked.reply().await.as_deref(), Ok(payload));
}

async fn counted(client: Client<Pool>, key: u32, expected: u32, every: Duration, within: Duration) {
    let started = Instant::now();
    while started.elapsed() < within {
        if read(client, key).await.0 == expected {
            return;
        }
        tokio::time::sleep(every).await;
    }
    assert_eq!(
        read(client, key).await.0,
        expected,
        "one-way messages were lost"
    );
}

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|n| u8::try_from(n % 251).unwrap()).collect()
}

fn links(criterion: &mut Criterion, config: &BenchConfig) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.workers.get())
        .enable_all()
        .build()
        .unwrap();
    let binding = Tokio::new(runtime.handle().clone());
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let (left, left_boot) = member(
        binding.clone(),
        LEFT,
        false,
        None,
        peers(),
        config.response_timeout,
    );
    let (right, right_boot) = member(
        binding,
        RIGHT,
        true,
        Some(left),
        peers(),
        config.response_timeout,
    );
    let _left_running = left_boot.start(left).unwrap();
    let _right_running = right_boot.start(right).unwrap();
    read_frames(&runtime, left, left_frames);
    read_frames(&runtime, right, right_frames);
    let (asks_remote, asks_local) = (Client::new(left), Client::new(right));
    assert!(
        runtime.block_on(advertised(asks_remote, config)),
        "no silo advertised tallies"
    );
    runtime.block_on(async {
        assert_eq!(bump(asks_remote, 0, 1).await, 1);
        assert_eq!(bump(asks_local, 0, 1).await, 2);
        assert_eq!(read(asks_remote, 0).await, read(asks_local, 0).await);
    });

    let (poll_every, poll_timeout) = (config.poll_every, config.poll_timeout);
    let mut group = criterion.benchmark_group("cluster_channels/tokio_multi_thread");
    group.throughput(Throughput::Elements(1));
    for (name, client) in [("local", asks_local), ("remote", asks_remote)] {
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

#[derive(Debug, Default, LocalDispatch)]
struct Doubler;

impl Grain for Doubler {
    type Interface = DoublerApi;
    type Error = Infallible;
}

impl Stateless for Doubler {}

impl<C> LocalQuery<Double, C> for Doubler {
    fn query(
        &self,
        Double(value): Double,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> {
        ready(Ok(value * 2))
    }
}

impl<C> LocalQuery<Blob, C> for Doubler {
    fn query(
        &self,
        Blob(bytes): Blob,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<u8>, Infallible>> {
        ready(Ok(bytes))
    }
}

#[derive(Debug, LocalDispatch)]
#[dispatch(writes)]
struct Always(Option<Peer>);

impl Grain for Always {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for Always {}

impl<C> LocalHandle<Renew, C> for Always {
    fn handle(
        &mut self,
        _: Renew,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Lapsed>, Infallible>> {
        ready(Ok(Ok(())))
    }
}

impl<C> LocalHandle<Leave, C> for Always {
    fn handle(&mut self, _: Leave, _: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Advertise<Bytes>, C> for Always {
    fn handle(
        &mut self,
        _: Advertise<Bytes>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Lapsed>, Infallible>> {
        ready(Ok(Ok(())))
    }
}

impl<C> LocalHandle<Claim<Bytes, Peer>, C> for Always {
    fn handle(
        &mut self,
        _: Claim<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, Infallible>> {
        ready(Ok(Ok(())))
    }
}

impl<C> LocalHandle<Release<Bytes>, C> for Always {
    fn handle(
        &mut self,
        _: Release<Bytes>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Locate<Bytes, Peer>, C> for Always {
    fn handle(
        &mut self,
        _: Locate<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Peer>, Infallible>> {
        ready(Ok(self.0.clone()))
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
    let listener = Listener::bind(&settings, teatro_tokio::entropy).unwrap();
    let me = listener.me().clone();
    let config = || HostConfig::builder().location_ttl(None).build();
    let mut boot = Boot::new();
    let mut exposed = Exposed::new();
    let doublers = if elsewhere.is_some() {
        local::host_remote(&mut boot, config())
    } else {
        local::expose::<DoublerApi, Node>(&mut exposed);
        local::host_stateless::<Doubler, _>(&mut boot, config())
    };
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links: local::pin_all(&mut boot, config(), TonicLink::new(me.clone(), &settings)),
        directory: local::pin_all(&mut boot, config(), Always(elsewhere)),
    };
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: binding.clone(),
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        network: local::network(&mut boot, joining, exposed),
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

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    links(&mut criterion, &config);
    grpc(&mut criterion, &config);
    criterion.final_summary();
}
