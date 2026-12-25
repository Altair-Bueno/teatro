//! Silos whose pinned, pooled and stateless grains begin a turn by telling
//! the test, and end it when the test says so.

#![expect(
    clippy::panic,
    clippy::unwrap_used,
    reason = "test fixtures fail loudly"
)]

use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use bytes::Bytes;
use duplicate::duplicate_item;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Query;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Loss;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Undeliverable;
use teatro_fixtures::eventually;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::PoolConfig;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::runtime::Handle as Runtime;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::cluster::Registry;
use super::cluster::RegistryApi;
use super::cluster::View;
use super::cluster::anyone;

/// How long a test waits for what must happen, before it fails.
pub(super) const PATIENCE: Duration = Duration::from_secs(20);

/// Run a turn known by this number, and answer with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "grpc.gated.pass", reply = u32)]
pub(super) struct Pass(pub(super) u32);

/// [`Pass`], worth delivering for a second.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "grpc.gated.fleeting", reply = u32, ttl = Duration::from_secs(1))]
pub(super) struct Fleeting(pub(super) u32);

/// A reply of so many bytes, told at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "grpc.gated.swell", reply = Vec<u8>)]
pub(super) struct Swell(pub(super) u32);

#[teatro::interface(name = "grpc.kept", version = 1, key = u32, placement = Anywhere)]
pub(super) trait KeptApi {
    #[accepts]
    fn pass(_: Pass);
    #[accepts]
    fn fleeting(_: Fleeting);
    #[accepts]
    fn swell(_: Swell);
}

/// The outcome of a [`Pass`], told to a pooled grain or a virtual one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "grpc.gated.passed", reply = ())]
pub(super) struct Passed(Option<u32>);

impl Outcome<Pass> for Passed {
    type Context = ();
}

impl From<((), Result<u32, CallError>)> for Passed {
    fn from(((), passed): ((), Result<u32, CallError>)) -> Self {
        Self(passed.ok())
    }
}

#[teatro::interface(name = "grpc.pooled", version = 1, key = u32, placement = Anywhere)]
pub(super) trait PooledApi {
    #[accepts]
    fn pass(_: Pass);
    #[accepts]
    fn passed(_: Passed);
}

#[teatro::interface(name = "grpc.hired", version = 1, key = u32, placement = Worker)]
pub(super) trait HiredApi {
    #[accepts]
    #[query]
    fn pass(_: Pass);
}

/// A virtual grain, which only a silo that claims it may run.
#[teatro::interface(name = "grpc.told", version = 1, key = u32, placement = Anywhere)]
pub(super) trait ToldApi {
    #[accepts]
    fn passed(_: Passed);
}

/// A turn that began, and ends once the test says how.
#[derive(Debug)]
pub(super) struct Turn {
    pub(super) id: u32,
    /// The silo it runs on.
    pub(super) at: Peer,
    end: oneshot::Sender<bool>,
}

impl Turn {
    /// End the turn, which succeeds, and tell its number.
    pub(super) fn pass(self) -> u32 {
        self.end.send(true).unwrap();
        self.id
    }

    /// End the turn, which fails.
    pub(super) fn fail(self) {
        self.end.send(false).unwrap();
    }
}

/// Tell the test of turn `id`, which runs at `at`, and wait until it ends
/// it.
pub(super) async fn gate(
    turns: &mpsc::UnboundedSender<Turn>,
    at: Peer,
    id: u32,
) -> Result<u32, NoReply> {
    let (end, ended) = oneshot::channel();
    let _test_gone = turns.send(Turn { id, at, end });
    match ended.await {
        Ok(true) => Ok(id),
        Ok(false) | Err(_) => Err(NoReply),
    }
}

/// A grain each silo pins, or not.
#[derive(Debug, teatro::Dispatch)]
pub(super) struct Kept;

/// A member of a pool.
#[derive(Debug, Default, teatro::Dispatch)]
struct Pooled;

/// A stateless grain.
#[derive(Debug, Default, teatro::Dispatch)]
struct Hired;

/// Is told how a [`Pass`] went.
#[derive(Debug, Clone, Default, teatro::Dispatch)]
struct Told;

impl Virtual for Told {}

#[duplicate_item(
    grain    interface;
    [Kept]   [KeptApi];
    [Pooled] [PooledApi];
    [Hired]  [HiredApi];
    [Told]   [ToldApi];
)]
impl Grain for grain {
    type Interface = interface;
    type Error = NoReply;
}

impl Pinned for Kept {}

impl Pinned for Pooled {}

impl Stateless for Hired {}

#[duplicate_item(
    grain    interface   message;
    [Kept]   [KeptApi]   [Pass];
    [Kept]   [KeptApi]   [Fleeting];
    [Pooled] [PooledApi] [Pass];
)]
impl Handle<message, Cx<Node, interface>> for grain {
    async fn handle(
        &mut self,
        message(id): message,
        cx: &mut Cx<Node, interface>,
    ) -> Result<u32, NoReply> {
        cx.silo().turn(id).await
    }
}

impl Handle<Swell, Cx<Node, KeptApi>> for Kept {
    fn handle(
        &mut self,
        Swell(length): Swell,
        _: &mut Cx<Node, KeptApi>,
    ) -> impl Future<Output = Result<Vec<u8>, NoReply>> {
        ready(Ok(vec![0; usize::try_from(length).unwrap()]))
    }
}

#[duplicate_item(
    grain    interface;
    [Pooled] [PooledApi];
    [Told]   [ToldApi];
)]
impl Handle<Passed, Cx<Node, interface>> for grain {
    fn handle(
        &mut self,
        _: Passed,
        _: &mut Cx<Node, interface>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl Query<Pass, Cx<Node, HiredApi>> for Hired {
    async fn query(&self, Pass(id): Pass, cx: &mut Cx<Node, HiredApi>) -> Result<u32, NoReply> {
        cx.silo().turn(id).await
    }
}

/// What the silos carry across their gRPC links.
pub(super) enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

pub(super) struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    kept: Host<KeptApi, Self>,
    pooled: Host<PooledApi, Self>,
    hired: Host<HiredApi, Self>,
    told: Host<ToldApi, Self>,
    told_state: Host<StoreApi<Told>, Self>,
    registry: Host<RegistryApi, Self>,
    turns: mpsc::UnboundedSender<Turn>,
    lost: mpsc::Sender<Undeliverable<Peer>>,
    blocking: mpsc::UnboundedSender<()>,
    network: Network<Self>,
}

impl Node {
    async fn turn(&self, id: u32) -> Result<u32, NoReply> {
        gate(&self.turns, self.network.me().clone(), id).await
    }
}

impl Silo for Node {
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

    /// Tell the test of a message the silo gave up. While the test leaves no
    /// room for it, whatever gave it up stands still, which the test hears
    /// first.
    fn undelivered(silo: &SiloHandle<Self>, undeliverable: &Undeliverable<Peer>) {
        if let Err(TrySendError::Full(undeliverable)) = silo.lost.try_send(undeliverable.clone()) {
            let _test_gone = silo.blocking.send(());
            let _test_listens =
                tokio::task::block_in_place(|| silo.lost.blocking_send(undeliverable).is_ok());
        }
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    KeptApi => kept,
    PooledApi => pooled,
    HiredApi => hired,
    ToldApi => told,
    StoreApi<Told> => told_state,
    RegistryApi => registry,
});
teatro_silo::tasks!(Node {
    pinned Registry,
    pinned Kept,
    pool Pooled,
    stateless Hired,
    pinned TonicLink,
    pinned View,
    virtual Told,
});

/// What a silo hosts, and how.
#[derive(Debug, Clone)]
pub(super) struct Plan {
    pub(super) keeps: &'static [u32],
    pub(super) pools: &'static [u32],
    pub(super) hires: bool,
    /// How many requests each pinned grain and each pool queues.
    pub(super) mailbox: Capacity,
    pub(super) members: NonZeroUsize,
    pub(super) response_timeout: Duration,
    pub(super) cluster: ClusterConfig,
    /// How many losses the silo reports before its ingress stands still.
    pub(super) losses: usize,
    /// Where its grains run, if not on the runtime of the test.
    pub(super) grains: Option<Runtime>,
    /// Where its server runs, if not on the runtime of the test.
    pub(super) server: Option<Runtime>,
    /// The settings of its server and its links.
    pub(super) settings: TonicConfig,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            keeps: &[],
            pools: &[],
            hires: false,
            mailbox: Capacity::Unbounded,
            members: NonZeroUsize::MIN,
            response_timeout: Duration::from_secs(5),
            cluster: ClusterConfig::default(),
            losses: 1024,
            grains: None,
            server: None,
            settings: localhost(),
        }
    }
}

/// The turns that begin on the silos of a cluster.
#[derive(Debug)]
pub(super) struct Turns {
    beginning: mpsc::UnboundedReceiver<Turn>,
    /// Which turns began so far, and on which silo.
    pub(super) began: Vec<(u32, Peer)>,
}

impl Turns {
    /// The turns told of on the channel returned with them.
    pub(super) fn channel() -> (mpsc::UnboundedSender<Turn>, Self) {
        let (turns, beginning) = mpsc::unbounded_channel();
        let began = Vec::new();
        (turns, Self { beginning, began })
    }

    /// The next turn to begin.
    pub(super) async fn next(&mut self) -> Turn {
        let turn = timeout(PATIENCE, self.beginning.recv()).await;
        let Ok(Some(turn)) = turn else {
            panic!("no turn began after {:?}", self.began);
        };
        self.began.push((turn.id, turn.at.clone()));
        turn
    }

    /// Whether no turn began that the test has not heard of.
    pub(super) fn is_quiet(&self) -> bool {
        self.beginning.is_empty()
    }

    /// Let every turn pass until `until` is done.
    pub(super) async fn passing<T>(&mut self, until: impl Future<Output = T>) -> T {
        let mut until = pin!(until);
        loop {
            tokio::select! {
                done = &mut until => return done,
                turn = self.next() => {
                    turn.pass();
                }
            }
        }
    }

    /// Let every turn pass until `count` began in all.
    pub(super) async fn pass(&mut self, count: usize) {
        while self.began.len() < count {
            self.next().await.pass();
        }
    }

    /// The numbers of the turns that began, in order.
    pub(super) fn numbers(&self) -> Vec<u32> {
        let mut numbers: Vec<_> = self.began.iter().map(|(id, _)| *id).collect();
        numbers.sort_unstable();
        numbers
    }
}

/// The server of a silo, which runs until told to stop.
#[derive(Debug)]
pub(super) struct Server {
    stop: oneshot::Sender<()>,
    served: JoinHandle<()>,
}

impl Server {
    /// The server in the task `spawn` starts, which resolves once the
    /// future `serve` makes of its shutdown does.
    pub(super) fn start<F>(
        serve: impl FnOnce(oneshot::Receiver<()>) -> F,
        spawn: impl FnOnce(F) -> JoinHandle<()>,
    ) -> Self {
        let (stop, stopped) = oneshot::channel();
        let served = spawn(serve(stopped));
        Self { stop, served }
    }

    /// Stop the server, and wait until it answered what it had read.
    pub(super) async fn stop(self) {
        self.stop.send(()).unwrap();
        timeout(PATIENCE, self.served).await.unwrap().unwrap();
    }
}

/// The losses a silo reports.
#[derive(Debug)]
pub(super) struct Losses(pub(super) mpsc::Receiver<Undeliverable<Peer>>);

impl Losses {
    /// The next loss.
    pub(super) async fn next(&mut self) -> Undeliverable<Peer> {
        timeout(PATIENCE, self.0.recv()).await.unwrap().unwrap()
    }

    /// Those the test has not heard of yet.
    pub(super) fn rest(&mut self) -> Vec<Loss> {
        core::iter::from_fn(|| self.0.try_recv().ok())
            .map(|lost| lost.loss)
            .collect()
    }
}

/// Whoever sends messages from a silo.
#[derive(Debug, Clone)]
pub(super) struct Caller(pub(super) Client<Node>);

/// A started silo.
pub(super) struct Site {
    pub(super) me: Peer,
    /// Where its server listens, which `me` need not name.
    pub(super) address: SocketAddr,
    pub(super) caller: Caller,
    node: SiloHandle<Node>,
    pub(super) running: Running<Node>,
    pub(super) losses: Losses,
    /// Hears that the silo's ingress stands still, for want of room for a
    /// loss.
    pub(super) blocked: mpsc::UnboundedReceiver<()>,
    pub(super) server: Server,
}

pub(super) fn localhost() -> TonicConfig {
    TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build()
}

impl Plan {
    /// Start a silo of a cluster of its own.
    pub(super) fn start(self) -> (Site, Turns) {
        let (turns, beginning) = Turns::channel();
        (self.launch(turns, None), beginning)
    }

    /// Start a silo of the cluster of `other`.
    pub(super) fn join(self, other: &Site) -> Site {
        self.launch(other.node.turns.clone(), Some(&other.node))
    }

    fn launch(self, turns: mpsc::UnboundedSender<Turn>, other: Option<&Node>) -> Site {
        let ear = Listener::bind(&self.settings, teatro_tokio::seed().unwrap()).unwrap();
        let me = ear.me().clone();
        let address = ear.local_addr().unwrap();
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let bounded = HostConfig::builder().mailbox(self.mailbox).build();
        let registry = other
            .and_then(|other| other.registry.share())
            .unwrap_or_else(|| shared::pin_all(&mut boot, config(), Registry::default()));
        let kept = if self.keeps.is_empty() {
            shared::host_remote::<KeptApi, _>(&mut boot, config())
        } else {
            shared::pin(
                &mut boot,
                bounded,
                self.keeps.iter().map(|&key| (key, Kept)),
            )
        };
        let pooled = if self.pools.is_empty() {
            shared::host_remote::<PooledApi, _>(&mut boot, config())
        } else {
            let pool = PoolConfig::builder()
                .members(self.members)
                .mailbox(self.mailbox)
                .build();
            shared::pool::<Pooled, _>(&mut boot, pool, self.pools.iter().copied())
        };
        let hired = if self.hires {
            shared::host_stateless::<Hired, _>(&mut boot, config())
        } else {
            shared::host_remote::<HiredApi, _>(&mut boot, config())
        };
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            seed: teatro_tokio::seed().unwrap(),
            config: self.cluster,
            links: shared::pin_all(
                &mut boot,
                config(),
                TonicLink::new(me.clone(), &self.settings),
            ),
            directory: shared::pin_all(&mut boot, config(), View { me: me.clone() }),
        };
        let (lost, losses) = mpsc::channel(self.losses);
        let (blocking, blocked) = mpsc::unbounded_channel();
        let silo = Node {
            binding: Tokio::new(self.grains.unwrap_or_else(Runtime::current)),
            config: SiloConfig::builder()
                .response_timeout(self.response_timeout)
                .build(),
            spawner: shared::spawner(&mut boot, config()),
            kept,
            pooled,
            hired,
            told: shared::host_virtual::<Told, _>(&mut boot, config()),
            told_state: shared::pin_all(&mut boot, config(), MemoryStore::<Told>::default()),
            registry,
            turns,
            lost,
            blocking,
            network: shared::network(&mut boot, joining),
        };
        let running = boot.start(silo).unwrap();
        let silo = running.handle();
        let runtime = self.server.unwrap_or_else(Runtime::current);
        let serve = |stopped| async move {
            let served = ear.serve(silo, async {
                let _stopped = stopped.await;
            });
            served.await.unwrap();
        };
        Site {
            me,
            address,
            caller: Caller(running.client()),
            node: running.handle(),
            running,
            losses: Losses(losses),
            blocked,
            server: Server::start(serve, |server| runtime.spawn(server)),
        }
    }
}

/// How a silo hosts the grain a test asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hosting {
    Kept,
    Pooled,
    Hired,
}

/// What the sender of a call learns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Learnt {
    HandedBack,
    Told(Result<u32, CallError>),
}

impl Caller {
    /// Call the grain `key`, for turn `id`.
    pub(super) fn call(
        &self,
        hosting: Hosting,
        key: u32,
        id: u32,
    ) -> impl Future<Output = Learnt> + Send + use<> {
        let client = self.0.clone();
        async move {
            let awaiting = match hosting {
                Hosting::Kept => {
                    client
                        .request(&GrainId::<KeptApi>::new(key), Pass(id))
                        .await
                }
                Hosting::Pooled => {
                    client
                        .request(&GrainId::<PooledApi>::new(key), Pass(id))
                        .await
                }
                Hosting::Hired => {
                    client
                        .request(&GrainId::<HiredApi>::new(key), Pass(id))
                        .await
                }
            };
            match awaiting {
                Ok(awaiting) => Learnt::Told(awaiting.reply().await),
                Err(_undelivered) => Learnt::HandedBack,
            }
        }
    }

    /// Send the grain `key` one way what makes it run turn `id`; `false`
    /// when the message was handed back.
    pub(super) fn post(
        &self,
        hosting: Hosting,
        key: u32,
        id: u32,
    ) -> impl Future<Output = bool> + Send + use<> {
        let client = self.0.clone();
        async move {
            match hosting {
                Hosting::Kept => client.post(&GrainId::<KeptApi>::new(key), Pass(id)).await,
                Hosting::Pooled => client.post(&GrainId::<PooledApi>::new(key), Pass(id)).await,
                Hosting::Hired => client.post(&GrainId::<HiredApi>::new(key), Pass(id)).await,
            }
            .is_ok()
        }
    }

    /// Wait until the directory names a silo for the grain `key`.
    pub(super) async fn finds(&self, hosting: Hosting, key: u32) {
        let says = |located: &_| matches!(located, Located::At(_) | Located::Among(_));
        self.finds_where(hosting, key, says).await;
    }

    /// Wait until the directory names `silo` among those that serve the grain
    /// `key`. The caller's silo does not learn of it.
    pub(super) async fn finds_at(&self, hosting: Hosting, key: u32, silo: &Peer) {
        let says = |located: &_| matches!(located, Located::Among(silos) if silos.contains(silo));
        self.finds_where(hosting, key, says).await;
    }

    async fn finds_where(&self, hosting: Hosting, key: u32, says: impl Fn(&Located<Peer>) -> bool) {
        let mut buf = [0; 8];
        let written = Encode::<u32>::encode(&Postcard, &key, &mut buf).unwrap();
        let key = Bytes::copy_from_slice(&buf[..written]);
        let interface = match hosting {
            Hosting::Kept => Fingerprint::interface::<KeptApi>(),
            Hosting::Pooled => Fingerprint::interface::<PooledApi>(),
            Hosting::Hired => Fingerprint::interface::<HiredApi>(),
        };
        let registry = GrainId::<RegistryApi>::new(anyone());
        let found = eventually(|| async {
            let locate = Locate::new(interface, 1, key.clone());
            let located = self.0.request(&registry, locate).await.unwrap();
            says(&located.reply().await.unwrap())
        })
        .await;
        assert!(found, "no silo advertised {hosting:?}");
    }
}
