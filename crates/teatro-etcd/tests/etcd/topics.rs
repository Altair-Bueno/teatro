//! Silos sharing a directory kept in a private etcd, with a grain
//! subscribed to the [`Silos`] topic through the cluster's own topic
//! backend hearing silos join and leave as etcd tells.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;

use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Refusal;
use teatro::runtime::Decodes;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::LocalSubscriptions;
use teatro::system::Presence;
use teatro::system::Receive;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::TopicApi;
use teatro_conformance::KitFrames;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::KitReceipt;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::etcd;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::task::JoinHandle;

type Peers = Silos<KitPeer>;

/// A grain listening to silos joining and leaving.
#[teatro::interface(
    name = "pool.watcher",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait WatcherApi {
    /// Subscribe to [`Silos`].
    fn watch() -> bool;
    /// Every silo joining or leaving heard so far, each once: repeats of a
    /// change, published again under its revision, are dropped.
    #[query]
    fn logged() -> Vec<Presence<KitPeer>>;
    /// A silo joining or leaving.
    #[callback]
    fn seen(presence: Presence<KitPeer>);
}

impl From<((), Presence<KitPeer>)> for Seen {
    fn from(((), presence): ((), Presence<KitPeer>)) -> Self {
        Self { presence }
    }
}

impl Delivery<Peers> for Seen {
    type Context = ();
}

#[derive(Debug, Default, Clone, LocalDispatch)]
struct Watcher {
    seen: Vec<Presence<KitPeer>>,
}

impl Grain for Watcher {
    type Interface = WatcherApi;
    type Error = NoReply;
}

impl teatro::Virtual for Watcher {}

impl LocalHandle<Watch, Cx<Pool, WatcherApi>> for Watcher {
    async fn handle(&mut self, _: Watch, cx: &mut Cx<Pool, WatcherApi>) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let subscribed =
            LocalSubscriptions::<Peers, WatcherApi, Seen>::subscribe(cx, &(), &me, ()).await;
        Ok(subscribed.is_ok())
    }
}

impl LocalHandle<Seen, Cx<Pool, WatcherApi>> for Watcher {
    fn handle(
        &mut self,
        Seen { presence }: Seen,
        _: &mut Cx<Pool, WatcherApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let handled = self
            .seen
            .iter()
            .any(|seen| seen.silo() == presence.silo() && seen.revision() >= presence.revision());
        if !handled {
            self.seen.push(presence);
        }
        ready(Ok(()))
    }
}

impl LocalQuery<Logged, Cx<Pool, WatcherApi>> for Watcher {
    fn query(
        &self,
        _: Logged,
        _: &mut Cx<Pool, WatcherApi>,
    ) -> impl Future<Output = Result<Vec<Presence<KitPeer>>, NoReply>> {
        ready(Ok(self.seen.clone()))
    }
}

const LEFT: KitPeer = 1;
const RIGHT: KitPeer = 2;
const THIRD: KitPeer = 3;

/// What the pool's silos carry across links.
enum PoolCluster {}

impl Cluster for PoolCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

type Dir = DirectoryApi<Vec<u8>, KitPeer>;
type Etcd = EtcdDirectory<Vec<u8>, KitPeer, Postcard>;

/// A silo of the pool.
struct Pool {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    watchers: Host<WatcherApi, Self>,
    watcher_store: Host<StoreApi<Watcher>, Self>,
    peers: Host<TopicApi<Peers>, Self>,
    peer_streams: Host<StreamApi<Peers>, Self>,
    peer_fanout: Host<FanoutApi<Peers>, Self>,
    peer_subscribers: Host<SubscribersApi<Peers, WatcherApi, Seen>, Self>,
    peer_subscriber_store: Host<StoreApi<Subscribers<Peers, WatcherApi, Seen>>, Self>,
    peer_store: Host<StoreApi<Stream<Peers>>, Self>,
    directory: Host<Dir, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Pool {
    type Binding = Tokio;
    type Flavor = Shared;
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
    WatcherApi => watchers,
    StoreApi<Watcher> => watcher_store,
    TopicApi<Peers> => peers,
    StreamApi<Peers> => peer_streams,
    FanoutApi<Peers> => peer_fanout,
    SubscribersApi<Peers, WatcherApi, Seen> => peer_subscribers,
    StoreApi<Subscribers<Peers, WatcherApi, Seen>> => peer_subscriber_store,
    StoreApi<Stream<Peers>> => peer_store,
    Dir => directory,
});
teatro_silo::tasks!(Pool {
    virtual Watcher,
    pinned KitLink<Tokio>,
    pinned Etcd,
});

type Frames = KitFrames<Tokio>;
type Inbox = <TokioChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, KitReceipt<Tokio>)>;

/// Connect as silo `me`, giving up on an etcd request after 250 ms. A loaded
/// machine can make etcd slower than that while the silo joins, so it tries
/// again for up to 30 seconds, as a silo's operator would.
async fn connect(me: KitPeer, endpoint: &str, cluster: &str) -> Etcd {
    let etcd = EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .cluster(cluster.to_owned())
        .request_timeout(Duration::from_millis(250))
        .connect_timeout(Duration::from_millis(500))
        .build();
    let (binding, cluster) = (Tokio::current().unwrap(), ClusterConfig::default());
    let attempt = || {
        EtcdDirectory::connect(
            &me,
            &binding,
            Postcard,
            teatro_tokio::seed().unwrap(),
            &cluster,
            &etcd,
        )
    };
    let started = std::time::Instant::now();
    while started.elapsed() < Duration::from_secs(30) {
        if let Ok(directory) = attempt().await {
            return directory;
        }
    }
    attempt().await.unwrap()
}

/// Revoke `silo`'s lease, as an operator would: through a client of its
/// own, which waits for etcd as long as it takes, not through the silo's
/// directory, whose requests give up after 250 ms.
async fn revoke(endpoint: &str, cluster: &str, silo: KitPeer) {
    let mut etcd = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    let options = etcd_client::GetOptions::new().with_prefix();
    let found = etcd
        .get(format!("/teatro/{cluster}/silos/"), Some(options))
        .await
        .unwrap();
    let lease = found
        .kvs()
        .iter()
        .find_map(|kv| {
            let (id, rest) = kv.value().split_first_chunk::<8>()?;
            let (_number, peer) = rest.split_first_chunk::<8>()?;
            (postcard::from_bytes::<KitPeer>(peer).ok()? == silo).then(|| i64::from_be_bytes(*id))
        })
        .unwrap();
    etcd.lease_revoke(lease).await.unwrap();
}

/// A host of pinned grains `shared` already started, or new ones.
fn share<I: GrainInterface>(
    shared: Option<&Host<I, Pool>>,
    own: impl FnOnce() -> Host<I, Pool>,
) -> Host<I, Pool> {
    shared.and_then(Host::share).unwrap_or_else(own)
}

/// A silo of the pool, not yet started, sharing the stores of `shared`.
fn member(
    binding: Tokio,
    me: KitPeer,
    shared: Option<&'static Pool>,
    peers: Vec<(KitPeer, Frames)>,
    etcd: Etcd,
) -> (&'static Pool, Boot<Pool>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let watcher_store = share(shared.map(|other| &other.watcher_store), || {
        shared::pin_all(&mut boot, config(), MemoryStore::<Watcher>::default())
    });
    let peer_store = share(shared.map(|other| &other.peer_store), || {
        shared::pin_all(&mut boot, config(), MemoryStore::<Stream<Peers>>::default())
    });
    let peer_subscriber_store = share(shared.map(|other| &other.peer_subscriber_store), || {
        shared::pin_all(
            &mut boot,
            config(),
            MemoryStore::<Subscribers<Peers, WatcherApi, Seen>>::default(),
        )
    });
    let links = shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, config(), etcd);
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining);
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        watchers: shared::host_virtual::<Watcher, _>(&mut boot, config()),
        watcher_store,
        peers: shared::pin_all(&mut boot, config(), Publisher::<Peers>::default()),
        peer_streams: shared::host_virtual::<Stream<Peers>, _>(&mut boot, config()),
        peer_fanout: shared::pin_all(
            &mut boot,
            config(),
            Fanout::<Peers, Pool, Shared>::default().knowing::<WatcherApi, Seen>(),
        ),
        peer_subscribers: shared::host_virtual::<Subscribers<Peers, WatcherApi, Seen>, _>(
            &mut boot,
            config(),
        ),
        peer_subscriber_store,
        peer_store,
        directory,
        network: Some(network),
    }));
    (silo, boot)
}

/// Deliver every frame arriving on `frames` to `silo`.
fn read(silo: &'static Pool, mut frames: Inbox) {
    tokio::spawn(async move {
        while let Some((Receive { from, frame }, receipt)) =
            poll_fn(|cx| TokioChannels::poll_recv(&mut frames, cx)).await
        {
            tokio::spawn(async move {
                let taken = Client::new(silo).receive(from, frame).await;
                let _sender_gone = TokioChannels::try_send(&receipt, taken.map(|()| None));
            });
        }
    });
}

/// Background work of the pool, stopped when dropped.
struct Tasks(Vec<JoinHandle<()>>);

impl Drop for Tasks {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

async fn ask<M>(client: Client<Pool>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    WatcherApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<WatcherApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

/// A silo joining or leaving, whatever revision it came with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    Joined(KitPeer),
    Left(KitPeer),
}

impl From<&Presence<KitPeer>> for Change {
    fn from(presence: &Presence<KitPeer>) -> Self {
        match *presence {
            Presence::Joined { silo, .. } => Self::Joined(silo),
            Presence::Left { silo, .. } => Self::Left(silo),
        }
    }
}

/// What the watcher heard once it heard `count` changes, or after five
/// seconds, plus anything arriving shortly after, by revision: topics do
/// not keep the order of their items.
/// The changes in `heard`, in a fixed order: silos' changes may arrive in
/// any order relative to each other's.
fn changes(heard: &[Presence<KitPeer>]) -> Vec<Change> {
    let mut changes: Vec<Change> = heard.iter().map(Change::from).collect();
    changes.sort_unstable();
    changes
}

async fn heard(client: Client<Pool>, count: usize) -> Vec<Presence<KitPeer>> {
    for _ in 0..1000 {
        if ask(client, 3, Logged).await.unwrap().len() >= count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut seen = ask(client, 3, Logged).await.unwrap();
    seen.sort_by_key(Presence::revision);
    seen
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_hear_every_silo_join_and_leave_once(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else {
        return;
    };
    let cluster = String::from("topics");
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let left_etcd = connect(LEFT, server.endpoint(), &cluster).await;
    let right_etcd = connect(RIGHT, server.endpoint(), &cluster).await;
    let mut tasks = Tasks(Vec::new());
    let publishers = [left_etcd.publisher(), right_etcd.publisher()];
    let (left, left_boot) = member(binding.clone(), LEFT, None, peers(), left_etcd);
    let (right, right_boot) = member(binding, RIGHT, Some(left), peers(), right_etcd);
    let _left_running: Running<Pool> = left_boot.start(left).unwrap();
    let _right_running: Running<Pool> = right_boot.start(right).unwrap();
    read(left, left_frames);
    read(right, right_frames);
    let (left, right) = (Client::new(left), Client::new(right));
    let mut watched = false;
    for _ in 0..400 {
        if ask(left, 3, Watch).await == Ok(true) {
            watched = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(watched, "the watcher could not subscribe");
    for (publisher, client) in publishers.into_iter().zip([left, right]) {
        tasks.0.push(tokio::spawn(publisher.publish(client)));
    }
    let _third = connect(THIRD, server.endpoint(), &cluster).await;
    let joined = heard(left, 3).await;
    assert_eq!(
        changes(&joined),
        [
            Change::Joined(LEFT),
            Change::Joined(RIGHT),
            Change::Joined(THIRD)
        ]
    );
    revoke(server.endpoint(), &cluster, THIRD).await;
    let all = heard(left, 4).await;
    assert_eq!(
        changes(&all),
        [
            Change::Joined(LEFT),
            Change::Joined(RIGHT),
            Change::Joined(THIRD),
            Change::Left(THIRD)
        ]
    );
    assert!(
        all.windows(2)
            .all(|pair| pair[0].revision() < pair[1].revision()),
        "changes sharing a revision: {all:?}"
    );
    let revision = |change| {
        all.iter()
            .find(|presence| Change::from(*presence) == change)
            .map(Presence::revision)
    };
    assert!(
        revision(Change::Joined(THIRD)) < revision(Change::Left(THIRD)),
        "the third silo left before it joined: {all:?}"
    );
}
