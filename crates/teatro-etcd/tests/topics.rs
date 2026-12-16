//! Silos sharing a directory kept in a private etcd, with a grain
//! subscribed to the [`Silos`] topic through the cluster's own topic
//! backend hearing silos join and leave as etcd tells.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "test fixtures fail loudly and say why they skip"
)]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;
use std::path::PathBuf;
use std::process::Stdio;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::Presence;
use teatro::system::Receive;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::TopicApi;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Exposed;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::conformance::KitLink;
use teatro_silo::conformance::KitPeer;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;
use tokio::process::Child;
use tokio::process::Command;
use tokio::task::JoinHandle;

/// Encodes with postcard whatever serde can.
#[derive(Debug, Clone, Copy, Default)]
struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

type Peers = Silos<KitPeer>;

/// Subscribe to [`Silos`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Watch;

impl Message for Watch {
    const NAME: &'static str = "pool.watcher.watch";
    type Reply = bool;
}

/// Every silo joining or leaving heard so far.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Logged;

impl Message for Logged {
    const NAME: &'static str = "pool.watcher.logged";
    type Reply = Vec<Presence<KitPeer>>;
}

/// A silo joining or leaving.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Seen(Presence<KitPeer>);

impl Message for Seen {
    const NAME: &'static str = "pool.watcher.seen";
    type Reply = ();
}

impl From<((), Presence<KitPeer>)> for Seen {
    fn from(((), presence): ((), Presence<KitPeer>)) -> Self {
        Self(presence)
    }
}

impl Delivery<Peers> for Seen {
    type Context = ();
}

/// A grain listening to silos joining and leaving.
enum WatcherApi {}

impl GrainInterface for WatcherApi {
    const NAME: &'static str = "pool.watcher";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = WatcherRequest;
    type Placement = Anywhere;
}

#[derive(Debug)]
enum WatcherRequest {
    Watch(Watch),
    Logged(Logged),
    Seen(Seen),
}

impl Accepts<Watch> for WatcherApi {}
impl Accepts<Logged> for WatcherApi {}
impl Accepts<Seen> for WatcherApi {}

impl From<Watch> for WatcherRequest {
    fn from(msg: Watch) -> Self {
        Self::Watch(msg)
    }
}

impl From<Logged> for WatcherRequest {
    fn from(msg: Logged) -> Self {
        Self::Logged(msg)
    }
}

impl From<Seen> for WatcherRequest {
    fn from(msg: Seen) -> Self {
        Self::Seen(msg)
    }
}

impl DecodeRequest<Postcard> for WatcherApi {
    fn decode_request(
        codec: &Postcard,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<WatcherRequest, DecodeError<postcard::Error>> {
        match message {
            m if m == Fingerprint::message::<Watch>() => Decode::<Watch>::decode(codec, payload)
                .map(Into::into)
                .map_err(DecodeError::Codec),
            m if m == Fingerprint::message::<Logged>() => Decode::<Logged>::decode(codec, payload)
                .map(Into::into)
                .map_err(DecodeError::Codec),
            m if m == Fingerprint::message::<Seen>() => Decode::<Seen>::decode(codec, payload)
                .map(Into::into)
                .map_err(DecodeError::Codec),
            _ => Err(DecodeError::UnknownMessage),
        }
    }
}

#[derive(Debug, Default, Clone)]
struct Watcher {
    seen: Vec<Presence<KitPeer>>,
}

impl Grain for Watcher {
    type Interface = WatcherApi;
    type Error = NoReply;
}

impl teatro::Virtual for Watcher {}

impl<R> Dispatch<Cx<Pool, WatcherApi>, R> for Watcher
where
    R: Respond<Watch> + Respond<Logged> + Respond<Seen> + Send,
{
    fn access(request: &WatcherRequest) -> Access {
        match request {
            WatcherRequest::Logged(_) => Access::Read,
            WatcherRequest::Watch(_) | WatcherRequest::Seen(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: WatcherRequest,
        cx: &mut Cx<Pool, WatcherApi>,
        responder: &mut R,
    ) -> Result<(), NoReply> {
        let me = cx.id().clone();
        match request {
            WatcherRequest::Watch(_) => {
                let subscribed =
                    Subscriptions::<Peers, WatcherApi, Seen>::subscribe(cx, &(), &me, ()).await;
                Respond::<Watch>::respond(responder, subscribed.is_ok());
            }
            WatcherRequest::Seen(Seen(presence)) => {
                self.seen.push(presence);
                Respond::<Seen>::respond(responder, ());
            }
            WatcherRequest::Logged(_) => {
                Respond::<Logged>::respond(responder, self.seen.clone());
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: WatcherRequest,
        _: &mut Cx<Pool, WatcherApi>,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, WatcherRequest>> + Send {
        ready(match request {
            WatcherRequest::Logged(_) => {
                Respond::<Logged>::respond(responder, self.seen.clone());
                Ok(Ok(()))
            }
            write @ (WatcherRequest::Watch(_) | WatcherRequest::Seen(_)) => Err(write),
        })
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
    type Config = SiloConfig;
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

macro_rules! routes {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl Route<$interface> for Pool {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes! {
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
}

type Frames = <StdChannels as Channels>::Sender<Receive<Vec<u8>, KitPeer>>;
type Inbox = <StdChannels as Channels>::Receiver<Receive<Vec<u8>, KitPeer>>;

/// A private etcd on free local ports, killed when dropped.
struct Server {
    child: Child,
    endpoint: String,
    data: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _killed = self.child.start_kill();
        let _removed = std::fs::remove_dir_all(&self.data);
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn etcd_binary() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TEATRO_ETCD") {
        return Some(PathBuf::from(path));
    }
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|dir| dir.join("etcd"))
        .find(|candidate| candidate.is_file())
}

/// Start a private etcd, or `None` when no etcd binary is found.
async fn server() -> Option<Server> {
    let Some(binary) = etcd_binary() else {
        eprintln!("skipped: no etcd binary; install etcd or set TEATRO_ETCD");
        return None;
    };
    for _ in 0..5 {
        if let Some(server) = start(&binary).await {
            return Some(server);
        }
    }
    panic!("etcd did not start");
}

async fn start(binary: &std::path::Path) -> Option<Server> {
    let (client, peer) = (free_port(), free_port());
    let data = std::env::temp_dir().join(format!(
        "teatro-etcd-topics-{}-{client}",
        std::process::id()
    ));
    let client_url = format!("http://127.0.0.1:{client}");
    let peer_url = format!("http://127.0.0.1:{peer}");
    let child = Command::new(binary)
        .arg("--name=teatro")
        .arg(format!("--data-dir={}", data.display()))
        .arg(format!("--listen-client-urls={client_url}"))
        .arg(format!("--advertise-client-urls={client_url}"))
        .arg(format!("--listen-peer-urls={peer_url}"))
        .arg(format!("--initial-advertise-peer-urls={peer_url}"))
        .arg(format!("--initial-cluster=teatro={peer_url}"))
        .arg("--log-level=error")
        .arg("--unsafe-no-fsync")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut server = Server {
        child,
        endpoint: client_url,
        data,
    };
    for _ in 0..400 {
        if !matches!(server.child.try_wait(), Ok(None)) {
            return None;
        }
        if let Ok(mut client) = etcd_client::Client::connect([&server.endpoint], None).await
            && client.get("/", None).await.is_ok()
        {
            return Some(server);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    None
}

async fn connect(me: KitPeer, endpoint: &str, cluster: &str) -> Etcd {
    let etcd = EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .cluster(cluster.to_owned())
        .request_timeout(Duration::from_millis(250))
        .connect_timeout(Duration::from_millis(500))
        .keepalive_every(Duration::from_millis(200))
        .build();
    EtcdDirectory::connect(
        &me,
        Postcard,
        teatro_tokio::entropy,
        &ClusterConfig::default(),
        &etcd,
    )
    .await
    .unwrap()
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
    let mut exposed = Exposed::new();
    shared::expose::<WatcherApi, Pool>(&mut exposed);
    shared::expose::<StreamApi<Peers>, Pool>(&mut exposed);
    shared::expose::<SubscribersApi<Peers, WatcherApi, Seen>, Pool>(&mut exposed);
    let joining = Joining {
        me,
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining, exposed);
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
            Fanout::<Peers, Pool, SendTask>::default().knowing::<WatcherApi, Seen>(),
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
        let client = Client::new(silo);
        while let Some(Receive { from, frame }) =
            poll_fn(|cx| StdChannels::poll_recv(&mut frames, cx)).await
        {
            let _refused = client.receive(from, frame).await;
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

async fn ask<M>(client: Client<Pool>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    WatcherApi: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<WatcherApi>::new(key), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

/// A silo joining or leaving, whatever revision it came with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_hear_every_silo_join_and_leave_once() {
    let Some(server) = server().await else {
        return;
    };
    let cluster = format!("topics-{}", free_port());
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let left_etcd = connect(LEFT, &server.endpoint, &cluster).await;
    let right_etcd = connect(RIGHT, &server.endpoint, &cluster).await;
    let mut tasks = Tasks(vec![
        tokio::spawn(left_etcd.keepalive()),
        tokio::spawn(right_etcd.keepalive()),
    ]);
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
    let third = connect(THIRD, &server.endpoint, &cluster).await;
    let joined = heard(left, 3).await;
    assert_eq!(
        joined.iter().map(Change::from).collect::<Vec<_>>(),
        [
            Change::Joined(LEFT),
            Change::Joined(RIGHT),
            Change::Joined(THIRD)
        ]
    );
    third.revoke().await.unwrap();
    let all = heard(left, 4).await;
    assert_eq!(
        all.iter().map(Change::from).collect::<Vec<_>>(),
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
}
