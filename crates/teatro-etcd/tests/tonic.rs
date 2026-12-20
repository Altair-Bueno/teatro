//! Silos on a multi-thread runtime linked over gRPC, sharing a directory
//! kept in a private etcd.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;

use bytes::Bytes;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::etcd;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Exposed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::task::JoinHandle;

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

#[teatro::interface(
    name = "etcd.grpc.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait TallyApi {
    fn bump(by: u32) -> u32;
    #[query]
    fn read() -> (u32, u32);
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

impl<C: Send> Handle<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.count += by;
        ready(Ok(self.count))
    }
}

impl<C: Send> Handle<Activated, C> for Tally {
    fn handle(
        &mut self,
        _: Activated,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.activations += 1;
        ready(Ok(()))
    }
}

impl<C: Send> Query<Read, C> for Tally {
    fn query(
        &self,
        _: Read,
        _: &mut C,
    ) -> impl Future<Output = Result<(u32, u32), NoReply>> + Send {
        ready(Ok((self.count, self.activations)))
    }
}

enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

type Dir = DirectoryApi<Bytes, Peer>;
type Etcd = EtcdDirectory<Bytes, Peer, Postcard>;

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self, <Tally as Interfaces>::Mailbox>,
    store: Host<StoreApi<Tally>, Self>,
    directory: Host<Dir, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Cluster = Grpc;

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

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    Dir => directory,
});

fn tonic_config() -> TonicConfig {
    TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build()
}

async fn connect(me: &Peer, endpoint: &str, cluster: &str) -> Etcd {
    let etcd = EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .cluster(cluster.to_owned())
        .build();
    EtcdDirectory::connect(
        me,
        &Tokio::current().unwrap(),
        Postcard,
        teatro_tokio::entropy,
        &ClusterConfig::default(),
        &etcd,
    )
    .await
    .unwrap()
}

/// A silo known to its cluster as `me`, not yet started, sharing the store
/// of `shared` when given.
fn node(
    me: Peer,
    hosts: bool,
    shared: Option<&'static Node>,
    etcd: Etcd,
) -> (&'static Node, Boot<Node>) {
    let mut boot = Boot::new();
    let host = HostConfig::default;
    let store = shared
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, host(), MemoryStore::<Tally>::default()));
    let links = shared::pin_all(
        &mut boot,
        host(),
        TonicLink::new(me.clone(), &tonic_config()),
    );
    let directory = shared::pin_all(&mut boot, host(), etcd);
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, host())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, host())
    };
    let mut exposed = Exposed::new();
    if hosts {
        shared::expose::<TallyApi, Node>(&mut exposed);
    }
    let joining = Joining {
        me,
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining, exposed);
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(5))
            .build(),
        spawner: shared::spawner(&mut boot, host()),
        tallies,
        store,
        directory,
        network: Some(network),
    }));
    (silo, boot)
}

struct Side {
    me: Peer,
    client: Client<Node>,
    running: Running<Node>,
    tasks: [JoinHandle<()>; 1],
}

impl Drop for Side {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

struct Pair {
    left: Side,
    right: Side,
    _server: EtcdServer,
}

async fn side(
    endpoint: &str,
    cluster: &str,
    hosts: bool,
    shared: Option<&'static Node>,
) -> (&'static Node, Side) {
    let listener = Listener::bind(&tonic_config(), teatro_tokio::entropy).unwrap();
    let me = listener.me().clone();
    let etcd = connect(&me, endpoint, cluster).await;
    let (silo, boot) = node(me.clone(), hosts, shared, etcd);
    let running = boot.start(silo).unwrap();
    let serving = tokio::spawn(async move {
        let _served = listener.serve(silo, core::future::pending()).await;
    });
    (
        silo,
        Side {
            me,
            client: Client::new(silo),
            running,
            tasks: [serving],
        },
    )
}

/// Two silos serving each other over gRPC and sharing a private etcd;
/// `left_hosts` and `right_hosts` say which host tallies.
async fn pair(etcd: Option<EtcdServer>, left_hosts: bool, right_hosts: bool) -> Option<Pair> {
    let server = etcd?;
    let cluster = String::from("grpc");
    let (left_silo, left) = side(server.endpoint(), &cluster, left_hosts, None).await;
    let (_, right) = side(server.endpoint(), &cluster, right_hosts, Some(left_silo)).await;
    Some(Pair {
        left,
        right,
        _server: server,
    })
}

async fn ask<M>(client: Client<Node>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

async fn holder(client: Client<Node>, key: u32) -> Option<Peer> {
    let encoded = Bytes::from(postcard::to_allocvec(&key).unwrap());
    let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, encoded);
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), locate)
        .await
        .ok()?;
    awaiting.reply().await.ok()?
}

async fn advertised(client: Client<Node>) -> bool {
    for _ in 0..400 {
        if holder(client, u32::MAX).await.is_some() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_grains_on_other_silos(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(pair) = pair(etcd, false, true).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 7, Bump { by: 2 }).await, Ok(2));
    assert_eq!(ask(left, 7, Bump { by: 3 }).await, Ok(5));
    assert_eq!(holder(left, 7).await, Some(pair.right.me.clone()));
    assert_eq!(ask(right, 7, Read).await, Ok((5, 1)));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(pair) = pair(etcd, true, true).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    for key in 0..16 {
        let (from_left, from_right) = tokio::join!(
            ask(left, key, Bump { by: 1 }),
            ask(right, key, Bump { by: 1 })
        );
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(left, key, Read).await, Ok((2, 1)));
        assert_eq!(ask(right, key, Read).await, Ok((2, 1)));
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_hand_their_grains_over(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(pair) = pair(etcd, true, true).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    let key = 3;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(right, key, Bump { by: 4 }).await, Ok(4));
    assert_eq!(holder(left, key).await, Some(pair.right.me.clone()));
    pair.right.running.drain().await;
    assert_eq!(ask(left, key, Bump { by: 1 }).await, Ok(5));
    assert_eq!(ask(left, key, Read).await, Ok((5, 2)));
    assert_eq!(holder(left, key).await, Some(pair.left.me.clone()));
}
