//! Silos on a multi-thread runtime linked over gRPC, sharing a directory
//! kept in a private etcd.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;

use bytes::Bytes;
use duplicate::duplicate_item;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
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
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_etcd::EtcdCluster;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_etcd::Revoker;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::Patience;
use teatro_fixtures::etcd;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Framed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::part::SiloOf;
use teatro_silo::part::StartConfig;
use teatro_silo::part::Stored;
use teatro_silo::shared;
use teatro_silo::store::MemoryStores;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::task::JoinHandle;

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

#[derive(Debug, Default, Clone, Dispatch, LocalDispatch, Interfaces)]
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

#[duplicate_item(Handler; [Handle]; [LocalHandle])]
impl<C: Send> Handler<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        self.count += by;
        ready(Ok(self.count))
    }
}

#[duplicate_item(Handler; [Handle]; [LocalHandle])]
impl<C: Send> Handler<Activated, C> for Tally {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

#[duplicate_item(Reads; [Query]; [LocalQuery])]
impl<C: Send> Reads<Read, C> for Tally {
    fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        ready(Ok((self.count, self.activations)))
    }
}

type Grpc = Framed<Postcard, Bytes, Peer>;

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
    type Flavor = teatro_silo::binding::Shared;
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
teatro_silo::tasks!(Node {
    virtual Tally,
    pinned TonicLink,
    pinned Etcd,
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
        teatro_tokio::seed().unwrap(),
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
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining);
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
    let listener = Listener::bind(&tonic_config(), teatro_tokio::seed().unwrap()).unwrap();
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

async fn ask<S, M>(client: Client<S>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    S: SharedRoute<TallyApi> + Silo<Cluster = Grpc>,
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

async fn holder<S>(client: Client<S>, key: u32) -> Option<Peer>
where
    S: SharedRoute<Dir> + Silo<Cluster = Grpc>,
{
    let encoded = Bytes::from(postcard::to_allocvec(&key).unwrap());
    let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, encoded);
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), locate)
        .await
        .ok()?;
    match awaiting.reply().await {
        Ok(Located::At(holder)) => Some(holder),
        Ok(Located::Among(_) | Located::Draining | Located::Nowhere) | Err(_) => None,
    }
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
    assert!(
        pair.right
            .running
            .drain(DrainConfig::default())
            .await
            .is_clean()
    );
    assert_eq!(ask(left, key, Bump { by: 1 }).await, Ok(5));
    assert_eq!(ask(left, key, Read).await, Ok((5, 2)));
    assert_eq!(holder(left, key).await, Some(pair.left.me.clone()));
}

teatro_silo::silo! {
    struct Joined on Tokio in EtcdCluster<Postcard, Bytes, Peer, TonicLink, Listener> {
        tallies: stored TallyApi as Tally in MemoryStores,
    }
}

/// A silo that joined with one call, its address, and what ends its lease in
/// etcd.
async fn joined(
    server: &EtcdServer,
    config: ClusterConfig,
) -> (Running<SiloOf<Joined>>, Peer, Revoker) {
    let binding = Tokio::current().unwrap();
    let seed = teatro_tokio::seed().unwrap();
    let etcd = EtcdConfig::builder()
        .endpoints(vec![server.endpoint().to_owned()])
        .build();
    let links = teatro_tonic::listen(&tonic_config(), seed).unwrap();
    let cluster = teatro_etcd::join(links, &binding, Postcard, seed, config, &etcd)
        .await
        .unwrap();
    let (me, revoker) = (cluster.me.clone(), cluster.directory.revoker());
    let node = Joined {
        cluster,
        tallies: Stored::new(MemoryStores),
    };
    let silo = SiloConfig::builder()
        .response_timeout(Duration::from_secs(5))
        .build();
    let config = StartConfig::builder().silo(silo).build();
    (node.start_with(binding, config).unwrap(), me, revoker)
}

/// Whether the address of `peer` can be listened on.
fn is_free(peer: &Peer) -> bool {
    let address = peer.endpoint.trim_start_matches("http://");
    std::net::TcpListener::bind(address).is_ok()
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_join_with_one_call_and_stop_listening_once_drained(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else { return };
    let (left, left_peer, _) = joined(&server, ClusterConfig::default()).await;
    let (right, right_peer, _) = joined(&server, ClusterConfig::default()).await;

    assert_eq!(ask(right.client(), 1, Bump { by: 2 }).await, Ok(2));
    assert_eq!(ask(left.client(), 1, Bump { by: 3 }).await, Ok(5));
    assert_eq!(holder(left.client(), 1).await, Some(right_peer.clone()));

    assert!(!is_free(&right_peer));
    assert!(right.drain(DrainConfig::default()).await.is_clean());
    assert!(is_free(&right_peer), "a drained silo still listens");
    // Each keeps its counts in its own memory.
    assert_eq!(ask(left.client(), 1, Bump { by: 1 }).await, Ok(1));
    assert_eq!(holder(left.client(), 1).await, Some(left_peer.clone()));
    assert!(!is_free(&left_peer));
    assert!(left.drain(DrainConfig::default()).await.is_clean());
}

/// The silo renews too rarely to learn it in time from a renewal.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silo_that_joined_with_one_call_watches_its_lease(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else { return };
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(600))
        .renew_every(Duration::from_secs(200))
        .build();
    let (silo, _, revoker) = joined(&server, config).await;
    let client = silo.client();
    assert_eq!(ask(client, 1, Bump { by: 2 }).await, Ok(2));
    assert_eq!(ask(client, 1, Read).await, Ok((2, 1)));
    revoker.revoke().await.unwrap();
    let fenced = Patience::builder()
        .within(Duration::from_secs(20))
        .every(Duration::from_millis(20))
        .build()
        .eventually(|| async { ask(client, 1, Read).await != Ok((2, 1)) })
        .await;
    assert!(fenced, "the silo did not hear that its lease ended");
}
