//! Silos on a multi-thread runtime linked over gRPC, sharing a directory
//! kept in a private etcd.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "test fixtures fail loudly and say why they skip"
)]

use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;
use std::path::PathBuf;
use std::process::Stdio;

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Exposed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Route;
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
use tokio::process::Child;
use tokio::process::Command;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Bump(u32);

impl Message for Bump {
    const NAME: &'static str = "etcd.grpc.tally.bump";
    type Reply = u32;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Read;

impl Message for Read {
    const NAME: &'static str = "etcd.grpc.tally.read";
    type Reply = (u32, u32);
}

enum TallyApi {}

impl GrainInterface for TallyApi {
    const NAME: &'static str = "etcd.grpc.tally";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = TallyRequest;
    type Placement = Anywhere;
}

#[derive(Debug)]
enum TallyRequest {
    Bump(Bump),
    Read(Read),
    Activated(Activated),
}

impl From<Bump> for TallyRequest {
    fn from(msg: Bump) -> Self {
        Self::Bump(msg)
    }
}

impl From<Read> for TallyRequest {
    fn from(msg: Read) -> Self {
        Self::Read(msg)
    }
}

impl From<Activated> for TallyRequest {
    fn from(msg: Activated) -> Self {
        Self::Activated(msg)
    }
}

impl Accepts<Bump> for TallyApi {}
impl Accepts<Read> for TallyApi {}
impl Accepts<Activated> for TallyApi {}

impl DecodeRequest<Postcard> for TallyApi {
    fn decode_request(
        codec: &Postcard,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<TallyRequest, DecodeError<postcard::Error>> {
        if message == Fingerprint::message::<Bump>() {
            return Decode::<Bump>::decode(codec, payload)
                .map(TallyRequest::from)
                .map_err(DecodeError::Codec);
        }
        if message == Fingerprint::message::<Read>() {
            return Decode::<Read>::decode(codec, payload)
                .map(TallyRequest::from)
                .map_err(DecodeError::Codec);
        }
        Err(DecodeError::UnknownMessage)
    }
}

#[derive(Debug, Default, Clone)]
struct Tally {
    count: u32,
    activations: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C, R> Dispatch<C, R> for Tally
where
    C: Send,
    R: Respond<Bump> + Respond<Read> + Respond<Activated> + Send,
{
    fn access(request: &TallyRequest) -> Access {
        match request {
            TallyRequest::Read(_) => Access::Read,
            TallyRequest::Bump(_) | TallyRequest::Activated(_) => Access::Write,
        }
    }

    fn activated() -> Option<TallyRequest> {
        Some(teatro::runtime::activated().into())
    }

    fn dispatch(
        &mut self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        match request {
            TallyRequest::Bump(Bump(by)) => {
                self.count += by;
                Respond::<Bump>::respond(responder, self.count);
            }
            TallyRequest::Activated(_) => {
                self.activations += 1;
                Respond::<Activated>::respond(responder, ());
            }
            TallyRequest::Read(_) => {
                Respond::<Read>::respond(responder, (self.count, self.activations));
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, TallyRequest>> + Send {
        ready(match request {
            TallyRequest::Read(_) => {
                Respond::<Read>::respond(responder, (self.count, self.activations));
                Ok(Ok(()))
            }
            write @ (TallyRequest::Bump(_) | TallyRequest::Activated(_)) => Err(write),
        })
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
    tallies: Host<TallyApi, Self>,
    store: Host<StoreApi<Tally>, Self>,
    directory: Host<Dir, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Config = SiloConfig;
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

impl Route<SpawnApi<SendTask>> for Node {
    fn host(&self) -> &Host<SpawnApi<SendTask>, Self> {
        &self.spawner
    }
}

impl Route<TallyApi> for Node {
    fn host(&self) -> &Host<TallyApi, Self> {
        &self.tallies
    }
}

impl Route<StoreApi<Tally>> for Node {
    fn host(&self) -> &Host<StoreApi<Tally>, Self> {
        &self.store
    }
}

impl Route<Dir> for Node {
    fn host(&self) -> &Host<Dir, Self> {
        &self.directory
    }
}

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

/// Start a private etcd, or `None` when no etcd binary is found. Ports
/// picked free may be taken again before etcd binds them, so a server
/// that does not come up is started anew on other ports.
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
    let data = std::env::temp_dir().join(format!("teatro-etcd-{}-{client}", std::process::id()));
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
    tasks: [JoinHandle<()>; 2],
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
    _server: Server,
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
    let keepalive = tokio::spawn(etcd.keepalive());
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
            tasks: [keepalive, serving],
        },
    )
}

/// Two silos serving each other over gRPC and sharing a private etcd;
/// `left_hosts` and `right_hosts` say which host tallies.
async fn pair(left_hosts: bool, right_hosts: bool) -> Option<Pair> {
    let server = server().await?;
    let cluster = format!("grpc-{}", free_port());
    let (left_silo, left) = side(&server.endpoint, &cluster, left_hosts, None).await;
    let (_, right) = side(&server.endpoint, &cluster, right_hosts, Some(left_silo)).await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_grains_on_other_silos() {
    let Some(pair) = pair(false, true).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 7, Bump(2)).await, Ok(2));
    assert_eq!(ask(left, 7, Bump(3)).await, Ok(5));
    assert_eq!(holder(left, 7).await, Some(pair.right.me.clone()));
    assert_eq!(ask(right, 7, Read).await, Ok((5, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos() {
    let Some(pair) = pair(true, true).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    for key in 0..16 {
        let (from_left, from_right) =
            tokio::join!(ask(left, key, Bump(1)), ask(right, key, Bump(1)));
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(left, key, Read).await, Ok((2, 1)));
        assert_eq!(ask(right, key, Read).await, Ok((2, 1)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_hand_their_grains_over() {
    let Some(pair) = pair(true, true).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    let key = 3;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(right, key, Bump(4)).await, Ok(4));
    assert_eq!(holder(left, key).await, Some(pair.right.me.clone()));
    pair.right.running.drain().await;
    assert_eq!(ask(left, key, Bump(1)).await, Ok(5));
    assert_eq!(ask(left, key, Read).await, Ok((5, 2)));
    assert_eq!(holder(left, key).await, Some(pair.left.me.clone()));
}
