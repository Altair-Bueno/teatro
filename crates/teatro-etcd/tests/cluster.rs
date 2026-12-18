//! Silos on a multi-thread runtime sharing a directory kept in a private
//! etcd, reaching each other through channel-backed links.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "test fixtures fail loudly and say why they skip"
)]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::task::Poll;
use core::time::Duration;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Instant;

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
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Lapsed;
use teatro::system::Locate;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TopicApi;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_etcd::Presences;
use teatro_etcd::Publisher;
use teatro_etcd::Revoker;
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
use teatro_silo::Network;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::conformance::KitLink;
use teatro_silo::conformance::KitPeer;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::process::Child;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;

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
    const NAME: &'static str = "etcd.tally.bump";
    type Reply = u32;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Read;

impl Message for Read {
    const NAME: &'static str = "etcd.tally.read";
    type Reply = (u32, u32);
}

enum TallyApi {}

impl GrainInterface for TallyApi {
    const NAME: &'static str = "etcd.tally";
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

type Feed = TopicApi<Silos<KitPeer>>;
type Seen = <StdChannels as Channels>::Sender<Presence<KitPeer>>;
type Sightings = <StdChannels as Channels>::Receiver<Presence<KitPeer>>;
type Gate = <StdChannels as Channels>::Sender<NoReply>;
type Gated = <StdChannels as Channels>::Receiver<NoReply>;

/// The silo's stream of silo presence, handing every item to the test once
/// its gate lets it: every error sent through the gate fails one item, and
/// the rest pass once it closes.
struct Watcher {
    seen: Seen,
    gated: Gated,
}

impl Grain for Watcher {
    type Interface = Feed;
    type Error = NoReply;
}

impl Pinned for Watcher {}

macro_rules! watcher_dispatch {
    ($dispatch:ident, [$($send:tt)*]) => {
        impl<C, R> $dispatch<C, R> for Watcher
        where
            R: Respond<Publish<Silos<KitPeer>>> $($send)*,
        {
            fn access(_: &Publish<Silos<KitPeer>>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                Publish(presence): Publish<Silos<KitPeer>>,
                _: &mut C,
                responder: &mut R,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                async move {
                    if let Some(failure) =
                        poll_fn(|cx| StdChannels::poll_recv(&mut self.gated, cx)).await
                    {
                        return Err(failure);
                    }
                    let _gone = StdChannels::try_send(&self.seen, presence);
                    Respond::<Publish<Silos<KitPeer>>>::respond(responder, ());
                    Ok(())
                }
            }

            fn query(
                &self,
                request: Publish<Silos<KitPeer>>,
                _: &mut C,
                _: &mut R,
            ) -> impl Future<Output = Result<Result<(), NoReply>, Publish<Silos<KitPeer>>>> $($send)* {
                ready(Err(request))
            }
        }
    };
}

watcher_dispatch!(LocalDispatch, []);
watcher_dispatch!(Dispatch, [+ Send]);

/// A silo joining or leaving, whatever revision it came with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Joined(KitPeer),
    Left(KitPeer),
}

impl From<Presence<KitPeer>> for Change {
    fn from(presence: Presence<KitPeer>) -> Self {
        match presence {
            Presence::Joined { silo, .. } => Self::Joined(silo),
            Presence::Left { silo, .. } => Self::Left(silo),
        }
    }
}

const LEFT: KitPeer = 1;
const RIGHT: KitPeer = 2;
const THIRD: KitPeer = 3;

/// How long the silos wait for room in a full mailbox.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);

enum PoolCluster {}

impl Cluster for PoolCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

type Dir = DirectoryApi<Vec<u8>, KitPeer>;
type Etcd = EtcdDirectory<Vec<u8>, KitPeer, Postcard>;

struct Pool {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self>,
    store: Host<StoreApi<Tally>, Self>,
    directory: Host<Dir, Self>,
    feed: Host<Feed, Self>,
    network: Option<Network<Self>>,
}

impl Route<Feed> for Pool {
    fn host(&self) -> &Host<Feed, Self> {
        &self.feed
    }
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

impl Route<SpawnApi<SendTask>> for Pool {
    fn host(&self) -> &Host<SpawnApi<SendTask>, Self> {
        &self.spawner
    }
}

impl Route<TallyApi> for Pool {
    fn host(&self) -> &Host<TallyApi, Self> {
        &self.tallies
    }
}

impl Route<StoreApi<Tally>> for Pool {
    fn host(&self) -> &Host<StoreApi<Tally>, Self> {
        &self.store
    }
}

impl Route<Dir> for Pool {
    fn host(&self) -> &Host<Dir, Self> {
        &self.directory
    }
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

/// Forwards connections to `endpoint` until aborted, which cuts every
/// connection it carries.
async fn proxy(endpoint: &str) -> (String, JoinHandle<()>) {
    let target = endpoint.trim_start_matches("http://").to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((mut inbound, _)) = listener.accept().await {
            let target = target.clone();
            carried.spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(target).await {
                    let _copied = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (address, task)
}

/// A proxy to `endpoint`, like [`proxy`], that stops passing anything on
/// once told through the sender, keeping every connection open: etcd then
/// seems to hang rather than to be gone.
async fn stalling_proxy(endpoint: &str) -> (String, JoinHandle<()>, mpsc::UnboundedSender<()>) {
    let target = endpoint.trim_start_matches("http://").to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (stall, mut stalled) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        let mut stops: Vec<mpsc::UnboundedSender<()>> = Vec::new();
        let mut held = Vec::new();
        let mut stalling = false;
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut inbound, _)) = accepted else { break };
                    if stalling {
                        held.push(inbound);
                        continue;
                    }
                    let target = target.clone();
                    let (stop, mut stopped) = mpsc::unbounded_channel::<()>();
                    stops.push(stop);
                    carried.spawn(async move {
                        let Ok(mut outbound) = TcpStream::connect(target).await else {
                            return;
                        };
                        tokio::select! {
                            _copied = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                            _stopped = stopped.recv() => core::future::pending::<()>().await,
                        }
                    });
                }
                _told = stalled.recv(), if !stalling => {
                    stalling = true;
                    for stop in stops.drain(..) {
                        let _ended_already = stop.send(());
                    }
                }
            }
        }
    });
    (address, task, stall)
}

fn fast() -> ClusterConfig {
    ClusterConfig::builder()
        .lease(Duration::from_millis(1_000))
        .renew_every(Duration::from_millis(100))
        .build()
}

/// How long the silos of these tests wait for one etcd request.
const REQUEST_TIMEOUT: Duration = Duration::from_millis(250);

async fn connect(me: KitPeer, endpoint: &str, cluster: &str, config: &ClusterConfig) -> Etcd {
    connect_as(me, None, endpoint, cluster, config, REQUEST_TIMEOUT).await
}

/// Connect as silo `me`, known by `name` across restarts, giving up on an
/// etcd request after `request_timeout`.
async fn connect_as(
    me: KitPeer,
    name: Option<&str>,
    endpoint: &str,
    cluster: &str,
    config: &ClusterConfig,
    request_timeout: Duration,
) -> Etcd {
    let etcd = EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .cluster(cluster.to_owned())
        .maybe_name(name)
        .request_timeout(request_timeout)
        .connect_timeout(Duration::from_millis(500))
        .ttl_margin(Duration::from_millis(600))
        .build();
    EtcdDirectory::connect(&me, Postcard, teatro_tokio::entropy, config, &etcd)
        .await
        .unwrap()
}

/// A silo of the pool, not yet started, sharing the store of `shared`,
/// with what its [`Silos`] stream receives and the gate holding that stream
/// until dropped.
fn member(
    binding: Tokio,
    me: KitPeer,
    hosts: bool,
    shared: Option<&'static Pool>,
    peers: Vec<(KitPeer, Frames)>,
    etcd: Etcd,
    config: ClusterConfig,
) -> (&'static Pool, Boot<Pool>, Sightings, Gate) {
    let mut boot = Boot::new();
    let (seen, sightings) = StdChannels::channel(Capacity::Unbounded);
    let (gate, gated) = StdChannels::channel(Capacity::Unbounded);
    let feed = shared::pin_all(
        &mut boot,
        HostConfig::builder().mailbox(Capacity::ONE).build(),
        Watcher { seen, gated },
    );
    let host = HostConfig::default;
    let store = shared
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, host(), MemoryStore::<Tally>::default()));
    let links = shared::pin_all(&mut boot, host(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, host(), etcd);
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, host())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, host())
    };
    let mut exposed = Exposed::new();
    if hosts {
        shared::expose::<TallyApi, Pool>(&mut exposed);
    }
    let joining = Joining {
        me,
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config,
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining, exposed);
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(RESPONSE_TIMEOUT)
            .build(),
        spawner: shared::spawner(&mut boot, host()),
        tallies,
        store,
        directory,
        feed,
        network: Some(network),
    }));
    (silo, boot, sightings, gate)
}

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

struct Side {
    client: Client<Pool>,
    running: Running<Pool>,
    publishing: Option<JoinHandle<()>>,
    fencing: Option<JoinHandle<()>>,
    sightings: Sightings,
    gate: Option<Gate>,
    revoker: Revoker,
}

impl Drop for Side {
    fn drop(&mut self) {
        for task in [&self.publishing, &self.fencing].into_iter().flatten() {
            task.abort();
        }
    }
}

/// How the left silo of [`pair_on`] reaches etcd.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reach {
    /// Straight.
    Direct,
    /// Through a proxy whose task the caller aborts to cut it off.
    Proxied,
    /// Through a proxy that the sender in [`Pair::stall`] makes stop
    /// passing anything on.
    Stalling,
}

/// How [`pair_on`] sets the two silos up.
#[derive(Clone, Copy)]
struct Setup {
    hosts: [bool; 2],
    config: ClusterConfig,
    reach: Reach,
    request_timeout: Duration,
    left_name: Option<&'static str>,
    publishing: [bool; 2],
    gated: bool,
    fencing: bool,
}

impl Setup {
    const fn new(left_hosts: bool, right_hosts: bool, config: ClusterConfig) -> Self {
        Self {
            hosts: [left_hosts, right_hosts],
            config,
            reach: Reach::Direct,
            request_timeout: REQUEST_TIMEOUT,
            left_name: None,
            publishing: [false; 2],
            gated: false,
            fencing: false,
        }
    }
}

struct Pair {
    left: Side,
    right: Side,
    endpoint: String,
    cluster: String,
    stall: Option<mpsc::UnboundedSender<()>>,
    _server: Server,
}

/// Two started silos sharing a private etcd; `left_hosts` and
/// `right_hosts` say which host tallies.
async fn pair(
    left_hosts: bool,
    right_hosts: bool,
    config: ClusterConfig,
) -> Option<(Pair, Option<JoinHandle<()>>)> {
    Box::pin(pair_with(Setup::new(left_hosts, right_hosts, config))).await
}

/// Like [`pair`], set up by `setup`.
async fn pair_with(setup: Setup) -> Option<(Pair, Option<JoinHandle<()>>)> {
    let server = Box::pin(server()).await?;
    let cluster = format!("test-{}", free_port());
    Some(Box::pin(pair_on(server, cluster, setup)).await)
}

/// Two started silos of `cluster` on `server`. The left silo reaches etcd
/// as `reach` says; with `publishing`, either silo takes its
/// turn at publishing presence on [`Silos`]; with `gated`, the left silo's
/// [`Silos`] stream waits for its gate; with `fencing`, the left silo fences as
/// soon as its lease goes.
async fn pair_on(server: Server, cluster: String, setup: Setup) -> (Pair, Option<JoinHandle<()>>) {
    let config = setup.config;
    let (left_endpoint, cut, stall) = match setup.reach {
        Reach::Direct => (server.endpoint.clone(), None, None),
        Reach::Proxied => {
            let (address, task) = proxy(&server.endpoint).await;
            (address, Some(task), None)
        }
        Reach::Stalling => {
            let (address, task, stall) = stalling_proxy(&server.endpoint).await;
            (address, Some(task), Some(stall))
        }
    };
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let mut left_etcd = connect_as(
        LEFT,
        setup.left_name,
        &left_endpoint,
        &cluster,
        &config,
        setup.request_timeout,
    )
    .await;
    let right_etcd = connect(RIGHT, &server.endpoint, &cluster, &config).await;
    let (left_revoker, right_revoker) = (left_etcd.revoker(), right_etcd.revoker());
    let left_publisher = setup.publishing[0].then(|| left_etcd.publisher());
    let right_publisher = setup.publishing[1].then(|| right_etcd.publisher());
    let left_watch = left_etcd.lease_watch();
    let (left, left_boot, left_sightings, left_gate) = member(
        binding.clone(),
        LEFT,
        setup.hosts[0],
        None,
        peers(),
        left_etcd,
        config,
    );
    let (right, right_boot, right_sightings, _) = member(
        binding,
        RIGHT,
        setup.hosts[1],
        Some(left),
        peers(),
        right_etcd,
        config,
    );
    let left_running = left_boot.start(left).unwrap();
    let right_running = right_boot.start(right).unwrap();
    read(left, left_frames);
    read(right, right_frames);
    let fencing = setup.fencing.then(|| {
        let fencer = left_running.fencer();
        tokio::spawn(left_watch.run(move || fencer.fence()))
    });
    let publishing = |publisher: Option<Publisher<KitPeer, Postcard>>, silo| {
        publisher.map(|publisher| tokio::spawn(publisher.publish(Client::new(silo))))
    };
    (
        Pair {
            left: Side {
                client: Client::new(left),
                running: left_running,
                revoker: left_revoker,
                publishing: publishing(left_publisher, left),
                fencing,
                sightings: left_sightings,
                gate: setup.gated.then_some(left_gate),
            },
            right: Side {
                client: Client::new(right),
                running: right_running,
                revoker: right_revoker,
                publishing: publishing(right_publisher, right),
                fencing: None,
                sightings: right_sightings,
                gate: None,
            },
            endpoint: server.endpoint.clone(),
            cluster,
            stall,
            _server: server,
        },
        cut,
    )
}

async fn ask<M>(client: Client<Pool>, key: u32, msg: M) -> Result<M::Reply, NoReply>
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

async fn directory<M>(client: Client<Pool>, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send> + Send,
    Dir: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

fn encoded(key: u32) -> Vec<u8> {
    postcard::to_allocvec(&key).unwrap()
}

fn tallies() -> Fingerprint {
    Fingerprint::interface::<TallyApi>()
}

fn other() -> Fingerprint {
    Fingerprint::from(0x5eed)
}

fn locate(interface: Fingerprint, version: u16, key: &[u8]) -> Locate<Vec<u8>, KitPeer> {
    Locate::new(interface, version, key.to_vec())
}

fn claim(interface: Fingerprint, key: &[u8]) -> Claim<Vec<u8>, KitPeer> {
    Claim::new(interface, key.to_vec())
}

fn advertise(version: u16, eligible: Eligible<Vec<u8>>, lease: Duration) -> Advertise<Vec<u8>> {
    Advertise {
        interface: other(),
        version,
        eligible,
        lease,
    }
}

async fn advertised(client: Client<Pool>) -> bool {
    for _ in 0..400 {
        if matches!(
            directory(client, locate(tallies(), 1, &encoded(0))).await,
            Ok(Some(_))
        ) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claims_are_exclusive_until_released() {
    let Some((pair, _)) = pair(false, false, ClusterConfig::default()).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    let key = b"a/b\0c";
    assert_eq!(directory(left, claim(other(), key)).await, Ok(Ok(())));
    assert_eq!(
        directory(right, claim(other(), key)).await,
        Ok(Err(Claimed(LEFT)))
    );
    assert_eq!(directory(left, claim(other(), key)).await, Ok(Ok(())));
    assert_eq!(
        directory(
            right,
            Release {
                interface: other(),
                key: key.to_vec()
            }
        )
        .await,
        Ok(())
    );
    assert_eq!(
        directory(right, claim(other(), key)).await,
        Ok(Err(Claimed(LEFT)))
    );
    assert_eq!(
        directory(
            left,
            Release {
                interface: other(),
                key: key.to_vec()
            }
        )
        .await,
        Ok(())
    );
    assert_eq!(directory(right, claim(other(), key)).await, Ok(Ok(())));
    assert_eq!(
        directory(left, locate(other(), 1, key)).await,
        Ok(Some(RIGHT))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookups_prefer_holders_then_current_versions() {
    let Some((pair, _)) = pair(false, false, ClusterConfig::default()).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    let lease = Duration::from_secs(30);
    assert_eq!(directory(left, locate(other(), 1, b"k")).await, Ok(None));
    assert_eq!(
        directory(left, advertise(2, Eligible::AnyKey, lease)).await,
        Ok(Ok(()))
    );
    assert_eq!(
        directory(right, advertise(1, Eligible::AnyKey, lease)).await,
        Ok(Ok(()))
    );
    for _ in 0..16 {
        assert_eq!(
            directory(right, locate(other(), 2, b"k")).await,
            Ok(Some(LEFT))
        );
    }
    let mut seen = Vec::new();
    for _ in 0..64 {
        seen.push(
            directory(left, locate(other(), 1, b"k"))
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert!(seen.contains(&LEFT) && seen.contains(&RIGHT), "{seen:?}");
    assert_eq!(directory(right, claim(other(), b"k")).await, Ok(Ok(())));
    for _ in 0..16 {
        assert_eq!(
            directory(left, locate(other(), 2, b"k")).await,
            Ok(Some(RIGHT))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn advertisements_honour_keys_and_withdrawals() {
    let Some((pair, _)) = pair(false, false, ClusterConfig::default()).await else {
        return;
    };
    let left = pair.left.client;
    let lease = Duration::from_secs(30);
    let only = Eligible::Key(b"mine".to_vec());
    assert_eq!(
        directory(left, advertise(1, only.clone(), lease)).await,
        Ok(Ok(()))
    );
    assert_eq!(
        directory(left, locate(other(), 1, b"mine")).await,
        Ok(Some(LEFT))
    );
    assert_eq!(
        directory(left, locate(other(), 1, b"yours")).await,
        Ok(None)
    );
    assert_eq!(
        directory(left, advertise(1, only, Duration::ZERO)).await,
        Ok(Ok(()))
    );
    assert_eq!(directory(left, locate(other(), 1, b"mine")).await, Ok(None));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lapsed_leases_drop_their_claims() {
    let setup = Setup {
        reach: Reach::Proxied,
        ..Setup::new(false, false, fast())
    };
    let Some((pair, cut)) = pair_with(setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert_eq!(directory(left, claim(other(), b"k")).await, Ok(Ok(())));
    assert_eq!(
        directory(right, claim(other(), b"k")).await,
        Ok(Err(Claimed(LEFT)))
    );
    cut.unwrap().abort();
    let started = Instant::now();
    while directory(right, claim(other(), b"k")).await != Ok(Ok(())) {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the lease never lapsed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        started.elapsed() >= Duration::from_millis(1_000),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_follows_leases() {
    let Some((pair, _)) = pair(false, false, ClusterConfig::default()).await else {
        return;
    };
    let watcher = connect(
        THIRD + 1,
        &pair.endpoint,
        &pair.cluster,
        &ClusterConfig::default(),
    )
    .await;
    let mut presences: Presences<KitPeer, Postcard> = watcher.presence().await.unwrap();
    let third = connect(
        THIRD,
        &pair.endpoint,
        &pair.cluster,
        &ClusterConfig::default(),
    )
    .await;
    let joined = next(&mut presences).await;
    assert_eq!(Change::from(joined), Change::Joined(THIRD));
    third.revoke().await.unwrap();
    let left = next(&mut presences).await;
    assert_eq!(Change::from(left), Change::Left(THIRD));
    assert!(left.revision() > joined.revision());
}

async fn next(presences: &mut Presences<KitPeer, Postcard>) -> Presence<KitPeer> {
    tokio::time::timeout(Duration::from_secs(5), presences.next())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos() {
    let Some((pair, _)) = pair(true, true, ClusterConfig::default()).await else {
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
async fn calls_reach_grains_through_the_directory() {
    let Some((pair, _)) = pair(false, true, ClusterConfig::default()).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 7, Bump(2)).await, Ok(2));
    assert_eq!(ask(left, 7, Bump(3)).await, Ok(5));
    assert_eq!(ask(right, 7, Read).await, Ok((5, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_hand_their_grains_over() {
    let Some((pair, _)) = pair(true, true, ClusterConfig::default()).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 6, Bump(4)).await, Ok(4));
    assert_eq!(
        directory(right, locate(tallies(), 1, &encoded(6))).await,
        Ok(Some(LEFT))
    );
    pair.left.running.drain().await;
    assert_eq!(ask(right, 6, Bump(1)).await, Ok(5));
    assert_eq!(ask(right, 6, Read).await, Ok((5, 2)));
    assert_eq!(
        directory(right, locate(tallies(), 1, &encoded(6))).await,
        Ok(Some(RIGHT))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_cut_off_from_etcd_fence_before_their_claims_lapse() {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(3_000))
        .renew_every(Duration::from_millis(100))
        .build();
    let setup = Setup {
        reach: Reach::Proxied,
        ..Setup::new(true, true, config)
    };
    let Some((pair, cut)) = pair_with(setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump(1)).await, Ok(1));
    let mut etcd = etcd_client::Client::connect([&pair.endpoint], None)
        .await
        .unwrap();
    let claims = format!("/teatro/{}/claims/", pair.cluster);
    let options = etcd_client::GetOptions::new().with_prefix();
    let held = etcd
        .get(claims.clone(), Some(options.clone()))
        .await
        .unwrap();
    assert_eq!(held.kvs().len(), 1);
    cut.unwrap().abort();
    let started = Instant::now();
    let mut fenced = None;
    let mut lapsed = None;
    while fenced.is_none() || lapsed.is_none() {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "fenced {fenced:?}, lapsed {lapsed:?}"
        );
        if fenced.is_none() && ask(left, 9, Read).await.is_err() {
            fenced = Some(started.elapsed());
        }
        if lapsed.is_none()
            && etcd
                .get(claims.clone(), Some(options.clone()))
                .await
                .unwrap()
                .kvs()
                .is_empty()
        {
            lapsed = Some(started.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (fenced, lapsed) = (fenced.unwrap(), lapsed.unwrap());
    assert!(fenced >= config.lease, "fenced after {fenced:?}");
    assert!(
        fenced < lapsed,
        "fenced after {fenced:?}, claims lapsed after {lapsed:?}"
    );
    assert_eq!(ask(right, 9, Bump(1)).await, Ok(2));
    assert_eq!(ask(right, 9, Read).await, Ok((2, 2)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_whose_etcd_hangs_fence_before_their_claims_lapse() {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(3_000))
        .renew_every(Duration::from_millis(100))
        .build();
    let setup = Setup {
        reach: Reach::Stalling,
        request_timeout: Duration::from_millis(1_000),
        ..Setup::new(true, true, config)
    };
    let Some((pair, _proxy)) = pair_with(setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump(1)).await, Ok(1));
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 1);
    pair.stall.as_ref().unwrap().send(()).unwrap();
    let started = Instant::now();
    let mut fenced = None;
    let mut lapsed = None;
    let fencing = async {
        while ask(left, 9, Read).await == Ok((1, 1)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        fenced = Some(started.elapsed());
    };
    let lapsing = async {
        while claims(&pair.endpoint, &pair.cluster).await > 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        lapsed = Some(started.elapsed());
    };
    let both = async { tokio::join!(fencing, lapsing) };
    assert!(
        Box::pin(tokio::time::timeout(Duration::from_secs(15), both))
            .await
            .is_ok(),
        "fenced {fenced:?}, lapsed {lapsed:?}"
    );
    let (fenced, lapsed) = (fenced.unwrap(), lapsed.unwrap());
    assert!(
        fenced < lapsed,
        "fenced after {fenced:?}, claims lapsed after {lapsed:?}"
    );
    assert_eq!(ask(right, 9, Bump(1)).await, Ok(2));
}

/// The lease ids of every silo present in `cluster`.
async fn leases(endpoint: &str, cluster: &str) -> Vec<i64> {
    let mut etcd = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    let options = etcd_client::GetOptions::new().with_prefix();
    etcd.get(format!("/teatro/{cluster}/silos/"), Some(options))
        .await
        .unwrap()
        .kvs()
        .iter()
        .filter_map(|kv| {
            kv.value()
                .first_chunk::<8>()
                .map(|id| i64::from_be_bytes(*id))
        })
        .collect()
}

/// Revoke every silo's lease, as an operator or a restore of etcd would.
async fn revoke_all(endpoint: &str, cluster: &str) {
    let mut etcd = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    for id in leases(endpoint, cluster).await {
        etcd.lease_revoke(id).await.unwrap();
    }
}

/// How many claims `cluster` holds.
async fn claims(endpoint: &str, cluster: &str) -> usize {
    let mut etcd = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    let options = etcd_client::GetOptions::new().with_prefix();
    etcd.get(format!("/teatro/{cluster}/claims/"), Some(options))
        .await
        .unwrap()
        .kvs()
        .len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_whose_lease_was_revoked_fence_at_once() {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(30))
        .renew_every(Duration::from_millis(100))
        .build();
    let Some((pair, _)) = pair(true, true, config).await else {
        return;
    };
    let left = pair.left.client;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump(1)).await, Ok(1));
    assert_eq!(ask(left, 9, Read).await, Ok((1, 1)));
    revoke_all(&pair.endpoint, &pair.cluster).await;
    let started = Instant::now();
    while ask(left, 9, Read).await != Ok((1, 2)) {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the activation outlived its lease"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claims_fail_until_a_lapsed_lease_is_reported() {
    let lease = Duration::from_secs(60);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_secs(30))
        .build();
    let Some((pair, _)) = pair(false, false, config).await else {
        return;
    };
    let left = pair.left.client;
    assert_eq!(directory(left, claim(other(), b"k")).await, Ok(Ok(())));
    revoke_all(&pair.endpoint, &pair.cluster).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(directory(left, claim(other(), b"j")).await, Err(NoReply));
    assert_eq!(
        directory(left, advertise(1, Eligible::AnyKey, lease)).await,
        Err(NoReply)
    );
    assert_eq!(directory(left, Renew { lease }).await, Ok(Err(Lapsed)));
    assert_eq!(directory(left, claim(other(), b"j")).await, Ok(Ok(())));
    assert_eq!(directory(left, Renew { lease }).await, Ok(Ok(())));
    assert_eq!(
        directory(left, advertise(1, Eligible::AnyKey, lease)).await,
        Ok(Ok(()))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_advertise_nothing_keep_their_lease() {
    let config = fast();
    let Some((pair, _)) = pair(false, false, config).await else {
        return;
    };
    let left = pair.left.client;
    assert_eq!(directory(left, claim(other(), b"k")).await, Ok(Ok(())));
    tokio::time::sleep((config.lease + config.renew_every) * 3).await;
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 2);
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 1);
    revoke_all(&pair.endpoint, &pair.cluster).await;
    let revoked = Instant::now();
    while directory(left, claim(other(), b"j")).await != Ok(Ok(())) {
        assert!(
            revoked.elapsed() < config.renew_every * 10,
            "the lease never came back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Environment variable that turns [`earlier_incarnation`] into a silo
/// for [`restarted_silos_supersede_their_earlier_incarnation`]: the etcd
/// endpoint and the cluster, separated by a space.
const EARLIER: &str = "TEATRO_ETCD_EARLIER_INCARNATION";

/// What [`earlier_incarnation`] prints once it holds a grain.
const HOLDING: &str = "teatro-etcd: holding grain 5";

/// The earlier incarnation of silo `pod-0`, run in a child process: it
/// claims grain 5, says so, and runs until killed. Without [`EARLIER`] it
/// does nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn earlier_incarnation() {
    let Ok(spec) = std::env::var(EARLIER) else {
        return;
    };
    let (endpoint, cluster) = spec.split_once(' ').unwrap();
    let config = ClusterConfig::default();
    let etcd = connect_as(
        THIRD,
        Some("pod-0"),
        endpoint,
        cluster,
        &config,
        REQUEST_TIMEOUT,
    )
    .await;
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_me, frames) = StdChannels::channel(Capacity::Unbounded);
    let (silo, boot, _sightings, _) = member(
        binding,
        THIRD,
        true,
        None,
        vec![(THIRD, to_me)],
        etcd,
        config,
    );
    let _running = boot.start(silo).unwrap();
    read(silo, frames);
    let client = Client::new(silo);
    assert!(
        advertised(client).await,
        "the silo never advertised tallies"
    );
    assert_eq!(ask(client, 5, Bump(1)).await, Ok(1));
    println!("{HOLDING}");
    core::future::pending::<()>().await;
}

/// Run [`earlier_incarnation`] as a silo of `cluster` in a child process,
/// killed when dropped, once it holds grain 5.
async fn earlier(endpoint: &str, cluster: &str) -> Child {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "earlier_incarnation",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(EARLIER, format!("{endpoint} {cluster}"))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.ends_with(HOLDING) {
                return;
            }
        }
        panic!("the earlier incarnation exited before holding grain 5");
    })
    .await
    .unwrap();
    child
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_silos_supersede_their_earlier_incarnation() {
    let Some(server) = server().await else {
        return;
    };
    let cluster = format!("test-{}", free_port());
    let config = ClusterConfig::default();
    let mut earlier = earlier(&server.endpoint, &cluster).await;
    assert_eq!(claims(&server.endpoint, &cluster).await, 1);
    earlier.kill().await.unwrap();
    assert_eq!(claims(&server.endpoint, &cluster).await, 1);
    let setup = Setup {
        left_name: Some("pod-0"),
        ..Setup::new(true, false, config)
    };
    let (pair, _) = Box::pin(pair_on(server, cluster, setup)).await;
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 0);
    let right = pair.right.client;
    assert!(advertised(right).await, "no silo advertised tallies");
    assert_eq!(ask(right, 5, Bump(1)).await, Ok(1));
    assert_eq!(
        directory(right, locate(tallies(), 1, &encoded(5))).await,
        Ok(Some(LEFT))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leases_already_gone_end_at_once() {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(30))
        .renew_every(Duration::from_secs(10))
        .build();
    let Some((pair, _)) = pair(false, false, config).await else {
        return;
    };
    let left = pair.left.client;
    let end = Renew {
        lease: Duration::ZERO,
    };
    assert_eq!(directory(left, end).await, Ok(Ok(())));
    assert_eq!(directory(left, end).await, Ok(Ok(())));
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_revoke_their_lease() {
    let Some((pair, _)) = pair(true, true, ClusterConfig::default()).await else {
        return;
    };
    let left = pair.left.client;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 6, Bump(1)).await, Ok(1));
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 2);
    pair.left.running.drain().await;
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 1);
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_silos_topic_hears_silos_join_and_leave() {
    let setup = Setup {
        publishing: [true, false],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(setup).await else {
        return;
    };
    assert_eq!(presence_leader(&pair.endpoint, &pair.cluster).await, LEFT);
    let sightings = &mut pair.left.sightings;
    assert_eq!(
        Change::from(sighting(sightings).await),
        Change::Joined(LEFT)
    );
    assert_eq!(
        Change::from(sighting(sightings).await),
        Change::Joined(RIGHT)
    );
    let third = connect(
        THIRD,
        &pair.endpoint,
        &pair.cluster,
        &ClusterConfig::default(),
    )
    .await;
    assert_eq!(
        Change::from(sighting(sightings).await),
        Change::Joined(THIRD)
    );
    third.revoke().await.unwrap();
    assert_eq!(Change::from(sighting(sightings).await), Change::Left(THIRD));
}

/// The changes the left silo's [`Silos`] stream receives until it heard
/// `count` of them or stays silent for longer than a refused publish takes.
async fn heard_by_left(pair: &mut Pair, count: usize) -> Vec<Change> {
    let mut heard = Vec::new();
    while heard.len() < count {
        let next = poll_fn(|cx| StdChannels::poll_recv(&mut pair.left.sightings, cx));
        let Ok(Some(presence)) = tokio::time::timeout(RESPONSE_TIMEOUT * 2, next).await else {
            break;
        };
        let change = Change::from(presence);
        if !heard.contains(&change) {
            heard.push(change);
        }
    }
    heard
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_refused_by_a_full_topic_is_published_later() {
    let setup = Setup {
        publishing: [true, false],
        gated: true,
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(setup).await else {
        return;
    };
    let config = ClusterConfig::default();
    let third = connect(THIRD, &pair.endpoint, &pair.cluster, &config).await;
    tokio::time::sleep(RESPONSE_TIMEOUT * 2).await;
    drop(pair.left.gate.take());
    third.revoke().await.unwrap();
    let expected = [
        Change::Joined(LEFT),
        Change::Joined(RIGHT),
        Change::Joined(THIRD),
        Change::Left(THIRD),
    ];
    let heard = heard_by_left(&mut pair, expected.len()).await;
    for change in expected {
        assert!(
            heard.contains(&change),
            "{change:?} was lost, only heard {heard:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_its_topic_fails_to_take_is_published_again() {
    let setup = Setup {
        publishing: [true, false],
        gated: true,
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(setup).await else {
        return;
    };
    let gate = pair.left.gate.take().unwrap();
    assert!(StdChannels::try_send(&gate, NoReply).is_ok());
    drop(gate);
    let expected = [Change::Joined(LEFT), Change::Joined(RIGHT)];
    let heard = heard_by_left(&mut pair, expected.len()).await;
    for change in expected {
        assert!(
            heard.contains(&change),
            "{change:?} was lost, only heard {heard:?}"
        );
    }
}

/// The silo publishing presence in `cluster`, once one does.
async fn presence_leader(endpoint: &str, cluster: &str) -> KitPeer {
    let mut etcd = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    for _ in 0..500 {
        let found = etcd
            .get(format!("/teatro/{cluster}/presence/leader"), None)
            .await
            .unwrap();
        if let Some(kv) = found.kvs().first() {
            return postcard::from_bytes(&kv.value()[8..]).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("no silo publishes presence");
}

/// The next item either silo's [`Silos`] stream receives.
async fn either(pair: &mut Pair) -> Presence<KitPeer> {
    poll_fn(|cx| {
        for sightings in [&mut pair.left.sightings, &mut pair.right.sightings] {
            if let Poll::Ready(Some(presence)) = StdChannels::poll_recv(sightings, cx) {
                return Poll::Ready(presence);
            }
        }
        Poll::Pending
    })
    .await
}

/// Assert that the silos' [`Silos`] streams receive `expected`, and only
/// once between them.
async fn heard_once(pair: &mut Pair, expected: Change) -> Presence<KitPeer> {
    let first = heard(pair, expected).await;
    let again = tokio::time::timeout(Duration::from_millis(500), either(pair)).await;
    assert!(again.is_err(), "heard {expected:?} and then {again:?}");
    first
}

/// Assert that the next item the silos' [`Silos`] streams receive is
/// `expected`.
async fn heard(pair: &mut Pair, expected: Change) -> Presence<KitPeer> {
    let first = tokio::time::timeout(Duration::from_secs(5), either(pair))
        .await
        .unwrap_or_else(|_| panic!("nobody heard {expected:?}"));
    assert_eq!(Change::from(first), expected);
    first
}

/// The revision of the last presence event published in `cluster`, once
/// one was.
async fn cursor(etcd: &mut etcd_client::Client, cluster: &str) -> Option<i64> {
    let found = etcd
        .get(format!("/teatro/{cluster}/presence/cursor"), None)
        .await
        .unwrap();
    found
        .kvs()
        .first()
        .and_then(|kv| kv.value().first_chunk::<8>())
        .map(|revision| i64::from_be_bytes(*revision))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_silo_publishes_presence_at_a_time() {
    let setup = Setup {
        publishing: [true, true],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(setup).await else {
        return;
    };
    let leader = presence_leader(&pair.endpoint, &pair.cluster).await;
    heard(&mut pair, Change::Joined(LEFT)).await;
    heard_once(&mut pair, Change::Joined(RIGHT)).await;
    let config = ClusterConfig::default();
    let third = connect(THIRD, &pair.endpoint, &pair.cluster, &config).await;
    heard_once(&mut pair, Change::Joined(THIRD)).await;
    let (leaving, follower) = if leader == LEFT {
        (pair.left.running.drain(), RIGHT)
    } else {
        (pair.right.running.drain(), LEFT)
    };
    leaving.await;
    heard_once(&mut pair, Change::Left(leader)).await;
    assert_eq!(
        presence_leader(&pair.endpoint, &pair.cluster).await,
        follower
    );
    third.revoke().await.unwrap();
    heard_once(&mut pair, Change::Left(THIRD)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_published_again_keeps_its_revision() {
    let setup = Setup {
        publishing: [true, true],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(setup).await else {
        return;
    };
    let leader = presence_leader(&pair.endpoint, &pair.cluster).await;
    heard(&mut pair, Change::Joined(LEFT)).await;
    heard_once(&mut pair, Change::Joined(RIGHT)).await;
    let config = ClusterConfig::default();
    let _third = connect(THIRD, &pair.endpoint, &pair.cluster, &config).await;
    let joined = heard_once(&mut pair, Change::Joined(THIRD)).await;
    let published = i64::try_from(joined.revision()).unwrap();
    let mut etcd = etcd_client::Client::connect([&pair.endpoint], None)
        .await
        .unwrap();
    for _ in 0..500 {
        if cursor(&mut etcd, &pair.cluster).await == Some(published) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(cursor(&mut etcd, &pair.cluster).await, Some(published));
    etcd.put(
        format!("/teatro/{}/presence/cursor", pair.cluster),
        (published - 1).to_be_bytes().to_vec(),
        None,
    )
    .await
    .unwrap();
    let leaving = if leader == LEFT {
        pair.left.running.drain()
    } else {
        pair.right.running.drain()
    };
    leaving.await;
    let again = heard(&mut pair, Change::Joined(THIRD)).await;
    assert_eq!(again, joined);
    let left = heard_once(&mut pair, Change::Left(leader)).await;
    assert!(left.revision() > joined.revision());
    let mut latest = 0;
    let unique: Vec<Change> = [joined, again, left]
        .into_iter()
        .filter(|presence| {
            let fresh = presence.revision() > latest;
            latest = latest.max(presence.revision());
            fresh
        })
        .map(Change::from)
        .collect();
    assert_eq!(unique, [Change::Joined(THIRD), Change::Left(leader)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_resumes_after_etcd_compacts_its_history() {
    let setup = Setup {
        publishing: [true, true],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(setup).await else {
        return;
    };
    let leader = presence_leader(&pair.endpoint, &pair.cluster).await;
    heard(&mut pair, Change::Joined(LEFT)).await;
    heard_once(&mut pair, Change::Joined(RIGHT)).await;
    let config = ClusterConfig::default();
    let third = connect(THIRD, &pair.endpoint, &pair.cluster, &config).await;
    let joined = heard_once(&mut pair, Change::Joined(THIRD)).await;
    let published = i64::try_from(joined.revision()).unwrap();
    let mut etcd = etcd_client::Client::connect([&pair.endpoint], None)
        .await
        .unwrap();
    for _ in 0..500 {
        if cursor(&mut etcd, &pair.cluster).await == Some(published) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    etcd.put(
        format!("/teatro/{}/presence/cursor", pair.cluster),
        1_i64.to_be_bytes().to_vec(),
        None,
    )
    .await
    .unwrap();
    let now = etcd
        .get(format!("/teatro/{}/presence/cursor", pair.cluster), None)
        .await
        .unwrap()
        .header()
        .unwrap()
        .revision();
    etcd.compact(now, None).await.unwrap();
    let (leaving, follower) = if leader == LEFT {
        (pair.left.running.drain(), RIGHT)
    } else {
        (pair.right.running.drain(), LEFT)
    };
    leaving.await;
    heard(&mut pair, Change::Joined(follower)).await;
    let again = heard_once(&mut pair, Change::Joined(THIRD)).await;
    assert_eq!(again, joined);
    third.revoke().await.unwrap();
    heard_once(&mut pair, Change::Left(THIRD)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_fence_as_soon_as_etcd_drops_their_lease() {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(30))
        .renew_every(Duration::from_secs(10))
        .build();
    let setup = Setup {
        fencing: true,
        ..Setup::new(true, true, config)
    };
    let Some((pair, _)) = pair_with(setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump(1)).await, Ok(1));
    assert_eq!(ask(left, 9, Read).await, Ok((1, 1)));
    pair.left.revoker.revoke().await.unwrap();
    let revoked = Instant::now();
    while ask(left, 9, Read).await == Ok((1, 1)) {
        assert!(
            revoked.elapsed() < Duration::from_secs(1),
            "the activation outlived its lease for {:?}",
            revoked.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(ask(right, 9, Bump(1)).await, Ok(2));
}

async fn sighting(sightings: &mut Sightings) -> Presence<KitPeer> {
    tokio::time::timeout(
        Duration::from_secs(5),
        poll_fn(|cx| StdChannels::poll_recv(sightings, cx)),
    )
    .await
    .unwrap()
    .unwrap()
}
