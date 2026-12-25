//! Silos on a multi-thread runtime sharing a directory kept in a private
//! etcd, reaching each other through channel-backed links.

#![expect(clippy::unwrap_used, clippy::panic, reason = "tests fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::task::Poll;
use core::time::Duration;
use std::process::Stdio;
use std::time::Instant;

use duplicate::duplicate;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::runtime::Fingerprint;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TopicApi;
use teatro_conformance::KitFrames;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::KitReceipt;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_etcd::Presences;
use teatro_etcd::Publisher;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::etcd;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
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
use teatro_tokio::TokioChannels;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::process::Child;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;

#[teatro::interface(
    name = "etcd.tally",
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

#[derive(Debug, Default, Clone, teatro::Dispatch, Interfaces)]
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

type Feed = TopicApi<Silos<KitPeer>>;
type Seen = <TokioChannels as Channels>::Sender<Presence<KitPeer>>;
type Sightings = <TokioChannels as Channels>::Receiver<Presence<KitPeer>>;
type Gate = <TokioChannels as Channels>::Sender<NoReply>;
type Gated = <TokioChannels as Channels>::Receiver<NoReply>;

/// The silo's stream of silo presence, handing every item to the test once
/// its gate lets it: every error sent through the gate fails one item, and
/// the rest pass once it closes.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(writes)]
struct Watcher {
    seen: Seen,
    gated: Gated,
}

impl Grain for Watcher {
    type Interface = Feed;
    type Error = NoReply;
}

impl Pinned for Watcher {}

duplicate! {
[
    handle_trait maybe_send;
    [LocalHandle] [];
    [Handle] [+ Send];
]
impl<C> handle_trait<Publish<Silos<KitPeer>>, C> for Watcher {
    fn handle(
        &mut self,
        Publish(presence): Publish<Silos<KitPeer>>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        let Self { seen, gated } = self;
        async move {
            if let Some(failure) = poll_fn(|cx| TokioChannels::poll_recv(gated, cx)).await {
                return Err(failure);
            }
            let _gone = TokioChannels::try_send(seen, presence);
            Ok(())
        }
    }
}}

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
    tallies: Host<TallyApi, Self, <Tally as Interfaces>::Mailbox>,
    store: Host<StoreApi<Tally>, Self>,
    directory: Host<Dir, Self>,
    feed: Host<Feed, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Pool {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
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
    Feed => feed,
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    Dir => directory,
});
teatro_silo::tasks!(Pool {
    pinned Watcher,
    virtual Tally,
    pinned KitLink<Tokio>,
    pinned Etcd,
});

type Frames = KitFrames<Tokio>;
type Inbox = <TokioChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, KitReceipt<Tokio>)>;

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

/// The longest the silos of these tests wait before trying etcd or their
/// topic again; with jitter a wait lasts up to twice that.
const RETRY_MAX: Duration = Duration::from_secs(2);

async fn connect(me: KitPeer, endpoint: &str, cluster: &str, config: &ClusterConfig) -> Etcd {
    connect_as(me, None, endpoint, cluster, config, REQUEST_TIMEOUT).await
}

/// Connect as silo `me`, known by `name` across restarts, giving up on an
/// etcd request after `request_timeout`. A loaded machine can make etcd
/// slower than that while the silo joins, so it tries again for up to 30
/// seconds, as a silo's operator would.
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
        .request_timeout(request_timeout)
        .connect_timeout(Duration::from_millis(500))
        .ttl_margin(Duration::from_millis(2_000))
        .retry_max(RETRY_MAX)
        .build();
    let config = ClusterConfig {
        name: name.map(String::from),
        ..config.clone()
    };
    let started = Instant::now();
    loop {
        let connected = EtcdDirectory::connect(
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &config,
            &etcd,
        )
        .await;
        match connected {
            Ok(directory) => return directory,
            Err(_slow) if started.elapsed() < Duration::from_secs(30) => {}
            Err(error) => panic!("{me:?} never connected: {error:?}"),
        }
    }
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
    let (seen, sightings) = TokioChannels::channel(Capacity::Unbounded);
    let (gate, gated) = TokioChannels::channel(Capacity::Unbounded);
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
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config,
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining);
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

struct Side {
    client: Client<Pool>,
    running: Running<Pool>,
    publishing: Option<JoinHandle<()>>,
    fencing: Option<JoinHandle<()>>,
    fences: Option<mpsc::UnboundedReceiver<()>>,
    sightings: Sightings,
    gate: Option<Gate>,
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
#[derive(Clone)]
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
    _server: EtcdServer,
}

/// Two started silos sharing a private etcd; `left_hosts` and
/// `right_hosts` say which host tallies.
async fn pair(
    etcd: Option<EtcdServer>,
    left_hosts: bool,
    right_hosts: bool,
    config: ClusterConfig,
) -> Option<(Pair, Option<JoinHandle<()>>)> {
    Box::pin(pair_with(
        etcd,
        Setup::new(left_hosts, right_hosts, config.clone()),
    ))
    .await
}

/// Like [`pair`], set up by `setup`.
async fn pair_with(
    etcd: Option<EtcdServer>,
    setup: Setup,
) -> Option<(Pair, Option<JoinHandle<()>>)> {
    let server = etcd?;
    let cluster = String::from("test");
    Some(Box::pin(pair_on(server, cluster, setup)).await)
}

/// Two started silos of `cluster` on `server`. The left silo reaches etcd
/// as `reach` says; with `publishing`, either silo takes its
/// turn at publishing presence on [`Silos`]; with `gated`, the left silo's
/// [`Silos`] stream waits for its gate; with `fencing`, the left silo fences as
/// soon as its lease goes, and tells [`Side::fences`] each time.
async fn pair_on(
    server: EtcdServer,
    cluster: String,
    setup: Setup,
) -> (Pair, Option<JoinHandle<()>>) {
    let config = setup.config;
    let (left_endpoint, cut, stall) = match setup.reach {
        Reach::Direct => (server.endpoint().to_owned(), None, None),
        Reach::Proxied => {
            let (address, task) = proxy(server.endpoint()).await;
            (address, Some(task), None)
        }
        Reach::Stalling => {
            let (address, task, stall) = stalling_proxy(server.endpoint()).await;
            (address, Some(task), Some(stall))
        }
    };
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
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
    let right_etcd = connect(RIGHT, server.endpoint(), &cluster, &config).await;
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
        config.clone(),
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
    let (fencing, fences) = setup
        .fencing
        .then(|| {
            let fencer = left_running.fencer();
            let (told, heard) = mpsc::unbounded_channel();
            let watching = tokio::spawn(left_watch.run(move || {
                let _test_gone = told.send(());
                fencer.fence();
            }));
            (watching, heard)
        })
        .unzip();
    let publishing = |publisher: Option<Publisher<KitPeer, Postcard>>, silo| {
        publisher.map(|publisher| tokio::spawn(publisher.publish(Client::new(silo))))
    };
    (
        Pair {
            left: Side {
                client: Client::new(left),
                running: left_running,
                publishing: publishing(left_publisher, left),
                fencing,
                fences,
                sightings: left_sightings,
                gate: setup.gated.then_some(left_gate),
            },
            right: Side {
                client: Client::new(right),
                running: right_running,
                publishing: publishing(right_publisher, right),
                fencing: None,
                fences: None,
                sightings: right_sightings,
                gate: None,
            },
            endpoint: server.endpoint().to_owned(),
            cluster,
            stall,
            _server: server,
        },
        cut,
    )
}

async fn ask<M>(client: Client<Pool>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

async fn directory<M>(client: Client<Pool>, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send> + Send,
    Dir: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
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
    Claim::new(interface, key.to_vec(), ClaimNumber(1))
}

async fn advertised(client: Client<Pool>) -> bool {
    for _ in 0..400 {
        if matches!(
            directory(client, locate(tallies(), 1, &encoded(0))).await,
            Ok(Located::At(_))
        ) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lapsed_leases_drop_their_claims(#[future(awt)] etcd: Option<EtcdServer>) {
    let setup = Setup {
        reach: Reach::Proxied,
        ..Setup::new(false, false, fast())
    };
    let Some((pair, cut)) = pair_with(etcd, setup).await else {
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
            started.elapsed() < Duration::from_secs(30),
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_follows_leases(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some((pair, _)) = pair(etcd, false, false, ClusterConfig::default()).await else {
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
    let _third = connect(
        THIRD,
        &pair.endpoint,
        &pair.cluster,
        &ClusterConfig::default(),
    )
    .await;
    let joined = next(&mut presences).await;
    assert_eq!(Change::from(joined), Change::Joined(THIRD));
    revoke(&pair.endpoint, &pair.cluster, THIRD).await;
    let left = next(&mut presences).await;
    assert_eq!(Change::from(left), Change::Left(THIRD));
    assert!(left.revision() > joined.revision());
}

async fn next(presences: &mut Presences<KitPeer, Postcard>) -> Presence<KitPeer> {
    tokio::time::timeout(Duration::from_secs(30), presences.next())
        .await
        .unwrap()
        .unwrap()
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some((pair, _)) = pair(etcd, true, true, ClusterConfig::default()).await else {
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
async fn calls_reach_grains_through_the_directory(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some((pair, _)) = pair(etcd, false, true, ClusterConfig::default()).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 7, Bump { by: 2 }).await, Ok(2));
    assert_eq!(ask(left, 7, Bump { by: 3 }).await, Ok(5));
    assert_eq!(ask(right, 7, Read).await, Ok((5, 1)));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_hand_their_grains_over(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some((pair, _)) = pair(etcd, true, true, ClusterConfig::default()).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 6, Bump { by: 4 }).await, Ok(4));
    assert_eq!(
        directory(right, locate(tallies(), 1, &encoded(6))).await,
        Ok(Located::At(LEFT))
    );
    assert!(
        pair.left
            .running
            .drain(DrainConfig::default())
            .await
            .is_clean()
    );
    assert_eq!(ask(right, 6, Bump { by: 1 }).await, Ok(5));
    assert_eq!(ask(right, 6, Read).await, Ok((5, 2)));
    assert_eq!(
        directory(right, locate(tallies(), 1, &encoded(6))).await,
        Ok(Located::At(RIGHT))
    );
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_cut_off_from_etcd_fence_before_their_claims_lapse(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(3_000))
        .renew_every(Duration::from_millis(100))
        .build();
    let setup = Setup {
        reach: Reach::Proxied,
        ..Setup::new(true, true, config.clone())
    };
    let Some((pair, cut)) = pair_with(etcd, setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump { by: 1 }).await, Ok(1));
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
    let probed = probe_until_lapsed(left, &pair.endpoint, &pair.cluster).await;
    probed.assert_nothing_served_after_the_lapse();
    assert!(
        probed.first_refused.is_some(),
        "the cut-off silo never refused"
    );
    assert_eq!(takes_over(right).await, Ok(2));
    assert_eq!(ask(right, 9, Read).await, Ok((2, 2)));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_whose_etcd_hangs_fence_before_their_claims_lapse(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(3_000))
        .renew_every(Duration::from_millis(100))
        .build();
    let setup = Setup {
        reach: Reach::Stalling,
        request_timeout: Duration::from_millis(1_000),
        ..Setup::new(true, true, config.clone())
    };
    let Some((pair, _proxy)) = pair_with(etcd, setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump { by: 1 }).await, Ok(1));
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 1);
    pair.stall.as_ref().unwrap().send(()).unwrap();
    let probed = probe_until_lapsed(left, &pair.endpoint, &pair.cluster).await;
    probed.assert_nothing_served_after_the_lapse();
    assert!(
        probed.first_refused.is_some(),
        "the silo whose etcd hangs never refused"
    );
    assert_eq!(takes_over(right).await, Ok(2));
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

/// Revoke `silo`'s lease, as an operator would: through a client of its
/// own, which waits for etcd as long as it takes, not through the silo's
/// directory, whose requests give up after [`REQUEST_TIMEOUT`].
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
        .unwrap_or_else(|| panic!("silo {silo} holds no lease"));
    etcd.lease_revoke(lease).await.unwrap();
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
    claims_through(&mut etcd, cluster).await
}

/// How many claims `cluster` holds, asking through `etcd`.
async fn claims_through(etcd: &mut etcd_client::Client, cluster: &str) -> usize {
    let options = etcd_client::GetOptions::new().with_prefix();
    etcd.get(format!("/teatro/{cluster}/claims/"), Some(options))
        .await
        .unwrap()
        .kvs()
        .len()
}

async fn takes_over(right: Client<Pool>) -> Result<u32, CallError> {
    let started = Instant::now();
    loop {
        let bumped = ask(right, 9, Bump { by: 1 }).await;
        if bumped.is_ok() || started.elapsed() > Duration::from_secs(30) {
            return bumped;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

struct Probed {
    lapsed: Duration,
    first_refused: Option<Duration>,
    answers: Vec<(Duration, bool)>,
}

impl Probed {
    fn assert_nothing_served_after_the_lapse(&self) {
        for (asked, served) in &self.answers {
            assert!(
                !served || *asked < self.lapsed,
                "asked at {asked:?}, after the claims lapsed at {:?}, and served",
                self.lapsed
            );
        }
    }
}

async fn probe_until_lapsed(left: Client<Pool>, endpoint: &str, cluster: &str) -> Probed {
    let mut etcd = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    let started = Instant::now();
    let (answers, mut answered) = mpsc::unbounded_channel();
    let mut lapsed = None;
    let mut after = 0;
    while after < 25 {
        let (answers, asked) = (answers.clone(), started.elapsed());
        tokio::spawn(async move {
            let served = ask(left, 9, Read).await.is_ok();
            let _test_gone = answers.send((asked, started.elapsed(), served));
        });
        if lapsed.is_none() {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "the claims never lapsed"
            );
            if claims_through(&mut etcd, cluster).await == 0 {
                lapsed = Some(started.elapsed());
            }
        } else {
            after += 1;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(answers);
    let mut first_refused = None::<Duration>;
    let mut all = Vec::new();
    while let Some((asked, at, served)) = answered.recv().await {
        if !served {
            first_refused = Some(first_refused.map_or(at, |first| first.min(at)));
        }
        all.push((asked, served));
    }
    Probed {
        lapsed: lapsed.unwrap(),
        first_refused,
        answers: all,
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_whose_lease_was_revoked_fence_at_once(#[future(awt)] etcd: Option<EtcdServer>) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(30))
        .renew_every(Duration::from_millis(100))
        .build();
    let Some((pair, _)) = pair(etcd, true, true, config).await else {
        return;
    };
    let left = pair.left.client;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump { by: 1 }).await, Ok(1));
    assert_eq!(ask(left, 9, Read).await, Ok((1, 1)));
    revoke_all(&pair.endpoint, &pair.cluster).await;
    let started = Instant::now();
    while ask(left, 9, Read).await != Ok((1, 2)) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the activation outlived its lease"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_advertise_nothing_keep_their_lease(#[future(awt)] etcd: Option<EtcdServer>) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(3_000))
        .renew_every(Duration::from_millis(100))
        .build();
    let Some((pair, _)) = pair(etcd, false, false, config.clone()).await else {
        return;
    };
    let left = pair.left.client;
    assert_eq!(directory(left, claim(other(), b"k")).await, Ok(Ok(())));
    tokio::time::sleep(config.lease * 2).await;
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 2);
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 1);
    revoke_all(&pair.endpoint, &pair.cluster).await;
    let revoked = Instant::now();
    while directory(left, claim(other(), b"j")).await != Ok(Ok(())) {
        assert!(
            revoked.elapsed() < Duration::from_secs(30),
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
    let (to_me, frames) = TokioChannels::channel(Capacity::Unbounded);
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
    assert_eq!(ask(client, 5, Bump { by: 1 }).await, Ok(1));
    println!("{HOLDING}");
    core::future::pending::<()>().await;
}

/// Run [`earlier_incarnation`] as a silo of `cluster` in a child process,
/// killed when dropped, once it holds grain 5.
async fn earlier(endpoint: &str, cluster: &str) -> Child {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "cluster::earlier_incarnation",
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_silos_supersede_their_earlier_incarnation(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else {
        return;
    };
    let cluster = String::from("test");
    let config = ClusterConfig::default();
    let mut earlier = earlier(server.endpoint(), &cluster).await;
    assert_eq!(claims(server.endpoint(), &cluster).await, 1);
    earlier.kill().await.unwrap();
    assert_eq!(claims(server.endpoint(), &cluster).await, 1);
    let setup = Setup {
        left_name: Some("pod-0"),
        ..Setup::new(true, false, config.clone())
    };
    let (pair, _) = Box::pin(pair_on(server, cluster, setup)).await;
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 0);
    let right = pair.right.client;
    assert!(advertised(right).await, "no silo advertised tallies");
    assert_eq!(ask(right, 5, Bump { by: 1 }).await, Ok(1));
    assert_eq!(
        directory(right, locate(tallies(), 1, &encoded(5))).await,
        Ok(Located::At(LEFT))
    );
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_revoke_their_lease(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some((pair, _)) = pair(etcd, true, true, ClusterConfig::default()).await else {
        return;
    };
    let left = pair.left.client;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 6, Bump { by: 1 }).await, Ok(1));
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 2);
    assert!(
        pair.left
            .running
            .drain(DrainConfig::default())
            .await
            .is_clean()
    );
    assert_eq!(leases(&pair.endpoint, &pair.cluster).await.len(), 1);
    assert_eq!(claims(&pair.endpoint, &pair.cluster).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_silos_topic_hears_silos_join_and_leave(#[future(awt)] etcd: Option<EtcdServer>) {
    let setup = Setup {
        publishing: [true, false],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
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
    let _third = connect(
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
    revoke(&pair.endpoint, &pair.cluster, THIRD).await;
    assert_eq!(Change::from(sighting(sightings).await), Change::Left(THIRD));
}

/// The distinct changes the left silo's [`Silos`] stream receives until it
/// heard `count` of them, or until 30 seconds passed.
///
/// Once its topic takes events again, the publishing silo is at most one
/// refused publish, [`RESPONSE_TIMEOUT`], and one wait before trying again,
/// at most twice [`RETRY_MAX`], away from publishing the next one: the
/// deadline leaves a loaded machine several times that.
async fn heard_by_left(pair: &mut Pair, count: usize) -> Vec<Change> {
    let mut heard = Vec::new();
    let _gave_up = tokio::time::timeout(Duration::from_secs(30), async {
        while heard.len() < count {
            let next = poll_fn(|cx| TokioChannels::poll_recv(&mut pair.left.sightings, cx));
            let Some(presence) = next.await else {
                break;
            };
            let change = Change::from(presence);
            if !heard.contains(&change) {
                heard.push(change);
            }
        }
    })
    .await;
    heard
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_refused_by_a_full_topic_is_published_later(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let setup = Setup {
        publishing: [true, false],
        gated: true,
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
        return;
    };
    let config = ClusterConfig::default();
    let _third = connect(THIRD, &pair.endpoint, &pair.cluster, &config).await;
    tokio::time::sleep(RESPONSE_TIMEOUT * 2).await;
    drop(pair.left.gate.take());
    revoke(&pair.endpoint, &pair.cluster, THIRD).await;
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_its_topic_fails_to_take_is_published_again(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let setup = Setup {
        publishing: [true, false],
        gated: true,
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
        return;
    };
    let gate = pair.left.gate.take().unwrap();
    assert!(TokioChannels::try_send(&gate, NoReply).is_ok());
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
            if let Poll::Ready(Some(presence)) = TokioChannels::poll_recv(sightings, cx) {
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
    let first = tokio::time::timeout(Duration::from_secs(30), either(pair))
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_silo_publishes_presence_at_a_time(#[future(awt)] etcd: Option<EtcdServer>) {
    let setup = Setup {
        publishing: [true, true],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
        return;
    };
    let leader = presence_leader(&pair.endpoint, &pair.cluster).await;
    heard(&mut pair, Change::Joined(LEFT)).await;
    heard_once(&mut pair, Change::Joined(RIGHT)).await;
    let config = ClusterConfig::default();
    let _third = connect(THIRD, &pair.endpoint, &pair.cluster, &config).await;
    heard_once(&mut pair, Change::Joined(THIRD)).await;
    let (leaving, follower) = if leader == LEFT {
        (pair.left.running.drain(DrainConfig::default()), RIGHT)
    } else {
        (pair.right.running.drain(DrainConfig::default()), LEFT)
    };
    assert!(leaving.await.is_clean());
    heard_once(&mut pair, Change::Left(leader)).await;
    assert_eq!(
        presence_leader(&pair.endpoint, &pair.cluster).await,
        follower
    );
    revoke(&pair.endpoint, &pair.cluster, THIRD).await;
    heard_once(&mut pair, Change::Left(THIRD)).await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_published_again_keeps_its_revision(#[future(awt)] etcd: Option<EtcdServer>) {
    let setup = Setup {
        publishing: [true, true],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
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
        pair.left.running.drain(DrainConfig::default())
    } else {
        pair.right.running.drain(DrainConfig::default())
    };
    assert!(leaving.await.is_clean());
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_resumes_after_etcd_compacts_its_history(#[future(awt)] etcd: Option<EtcdServer>) {
    let setup = Setup {
        publishing: [true, true],
        ..Setup::new(false, false, ClusterConfig::default())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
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
        (pair.left.running.drain(DrainConfig::default()), RIGHT)
    } else {
        (pair.right.running.drain(DrainConfig::default()), LEFT)
    };
    assert!(leaving.await.is_clean());
    heard(&mut pair, Change::Joined(follower)).await;
    let again = heard_once(&mut pair, Change::Joined(THIRD)).await;
    assert_eq!(again, joined);
    revoke(&pair.endpoint, &pair.cluster, THIRD).await;
    heard_once(&mut pair, Change::Left(THIRD)).await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_fence_as_soon_as_etcd_drops_their_lease(#[future(awt)] etcd: Option<EtcdServer>) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(120))
        .renew_every(Duration::from_secs(60))
        .build();
    let setup = Setup {
        fencing: true,
        ..Setup::new(true, true, config.clone())
    };
    let Some((pair, _)) = pair_with(etcd, setup).await else {
        return;
    };
    let (left, right) = (pair.left.client, pair.right.client);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump { by: 1 }).await, Ok(1));
    assert_eq!(ask(left, 9, Read).await, Ok((1, 1)));
    revoke(&pair.endpoint, &pair.cluster, LEFT).await;
    let revoked = Instant::now();
    while ask(left, 9, Read).await == Ok((1, 1)) {
        assert!(
            revoked.elapsed() < Duration::from_secs(30),
            "the activation outlived its lease for {:?}",
            revoked.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(takes_over(right).await, Ok(2));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_are_not_fenced(#[future(awt)] etcd: Option<EtcdServer>) {
    let config = ClusterConfig::default();
    let setup = Setup {
        fencing: true,
        ..Setup::new(true, true, config.clone())
    };
    let Some((mut pair, _)) = pair_with(etcd, setup).await else {
        return;
    };
    let left = pair.left.client;
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 9, Bump { by: 1 }).await, Ok(1));
    assert!(
        pair.left
            .running
            .drain(DrainConfig::default())
            .await
            .is_clean()
    );
    let mut fences = pair.left.fences.take().unwrap();
    let watched = tokio::time::timeout(config.lease, fences.recv()).await;
    assert_eq!(watched, Ok(None), "the drained silo was fenced");
}

async fn sighting(sightings: &mut Sightings) -> Presence<KitPeer> {
    tokio::time::timeout(
        Duration::from_secs(30),
        poll_fn(|cx| TokioChannels::poll_recv(sightings, cx)),
    )
    .await
    .unwrap()
    .unwrap()
}
