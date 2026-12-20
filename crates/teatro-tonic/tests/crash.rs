//! Silos linked over gRPC, sharing a directory kept in a private etcd and
//! saving their grains to `SQLite`, one of which stops at once.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;
use std::path::PathBuf;

use bytes::Bytes;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Loss;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Undeliverable;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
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
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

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

/// A counter its silo saves after every bump.
#[teatro::interface(
    name = "crash.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait TallyApi {
    fn bump(by: u32) -> u32;
    #[query]
    fn read() -> u32;
}

#[derive(Debug, Default, Serialize, Deserialize, Dispatch)]
struct Tally {
    count: u32,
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

impl<C: Send> Query<Read, C> for Tally {
    fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(self.count))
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
    databases: Host<DatabaseApi, Self>,
    directory: Host<Dir, Self>,
    lost: UnboundedSender<Undeliverable<Peer>>,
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
    TallyApi => tallies,
    StoreApi<Tally> => store,
    DatabaseApi => databases,
    Dir => directory,
});

/// How long a silo waits for a reply, and the test for what it expects.
const PATIENCE: Duration = Duration::from_secs(30);

/// How often the test asks again while it waits.
const POLL_EVERY: Duration = Duration::from_millis(20);

/// The name the silo that crashes and its next incarnation share.
const EDGE: &str = "edge-0";

/// Tell the test of a frame the silo reports undelivered.
fn report(silo: &'static Node, undeliverable: &Undeliverable<Peer>) {
    let _test_gone = silo.lost.send(undeliverable.clone());
}

/// What a silo of the test is made of.
struct Plan {
    /// Where etcd is.
    endpoint: String,
    /// The silo's stable name, if it hosts tallies; a silo without one
    /// only calls them.
    name: Option<&'static str>,
    /// The file of the silo's database; in memory without one.
    database: Option<PathBuf>,
    /// Where the silo reports the frames that reached no grain.
    lost: UnboundedSender<Undeliverable<Peer>>,
}

/// A silo that runs.
#[derive(Debug, Clone)]
struct Started {
    me: Peer,
    client: Client<Node>,
}

fn tonic_config() -> TonicConfig {
    TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build()
}

/// Start the silo `plan` describes on this runtime, serving its frames
/// over gRPC until the runtime ends.
async fn start(plan: Plan) -> Started {
    let listener = Listener::bind(&tonic_config(), teatro_tokio::entropy).unwrap();
    let me = listener.me().clone();
    let cluster = ClusterConfig::builder().maybe_name(plan.name).build();
    let etcd = EtcdConfig::builder()
        .endpoints(vec![plan.endpoint])
        .cluster("crash")
        .build();
    let etcd: Etcd = EtcdDirectory::connect(
        &me,
        &Tokio::current().unwrap(),
        Postcard,
        teatro_tokio::entropy,
        &cluster,
        &etcd,
    )
    .await
    .unwrap();
    let settings = DatabaseConfig::default();
    let database = match &plan.database {
        Some(path) => Database::open(path.to_str().unwrap(), &settings).await,
        None => Database::memory(&settings).await,
    }
    .unwrap();
    let mut boot = Boot::new();
    boot.on_undelivered(report);
    let host = HostConfig::default;
    let hosts = plan.name.is_some();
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
        me: me.clone(),
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: cluster,
        links,
        directory: directory.share().unwrap(),
    };
    let network = shared::network(&mut boot, joining, exposed);
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder().response_timeout(PATIENCE).build(),
        spawner: shared::spawner(&mut boot, host()),
        tallies,
        store: shared::pin_all(&mut boot, host(), store.grain()),
        databases: shared::pin_all(&mut boot, host(), database),
        directory,
        lost: plan.lost,
        network: Some(network),
    }));
    let _running = boot.start(silo).unwrap();
    tokio::spawn(listener.serve(silo, pending()));
    Started {
        me,
        client: Client::new(silo),
    }
}

/// Stops the silo it came with at once, as killing its process would.
struct Crash {
    stop: oneshot::Sender<()>,
    stopped: oneshot::Receiver<()>,
}

impl Crash {
    /// Stop the silo: nothing of it runs any more once this returns.
    async fn now(self) {
        self.stop.send(()).unwrap();
        self.stopped.await.unwrap();
    }
}

/// Start the silo `plan` describes on a runtime of its own, which ends,
/// dropping every task of the silo where it stands, when the silo crashes.
async fn start_crashable(plan: Plan) -> (Started, Crash) {
    let (started, starting) = oneshot::channel();
    let (stop, crash) = oneshot::channel::<()>();
    let (crashed, stopped) = oneshot::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let _test_gone = started.send(start(plan).await);
            let _test_gone = crash.await;
        });
        drop(runtime);
        let _test_gone = crashed.send(());
    });
    (starting.await.unwrap(), Crash { stop, stopped })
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

/// The silo the directory says holds tally `key`, or would start it.
async fn holder(client: Client<Node>, key: u32) -> Option<Peer> {
    let encoded = Bytes::from(postcard::to_allocvec(&key).unwrap());
    let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, encoded);
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), locate)
        .await
        .ok()?;
    awaiting.reply().await.ok()?
}

/// Whether `check` held within [`PATIENCE`].
async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) -> bool {
    tokio::time::timeout(PATIENCE, async {
        while !check().await {
            tokio::time::sleep(POLL_EVERY).await;
        }
    })
    .await
    .is_ok()
}

/// A silo that only calls tallies, one that hosted tally 4 until it
/// crashed, and the command the first sent the second since.
struct Crashed {
    cloud: Started,
    /// The silo that crashed.
    edge: Started,
    /// What a silo that takes the place of the crashed one is made of.
    again: Plan,
    /// The frame the cloud reported undelivered.
    loss: Undeliverable<Peer>,
    losses: UnboundedReceiver<Undeliverable<Peer>>,
    _files: Scratch,
    _server: EtcdServer,
}

const TALLY: u32 = 4;

/// Have a silo save tally 4 at 1 and crash, then another send it a bump.
async fn crashed(server: EtcdServer) -> Crashed {
    let files = Scratch::new("turso", &ScratchSetup::default()).unwrap();
    let (reports, mut losses) = unbounded_channel();
    let (edge_reports, _edge_losses) = unbounded_channel();
    let cloud = start(Plan {
        endpoint: server.endpoint().to_owned(),
        name: None,
        database: None,
        lost: reports,
    })
    .await;
    let edge = || Plan {
        endpoint: server.endpoint().to_owned(),
        name: Some(EDGE),
        database: Some(files.path().join("tallies.db")),
        lost: edge_reports.clone(),
    };
    let (first, crash) = start_crashable(edge()).await;
    assert!(
        eventually(|| async { holder(cloud.client, TALLY).await.is_some() }).await,
        "no silo advertised tallies"
    );
    assert_eq!(ask(cloud.client, TALLY, Bump { by: 1 }).await, Ok(1));
    assert_eq!(holder(cloud.client, TALLY).await, Some(first.me.clone()));

    crash.now().await;

    let sent = cloud
        .client
        .post(&GrainId::<TallyApi>::new(TALLY), Bump { by: 2 })
        .await;
    assert!(sent.is_ok(), "the command was handed back");
    let reported = tokio::time::timeout(PATIENCE, losses.recv()).await;
    assert!(reported.is_ok(), "the command was not reported undelivered");
    let loss = reported.unwrap().unwrap();
    assert_eq!(holder(cloud.client, TALLY).await, Some(first.me.clone()));
    Crashed {
        cloud,
        edge: first,
        again: edge(),
        loss,
        losses,
        _files: files,
        _server: server,
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_to_a_crashed_silo_are_reported_lost(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else {
        return;
    };
    let Crashed { cloud, loss, .. } = crashed(server).await;

    assert_eq!(loss.header.interface, Fingerprint::interface::<TallyApi>());
    assert_eq!(loss.header.message, Fingerprint::message::<Bump>());
    assert_eq!(loss.header.kind, Kind::Send);
    assert_eq!(loss.origin, cloud.me);
    assert_eq!(loss.loss, Loss::Lost);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_from_a_host_to_a_crashed_silo_are_reported_lost(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else {
        return;
    };
    let (edge_reports, _edge_losses) = unbounded_channel();
    let (first, crash) = start_crashable(Plan {
        endpoint: server.endpoint().to_owned(),
        name: Some(EDGE),
        database: None,
        lost: edge_reports,
    })
    .await;
    assert_eq!(ask(first.client, TALLY, Bump { by: 1 }).await, Ok(1));
    let (reports, mut losses) = unbounded_channel();
    let host = start(Plan {
        endpoint: server.endpoint().to_owned(),
        name: Some("host-0"),
        database: None,
        lost: reports,
    })
    .await;
    assert_eq!(holder(host.client, TALLY).await, Some(first.me.clone()));

    crash.now().await;

    let sent = host
        .client
        .post(&GrainId::<TallyApi>::new(TALLY), Bump { by: 2 })
        .await;
    assert!(sent.is_ok(), "the command was handed back");
    let reported = tokio::time::timeout(PATIENCE, losses.recv()).await;
    assert!(reported.is_ok(), "the command was not reported undelivered");
    let loss = reported.unwrap().unwrap();
    assert_eq!(loss.header.kind, Kind::Send);
    assert_eq!(loss.origin, host.me);
    assert_eq!(loss.loss, Loss::Lost);
    tokio::time::sleep(POLL_EVERY * 10).await;
    assert!(losses.try_recv().is_err(), "the command was reported twice");
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_reach_the_silo_that_replaces_a_crashed_one(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else {
        return;
    };
    let mut crashed = crashed(server).await;
    let cloud = crashed.cloud.client;

    let second = start(crashed.again).await;

    assert_ne!(second.me, crashed.edge.me);
    assert!(
        eventually(|| async { ask(cloud, TALLY, Read).await == Ok(1) }).await,
        "{:?}",
        ask(cloud, TALLY, Read).await
    );
    assert_eq!(holder(cloud, TALLY).await, Some(second.me.clone()));
    let sent = cloud
        .post(&GrainId::<TallyApi>::new(TALLY), Bump { by: 4 })
        .await;
    assert!(sent.is_ok(), "the command was handed back");
    assert!(
        eventually(|| async { ask(cloud, TALLY, Read).await == Ok(5) }).await,
        "{:?}",
        ask(cloud, TALLY, Read).await
    );
    assert!(crashed.losses.try_recv().is_err(), "another frame was lost");
}
