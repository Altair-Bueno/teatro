//! Silos that join a cluster on NATS with one call.

use core::future::ready;
use core::time::Duration;

use async_nats::Client;
use async_nats::HeaderMap;
use async_nats::RequestErrorKind;
use async_nats::jetstream;
use async_nats::jetstream::consumer::pull::OrderedConfig;
use futures_util::StreamExt as _;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Virtual;
use teatro_nats::JoinError;
use teatro_nats::NatsCluster;
use teatro_nats::NatsConfig;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::link::ListenError;
use teatro_nats::link::Peer;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_postcard::Postcard;
use teatro_silo::DrainConfig;
use teatro_silo::Running;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_tokio::Tokio;

use crate::server::Server;
use crate::server::nats;
use crate::silo::eventually;

#[teatro::interface(
    name = "nats.membership.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Serialize, Deserialize),
)]
trait CounterApi {
    fn add(n: u32) -> u32;
}

#[derive(Clone, Default, Serialize, Deserialize, LocalDispatch)]
struct Counter(u32);

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = NoReply;
}

impl Virtual for Counter {}

impl<C> LocalHandle<Add, C> for Counter {
    fn handle(&mut self, Add { n }: Add, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += n;
        ready(Ok(self.0))
    }
}

/// What the listener says when it can go on no more.
#[cfg(feature = "tracing")]
const CLOSED: &str = "the NATS client closed";

teatro_silo::silo! {
    struct Node on Tokio in NatsCluster<Postcard> {
        counters: stored CounterApi => Counter in NatsStore<Postcard>,
    }
}

async fn membership(
    client: Client,
    config: NatsConfig,
) -> Result<NatsCluster<Postcard>, JoinError> {
    let binding = Tokio::current().unwrap();
    let seed = teatro_tokio::seed().unwrap();
    teatro_nats::join(client, &binding, Postcard, seed, config).await
}

fn named(name: &str) -> NatsConfig {
    NatsConfig::builder().name(name).build()
}

/// A silo that joined under `name`, and its address.
async fn start(server: &Server, name: &str) -> (Peer, Running<SiloOf<Node>>) {
    let (me, running) = start_on(server.connect().await, named(name)).await;
    assert_eq!(&*me.name, name);
    (me, running)
}

/// A silo that joined through `client` as `config` says, and its address.
async fn start_on(client: Client, config: NatsConfig) -> (Peer, Running<SiloOf<Node>>) {
    let binding = Tokio::current().unwrap();
    let context = jetstream::new(client.clone());
    let store = NatsStore::open(&context, &binding, Postcard, &StoreConfig::default())
        .await
        .unwrap();
    let name = config.name.clone();
    let cluster = membership(client, config).await.unwrap();
    assert_eq!(cluster.config.name, name);
    let me = cluster.me.clone();
    let node = Node {
        cluster,
        counters: Stored::new(store),
    };
    (me, node.start(binding).unwrap())
}

async fn add(silo: &Running<SiloOf<Node>>, key: u32, n: u32) -> Result<u32, CallError> {
    let counter = GrainId::<CounterApi>::new(key);
    let awaiting = silo.client().request(&counter, Add { n }).await;
    awaiting
        .map_err(|undelivered| undelivered.error())?
        .reply()
        .await
}

/// Whether anybody answers frames sent to `peer`: one that is no frame gets
/// an answer too.
async fn listens(nats: &Client, peer: &Peer) -> bool {
    let subject = format!(
        "teatro.link.{}.{:016x}.test.0000000000000001",
        peer.name, peer.incarnation
    );
    let asked = nats
        .request_with_headers(subject, HeaderMap::new(), Vec::new().into())
        .await;
    match asked {
        Ok(_) => true,
        Err(error) => {
            assert_eq!(error.kind(), RequestErrorKind::NoResponders);
            false
        }
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_join_with_one_call_and_stop_listening_once_drained(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (left_peer, left) = start(&server, "left").await;
    let (right_peer, right) = start(&server, "right").await;

    assert_eq!(add(&right, 1, 2).await, Ok(2));
    assert_eq!(add(&left, 1, 3).await, Ok(5), "the silos do not share it");

    let probe = server.connect().await;
    assert!(listens(&probe, &right_peer).await);
    assert!(right.drain(DrainConfig::default()).await.is_clean());
    assert!(
        eventually(|| async { !listens(&probe, &right_peer).await }).await,
        "a drained silo still listens"
    );
    assert_eq!(add(&left, 1, 4).await, Ok(9));
    assert!(listens(&probe, &left_peer).await);
    assert!(left.drain(DrainConfig::default()).await.is_clean());
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_that_is_no_subject_token_joins_nothing(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let joined = membership(server.connect().await, named("left.right")).await;
    assert!(matches!(joined, Err(JoinError::Listen(ListenError::Name))));
}

/// Only the upkeep takes the turn at sweeping, and only while it runs.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silo_that_joined_sweeps_what_ended_sessions_left(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let directory = DirectoryConfig::builder()
        .sweep_every(Duration::from_secs(1))
        .build();
    let config = NatsConfig::builder().directory(directory).build();
    let (_, running) = start_on(server.connect().await, config).await;
    let turns = OrderedConfig {
        filter_subject: "teatro.directory.sweep".to_owned(),
        ..OrderedConfig::default()
    };
    let context = jetstream::new(server.connect().await);
    let ledger = context.get_stream("teatro-directory").await.unwrap();
    let turns = ledger.create_consumer(turns).await.unwrap();
    let mut turns = turns.messages().await.unwrap();
    let taken = tokio::time::timeout(Duration::from_secs(30), turns.next()).await;
    assert!(matches!(taken, Ok(Some(Ok(_)))), "nobody sweeps");
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

/// The silo runs on the thread of the test, the only one that is recorded.
#[cfg(feature = "tracing")]
#[rstest]
#[tokio::test]
async fn a_listener_whose_client_closes_fails(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (_recording, events) = crate::told::record();
    let client = server.connect().await;
    let (_, _running) = start_on(client.clone(), named("left")).await;
    client.drain().await.unwrap();
    let failed = || events.try_iter().any(|told| told.contains(CLOSED));
    assert!(eventually(|| ready(failed())).await, "nobody heard of it");
}
