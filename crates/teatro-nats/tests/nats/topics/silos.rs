//! Silos that host a topic kept in a stream, with two types of subscriber, and
//! what such a topic promises them.

use core::num::NonZeroU64;
use core::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::consumer;
use async_nats::jetstream::stream;
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::future;
use futures_util::future::join_all;
use rstest::rstest;
use teatro::Activation as _;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Fingerprint;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::LinkApi;
use teatro::system::Loss;
use teatro::system::Publish;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::Undeliverable;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::NatsLink;
use teatro_nats::link::NatsListener;
use teatro_nats::link::Peer;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_nats::store::StoreGrain;
use teatro_nats::topic::HandOut;
use teatro_nats::topic::NatsTopicConfig;
use teatro_nats::topic::OpenTopic;
use teatro_nats::topic::TopicError;
use teatro_nats::topic::TopicStream;
use teatro_nats::topic::TopicStreamConfig;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Sourced;
use teatro_silo::SourcedHosts;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::server::Server;
use crate::server::nats;
use crate::silo::OverNats;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::cluster;
use crate::silo::eventually;
use crate::silo::nats_directory;

/// The ack wait of consumers.
pub(crate) const WAIT: Duration = Duration::from_secs(1);
/// How long something that is due may take before the test fails.
const DUE: Duration = Duration::from_secs(20);
/// How long nothing has to come for it to be taken as never coming: several
/// ack waits.
const QUIET: Duration = Duration::from_secs(3);
/// The item on which a subscriber moves to another stream and publishes.
const CHURN: u32 = 900;
/// The item it publishes there.
const CHAINED: u32 = 901;
/// How far from the stream of [`CHURN`] that other stream is.
const ELSEWHERE: u32 = 1000;

pub(crate) enum News {}

impl Topic for News {
    const NAMESPACE: &'static str = "nats.news";
    type Key = u32;
    type Item = u32;
}

/// The two types of subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Kind {
    First,
    Second,
}

/// What a subscriber tells the test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Told {
    pub(crate) at: u8,
    pub(crate) kind: Kind,
    pub(crate) key: u32,
    pub(crate) stream: u32,
    pub(crate) item: u32,
    /// Set once the subscriber did what [`CHURN`] asks: whether all of it
    /// succeeded.
    pub(crate) churned: Option<bool>,
}

macro_rules! subscriber {
    ($module:ident, $name:tt, $api:ident, $kind:expr) => {
        pub(crate) mod $module {
            use super::*;

            #[teatro::interface(
                        name = $name,
                        version = 1,
                        key = u32,
                        placement = teatro::Anywhere,
                        derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize),
                        mailbox(derive(Debug)),
                    )]
            pub(crate) trait $api {
                fn listen(stream: u32) -> bool;
                #[callback]
                fn heard(context: u32, item: u32);
            }

            impl From<(u32, u32)> for Heard {
                fn from((context, item): (u32, u32)) -> Self {
                    Self { context, item }
                }
            }

            impl Delivery<News> for Heard {
                type Context = u32;
            }

            #[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize, teatro::Dispatch)]
            pub(crate) struct Subscriber;

            impl Grain for Subscriber {
                type Interface = $api;
                type Error = NoReply;
            }

            impl Virtual for Subscriber {}

            type Cx = teatro_silo::Cx<Paper, $api>;

            impl teatro::Handle<Listen, Cx> for Subscriber {
                async fn handle(
                    &mut self,
                    Listen { stream }: Listen,
                    cx: &mut Cx,
                ) -> Result<bool, NoReply> {
                    let me = cx.id().clone();
                    let done =
                        Subscriptions::<News, $api, Heard>::subscribe(cx, &stream, &me, stream)
                            .await;
                    Ok(done.is_ok())
                }
            }

            impl teatro::Handle<Heard, Cx> for Subscriber {
                async fn handle(
                    &mut self,
                    Heard { context, item }: Heard,
                    cx: &mut Cx,
                ) -> Result<(), NoReply> {
                    let me = cx.id().clone();
                    let silo = cx.silo_handle();
                    let told = Told {
                        at: silo.at,
                        kind: $kind,
                        key: *me.key(),
                        stream: context,
                        item,
                        churned: None,
                    };
                    let _test_over = silo.told.send(told);
                    if (silo.held)($kind, *me.key())
                        && let Some(gate) = silo.gate.clone()
                    {
                        let _test_over = gate.await;
                    }
                    if item == CHURN {
                        let next = context + ELSEWHERE;
                        let subscribed =
                            Subscriptions::<News, $api, Heard>::subscribe(cx, &next, &me, next)
                                .await
                                .is_ok();
                        let unsubscribed =
                            Subscriptions::<News, $api, Heard>::unsubscribe(cx, &context, &me)
                                .await
                                .is_ok();
                        let published = publish(&Client::new(&silo), next, CHAINED).await;
                        let _test_over = silo.told.send(Told {
                            churned: Some(subscribed && unsubscribed && published),
                            ..told
                        });
                    }
                    Ok(())
                }
            }
        }
    };
}

subscriber!(first, "nats.first", FirstApi, Kind::First);
subscriber!(second, "nats.second", SecondApi, Kind::Second);

use first::FirstApi;
use second::SecondApi;

type Kept<J, R> = Stored<Subscribers<News, J, R, Sourced>, Paper>;

/// A silo reached over NATS that hosts the topic and its subscribers.
pub(crate) struct Paper {
    at: u8,
    binding: Tokio,
    config: SiloConfig,
    told: mpsc::UnboundedSender<Told>,
    lost: Option<mpsc::UnboundedSender<Undeliverable<Peer>>>,
    held: fn(Kind, u32) -> bool,
    gate: Option<Gate>,
    spawner: Host<SpawnApi<SendTask>, Self>,
    clock: Host<ClockApi<Shared>, Self>,
    links: Host<LinkApi<Bytes, Peer>, Self>,
    directory: Host<DirectoryApi<Bytes, Peer>, Self>,
    feed: Host<TopicApi<Silos<Peer>>, Self>,
    news: SourcedHosts<News, Self>,
    firsts: Stored<first::Subscriber, Self>,
    seconds: Stored<second::Subscriber, Self>,
    first_news: Kept<FirstApi, first::Heard>,
    second_news: Kept<SecondApi, second::Heard>,
    network: Option<Network<Self>>,
}

impl Silo for Paper {
    type Binding = Tokio;
    type Flavor = Shared;
    type Cluster = OverNats;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    /// Tell the test of a message the silo gave up.
    fn undelivered(silo: &SiloHandle<Self>, undeliverable: &Undeliverable<Peer>) {
        if let Some(lost) = &silo.lost {
            let _test_over = lost.send(undeliverable.clone());
        }
    }
}

teatro_silo::routes!(Paper {
    SpawnApi<SendTask> => spawner,
    ClockApi<Shared> => clock,
    LinkApi<Bytes, Peer> => links,
    DirectoryApi<Bytes, Peer> => directory,
    TopicApi<Silos<Peer>> => feed,
    sourced News => news,
    stored FirstApi = first::Subscriber => firsts,
    stored SecondApi = second::Subscriber => seconds,
    stored SubscribersApi<News, FirstApi, first::Heard> = Subscribers<News, FirstApi, first::Heard, Sourced> => first_news,
    stored SubscribersApi<News, SecondApi, second::Heard> = Subscribers<News, SecondApi, second::Heard, Sourced> => second_news,
});
teatro_silo::tasks!(Paper {
    virtual first::Subscriber,
    virtual second::Subscriber,
    pinned StoreGrain<first::Subscriber, Postcard>,
    pinned StoreGrain<second::Subscriber, Postcard>,
    pinned StoreGrain<Subscribers<News, FirstApi, first::Heard, Sourced>, Postcard>,
    pinned StoreGrain<Subscribers<News, SecondApi, second::Heard, Sourced>, Postcard>,
    pinned NatsLink,
    pinned NatsDirectory<Peer, Postcard>,
});

/// Opens once told to, or when whoever would tell is gone.
pub(crate) type Gate = future::Shared<oneshot::Receiver<()>>;

pub(crate) fn gate() -> (oneshot::Sender<()>, Gate) {
    let (open, opened) = oneshot::channel();
    (open, opened.shared())
}

/// How to start a [`Started`] silo.
pub(crate) struct Plan {
    pub(crate) at: u8,
    pub(crate) told: mpsc::UnboundedSender<Told>,
    /// Hears of the messages it gives up.
    pub(crate) lost: Option<mpsc::UnboundedSender<Undeliverable<Peer>>>,
    /// Whether it hands items out.
    pub(crate) serves: bool,
    /// The subscribers that answer only once `gate` is open.
    pub(crate) held: fn(Kind, u32) -> bool,
    pub(crate) gate: Option<Gate>,
    pub(crate) stream: TopicStreamConfig,
    pub(crate) topic: NatsTopicConfig,
    pub(crate) config: SiloConfig,
}

impl Plan {
    pub(crate) fn new(at: u8, told: &mpsc::UnboundedSender<Told>) -> Self {
        Self {
            at,
            told: told.clone(),
            lost: None,
            serves: true,
            held: |_, _| false,
            gate: None,
            stream: TopicStreamConfig::default(),
            topic: NatsTopicConfig::builder().ack_wait(WAIT).build(),
            config: SiloConfig::builder()
                .response_timeout(RESPONSE_TIMEOUT)
                .build(),
        }
    }
}

/// What hands items out, until told to stop.
struct Handing {
    stop: oneshot::Sender<()>,
    ended: JoinHandle<()>,
}

impl Handing {
    fn start(hand_out: NewsHandOut, silo: SiloHandle<Paper>) -> Self {
        let (stop, stopped) = oneshot::channel();
        let ended = tokio::spawn(async move {
            hand_out.serve(silo, told_to(stopped)).await;
        });
        Self { stop, ended }
    }
}

/// What hands out the news to both types of subscriber.
type NewsHandOut = HandOut<News, Postcard, Kinds>;

/// The types of subscriber, in the order of [`Kind`].
type Kinds = (((), (FirstApi, first::Heard)), (SecondApi, second::Heard));

pub(crate) struct Started {
    pub(crate) client: Client<Paper>,
    silo: SiloHandle<Paper>,
    /// Kept by a silo that was told to hand nothing out.
    hand_out: Option<NewsHandOut>,
    running: Running<Paper>,
    handing: Option<Handing>,
    hang_up: oneshot::Sender<()>,
    listening: JoinHandle<()>,
}

impl Started {
    /// Tell the silo to hand out no more, and return what ends once it did.
    pub(crate) fn halt(&mut self) -> JoinHandle<()> {
        let Handing { stop, ended } = self.handing.take().unwrap();
        stop.send(()).unwrap();
        ended
    }

    /// Stop handing out, drain cleanly and leave.
    pub(crate) async fn stop(mut self) {
        if self.handing.is_some() {
            timeout(DUE, self.halt()).await.unwrap().unwrap();
        }
        assert!(self.running.drain(DrainConfig::default()).await.is_clean());
        self.hang_up.send(()).unwrap();
        self.listening.await.unwrap();
    }
}

/// Resolves once told to, and never if whoever would tell is gone.
async fn told_to(stop: oneshot::Receiver<()>) {
    if stop.await.is_err() {
        core::future::pending::<()>().await;
    }
}

/// Open the news on `stream` for both types of subscriber.
async fn opened(
    context: &jetstream::Context,
    binding: &Tokio,
    stream: &TopicStreamConfig,
    topic: &NatsTopicConfig,
) -> OpenTopic<News, Postcard, Kinds> {
    let stream = TopicStream::open(context, binding, Postcard, stream)
        .await
        .unwrap();
    let news = stream.topic::<News>();
    news.subscriber::<FirstApi, first::Heard>()
        .subscriber::<SecondApi, second::Heard>()
        .open(topic)
        .await
        .unwrap()
}

pub(crate) async fn start(nats: async_nats::Client, plan: Plan) -> Started {
    Box::pin(start_on(nats, plan)).await
}

async fn start_on(nats: async_nats::Client, plan: Plan) -> Started {
    let Plan {
        at,
        told,
        lost,
        serves,
        held,
        gate,
        stream,
        topic,
        config: silo_config,
    } = plan;
    let link = LinkConfig::default();
    let listener = NatsListener::bind(nats.clone(), &link, teatro_tokio::seed().unwrap())
        .await
        .unwrap();
    let me = listener.me().clone();
    let binding = Tokio::current().unwrap();
    let context = jetstream::new(nats.clone());
    let cluster = cluster();
    let directory = NatsDirectory::open(
        context.clone(),
        &me,
        &binding,
        Postcard,
        teatro_tokio::seed().unwrap(),
        &cluster,
        &nats_directory(1),
    )
    .await
    .unwrap();
    let upkeep = directory.upkeep();
    let store = NatsStore::open(&context, &binding, Postcard, &StoreConfig::default())
        .await
        .unwrap();
    let subscribers = opened(&context, &binding, &stream, &topic).await;
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let firsts = shared::host_stored(&mut boot, StoredConfig::default(), &store);
    let seconds = shared::host_stored(&mut boot, StoredConfig::default(), &store);
    let ((news, first_news, second_news), hand_out) = subscribers.host(&mut boot, store);
    let links = shared::pin_all(
        &mut boot,
        config(),
        NatsLink::new(nats.clone(), me.clone(), &link),
    );
    let link_host = links.share().unwrap();
    let directory = shared::pin_all(&mut boot, config(), directory);
    let directory_host = directory.share().unwrap();
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: cluster,
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining);
    let silo = Paper {
        at,
        binding,
        config: silo_config,
        told,
        lost,
        held,
        gate,
        spawner: shared::spawner(&mut boot, config()),
        clock: shared::clock(&mut boot, ClockConfig::default()),
        links: link_host,
        directory: directory_host,
        feed: shared::host_remote::<TopicApi<Silos<Peer>>, _>(&mut boot, config()),
        news,
        firsts,
        seconds,
        first_news,
        second_news,
        network: Some(network),
    };
    let running = boot.start(silo).unwrap();
    tokio::spawn(upkeep.run(running.handle()));
    let (hang_up, gone) = oneshot::channel();
    let listening = tokio::spawn(listener.serve(running.handle(), told_to(gone)));
    let (handing, hand_out) = if serves {
        (Some(Handing::start(hand_out, running.handle())), None)
    } else {
        (None, Some(hand_out))
    };
    Started {
        client: running.client(),
        silo: running.handle(),
        hand_out,
        running,
        handing,
        hang_up,
        listening,
    }
}

pub(crate) async fn subscribe(client: &Client<Paper>, kind: Kind, key: u32, stream: u32) {
    let done = eventually(|| async {
        let asked = match kind {
            Kind::First => {
                let id = GrainId::<FirstApi>::new(key);
                match client.request(&id, first::Listen { stream }).await {
                    Ok(awaiting) => awaiting.reply().await,
                    Err(_undelivered) => return false,
                }
            }
            Kind::Second => {
                let id = GrainId::<SecondApi>::new(key);
                match client.request(&id, second::Listen { stream }).await {
                    Ok(awaiting) => awaiting.reply().await,
                    Err(_undelivered) => return false,
                }
            }
        };
        asked == Ok(true)
    });
    assert!(done.await, "{kind:?} {key} did not subscribe to {stream}");
}

/// Publish, and tell whether the publisher was answered.
pub(crate) async fn publish(client: &Client<Paper>, stream: u32, item: u32) -> bool {
    published(client, stream, item).await.is_ok()
}

/// Publish, and return what the publisher hears.
async fn published(client: &Client<Paper>, stream: u32, item: u32) -> Result<(), CallError> {
    let id = GrainId::<TopicApi<News>>::new(stream);
    match client.request(&id, Publish(item)).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

/// The next message that a silo gave up: which one, and why.
async fn given_up(lost: &mut mpsc::UnboundedReceiver<Undeliverable<Peer>>) -> (Fingerprint, Loss) {
    let given_up = timeout(DUE, lost.recv())
        .await
        .unwrap_or_else(|_| panic!("nothing was given up in time"))
        .unwrap();
    (given_up.header.message, given_up.loss)
}

pub(crate) async fn next(told: &mut mpsc::UnboundedReceiver<Told>) -> Told {
    timeout(DUE, told.recv())
        .await
        .unwrap_or_else(|_| panic!("nothing was heard in time"))
        .unwrap()
}

/// Hear until every one of `wanted` was heard, and return all that was heard.
pub(crate) async fn until_heard(
    told: &mut mpsc::UnboundedReceiver<Told>,
    wanted: &[(Kind, u32, u32)],
) -> Vec<Told> {
    let mut heard: Vec<Told> = Vec::new();
    let mut missing = wanted.to_vec();
    while !missing.is_empty() {
        let next = next(told).await;
        missing.retain(|&wanted| wanted != (next.kind, next.key, next.item));
        heard.push(next);
    }
    heard
}

pub(crate) async fn quiet(told: &mut mpsc::UnboundedReceiver<Told>) {
    let more = timeout(QUIET, told.recv()).await;
    assert!(more.is_err(), "heard {more:?}");
}

async fn state(server: &Server, stream: &str) -> stream::State {
    let context = jetstream::new(server.connect().await);
    let mut stream = context.get_stream(stream).await.unwrap();
    stream.info().await.unwrap().state.clone()
}

async fn kept(server: &Server, stream: &str) -> u64 {
    state(server, stream).await.messages
}

pub(crate) async fn emptied(server: &Server) {
    let name = TopicStreamConfig::default().stream;
    let empty = eventually(|| async { kept(server, &name).await == 0 });
    assert!(empty.await, "the stream kept items");
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_reaches_subscribers_of_two_types_on_two_silos(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let here = start(server.connect().await, Plan::new(1, &told)).await;
    let there = start(server.connect().await, Plan::new(2, &told)).await;
    let mut wanted = Vec::new();
    for (client, key) in [(&here.client, 1), (&there.client, 2)] {
        for kind in [Kind::First, Kind::Second] {
            subscribe(client, kind, key, 5).await;
            wanted.push((kind, key, 7));
        }
    }
    assert!(publish(&here.client, 5, 7).await);
    let all = until_heard(&mut heard, &wanted).await;
    for at in [1, 2] {
        assert!(all.iter().any(|told| told.at == at), "silo {at}: {all:?}");
    }
    emptied(&server).await;
    here.stop().await;
    there.stop().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answered_item_survives_nats_crashing(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let idle = Plan {
        serves: false,
        ..Plan::new(1, &told)
    };
    let publisher = start(server.connect().await, idle).await;
    subscribe(&publisher.client, Kind::First, 1, 1).await;
    assert!(publish(&publisher.client, 1, 3).await);
    publisher.stop().await;
    server.crash().await;
    server.restart().await;
    let survivor = start(server.connect().await, Plan::new(2, &told)).await;
    until_heard(&mut heard, &[(Kind::First, 1, 3)]).await;
    emptied(&server).await;
    survivor.stop().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn more_keys_than_a_stream_takes_consumers(#[future(awt)] nats: Option<Server>) {
    const KEYS: u32 = 1100;
    // Above the items that subscribers do more with than tell.
    const FIRST: u32 = 10_000;
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let plan = Plan {
        topic: NatsTopicConfig::default(),
        ..Plan::new(1, &told)
    };
    let silo = start(server.connect().await, plan).await;
    let client = &silo.client;
    futures_util::stream::iter(0..KEYS)
        .for_each_concurrent(32, |stream| subscribe(client, Kind::First, 1, stream))
        .await;
    let published = join_all((0..KEYS).map(|stream| publish(client, stream, FIRST + stream))).await;
    assert!(published.into_iter().all(|answered| answered));
    let wanted: Vec<_> = (FIRST..FIRST + KEYS)
        .map(|item| (Kind::First, 1, item))
        .collect();
    let all = until_heard(&mut heard, &wanted).await;
    assert_eq!(all.len(), wanted.len(), "an item was heard twice");
    emptied(&server).await;
    quiet(&mut heard).await;
    let name = TopicStreamConfig::default().stream;
    // One for each type of subscriber, however many keys there are.
    assert_eq!(state(&server, &name).await.consumer_count, 2);
    silo.stop().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_that_subscribes_and_publishes_in_its_turn_holds_nobody_up(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let silo = start(server.connect().await, Plan::new(1, &told)).await;
    subscribe(&silo.client, Kind::First, 1, 1).await;
    subscribe(&silo.client, Kind::Second, 2, 1).await;
    assert!(publish(&silo.client, 1, CHURN).await);
    let wanted = [
        (Kind::First, 1, CHURN),
        (Kind::Second, 2, CHURN),
        (Kind::First, 1, CHAINED),
    ];
    let mut all = until_heard(&mut heard, &wanted).await;
    for (kind, key) in [(Kind::First, 1), (Kind::Second, 2)] {
        let of_it = |told: &Told| (told.kind, told.key) == (kind, key) && told.churned.is_some();
        while !all.iter().any(of_it) {
            all.push(next(&mut heard).await);
        }
        let done = all.iter().copied().find(of_it).unwrap();
        assert_eq!(done.churned, Some(true), "{all:?}");
    }
    emptied(&server).await;
    silo.stop().await;
}

/// The settings of a silo that waits longer for its subscribers than a test
/// holds them.
fn patient() -> SiloConfig {
    SiloConfig::builder()
        .response_timeout(Duration::from_secs(60))
        .build()
}

/// The servers hand an item out again once they did not hear of it for one ack
/// wait.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_being_handed_out_for_long_is_not_repeated(#[future(awt)] nats: Option<Server>) {
    const LONG: Duration = Duration::from_secs(2);
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let (open, gate) = gate();
    let plan = Plan {
        held: |_, _| true,
        gate: Some(gate),
        topic: NatsTopicConfig::builder().ack_wait(LONG).build(),
        config: patient(),
        ..Plan::new(1, &told)
    };
    let silo = start(server.connect().await, plan).await;
    subscribe(&silo.client, Kind::First, 1, 1).await;
    subscribe(&silo.client, Kind::Second, 2, 1).await;
    assert!(publish(&silo.client, 1, 1).await);
    until_heard(&mut heard, &[(Kind::First, 1, 1), (Kind::Second, 2, 1)]).await;
    let more = timeout(LONG * 3, heard.recv()).await;
    assert!(more.is_err(), "heard {more:?}");
    consumers_are(&server, |info| {
        (info.num_ack_pending, info.num_redelivered) == (1, 0)
    })
    .await;
    open.send(()).unwrap();
    emptied(&server).await;
    silo.stop().await;
}

/// It is lost for the subscriber that did not answer, and settled, so that it
/// takes no place for ever.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_its_subscriber_does_not_answer_is_reported_and_settled(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let (lost, mut losses) = mpsc::unbounded_channel();
    let (open, gate) = gate();
    let plan = Plan {
        lost: Some(lost),
        held: |_, _| true,
        gate: Some(gate),
        config: SiloConfig::builder()
            .response_timeout(RESPONSE_TIMEOUT)
            .delivery_attempts(Capacity::ONE)
            .build(),
        ..Plan::new(1, &told)
    };
    let silo = start(server.connect().await, plan).await;
    subscribe(&silo.client, Kind::First, 1, 1).await;
    assert!(publish(&silo.client, 1, 1).await);
    until_heard(&mut heard, &[(Kind::First, 1, 1)]).await;
    let expected = (Fingerprint::message::<first::Heard>(), Loss::Lost);
    assert_eq!(given_up(&mut losses).await, expected);
    emptied(&server).await;
    assert!(losses.try_recv().is_err(), "reported twice");
    open.send(()).unwrap();
    silo.stop().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_stop_repeats_nothing(#[future(awt)] nats: Option<Server>) {
    const KEYS: u32 = 6;
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let (open, gate) = gate();
    let one = NatsTopicConfig::builder()
        .ack_wait(WAIT)
        .at_once(Capacity::ONE)
        .build();
    let plan = Plan {
        held: |_, _| true,
        gate: Some(gate),
        topic: one,
        config: patient(),
        ..Plan::new(1, &told)
    };
    let mut leaving = start(server.connect().await, plan).await;
    for stream in 0..KEYS {
        subscribe(&leaving.client, Kind::First, stream, stream).await;
    }
    for stream in 0..KEYS {
        assert!(publish(&leaving.client, stream, stream).await);
    }
    let begun = next(&mut heard).await;
    // There is room for one at once.
    quiet(&mut heard).await;
    let ended = leaving.halt();
    open.send(()).unwrap();
    timeout(DUE, ended).await.unwrap().unwrap();
    leaving.stop().await;
    let other = start(server.connect().await, Plan::new(2, &told)).await;
    let mut all = vec![begun];
    while all.len() < usize::try_from(KEYS).unwrap() {
        all.push(next(&mut heard).await);
    }
    let mut items: Vec<_> = all.iter().map(|told| told.item).collect();
    items.sort_unstable();
    assert_eq!(items, (0..KEYS).collect::<Vec<_>>(), "{all:?}");
    emptied(&server).await;
    quiet(&mut heard).await;
    other.stop().await;
}

/// The consumers of the news, once each is as `wanted` says.
async fn consumers_are(server: &Server, wanted: impl Fn(&consumer::Info) -> bool) {
    let context = jetstream::new(server.connect().await);
    let stream = context
        .get_stream(TopicStreamConfig::default().stream)
        .await
        .unwrap();
    let seen = eventually(|| async {
        let infos: Vec<_> = stream.consumers().collect().await;
        infos.len() == 2 && infos.iter().all(|info| wanted(info.as_ref().unwrap()))
    });
    assert!(seen.await, "the consumers did not get there");
}

/// The silo that stops learns so only when the servers have sent it every
/// item, and before it looks at any. No other silo would get them before the
/// test fails, unless they are given back.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_that_arrive_as_a_silo_stops_are_given_back(#[future(awt)] nats: Option<Server>) {
    const ITEMS: u32 = 3;
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let long = || {
        NatsTopicConfig::builder()
            .ack_wait(Duration::from_secs(3600))
            .build()
    };
    let plan = Plan {
        serves: false,
        topic: long(),
        ..Plan::new(1, &told)
    };
    let mut leaving = start(server.connect().await, plan).await;
    subscribe(&leaving.client, Kind::First, 1, 1).await;
    subscribe(&leaving.client, Kind::Second, 2, 1).await;
    let hand_out = leaving.hand_out.take().unwrap();
    let (stop, stopping) = oneshot::channel();
    let (blocked, blocks) = oneshot::channel();
    let (sent, arrived) = oneshot::channel::<()>();
    let shutdown = async move {
        stopping.await.unwrap();
        blocked.send(()).unwrap();
        // Holds up the whole hand-out, so that it looks at nothing meanwhile.
        tokio::task::block_in_place(|| Handle::current().block_on(arrived)).unwrap();
    };
    let handing = tokio::spawn(hand_out.serve(leaving.silo.clone(), shutdown));
    consumers_are(&server, |info| info.num_waiting == 1).await;
    stop.send(()).unwrap();
    blocks.await.unwrap();
    for item in 0..ITEMS {
        assert!(publish(&leaving.client, 1, item).await);
    }
    consumers_are(&server, |info| {
        info.num_ack_pending == usize::try_from(ITEMS).unwrap()
    })
    .await;
    sent.send(()).unwrap();
    timeout(DUE, handing).await.unwrap().unwrap();
    consumers_are(&server, |info| info.num_waiting == 0).await;
    let plan = Plan {
        topic: long(),
        ..Plan::new(2, &told)
    };
    let other = start(server.connect().await, plan).await;
    let wanted: Vec<_> = (0..ITEMS)
        .flat_map(|item| [(Kind::First, 1, item), (Kind::Second, 2, item)])
        .collect();
    let all = until_heard(&mut heard, &wanted).await;
    assert_eq!(all.len(), wanted.len(), "{all:?}");
    emptied(&server).await;
    leaving.stop().await;
    other.stop().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_stream_refuses_items_and_keeps_the_old_ones(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let topic = || {
        NatsTopicConfig::builder()
            .ack_wait(WAIT)
            .resend_every(Duration::from_millis(100))
            .resend_for(Duration::from_millis(500))
            .build()
    };
    let max = NonZeroU64::MIN.saturating_add(2047);
    let small = || TopicStreamConfig::builder().max_bytes(max).build();
    let (lost, mut losses) = mpsc::unbounded_channel();
    let plan = Plan {
        lost: Some(lost),
        serves: false,
        stream: small(),
        topic: topic(),
        ..Plan::new(1, &told)
    };
    let full = start(server.connect().await, plan).await;
    subscribe(&full.client, Kind::First, 1, 1).await;
    let mut taken = Vec::new();
    for item in 0..200 {
        if !publish(&full.client, 1, item).await {
            break;
        }
        taken.push((Kind::First, 1, item));
    }
    assert!(!taken.is_empty() && taken.len() < 200, "{}", taken.len());
    let expected = (Fingerprint::message::<Publish<News>>(), Loss::Lost);
    assert_eq!(given_up(&mut losses).await, expected);
    let stored = kept(&server, &small().stream).await;
    assert_eq!(stored, u64::try_from(taken.len()).unwrap());
    full.stop().await;
    assert!(losses.try_recv().is_err(), "reported twice");
    let plan = Plan {
        stream: small(),
        topic: topic(),
        ..Plan::new(2, &told)
    };
    let draining = start(server.connect().await, plan).await;
    until_heard(&mut heard, &taken).await;
    emptied(&server).await;
    draining.stop().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_too_large_to_publish_is_reported(#[future(awt)] nats: Option<Server>) {
    // Encoded in two bytes.
    const LARGE: u32 = 128;
    let Some(server) = nats else { return };
    let (told, _heard) = mpsc::unbounded_channel();
    let (lost, mut losses) = mpsc::unbounded_channel();
    let plan = Plan {
        lost: Some(lost),
        serves: false,
        topic: NatsTopicConfig::builder().max_encoded_len(1).build(),
        ..Plan::new(1, &told)
    };
    let silo = start(server.connect().await, plan).await;
    assert!(publish(&silo.client, 1, LARGE - 1).await);
    let answer = published(&silo.client, 1, LARGE).await;
    assert_eq!(answer, Err(CallError::NoReply));
    let expected = (Fingerprint::message::<Publish<News>>(), Loss::Undecodable);
    assert_eq!(given_up(&mut losses).await, expected);
    silo.stop().await;
    assert!(losses.try_recv().is_err(), "reported twice");
}

/// What it published may still arrive once NATS is back.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_published_while_nats_is_away_is_reported(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else { return };
    let (told, _heard) = mpsc::unbounded_channel();
    let (lost, mut losses) = mpsc::unbounded_channel();
    let plan = Plan {
        lost: Some(lost),
        serves: false,
        topic: NatsTopicConfig::builder()
            .resend_every(Duration::from_millis(100))
            .resend_for(Duration::from_millis(500))
            .build(),
        config: patient(),
        ..Plan::new(1, &told)
    };
    let silo = start(server.connect().await, plan).await;
    server.crash().await;
    let answer = published(&silo.client, 1, 1).await;
    assert_eq!(answer, Err(CallError::NoReply));
    let expected = (Fingerprint::message::<Publish<News>>(), Loss::Lost);
    assert_eq!(given_up(&mut losses).await, expected);
    server.restart().await;
    silo.stop().await;
}

/// The one that comes second finds a stream whose settings are not its own.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_with_other_settings_open_one_stream_at_once(#[future(awt)] nats: Option<Server>) {
    const WINDOWS: [Duration; 2] = [Duration::from_secs(60), Duration::from_secs(90)];
    let Some(server) = nats else { return };
    let clients = [server.connect().await, server.connect().await].map(jetstream::new);
    let binding = Tokio::current().unwrap();
    for round in 0..10 {
        let configs = WINDOWS.map(|window| {
            TopicStreamConfig::builder()
                .stream(format!("raced-{round}"))
                .prefix(format!("raced.{round}"))
                .duplicate_window(window)
                .build()
        });
        let opening = clients
            .iter()
            .zip(&configs)
            .map(|(client, config)| TopicStream::open(client, &binding, Postcard, config));
        for opened in join_all(opening).await {
            assert!(opened.is_ok(), "round {round}: {opened:?}");
        }
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retiring_a_type_frees_what_was_kept_for_it(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (told, _heard) = mpsc::unbounded_channel();
    let plan = Plan {
        serves: false,
        ..Plan::new(1, &told)
    };
    let silo = start(server.connect().await, plan).await;
    for item in 0..3 {
        assert!(publish(&silo.client, 1, item).await);
    }
    silo.stop().await;
    let context = jetstream::new(server.connect().await);
    let binding = Tokio::current().unwrap();
    let config = TopicStreamConfig::default();
    let stream = TopicStream::open(&context, &binding, Postcard, &config)
        .await
        .unwrap();
    stream
        .retire::<News, FirstApi, first::Heard>()
        .await
        .unwrap();
    let mut items = context.get_stream(&config.stream).await.unwrap();
    assert_eq!(items.info().await.unwrap().state.consumer_count, 1);
    let names: Vec<_> = items.consumer_names().collect().await;
    let [Ok(name)] = names.as_slice() else {
        panic!("one consumer should be left: {names:?}");
    };
    let mut left = items
        .get_consumer::<consumer::pull::Config>(name)
        .await
        .unwrap();
    let left = left.info().await.unwrap();
    let description = left.config.description.clone().unwrap_or_default();
    let other = <SecondApi as GrainInterface>::NAME;
    assert!(description.contains(other), "{description}");
    assert_eq!(left.num_pending, 3);
    stream
        .retire::<News, SecondApi, second::Heard>()
        .await
        .unwrap();
    emptied(&server).await;
    stream
        .retire::<News, SecondApi, second::Heard>()
        .await
        .unwrap();
}

#[rstest]
#[case::a_limit_of_age(Duration::from_secs(60), stream::DiscardPolicy::New)]
#[case::dropping_old_items(Duration::ZERO, stream::DiscardPolicy::Old)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_would_drop_items_is_refused(
    #[future(awt)] nats: Option<Server>,
    #[case] max_age: Duration,
    #[case] discard: stream::DiscardPolicy,
) {
    let Some(server) = nats else { return };
    let context = jetstream::new(server.connect().await);
    let config = TopicStreamConfig::default();
    context
        .create_stream(stream::Config {
            name: config.stream.to_string(),
            subjects: vec![format!("{}.>", config.prefix)],
            retention: stream::RetentionPolicy::Interest,
            storage: stream::StorageType::File,
            max_age,
            discard,
            ..Default::default()
        })
        .await
        .unwrap();
    let binding = Tokio::current().unwrap();
    let opened = TopicStream::open(&context, &binding, Postcard, &config).await;
    assert!(opened.is_err(), "the stream was taken");
}

/// Its servers would delete the consumer of a type, and with it the items, once
/// no silo asked for any for as long.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_that_would_delete_consumers_is_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let context = jetstream::new(server.connect().await);
    let config = TopicStreamConfig::default();
    context
        .create_stream(stream::Config {
            name: config.stream.to_string(),
            subjects: vec![format!("{}.>", config.prefix)],
            retention: stream::RetentionPolicy::Interest,
            discard: stream::DiscardPolicy::New,
            consumer_limits: Some(stream::ConsumerLimits {
                inactive_threshold: Duration::from_secs(3600),
                max_ack_pending: 0,
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let binding = Tokio::current().unwrap();
    let stream = TopicStream::open(&context, &binding, Postcard, &config)
        .await
        .unwrap();
    let opened = stream
        .topic::<News>()
        .subscriber::<FirstApi, first::Heard>()
        .open(&NatsTopicConfig::default())
        .await;
    assert!(
        matches!(opened, Err(TopicError::Unsuitable("consumer_limits"))),
        "{opened:?}"
    );
}

/// Such as one that an operator changed: the servers would give up an item it
/// was given often enough, or forget it with everything kept for the type.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consumer_that_would_drop_items_is_mended(#[future(awt)] nats: Option<Server>) {
    const ACK_WAIT: Duration = Duration::from_secs(7);
    let Some(server) = nats else { return };
    let context = jetstream::new(server.connect().await);
    let binding = Tokio::current().unwrap();
    let config = TopicStreamConfig::default();
    let stream = TopicStream::open(&context, &binding, Postcard, &config)
        .await
        .unwrap();
    let topic = NatsTopicConfig::builder().ack_wait(ACK_WAIT).build();
    let open = || {
        stream
            .topic::<News>()
            .subscriber::<FirstApi, first::Heard>()
            .open(&topic)
    };
    let _topic = open().await.unwrap();
    let kept = context.get_stream(&config.stream).await.unwrap();
    let limits = async || {
        let infos: Vec<_> = kept.consumers().collect().await;
        let [Ok(info)] = infos.as_slice() else {
            panic!("one type has one consumer: {infos:?}");
        };
        info.config.clone()
    };
    let good = limits().await;
    let worse = consumer::pull::Config {
        durable_name: good.durable_name.clone(),
        filter_subject: good.filter_subject.clone(),
        deliver_policy: good.deliver_policy,
        ack_policy: good.ack_policy,
        max_deliver: 1,
        inactive_threshold: Duration::from_secs(3600),
        ..Default::default()
    };
    kept.create_consumer(worse).await.unwrap();
    let changed = limits().await;
    assert_eq!(changed.max_deliver, 1);
    assert_ne!(changed.ack_wait, ACK_WAIT);
    let _topic = open().await.unwrap();
    let mended = limits().await;
    assert_eq!(mended.max_deliver, -1);
    assert_eq!(mended.inactive_threshold, Duration::ZERO);
    assert_eq!(mended.ack_wait, ACK_WAIT);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resending_for_the_whole_duplicate_window_is_refused(#[future(awt)] nats: Option<Server>) {
    const WINDOW: Duration = Duration::from_secs(2);
    let Some(server) = nats else { return };
    let context = jetstream::new(server.connect().await);
    let binding = Tokio::current().unwrap();
    let config = TopicStreamConfig::builder()
        .duplicate_window(WINDOW)
        .build();
    let stream = TopicStream::open(&context, &binding, Postcard, &config)
        .await
        .unwrap();
    let topic = NatsTopicConfig::builder().resend_for(WINDOW).build();
    let opened = stream
        .topic::<News>()
        .subscriber::<FirstApi, first::Heard>()
        .open(&topic)
        .await;
    assert!(opened.is_err(), "items could be stored twice");
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handing_out_goes_on_after_nats_was_away(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let silo = start(server.connect().await, Plan::new(1, &told)).await;
    subscribe(&silo.client, Kind::First, 1, 1).await;
    assert!(publish(&silo.client, 1, 1).await);
    until_heard(&mut heard, &[(Kind::First, 1, 1)]).await;
    server.crash().await;
    server.restart().await;
    let published = eventually(|| publish(&silo.client, 1, 2)).await;
    assert!(published, "nothing could be published any more");
    until_heard(&mut heard, &[(Kind::First, 1, 2)]).await;
    silo.stop().await;
}
