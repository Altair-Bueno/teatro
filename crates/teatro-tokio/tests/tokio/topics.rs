//! Two silos on a multi-thread runtime publishing and subscribing through
//! the cluster's own topic backend, with frames encoded by postcard.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Refusal;
use teatro::runtime::Decodes;
use teatro::system::Delivery;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Receive;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitFrames;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::KitReceipt;
use teatro_fixtures::eventually;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::task::JoinHandle;

/// Numbers said on channels keyed by number.
enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "pool.chatter";
    type Key = u32;
    type Item = u32;
}

type Peers = Silos<KitPeer>;

/// What a listener heard: items, with the context it subscribed with, and
/// silos joining or leaving.
type Log = (Vec<(u32, u32)>, Vec<Presence<KitPeer>>);

/// A grain listening to [`Chatter`] and to silos joining and leaving.
#[teatro::interface(
    name = "pool.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait ListenerApi {
    fn listen(stream: u32) -> bool;
    fn unlisten(stream: u32) -> bool;
    fn watch() -> bool;
    #[query]
    fn logged() -> Log;
    fn deafen(deaf: bool);
    #[query]
    fn missed() -> u32;
    /// An item of [`Chatter`], with the context its listener subscribed with.
    #[callback]
    fn heard(context: u32, item: u32);
    /// A silo joining or leaving.
    #[callback]
    fn seen(presence: Presence<KitPeer>);
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self { context, item }
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u32;
}

impl From<((), Presence<KitPeer>)> for Seen {
    fn from(((), presence): ((), Presence<KitPeer>)) -> Self {
        Self { presence }
    }
}

impl Delivery<Peers> for Seen {
    type Context = ();
}

#[derive(Debug, Default, Clone, Dispatch)]
struct Listener {
    heard: Vec<(u32, u32)>,
    seen: Vec<Presence<KitPeer>>,
    /// Whether it fails every item of [`Chatter`].
    deaf: bool,
    /// How many items it failed.
    missed: u32,
}

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl teatro::Virtual for Listener {}

type ListenerCx = Cx<Pool, ListenerApi>;

impl Handle<Listen, ListenerCx> for Listener {
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut ListenerCx,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let context = me.key() * 10;
        let subscribed =
            Subscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, context)
                .await;
        Ok(subscribed.is_ok())
    }
}

impl Handle<Unlisten, ListenerCx> for Listener {
    async fn handle(
        &mut self,
        Unlisten { stream }: Unlisten,
        cx: &mut ListenerCx,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let unsubscribed =
            Subscriptions::<Chatter, ListenerApi, Heard>::unsubscribe(cx, &stream, &me).await;
        Ok(unsubscribed.is_ok())
    }
}

impl Handle<Watch, ListenerCx> for Listener {
    async fn handle(&mut self, _: Watch, cx: &mut ListenerCx) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let subscribed =
            Subscriptions::<Peers, ListenerApi, Seen>::subscribe(cx, &(), &me, ()).await;
        Ok(subscribed.is_ok())
    }
}

impl Handle<Deafen, ListenerCx> for Listener {
    fn handle(
        &mut self,
        Deafen { deaf }: Deafen,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.deaf = deaf;
        ready(Ok(()))
    }
}

impl Handle<Heard, ListenerCx> for Listener {
    fn handle(
        &mut self,
        heard: Heard,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        ready(if self.deaf {
            self.missed += 1;
            Err(NoReply)
        } else {
            self.heard.push((heard.context, heard.item));
            Ok(())
        })
    }
}

impl Handle<Seen, ListenerCx> for Listener {
    fn handle(
        &mut self,
        Seen { presence }: Seen,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.seen.push(presence);
        ready(Ok(()))
    }
}

impl Query<Logged, ListenerCx> for Listener {
    fn query(&self, _: Logged, _: &mut ListenerCx) -> impl Future<Output = Result<Log, NoReply>> {
        ready(Ok((self.heard.clone(), self.seen.clone())))
    }
}

impl Query<Missed, ListenerCx> for Listener {
    fn query(&self, _: Missed, _: &mut ListenerCx) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.missed))
    }
}

const LEFT: KitPeer = 1;
const RIGHT: KitPeer = 2;
const THIRD: KitPeer = 3;

/// How many times the silos offer an item to each listener.
const DELIVERY_ATTEMPTS: u32 = 5;

/// What the pool's silos carry across links.
enum PoolCluster {}

impl Cluster for PoolCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

/// A silo of the pool.
struct Pool {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    listeners: Host<ListenerApi, Self>,
    listener_store: Host<StoreApi<Listener>, Self>,
    chatter: Host<TopicApi<Chatter>, Self>,
    chatter_streams: Host<StreamApi<Chatter>, Self>,
    chatter_store: Host<StoreApi<Stream<Chatter>>, Self>,
    chatter_fanout: Host<FanoutApi<Chatter>, Self>,
    chatter_subscribers: Host<SubscribersApi<Chatter, ListenerApi, Heard>, Self>,
    chatter_subscriber_store: Host<StoreApi<Subscribers<Chatter, ListenerApi, Heard>>, Self>,
    peers: Host<TopicApi<Peers>, Self>,
    peer_streams: Host<StreamApi<Peers>, Self>,
    peer_store: Host<StoreApi<Stream<Peers>>, Self>,
    peer_fanout: Host<FanoutApi<Peers>, Self>,
    peer_subscribers: Host<SubscribersApi<Peers, ListenerApi, Seen>, Self>,
    peer_subscriber_store: Host<StoreApi<Subscribers<Peers, ListenerApi, Seen>>, Self>,
    claims: Host<KitClaimsApi, Self>,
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
    ListenerApi => listeners,
    StoreApi<Listener> => listener_store,
    TopicApi<Chatter> => chatter,
    StreamApi<Chatter> => chatter_streams,
    StoreApi<Stream<Chatter>> => chatter_store,
    FanoutApi<Chatter> => chatter_fanout,
    SubscribersApi<Chatter, ListenerApi, Heard> => chatter_subscribers,
    StoreApi<Subscribers<Chatter, ListenerApi, Heard>> => chatter_subscriber_store,
    TopicApi<Peers> => peers,
    StreamApi<Peers> => peer_streams,
    StoreApi<Stream<Peers>> => peer_store,
    FanoutApi<Peers> => peer_fanout,
    SubscribersApi<Peers, ListenerApi, Seen> => peer_subscribers,
    StoreApi<Subscribers<Peers, ListenerApi, Seen>> => peer_subscriber_store,
    KitClaimsApi => claims,
});
teatro_silo::tasks!(Pool {
    virtual Listener,
    pinned KitClaims,
    pinned KitLink<Tokio>,
    pinned KitDirectory,
});

type Frames = KitFrames<Tokio>;
type Inbox = <TokioChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, KitReceipt<Tokio>)>;

/// A host of pinned grains `shared` already started, or new ones.
fn share<I: GrainInterface>(
    shared: Option<&Host<I, Pool>>,
    own: impl FnOnce() -> Host<I, Pool>,
) -> Host<I, Pool> {
    shared.and_then(Host::share).unwrap_or_else(own)
}

/// What a silo of the pool does for [`Chatter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// It runs streams and listeners.
    Whole,
    /// It runs listeners and their subscriptions, and no stream.
    Listening,
    /// It runs streams and knows listeners, but leaves them and their
    /// subscriptions to other silos.
    Relaying,
    /// It runs streams, and was built before anything listened to them: it
    /// neither hosts listeners nor knows that type of subscriber.
    Streaming,
}

/// The hosts of a silo's listeners and [`Chatter`] grains that depend on its
/// role.
struct ChatterHosts {
    listeners: Host<ListenerApi, Pool>,
    streams: Host<StreamApi<Chatter>, Pool>,
    fanout: Host<FanoutApi<Chatter>, Pool>,
    subscribers: Host<SubscribersApi<Chatter, ListenerApi, Heard>, Pool>,
}

impl ChatterHosts {
    fn new(boot: &mut Boot<Pool>, role: Role) -> Self {
        let config = HostConfig::default;
        let (listeners, fanout, subscribers) = match role {
            Role::Whole | Role::Listening => (
                shared::host_virtual::<Listener, _>(boot, config()),
                Fanout::<Chatter, Pool, Shared>::default().knowing::<ListenerApi, Heard>(),
                shared::host_virtual::<Subscribers<Chatter, ListenerApi, Heard>, _>(boot, config()),
            ),
            Role::Relaying => (
                shared::host_remote(boot, config()),
                Fanout::<Chatter, Pool, Shared>::default().knowing::<ListenerApi, Heard>(),
                shared::host_remote(boot, config()),
            ),
            Role::Streaming => (
                shared::host_remote(boot, config()),
                Fanout::<Chatter, Pool, Shared>::default(),
                shared::host_remote(boot, config()),
            ),
        };
        let streams = match role {
            Role::Whole | Role::Relaying | Role::Streaming => {
                shared::host_virtual::<Stream<Chatter>, _>(boot, config())
            }
            Role::Listening => shared::host_remote(boot, config()),
        };
        Self {
            listeners,
            streams,
            fanout: shared::pin_all(boot, config(), fanout),
            subscribers,
        }
    }
}

/// A silo of the pool, not yet started, sharing the stores and directory
/// backend of `shared` when given.
fn member(
    binding: Tokio,
    me: KitPeer,
    role: Role,
    shared: Option<&Pool>,
    peers: Vec<(KitPeer, Frames)>,
) -> (Pool, Boot<Pool>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let listener_store = share(shared.map(|other| &other.listener_store), || {
        shared::pin_all(&mut boot, config(), MemoryStore::<Listener>::default())
    });
    let chatter_store = share(shared.map(|other| &other.chatter_store), || {
        shared::pin_all(
            &mut boot,
            config(),
            MemoryStore::<Stream<Chatter>>::default(),
        )
    });
    let chatter_subscriber_store =
        share(shared.map(|other| &other.chatter_subscriber_store), || {
            shared::pin_all(
                &mut boot,
                config(),
                MemoryStore::<Subscribers<Chatter, ListenerApi, Heard>>::default(),
            )
        });
    let peer_store = share(shared.map(|other| &other.peer_store), || {
        shared::pin_all(&mut boot, config(), MemoryStore::<Stream<Peers>>::default())
    });
    let peer_subscriber_store = share(shared.map(|other| &other.peer_subscriber_store), || {
        shared::pin_all(
            &mut boot,
            config(),
            MemoryStore::<Subscribers<Peers, ListenerApi, Seen>>::default(),
        )
    });
    let claims = share(shared.map(|other| &other.claims), || {
        shared::pin_all(&mut boot, config(), KitClaims::default())
    });
    let links = shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, config(), KitDirectory::new(me));
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let chatter = ChatterHosts::new(&mut boot, role);
    let network = shared::network(&mut boot, joining);
    let silo = Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .delivery_attempts(Capacity::from_const(
                usize::try_from(DELIVERY_ATTEMPTS).unwrap(),
            ))
            .delivery_retry_every(Duration::from_millis(100))
            .delivery_retry_max(Duration::from_millis(100))
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        listeners: chatter.listeners,
        listener_store,
        chatter: shared::pin_all(&mut boot, config(), Publisher::<Chatter>::default()),
        chatter_streams: chatter.streams,
        chatter_store,
        chatter_fanout: chatter.fanout,
        chatter_subscribers: chatter.subscribers,
        chatter_subscriber_store,
        peers: shared::pin_all(&mut boot, config(), Publisher::<Peers>::default()),
        peer_streams: shared::host_virtual::<Stream<Peers>, _>(&mut boot, config()),
        peer_store,
        peer_fanout: shared::pin_all(
            &mut boot,
            config(),
            Fanout::<Peers, Pool, Shared>::default().knowing::<ListenerApi, Seen>(),
        ),
        peer_subscribers: shared::host_virtual::<Subscribers<Peers, ListenerApi, Seen>, _>(
            &mut boot,
            config(),
        ),
        peer_subscriber_store,
        claims,
        network: Some(network),
    };
    (silo, boot)
}

/// Deliver every frame arriving on `frames` to `silo`. Aborting the task cuts
/// the silo off, as when its process exits: links to it refuse frames.
fn read(silo: &SiloHandle<Pool>, mut frames: Inbox) -> JoinHandle<()> {
    let silo = silo.clone();
    tokio::spawn(async move {
        while let Some((Receive { from, frame }, receipt)) =
            poll_fn(|cx| TokioChannels::poll_recv(&mut frames, cx)).await
        {
            let client = Client::new(&silo);
            tokio::spawn(async move {
                let taken = client.receive(from, frame).await;
                let _sender_gone = TokioChannels::try_send(&receipt, taken.map(|()| None));
            });
        }
    })
}

/// Two started silos.
fn pool() -> (Client<Pool>, Client<Pool>) {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let (left, left_boot) = member(binding.clone(), LEFT, Role::Whole, None, peers());
    let (right, right_boot) = member(binding, RIGHT, Role::Whole, Some(&left), peers());
    let left = left_boot.start(left).unwrap();
    let right = right_boot.start(right).unwrap();
    read(&left.handle(), left_frames);
    read(&right.handle(), right_frames);
    (left.client(), right.client())
}

async fn ask<M>(client: &Client<Pool>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    ListenerApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<ListenerApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

async fn say(client: &Client<Pool>, stream: u32, item: u32) {
    let said = client
        .request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
        .await
        .unwrap();
    assert_eq!(said.reply().await, Ok(()));
}

/// What listener `key` heard, sorted: topics do not keep the order of their
/// items.
async fn heard(client: &Client<Pool>, key: u32) -> Vec<(u32, u32)> {
    let mut heard = ask(client, key, Logged)
        .await
        .map_or_default(|(heard, _)| heard);
    heard.sort_unstable();
    heard
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_on_every_silo_hear_what_any_silo_publishes() {
    let (left, right) = pool();
    assert_eq!(ask(&left, 1, Listen { stream: 5 }).await, Ok(true));
    assert_eq!(ask(&right, 2, Listen { stream: 5 }).await, Ok(true));
    say(&right, 5, 42).await;
    assert!(eventually(|| async { heard(&left, 1).await == [(10, 42)] }).await);
    assert!(eventually(|| async { heard(&right, 2).await == [(20, 42)] }).await);
    say(&left, 5, 43).await;
    assert!(eventually(|| async { heard(&right, 2).await == [(20, 42), (20, 43)] }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsubscribed_grains_hear_nothing_more() {
    let (left, right) = pool();
    assert_eq!(ask(&left, 1, Listen { stream: 6 }).await, Ok(true));
    assert_eq!(ask(&right, 2, Listen { stream: 6 }).await, Ok(true));
    say(&left, 6, 1).await;
    assert!(eventually(|| async { heard(&right, 2).await == [(20, 1)] }).await);
    assert_eq!(ask(&right, 2, Unlisten { stream: 6 }).await, Ok(true));
    say(&right, 6, 2).await;
    assert!(eventually(|| async { heard(&left, 1).await == [(10, 1), (10, 2)] }).await);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(heard(&right, 2).await, [(20, 1)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_hear_silos_join_and_leave() {
    let (left, right) = pool();
    assert_eq!(ask(&left, 3, Watch).await, Ok(true));
    let changes = [
        Presence::Joined {
            silo: RIGHT,
            revision: 1,
        },
        Presence::Left {
            silo: RIGHT,
            revision: 2,
        },
    ];
    for presence in changes {
        let published = right
            .request(&GrainId::<TopicApi<Peers>>::new(()), Publish(presence))
            .await
            .unwrap();
        assert_eq!(published.reply().await, Ok(()));
    }
    let seen = || async {
        ask(&left, 3, Logged).await.map(|(_, mut seen)| {
            seen.sort_by_key(Presence::revision);
            seen
        })
    };
    assert!(eventually(|| async { seen().await == Ok(changes.to_vec()) }).await);
}

/// Streams live on a silo that never heard of listeners, and that was already
/// publishing when the first silo with listeners joined, as while a cluster is
/// upgraded one silo at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_pass_items_on_to_types_of_subscriber_they_do_not_know() {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];

    let (old, old_boot) = member(binding.clone(), RIGHT, Role::Streaming, None, peers());
    let old_silo = old_boot.start(old).unwrap().handle();
    read(&old_silo, right_frames);
    let old = &Client::new(&old_silo);
    say(old, 7, 1).await;

    let (new, new_boot) = member(binding, LEFT, Role::Listening, Some(&old_silo), peers());
    let new_running = new_boot.start(new).unwrap();
    read(&new_running.handle(), left_frames);
    let new = &new_running.client();
    assert!(eventually(|| async { ask(new, 1, Listen { stream: 7 }).await == Ok(true) }).await);

    say(old, 7, 2).await;
    assert!(eventually(|| async { heard(new, 1).await == [(10, 2)] }).await);
    say(new, 7, 3).await;
    assert!(eventually(|| async { heard(new, 1).await == [(10, 2), (10, 3)] }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_their_subscriber_fails_are_delivered_again() {
    let (left, right) = pool();
    assert_eq!(ask(&left, 1, Listen { stream: 8 }).await, Ok(true));
    assert_eq!(ask(&right, 2, Listen { stream: 8 }).await, Ok(true));
    assert_eq!(ask(&left, 1, Deafen { deaf: true }).await, Ok(()));
    say(&right, 8, 42).await;
    assert!(
        eventually(|| async { ask(&left, 1, Missed).await.is_ok_and(|missed| missed > 0) }).await
    );
    assert_eq!(ask(&left, 1, Deafen { deaf: false }).await, Ok(()));
    assert!(
        eventually(|| async { heard(&left, 1).await == [(10, 42)] }).await,
        "the item the listener failed was lost"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(heard(&left, 1).await, [(10, 42)]);
    assert_eq!(heard(&right, 2).await, [(20, 42)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_their_subscriber_always_fails_are_dropped_in_the_end() {
    let (left, _right) = pool();
    assert_eq!(ask(&left, 1, Listen { stream: 10 }).await, Ok(true));
    assert_eq!(ask(&left, 1, Deafen { deaf: true }).await, Ok(()));
    say(&left, 10, 42).await;
    let missed = || async { ask(&left, 1, Missed).await };
    assert!(eventually(|| async { missed().await == Ok(DELIVERY_ATTEMPTS) }).await);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(missed().await, Ok(DELIVERY_ATTEMPTS));
}

/// The only silo with listeners drains and exits, an item is published, and
/// another silo takes the listeners over, as when silos restart one at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_published_while_no_silo_runs_their_subscribers_arrive_later() {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_third, third_frames) = TokioChannels::channel(Capacity::Unbounded);
    let peers = || {
        vec![
            (LEFT, to_left.clone()),
            (RIGHT, to_right.clone()),
            (THIRD, to_third.clone()),
        ]
    };
    let (left, left_boot) = member(binding.clone(), LEFT, Role::Relaying, None, peers());
    let (right, right_boot) = member(
        binding.clone(),
        RIGHT,
        Role::Listening,
        Some(&left),
        peers(),
    );
    let shared = left_boot.start(left).unwrap().handle();
    let right_running = right_boot.start(right).unwrap();
    read(&shared, left_frames);
    let right_reading = read(&right_running.handle(), right_frames);
    let (left, right) = (&Client::new(&shared), &right_running.client());
    assert!(eventually(|| async { ask(right, 1, Listen { stream: 9 }).await == Ok(true) }).await);
    say(left, 9, 1).await;
    assert!(eventually(|| async { heard(right, 1).await == [(10, 1)] }).await);

    assert!(right_running.drain(DrainConfig::default()).await.is_clean());
    right_reading.abort();
    assert!(right_reading.await.is_err());
    say(left, 9, 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (third, third_boot) = member(binding, THIRD, Role::Listening, Some(&shared), peers());
    let third_running = third_boot.start(third).unwrap();
    read(&third_running.handle(), third_frames);
    let third = &third_running.client();
    assert!(eventually(|| async { heard(third, 1).await.contains(&(10, 1)) }).await);
    let mut arrived = false;
    for _ in 0..4 {
        arrived =
            arrived || eventually(|| async { heard(third, 1).await.contains(&(10, 2)) }).await;
    }
    assert!(arrived, "the item published meanwhile was lost");
}
