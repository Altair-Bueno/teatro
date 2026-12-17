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
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::conformance::KitClaims;
use teatro_silo::conformance::KitClaimsApi;
use teatro_silo::conformance::KitDirectory;
use teatro_silo::conformance::KitLink;
use teatro_silo::conformance::KitPeer;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;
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

/// Numbers said on channels keyed by number.
enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "pool.chatter";
    type Key = u32;
    type Item = u32;
}

type Peers = Silos<KitPeer>;

macro_rules! message {
    ($name:ident $(($field:ty))?, $id:literal, $reply:ty) => {
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        struct $name $(($field))?;

        impl Message for $name {
            const NAME: &'static str = $id;
            type Reply = $reply;
        }

        impl Accepts<$name> for ListenerApi {}

        impl From<$name> for ListenerRequest {
            fn from(msg: $name) -> Self {
                Self::$name(msg)
            }
        }
    };
}

/// What a listener heard: items, with the context it subscribed with, and
/// silos joining or leaving.
type Log = (Vec<(u32, u32)>, Vec<Presence<KitPeer>>);

message!(Listen(u32), "pool.listener.listen", bool);
message!(Unlisten(u32), "pool.listener.unlisten", bool);
message!(Watch, "pool.listener.watch", bool);
message!(Logged, "pool.listener.logged", Log);
message!(Deafen(bool), "pool.listener.deafen", ());
message!(Missed, "pool.listener.missed", u32);

/// An item of [`Chatter`], with the context its listener subscribed with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Heard(u32, u32);

impl Message for Heard {
    const NAME: &'static str = "pool.listener.heard";
    type Reply = ();
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self(context, item)
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u32;
}

impl Accepts<Heard> for ListenerApi {}

impl From<Heard> for ListenerRequest {
    fn from(msg: Heard) -> Self {
        Self::Heard(msg)
    }
}

/// A silo joining or leaving.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Seen(Presence<KitPeer>);

impl Message for Seen {
    const NAME: &'static str = "pool.listener.seen";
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

impl Accepts<Seen> for ListenerApi {}

impl From<Seen> for ListenerRequest {
    fn from(msg: Seen) -> Self {
        Self::Seen(msg)
    }
}

/// A grain listening to [`Chatter`] and to silos joining and leaving.
enum ListenerApi {}

impl GrainInterface for ListenerApi {
    const NAME: &'static str = "pool.listener";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = ListenerRequest;
    type Placement = Anywhere;
}

#[derive(Debug)]
enum ListenerRequest {
    Listen(Listen),
    Unlisten(Unlisten),
    Watch(Watch),
    Logged(Logged),
    Deafen(Deafen),
    Missed(Missed),
    Heard(Heard),
    Seen(Seen),
}

fn decode<M: DeserializeOwned + Into<ListenerRequest>>(
    payload: &[u8],
) -> Result<ListenerRequest, DecodeError<postcard::Error>> {
    Decode::<M>::decode(&Postcard, payload)
        .map(Into::into)
        .map_err(DecodeError::Codec)
}

impl DecodeRequest<Postcard> for ListenerApi {
    fn decode_request(
        _: &Postcard,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<ListenerRequest, DecodeError<postcard::Error>> {
        match message {
            m if m == Fingerprint::message::<Listen>() => decode::<Listen>(payload),
            m if m == Fingerprint::message::<Unlisten>() => decode::<Unlisten>(payload),
            m if m == Fingerprint::message::<Watch>() => decode::<Watch>(payload),
            m if m == Fingerprint::message::<Logged>() => decode::<Logged>(payload),
            m if m == Fingerprint::message::<Deafen>() => decode::<Deafen>(payload),
            m if m == Fingerprint::message::<Missed>() => decode::<Missed>(payload),
            m if m == Fingerprint::message::<Heard>() => decode::<Heard>(payload),
            m if m == Fingerprint::message::<Seen>() => decode::<Seen>(payload),
            _ => Err(DecodeError::UnknownMessage),
        }
    }
}

#[derive(Debug, Default, Clone)]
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

impl<R> Dispatch<Cx<Pool, ListenerApi>, R> for Listener
where
    R: Respond<Listen>
        + Respond<Unlisten>
        + Respond<Watch>
        + Respond<Logged>
        + Respond<Deafen>
        + Respond<Missed>
        + Respond<Heard>
        + Respond<Seen>
        + Send,
{
    fn access(request: &ListenerRequest) -> Access {
        match request {
            ListenerRequest::Logged(_) | ListenerRequest::Missed(_) => Access::Read,
            ListenerRequest::Listen(_)
            | ListenerRequest::Unlisten(_)
            | ListenerRequest::Watch(_)
            | ListenerRequest::Deafen(_)
            | ListenerRequest::Heard(_)
            | ListenerRequest::Seen(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: ListenerRequest,
        cx: &mut Cx<Pool, ListenerApi>,
        responder: &mut R,
    ) -> Result<(), NoReply> {
        let me = cx.id().clone();
        match request {
            ListenerRequest::Listen(Listen(stream)) => {
                let context = me.key() * 10;
                let subscribed = Subscriptions::<Chatter, ListenerApi, Heard>::subscribe(
                    cx, &stream, &me, context,
                )
                .await;
                Respond::<Listen>::respond(responder, subscribed.is_ok());
            }
            ListenerRequest::Unlisten(Unlisten(stream)) => {
                let unsubscribed =
                    Subscriptions::<Chatter, ListenerApi, Heard>::unsubscribe(cx, &stream, &me)
                        .await;
                Respond::<Unlisten>::respond(responder, unsubscribed.is_ok());
            }
            ListenerRequest::Watch(_) => {
                let subscribed =
                    Subscriptions::<Peers, ListenerApi, Seen>::subscribe(cx, &(), &me, ()).await;
                Respond::<Watch>::respond(responder, subscribed.is_ok());
            }
            ListenerRequest::Deafen(Deafen(deaf)) => {
                self.deaf = deaf;
                Respond::<Deafen>::respond(responder, ());
            }
            ListenerRequest::Missed(_) => {
                Respond::<Missed>::respond(responder, self.missed);
            }
            ListenerRequest::Heard(_) if self.deaf => {
                self.missed += 1;
                return Err(NoReply);
            }
            ListenerRequest::Heard(heard) => {
                self.heard.push((heard.0, heard.1));
                Respond::<Heard>::respond(responder, ());
            }
            ListenerRequest::Seen(Seen(presence)) => {
                self.seen.push(presence);
                Respond::<Seen>::respond(responder, ());
            }
            ListenerRequest::Logged(_) => {
                Respond::<Logged>::respond(responder, (self.heard.clone(), self.seen.clone()));
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: ListenerRequest,
        _: &mut Cx<Pool, ListenerApi>,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, ListenerRequest>> + Send {
        ready(match request {
            ListenerRequest::Logged(_) => {
                Respond::<Logged>::respond(responder, (self.heard.clone(), self.seen.clone()));
                Ok(Ok(()))
            }
            ListenerRequest::Missed(_) => {
                Respond::<Missed>::respond(responder, self.missed);
                Ok(Ok(()))
            }
            write @ (ListenerRequest::Listen(_)
            | ListenerRequest::Unlisten(_)
            | ListenerRequest::Watch(_)
            | ListenerRequest::Deafen(_)
            | ListenerRequest::Heard(_)
            | ListenerRequest::Seen(_)) => Err(write),
        })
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
}

type Frames = <StdChannels as Channels>::Sender<Receive<Vec<u8>, KitPeer>>;
type Inbox = <StdChannels as Channels>::Receiver<Receive<Vec<u8>, KitPeer>>;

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
                Fanout::<Chatter, Pool, SendTask>::default().knowing::<ListenerApi, Heard>(),
                shared::host_virtual::<Subscribers<Chatter, ListenerApi, Heard>, _>(boot, config()),
            ),
            Role::Relaying => (
                shared::host_remote(boot, config()),
                Fanout::<Chatter, Pool, SendTask>::default().knowing::<ListenerApi, Heard>(),
                shared::host_remote(boot, config()),
            ),
            Role::Streaming => (
                shared::host_remote(boot, config()),
                Fanout::<Chatter, Pool, SendTask>::default(),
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
    shared: Option<&'static Pool>,
    peers: Vec<(KitPeer, Frames)>,
) -> (&'static Pool, Boot<Pool>) {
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
    let mut exposed = Exposed::new();
    if matches!(role, Role::Whole | Role::Listening) {
        shared::expose::<ListenerApi, Pool>(&mut exposed);
        shared::expose::<SubscribersApi<Chatter, ListenerApi, Heard>, Pool>(&mut exposed);
    }
    if role != Role::Listening {
        shared::expose::<StreamApi<Chatter>, Pool>(&mut exposed);
    }
    shared::expose::<StreamApi<Peers>, Pool>(&mut exposed);
    shared::expose::<SubscribersApi<Peers, ListenerApi, Seen>, Pool>(&mut exposed);
    let joining = Joining {
        me,
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let chatter = ChatterHosts::new(&mut boot, role);
    let network = shared::network(&mut boot, joining, exposed);
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .delivery_attempts(Capacity::from_const(
                usize::try_from(DELIVERY_ATTEMPTS).unwrap(),
            ))
            .delivery_retry_every(Duration::from_millis(100))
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
            Fanout::<Peers, Pool, SendTask>::default().knowing::<ListenerApi, Seen>(),
        ),
        peer_subscribers: shared::host_virtual::<Subscribers<Peers, ListenerApi, Seen>, _>(
            &mut boot,
            config(),
        ),
        peer_subscriber_store,
        claims,
        network: Some(network),
    }));
    (silo, boot)
}

/// Deliver every frame arriving on `frames` to `silo`. Aborting the task cuts
/// the silo off, as when its process exits: links to it refuse frames.
fn read(silo: &'static Pool, mut frames: Inbox) -> JoinHandle<()> {
    tokio::spawn(async move {
        let client = Client::new(silo);
        while let Some(Receive { from, frame }) =
            poll_fn(|cx| StdChannels::poll_recv(&mut frames, cx)).await
        {
            let _refused = client.receive(from, frame).await;
        }
    })
}

/// Two started silos.
fn pool() -> (Client<Pool>, Client<Pool>) {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let (left, left_boot) = member(binding.clone(), LEFT, Role::Whole, None, peers());
    let (right, right_boot) = member(binding, RIGHT, Role::Whole, Some(left), peers());
    let _left_running = left_boot.start(left).unwrap();
    let _right_running = right_boot.start(right).unwrap();
    read(left, left_frames);
    read(right, right_frames);
    (Client::new(left), Client::new(right))
}

async fn ask<M>(client: Client<Pool>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    ListenerApi: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<ListenerApi>::new(key), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

async fn say(client: Client<Pool>, stream: u32, item: u32) {
    let said = client
        .request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
        .await
        .unwrap();
    assert_eq!(said.reply().await, Ok(()));
}

/// Wait until `check` holds, for up to two seconds.
async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) -> bool {
    for _ in 0..400 {
        if check().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

/// What listener `key` heard, sorted: topics do not keep the order of their
/// items.
async fn heard(client: Client<Pool>, key: u32) -> Vec<(u32, u32)> {
    let mut heard = ask(client, key, Logged)
        .await
        .map_or_default(|(heard, _)| heard);
    heard.sort_unstable();
    heard
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_on_every_silo_hear_what_any_silo_publishes() {
    let (left, right) = pool();
    assert_eq!(ask(left, 1, Listen(5)).await, Ok(true));
    assert_eq!(ask(right, 2, Listen(5)).await, Ok(true));
    say(right, 5, 42).await;
    assert!(eventually(|| async { heard(left, 1).await == [(10, 42)] }).await);
    assert!(eventually(|| async { heard(right, 2).await == [(20, 42)] }).await);
    say(left, 5, 43).await;
    assert!(eventually(|| async { heard(right, 2).await == [(20, 42), (20, 43)] }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsubscribed_grains_hear_nothing_more() {
    let (left, right) = pool();
    assert_eq!(ask(left, 1, Listen(6)).await, Ok(true));
    assert_eq!(ask(right, 2, Listen(6)).await, Ok(true));
    say(left, 6, 1).await;
    assert!(eventually(|| async { heard(right, 2).await == [(20, 1)] }).await);
    assert_eq!(ask(right, 2, Unlisten(6)).await, Ok(true));
    say(right, 6, 2).await;
    assert!(eventually(|| async { heard(left, 1).await == [(10, 1), (10, 2)] }).await);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(heard(right, 2).await, [(20, 1)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_hear_silos_join_and_leave() {
    let (left, right) = pool();
    assert_eq!(ask(left, 3, Watch).await, Ok(true));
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
        ask(left, 3, Logged).await.map(|(_, mut seen)| {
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
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];

    let (old, old_boot) = member(binding.clone(), RIGHT, Role::Streaming, None, peers());
    let _old_running = old_boot.start(old).unwrap();
    read(old, right_frames);
    let old_silo = old;
    let old = Client::new(old);
    say(old, 7, 1).await;

    let (new, new_boot) = member(binding, LEFT, Role::Listening, Some(old_silo), peers());
    let _new_running = new_boot.start(new).unwrap();
    read(new, left_frames);
    let new = Client::new(new);
    assert!(eventually(|| async { ask(new, 1, Listen(7)).await == Ok(true) }).await);

    say(old, 7, 2).await;
    assert!(eventually(|| async { heard(new, 1).await == [(10, 2)] }).await);
    say(new, 7, 3).await;
    assert!(eventually(|| async { heard(new, 1).await == [(10, 2), (10, 3)] }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_their_subscriber_fails_are_delivered_again() {
    let (left, right) = pool();
    assert_eq!(ask(left, 1, Listen(8)).await, Ok(true));
    assert_eq!(ask(right, 2, Listen(8)).await, Ok(true));
    assert_eq!(ask(left, 1, Deafen(true)).await, Ok(()));
    say(right, 8, 42).await;
    assert!(
        eventually(|| async { ask(left, 1, Missed).await.is_ok_and(|missed| missed > 0) }).await
    );
    assert_eq!(ask(left, 1, Deafen(false)).await, Ok(()));
    assert!(
        eventually(|| async { heard(left, 1).await == [(10, 42)] }).await,
        "the item the listener failed was lost"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(heard(left, 1).await, [(10, 42)]);
    assert_eq!(heard(right, 2).await, [(20, 42)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_their_subscriber_always_fails_are_dropped_in_the_end() {
    let (left, _right) = pool();
    assert_eq!(ask(left, 1, Listen(10)).await, Ok(true));
    assert_eq!(ask(left, 1, Deafen(true)).await, Ok(()));
    say(left, 10, 42).await;
    let missed = || async { ask(left, 1, Missed).await };
    assert!(eventually(|| async { missed().await == Ok(DELIVERY_ATTEMPTS) }).await);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(missed().await, Ok(DELIVERY_ATTEMPTS));
}

/// The only silo with listeners drains and exits, an item is published, and
/// another silo takes the listeners over, as when silos restart one at a time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_published_while_no_silo_runs_their_subscribers_arrive_later() {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_third, third_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || {
        vec![
            (LEFT, to_left.clone()),
            (RIGHT, to_right.clone()),
            (THIRD, to_third.clone()),
        ]
    };
    let (left, left_boot) = member(binding.clone(), LEFT, Role::Relaying, None, peers());
    let (right, right_boot) = member(binding.clone(), RIGHT, Role::Listening, Some(left), peers());
    let _left_running = left_boot.start(left).unwrap();
    let right_running = right_boot.start(right).unwrap();
    read(left, left_frames);
    let right_reading = read(right, right_frames);
    let shared = left;
    let (left, right) = (Client::new(left), Client::new(right));
    assert!(eventually(|| async { ask(right, 1, Listen(9)).await == Ok(true) }).await);
    say(left, 9, 1).await;
    assert!(eventually(|| async { heard(right, 1).await == [(10, 1)] }).await);

    right_running.drain().await;
    right_reading.abort();
    assert!(right_reading.await.is_err());
    say(left, 9, 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (third, third_boot) = member(binding, THIRD, Role::Listening, Some(shared), peers());
    let _third_running = third_boot.start(third).unwrap();
    read(third, third_frames);
    let third = Client::new(third);
    assert!(eventually(|| async { heard(third, 1).await.contains(&(10, 1)) }).await);
    let mut arrived = false;
    for _ in 0..4 {
        arrived =
            arrived || eventually(|| async { heard(third, 1).await.contains(&(10, 2)) }).await;
    }
    assert!(arrived, "the item published meanwhile was lost");
}
