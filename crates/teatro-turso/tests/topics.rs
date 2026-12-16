//! Topic subscriptions of a silo without a network, kept in a SQLite file
//! across restarts.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use futures_executor::ThreadPool;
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
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Respond;
use teatro::system::Delivery;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Publisher;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_std::Threads;
use teatro_std::block_on;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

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
    const NAMESPACE: &'static str = "durable.chatter";
    type Key = u32;
    type Item = u32;
}

macro_rules! message {
    ($name:ident $(($field:ty))?, $id:literal, $reply:ty) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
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

message!(Listen(u32), "durable.listener.listen", bool);
message!(Unlisten(u32), "durable.listener.unlisten", bool);
message!(Logged, "durable.listener.logged", Vec<(u32, u32)>);

/// An item of [`Chatter`], with the context its listener subscribed with.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Heard(u32, u32);

impl Message for Heard {
    const NAME: &'static str = "durable.listener.heard";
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

/// A grain listening to [`Chatter`].
enum ListenerApi {}

impl GrainInterface for ListenerApi {
    const NAME: &'static str = "durable.listener";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = ListenerRequest;
    type Placement = Anywhere;
}

#[derive(Debug)]
enum ListenerRequest {
    Listen(Listen),
    Unlisten(Unlisten),
    Logged(Logged),
    Heard(Heard),
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Listener {
    heard: Vec<(u32, u32)>,
}

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl teatro::Virtual for Listener {}

impl<R> Dispatch<Cx<Lone, ListenerApi>, R> for Listener
where
    R: Respond<Listen> + Respond<Unlisten> + Respond<Logged> + Respond<Heard> + Send,
{
    fn access(request: &ListenerRequest) -> Access {
        match request {
            ListenerRequest::Logged(_) => Access::Read,
            ListenerRequest::Listen(_)
            | ListenerRequest::Unlisten(_)
            | ListenerRequest::Heard(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: ListenerRequest,
        cx: &mut Cx<Lone, ListenerApi>,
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
            ListenerRequest::Heard(heard) => {
                self.heard.push((heard.0, heard.1));
                Respond::<Heard>::respond(responder, ());
            }
            ListenerRequest::Logged(_) => {
                Respond::<Logged>::respond(responder, self.heard.clone());
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: ListenerRequest,
        _: &mut Cx<Lone, ListenerApi>,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, ListenerRequest>> + Send {
        ready(match request {
            ListenerRequest::Logged(_) => {
                Respond::<Logged>::respond(responder, self.heard.clone());
                Ok(Ok(()))
            }
            write @ (ListenerRequest::Listen(_)
            | ListenerRequest::Unlisten(_)
            | ListenerRequest::Heard(_)) => Err(write),
        })
    }
}

/// A silo with no peers.
struct Lone {
    binding: Threads,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    databases: Host<DatabaseApi, Self>,
    listeners: Host<ListenerApi, Self>,
    listener_store: Host<StoreApi<Listener>, Self>,
    chatter: Host<TopicApi<Chatter>, Self>,
    chatter_streams: Host<StreamApi<Chatter>, Self>,
    chatter_store: Host<StoreApi<Stream<Chatter>>, Self>,
    chatter_fanout: Host<FanoutApi<Chatter>, Self>,
    chatter_subscribers: Host<SubscribersApi<Chatter, ListenerApi, Heard>, Self>,
    chatter_subscriber_store: Host<StoreApi<Subscribers<Chatter, ListenerApi, Heard>>, Self>,
}

impl Silo for Lone {
    type Binding = Threads;
    type Config = SiloConfig;
    type Cluster = Standalone;

    fn binding(&self) -> &Threads {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

macro_rules! routes {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl Route<$interface> for Lone {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes! {
    SpawnApi<SendTask> => spawner,
    DatabaseApi => databases,
    ListenerApi => listeners,
    StoreApi<Listener> => listener_store,
    TopicApi<Chatter> => chatter,
    StreamApi<Chatter> => chatter_streams,
    StoreApi<Stream<Chatter>> => chatter_store,
    FanoutApi<Chatter> => chatter_fanout,
    SubscribersApi<Chatter, ListenerApi, Heard> => chatter_subscribers,
    StoreApi<Subscribers<Chatter, ListenerApi, Heard>> => chatter_subscriber_store,
}

/// A started silo keeping its grains in the SQLite file at `path`.
async fn lone(path: &str) -> (&'static Lone, Running<Lone>) {
    let database = Database::open(path, &DatabaseConfig::default())
        .await
        .unwrap();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let silo: &'static Lone = Box::leak(Box::new(Lone {
        binding: Threads::new(ThreadPool::new().unwrap()),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        databases: shared::pin_all(&mut boot, config(), database),
        listeners: shared::host_virtual::<Listener, _>(&mut boot, config()),
        listener_store: shared::pin_all(&mut boot, config(), store.grain()),
        chatter: shared::pin_all(&mut boot, config(), Publisher::<Chatter>::default()),
        chatter_streams: shared::host_virtual::<Stream<Chatter>, _>(&mut boot, config()),
        chatter_store: shared::pin_all(&mut boot, config(), store.grain()),
        chatter_fanout: shared::pin_all(
            &mut boot,
            config(),
            Fanout::<Chatter, Lone, SendTask>::default().knowing::<ListenerApi, Heard>(),
        ),
        chatter_subscribers: shared::host_virtual::<Subscribers<Chatter, ListenerApi, Heard>, _>(
            &mut boot,
            config(),
        ),
        chatter_subscriber_store: shared::pin_all(&mut boot, config(), store.grain()),
    }));
    let running = boot.start(silo).unwrap();
    (silo, running)
}

async fn ask<M>(client: Client<Lone>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send> + Send,
    ListenerApi: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<ListenerApi>::new(key), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

async fn say(client: Client<Lone>, stream: u32, item: u32) {
    let said = client
        .request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
        .await
        .unwrap();
    assert_eq!(said.reply().await, Ok(()));
}

/// Wait until listener `key` heard `expected`, for up to two seconds.
async fn hears(silo: &'static Lone, key: u32, expected: &[(u32, u32)]) -> bool {
    for _ in 0..400 {
        if ask(Client::new(silo), key, Logged).await.as_deref() == Ok(expected) {
            return true;
        }
        silo.binding().sleep(Duration::from_millis(5)).await;
    }
    false
}

#[test]
fn subscriptions_are_kept_in_the_database_across_restarts() {
    let path = std::env::temp_dir().join(format!("teatro-topics-{}.db", std::process::id()));
    let path = path.to_str().unwrap();
    block_on(async {
        let (silo, running) = lone(path).await;
        let client = Client::new(silo);
        assert_eq!(ask(client, 1, Listen(5)).await, Ok(true));
        assert_eq!(ask(client, 2, Listen(5)).await, Ok(true));
        assert_eq!(ask(client, 2, Unlisten(5)).await, Ok(true));
        running.drain().await;

        let (silo, _running) = lone(path).await;
        say(Client::new(silo), 5, 42).await;
        assert!(hears(silo, 1, &[(10, 42)]).await);
        assert_eq!(ask(Client::new(silo), 2, Logged).await, Ok(vec![]));
    });
    for suffix in ["", "-wal", "-shm"] {
        let _removed = std::fs::remove_file(format!("{path}{suffix}"));
    }
}
