//! Topic subscriptions of a silo without a network, kept in a SQLite file
//! across restarts.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Refusal;
use teatro::runtime::Decodes;
use teatro::system::Delivery;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_postcard::Postcard;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

/// Numbers said on channels keyed by number.
enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "durable.chatter";
    type Key = u32;
    type Item = u32;
}

/// A grain listening to [`Chatter`].
#[teatro::interface(
    name = "durable.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
trait ListenerApi {
    fn listen(stream: u32) -> bool;
    fn unlisten(stream: u32) -> bool;
    #[query]
    fn logged() -> Vec<(u32, u32)>;
    /// An item of [`Chatter`], with the context its listener subscribed with.
    #[callback]
    fn heard(context: u32, item: u32);
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self { context, item }
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u32;
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch)]
struct Listener {
    heard: Vec<(u32, u32)>,
}

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl teatro::Virtual for Listener {}

impl LocalHandle<Listen, Cx<Lone, ListenerApi>> for Listener {
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut Cx<Lone, ListenerApi>,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let context = me.key() * 10;
        let subscribed =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, context)
                .await;
        Ok(subscribed.is_ok())
    }
}

impl LocalHandle<Unlisten, Cx<Lone, ListenerApi>> for Listener {
    async fn handle(
        &mut self,
        Unlisten { stream }: Unlisten,
        cx: &mut Cx<Lone, ListenerApi>,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let unsubscribed =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::unsubscribe(cx, &stream, &me).await;
        Ok(unsubscribed.is_ok())
    }
}

impl<C> LocalHandle<Heard, C> for Listener {
    fn handle(
        &mut self,
        Heard { context, item }: Heard,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.heard.push((context, item));
        ready(Ok(()))
    }
}

impl<C> LocalQuery<Logged, C> for Listener {
    fn query(
        &self,
        Logged {}: Logged,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<(u32, u32)>, NoReply>> {
        ready(Ok(self.heard.clone()))
    }
}

/// A silo with no peers.
struct Lone {
    binding: Tokio,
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
    type Binding = Tokio;
    type Flavor = Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Lone {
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
});
teatro_silo::tasks!(Lone {
    pinned Database,
    virtual Listener,
    pinned teatro_turso::StoreGrain<Listener, Postcard>,
    pinned teatro_turso::StoreGrain<Stream<Chatter>, Postcard>,
    pinned teatro_turso::StoreGrain<Subscribers<Chatter, ListenerApi, Heard>, Postcard>,
});

/// A started silo keeping its grains in the SQLite file at `path`.
async fn lone(path: &str) -> (&'static Lone, Running<Lone>) {
    let database = Database::open(path, &DatabaseConfig::default())
        .await
        .unwrap();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let silo: &'static Lone = Box::leak(Box::new(Lone {
        binding: Tokio::current().unwrap(),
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
            Fanout::<Chatter, Lone, Shared>::default().knowing::<ListenerApi, Heard>(),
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

async fn ask<M>(client: Client<Lone>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send> + Send,
    ListenerApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<ListenerApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscriptions_are_kept_in_the_database_across_restarts() {
    let path = std::env::temp_dir().join(format!("teatro-topics-{}.db", std::process::id()));
    let path = path.to_str().unwrap();
    let (silo, running) = lone(path).await;
    let client = Client::new(silo);
    assert_eq!(ask(client, 1, Listen { stream: 5 }).await, Ok(true));
    assert_eq!(ask(client, 2, Listen { stream: 5 }).await, Ok(true));
    assert_eq!(ask(client, 2, Unlisten { stream: 5 }).await, Ok(true));
    assert!(running.drain(DrainConfig::default()).await.is_clean());

    let (silo, _running) = lone(path).await;
    say(Client::new(silo), 5, 42).await;
    assert!(hears(silo, 1, &[(10, 42)]).await);
    assert_eq!(ask(Client::new(silo), 2, Logged).await, Ok(vec![]));
    for suffix in ["", "-wal", "-shm"] {
        let _removed = std::fs::remove_file(format!("{path}{suffix}"));
    }
}
