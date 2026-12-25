//! A stored grain and a topic with a subscriber, hosted through the
//! bundles with a NATS store as their source.

use core::future::Future;
use core::future::ready;

use async_nats::jetstream;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::system::Delivery;
use teatro::system::Load;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_fixtures::eventually;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_nats::store::StoreGrain;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::TopicConfig;
use teatro_silo::TopicHosts;
use teatro_silo::shared;
use teatro_tokio::Tokio;

use crate::server::Server;
use crate::server::nats;

enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "nats.bundles.chatter";
    type Key = u32;
    type Item = u32;
}

#[teatro::interface(
    name = "nats.bundles.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
trait ListenerApi {
    fn listen(stream: u32) -> bool;
    #[query]
    fn logged() -> Vec<(u32, u32)>;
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

type ListenerCx = teatro_silo::Cx<Node, ListenerApi>;

impl LocalHandle<Listen, ListenerCx> for Listener {
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut ListenerCx,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let context = me.key() * 10;
        let heard =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, context)
                .await;
        Ok(heard.is_ok())
    }
}

impl LocalHandle<Heard, ListenerCx> for Listener {
    fn handle(
        &mut self,
        heard: Heard,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.heard.push((heard.context, heard.item));
        ready(Ok(()))
    }
}

impl LocalQuery<Logged, ListenerCx> for Listener {
    fn query(
        &self,
        _: Logged,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<Vec<(u32, u32)>, NoReply>> {
        ready(Ok(self.heard.clone()))
    }
}

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<teatro_silo::SendTask>, Self>,
    listeners: Stored<Listener, Self>,
    chatter: TopicHosts<Chatter, Self>,
    listening: Stored<Subscribers<Chatter, ListenerApi, Heard>, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<teatro_silo::SendTask> => spawner,
    stored ListenerApi = Listener => listeners,
    topic Chatter => chatter,
    stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
});
teatro_silo::tasks!(Node {
    virtual Listener,
    pinned StoreGrain<Listener, Postcard>,
    pinned StoreGrain<Stream<Chatter>, Postcard>,
    pinned StoreGrain<Subscribers<Chatter, ListenerApi, Heard>, Postcard>,
});

fn node(store: &NatsStore<Postcard>) -> &'static Node {
    let mut boot = Boot::new();
    let stored = StoredConfig::default;
    let (chatter, listening) = shared::topic(&mut boot, TopicConfig::default(), store)
        .subscriber::<ListenerApi, Heard>(stored())
        .finish();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        listeners: shared::host_stored(&mut boot, stored(), store),
        chatter,
        listening,
    }));
    assert!(boot.start(node).is_ok(), "the binding refused a grain");
    node
}

async fn open(server: &Server) -> NatsStore<Postcard> {
    let jetstream = jetstream::new(server.connect().await);
    NatsStore::open(
        &jetstream,
        &Tokio::current().unwrap(),
        Postcard,
        &StoreConfig::default(),
    )
    .await
    .unwrap()
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bundled_grains_save_to_nats_and_load_from_it(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let first = node(&open(&server).await);
    let client = Client::new(first);
    let listen = client
        .request(&GrainId::<ListenerApi>::new(1), Listen { stream: 5 })
        .await
        .unwrap();
    assert_eq!(listen.reply().await, Ok(true));
    let said = client
        .request(&GrainId::<TopicApi<Chatter>>::new(5), Publish(42))
        .await
        .unwrap();
    assert_eq!(said.reply().await, Ok(()));
    let logged = || async {
        let asked = client
            .request(&GrainId::<ListenerApi>::new(1), Logged)
            .await
            .unwrap();
        asked.reply().await == Ok(vec![(10, 42)])
    };
    assert!(eventually(logged).await, "the item never arrived");
    let stored = || async {
        let key = GrainId::<StoreApi<Listener>>::new(GrainId::new(1));
        let loaded = client.request(&key, Load::<Listener>::new()).await.unwrap();
        let loaded = loaded.reply().await.unwrap();
        loaded.map(|(listener, _tag)| listener.heard) == Some(vec![(10, 42)])
    };
    assert!(eventually(stored).await, "the grain was never stored");

    let second = node(&open(&server).await);
    let asked = Client::new(second)
        .request(&GrainId::<ListenerApi>::new(1), Logged)
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(vec![(10, 42)]));
}
