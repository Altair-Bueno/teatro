//! A silo without a network on a multi-thread runtime, publishing and
//! subscribing through the cluster's own topic backend, typed.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::runtime::Decodes;
use teatro::system::Delivery;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_fixtures::Patience;
use teatro_fixtures::eventually;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Publisher;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;

/// Numbers said on channels keyed by number.
enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "lone.chatter";
    type Key = u32;
    type Item = u32;
}

/// A grain listening to [`Chatter`].
#[teatro::interface(
    name = "lone.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
trait ListenerApi {
    fn listen(stream: u32) -> bool;
    fn unlisten(stream: u32) -> bool;
    /// Keep every later item for `duration` before taking the next turn.
    fn stall(duration: Duration);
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

#[derive(Debug, Default, Clone, Dispatch)]
struct Listener {
    heard: Vec<(u32, u32)>,
    /// How long it holds each item before it is done with it.
    stalling: Duration,
}

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl teatro::Virtual for Listener {}

type ListenerCx = Cx<Lone, ListenerApi>;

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

impl Handle<Stall, ListenerCx> for Listener {
    fn handle(
        &mut self,
        Stall { duration }: Stall,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.stalling = duration;
        ready(Ok(()))
    }
}

impl Handle<Heard, ListenerCx> for Listener {
    async fn handle(&mut self, heard: Heard, _: &mut ListenerCx) -> Result<(), NoReply> {
        tokio::time::sleep(self.stalling).await;
        self.heard.push((heard.context, heard.item));
        Ok(())
    }
}

impl Query<Logged, ListenerCx> for Listener {
    fn query(
        &self,
        _: Logged,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<Vec<(u32, u32)>, NoReply>> + Send {
        ready(Ok(self.heard.clone()))
    }
}

/// A silo with no peers.
struct Lone {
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
}

impl Silo for Lone {
    type Binding = Tokio;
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
    ListenerApi => listeners,
    StoreApi<Listener> => listener_store,
    TopicApi<Chatter> => chatter,
    StreamApi<Chatter> => chatter_streams,
    StoreApi<Stream<Chatter>> => chatter_store,
    FanoutApi<Chatter> => chatter_fanout,
    SubscribersApi<Chatter, ListenerApi, Heard> => chatter_subscribers,
    StoreApi<Subscribers<Chatter, ListenerApi, Heard>> => chatter_subscriber_store,
});

/// A host of pinned grains `before` already started, or new ones.
fn keep<I: GrainInterface>(
    before: Option<&Host<I, Lone>>,
    new: impl FnOnce() -> Host<I, Lone>,
) -> Host<I, Lone> {
    before.and_then(Host::share).unwrap_or_else(new)
}

/// A started silo, with the stores of `before` when given, as after a
/// restart of a silo whose stores are durable.
fn lone(before: Option<&'static Lone>) -> &'static Lone {
    lone_with(
        before,
        Fanout::<Chatter, Lone, SendTask>::default().knowing::<ListenerApi, Heard>(),
    )
}

/// [`lone`], whose fanout is `fanout`.
fn lone_with(
    before: Option<&'static Lone>,
    fanout: Fanout<Chatter, Lone, SendTask>,
) -> &'static Lone {
    let per_task = SiloConfig::default().deliveries_per_task;
    lone_spawning(before, fanout, HostConfig::default(), per_task)
}

/// [`lone_with`], whose spawner is hosted with `spawner` and whose topic
/// backend hands an item to `per_task` subscribers from each task.
fn lone_spawning(
    before: Option<&'static Lone>,
    fanout: Fanout<Chatter, Lone, SendTask>,
    spawner: HostConfig,
    per_task: Capacity,
) -> &'static Lone {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let listener_store = keep(before.map(|silo| &silo.listener_store), || {
        shared::pin_all(&mut boot, config(), MemoryStore::<Listener>::default())
    });
    let chatter_store = keep(before.map(|silo| &silo.chatter_store), || {
        shared::pin_all(
            &mut boot,
            config(),
            MemoryStore::<Stream<Chatter>>::default(),
        )
    });
    let chatter_subscriber_store = keep(before.map(|silo| &silo.chatter_subscriber_store), || {
        shared::pin_all(
            &mut boot,
            config(),
            MemoryStore::<Subscribers<Chatter, ListenerApi, Heard>>::default(),
        )
    });
    let silo: &'static Lone = Box::leak(Box::new(Lone {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .deliveries_per_task(per_task)
            .build(),
        spawner: shared::spawner(&mut boot, spawner),
        listeners: shared::host_virtual::<Listener, _>(&mut boot, config()),
        listener_store,
        chatter: shared::pin_all(&mut boot, config(), Publisher::<Chatter>::default()),
        chatter_streams: shared::host_virtual::<Stream<Chatter>, _>(&mut boot, config()),
        chatter_store,
        chatter_fanout: shared::pin_all(&mut boot, config(), fanout),
        chatter_subscribers: shared::host_virtual::<Subscribers<Chatter, ListenerApi, Heard>, _>(
            &mut boot,
            config(),
        ),
        chatter_subscriber_store,
    }));
    let _running = boot.start(silo).unwrap();
    silo
}

async fn ask<M>(client: Client<Lone>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send> + Send,
    ListenerApi: Accepts<M> + Decodes<M>,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_without_a_network_deliver_topics() {
    let client = Client::new(lone(None));
    assert_eq!(ask(client, 1, Listen { stream: 5 }).await, Ok(true));
    assert_eq!(ask(client, 2, Listen { stream: 5 }).await, Ok(true));
    say(client, 5, 42).await;
    assert!(eventually(|| async { ask(client, 1, Logged).await == Ok(vec![(10, 42)]) }).await);
    assert!(eventually(|| async { ask(client, 2, Logged).await == Ok(vec![(20, 42)]) }).await);
    assert_eq!(ask(client, 2, Unlisten { stream: 5 }).await, Ok(true));
    say(client, 5, 43).await;
    assert!(
        eventually(|| async { ask(client, 1, Logged).await == Ok(vec![(10, 42), (10, 43)]) }).await
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(ask(client, 2, Logged).await, Ok(vec![(20, 42)]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscriptions_survive_restarts_without_a_network() {
    let first = lone(None);
    assert_eq!(
        ask(Client::new(first), 1, Listen { stream: 5 }).await,
        Ok(true)
    );
    let client = Client::new(lone(Some(first)));
    say(client, 5, 42).await;
    assert!(eventually(|| async { ask(client, 1, Logged).await == Ok(vec![(10, 42)]) }).await);
}

/// Without peers that may know a type, its items would be lost unnoticed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_without_a_network_refuse_types_of_subscriber_they_do_not_know() {
    let client = Client::new(lone_with(None, Fanout::default()));
    assert_eq!(ask(client, 1, Listen { stream: 5 }).await, Ok(false));
}

/// What the listeners `keys` heard, each as the items it logged.
async fn heard_by(client: Client<Lone>, keys: &[u32]) -> Vec<Vec<(u32, u32)>> {
    let mut heard = Vec::new();
    for key in keys {
        let mut items = ask(client, *key, Logged).await.unwrap();
        items.sort_unstable();
        heard.push(items);
    }
    heard
}

/// A subscriber stuck in a turn holds back its own items only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_subscriber_does_not_hold_back_the_others() {
    const SLOW: u32 = 9;
    const STALL: Duration = Duration::from_secs(1);
    let fast = [1, 2, 3, 4];
    let client = Client::new(lone(None));
    assert_eq!(ask(client, SLOW, Stall { duration: STALL }).await, Ok(()));
    for key in fast.into_iter().chain([SLOW]) {
        assert_eq!(ask(client, key, Listen { stream: 5 }).await, Ok(true));
    }

    say(client, 5, 42).await;
    let heard_first = || async { heard_by(client, &fast).await };
    let first: Vec<_> = fast.iter().map(|key| vec![(key * 10, 42)]).collect();
    assert!(eventually(|| async { heard_first().await == first }).await);
    let busy = tokio::time::timeout(Duration::from_millis(50), ask(client, SLOW, Logged)).await;
    assert!(busy.is_err(), "the slow subscriber is still in its turn");

    say(client, 5, 43).await;
    let both: Vec<_> = fast
        .iter()
        .map(|key| vec![(key * 10, 42), (key * 10, 43)])
        .collect();
    assert!(eventually(|| async { heard_by(client, &fast).await == both }).await);

    let patience = Patience::builder().within(Duration::from_secs(10)).build();
    let slow_both = vec![(SLOW * 10, 42), (SLOW * 10, 43)];
    assert!(
        patience
            .eventually(|| async { heard_by(client, &[SLOW]).await == [slow_both.clone()] })
            .await
    );
}

/// Deliveries are started through the silo's spawner, which waits for room
/// in its mailbox rather than dropping one. On a current-thread runtime the
/// spawner cannot drain its mailbox while a turn hands it tasks, so a mailbox
/// of room for one task fills with every publish.
#[tokio::test]
async fn a_full_spawner_delays_deliveries_to_subscribers_but_loses_none() {
    const ROOM: usize = 1;
    let silo = lone_spawning(
        None,
        Fanout::<Chatter, Lone, SendTask>::default().knowing::<ListenerApi, Heard>(),
        HostConfig::builder()
            .mailbox(Capacity::from_const(ROOM))
            .build(),
        Capacity::from_const(3),
    );
    every_subscriber_hears_every_item(Client::new(silo)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_split_across_tasks_still_hear_every_item() {
    let silo = lone_spawning(
        None,
        Fanout::<Chatter, Lone, SendTask>::default().knowing::<ListenerApi, Heard>(),
        HostConfig::default(),
        Capacity::from_const(3),
    );
    every_subscriber_hears_every_item(Client::new(silo)).await;
}

async fn every_subscriber_hears_every_item(client: Client<Lone>) {
    const SUBSCRIBERS: u32 = 8;
    let keys: Vec<u32> = (1..=SUBSCRIBERS).collect();
    for key in &keys {
        assert_eq!(ask(client, *key, Listen { stream: 5 }).await, Ok(true));
    }
    tokio::join!(
        say(client, 5, 42),
        say(client, 5, 43),
        say(client, 5, 44),
        say(client, 5, 45),
    );
    let every: Vec<_> = keys
        .iter()
        .map(|key| (42..=45).map(|item| (key * 10, item)).collect::<Vec<_>>())
        .collect();
    assert!(eventually(|| async { heard_by(client, &keys).await == every }).await);
}
