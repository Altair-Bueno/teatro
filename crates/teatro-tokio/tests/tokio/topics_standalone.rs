//! A silo without a network on a multi-thread runtime, publishing and
//! subscribing through the cluster's own topic backend, typed.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Refusal;
use teatro::runtime::Decodes;
use teatro::system::Delivery;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_fixtures::Patience;
use teatro_fixtures::eventually;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::HandedOut;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Loss;
use teatro_silo::PeerOf;
use teatro_silo::Publisher;
use teatro_silo::Refused;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Spawn;
use teatro_silo::Standalone;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::Undeliverable;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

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

#[derive(Debug, Default, Clone, LocalDispatch)]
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

impl LocalHandle<Listen, ListenerCx> for Listener {
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut ListenerCx,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let context = me.key() * 10;
        let subscribed =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, context)
                .await;
        Ok(subscribed.is_ok())
    }
}

impl LocalHandle<Unlisten, ListenerCx> for Listener {
    async fn handle(
        &mut self,
        Unlisten { stream }: Unlisten,
        cx: &mut ListenerCx,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let unsubscribed =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::unsubscribe(cx, &stream, &me).await;
        Ok(unsubscribed.is_ok())
    }
}

impl LocalHandle<Stall, ListenerCx> for Listener {
    fn handle(
        &mut self,
        Stall { duration }: Stall,
        _: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.stalling = duration;
        ready(Ok(()))
    }
}

impl LocalHandle<Heard, ListenerCx> for Listener {
    async fn handle(&mut self, heard: Heard, _: &mut ListenerCx) -> Result<(), NoReply> {
        tokio::time::sleep(self.stalling).await;
        self.heard.push((heard.context, heard.item));
        Ok(())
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

/// A silo with no peers.
struct Lone {
    /// Hears why each message was given up.
    given_up: <TokioChannels as Channels>::Sender<Loss>,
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
    type Flavor = Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn undelivered(&'static self, lost: &Undeliverable<PeerOf<Self>>) {
        let _nobody_listens = TokioChannels::try_send(&self.given_up, lost.loss);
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
teatro_silo::tasks!(Lone {
    virtual Listener,
    pinned Gated,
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
        Fanout::<Chatter, Lone, Shared>::default().knowing::<ListenerApi, Heard>(),
    )
}

/// [`lone`], whose fanout is `fanout`.
fn lone_with(
    before: Option<&'static Lone>,
    fanout: Fanout<Chatter, Lone, Shared>,
) -> &'static Lone {
    let per_task = SiloConfig::default().deliveries_per_task;
    lone_spawning(
        before,
        fanout,
        HostConfig::default(),
        per_task,
        SiloConfig::default().spawn_timeout,
    )
}

/// [`lone_with`], whose spawner is hosted with `spawner` and whose topic
/// backend hands an item to `per_task` subscribers from each task, waiting
/// `spawn_timeout` for the spawner to take a task.
fn lone_spawning(
    before: Option<&'static Lone>,
    fanout: Fanout<Chatter, Lone, Shared>,
    spawner: HostConfig,
    per_task: Capacity,
    spawn_timeout: Option<Duration>,
) -> &'static Lone {
    lone_hosting(before, fanout, per_task, spawn_timeout, |boot| {
        shared::spawner(boot, spawner)
    })
}

/// [`lone_spawning`], whose spawner grain `spawner` hosts.
fn lone_hosting(
    before: Option<&'static Lone>,
    fanout: Fanout<Chatter, Lone, Shared>,
    per_task: Capacity,
    spawn_timeout: Option<Duration>,
    spawner: impl FnOnce(&mut Boot<Lone>) -> Host<SpawnApi<SendTask>, Lone>,
) -> &'static Lone {
    let (given_up, _nobody_listens) = TokioChannels::channel(Capacity::Unbounded);
    let (silo, _running) =
        lone_reporting(before, fanout, per_task, spawn_timeout, spawner, given_up);
    silo
}

/// [`lone_hosting`], which tells `given_up` why it gave each message up.
fn lone_reporting(
    before: Option<&'static Lone>,
    fanout: Fanout<Chatter, Lone, Shared>,
    per_task: Capacity,
    spawn_timeout: Option<Duration>,
    spawner: impl FnOnce(&mut Boot<Lone>) -> Host<SpawnApi<SendTask>, Lone>,
    given_up: <TokioChannels as Channels>::Sender<Loss>,
) -> (&'static Lone, Running<Lone>) {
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
        given_up,
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .deliveries_per_task(per_task)
            .spawn_timeout(spawn_timeout)
            .build(),
        spawner: spawner(&mut boot),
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
        Fanout::<Chatter, Lone, Shared>::default().knowing::<ListenerApi, Heard>(),
        HostConfig::builder()
            .mailbox(Capacity::from_const(ROOM))
            .build(),
        Capacity::from_const(3),
        SiloConfig::default().spawn_timeout,
    );
    every_subscriber_hears_every_item(Client::new(silo)).await;
}

/// What the test tells its [`Gated`] spawner.
enum Gate {
    /// Start every task as it arrives.
    Open,
    /// Hold every task from the next one on.
    Shut,
}

/// A spawner that holds each task, and the turn that carries it, while its
/// gate is shut, so that its mailbox fills up.
#[derive(LocalDispatch)]
struct Gated {
    gate: <TokioChannels as Channels>::Receiver<Gate>,
    open: bool,
}

impl Grain for Gated {
    type Interface = SpawnApi<SendTask>;
    type Error = Refused;
}

impl Pinned for Gated {}

impl LocalHandle<Run<SendTask>, Cx<Lone, SpawnApi<SendTask>>> for Gated {
    fn handle(
        &mut self,
        Run(task): Run<SendTask>,
        cx: &mut Cx<Lone, SpawnApi<SendTask>>,
    ) -> impl Future<Output = Result<(), Refused>> {
        while let Some(told) = TokioChannels::try_recv(&mut self.gate) {
            self.open = matches!(told, Gate::Open);
        }
        async move {
            while !self.open {
                let told = TokioChannels::recv(&mut self.gate).await;
                self.open = told.is_none_or(|told| matches!(told, Gate::Open));
            }
            Spawn::spawn(cx.silo().binding(), task).map_err(|_task| Refused)
        }
    }
}

/// A started silo whose spawner has room for one task and whose fanout waits
/// `spawn_timeout` for it, and the gate that shuts and opens the spawner.
fn lone_gated(
    spawn_timeout: Option<Duration>,
) -> (&'static Lone, <TokioChannels as Channels>::Sender<Gate>) {
    let (gate, held) = TokioChannels::channel(Capacity::Unbounded);
    let silo = lone_hosting(
        None,
        Fanout::<Chatter, Lone, Shared>::default().knowing::<ListenerApi, Heard>(),
        Capacity::from_const(1),
        spawn_timeout,
        |boot| {
            let mailbox = HostConfig::builder()
                .mailbox(Capacity::from_const(1))
                .build();
            shared::pin_all(
                boot,
                mailbox,
                Gated {
                    gate: held,
                    open: true,
                },
            )
        },
    );
    (silo, gate)
}

/// With the spawner shut, three items are published: the spawner holds the
/// task of the first, its mailbox the task of the second, and the fanout
/// waits for room to hand it the third. The publisher gets its answer
/// at once: it does not wait for the deliveries.
async fn publish_into_a_full_spawner(
    client: Client<Lone>,
    gate: &<TokioChannels as Channels>::Sender<Gate>,
) {
    assert_eq!(ask(client, 1, Listen { stream: 5 }).await, Ok(true));
    assert!(TokioChannels::try_send(gate, Gate::Shut).is_ok());
    for item in [41, 42, 43] {
        say(client, 5, item).await;
    }
}

/// The fanout stops waiting for a spawner that stays full once its
/// [`spawn_timeout`](SiloConfig::spawn_timeout) lapses: the publisher still
/// gets its answer, and the subscribers never hear that item.
#[tokio::test(start_paused = true)]
async fn a_spawner_that_stays_full_costs_the_fanout_its_item_after_the_spawn_timeout() {
    const SPAWN_TIMEOUT: Duration = Duration::from_secs(1);
    let (silo, gate) = lone_gated(Some(SPAWN_TIMEOUT));
    let client = Client::new(silo);
    publish_into_a_full_spawner(client, &gate).await;
    tokio::time::sleep(SPAWN_TIMEOUT * 2).await;
    assert!(TokioChannels::try_send(&gate, Gate::Open).is_ok());
    let heard = vec![(10, 41), (10, 42)];
    assert!(eventually(|| async { heard_by(client, &[1]).await == [heard.clone()] }).await);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(heard_by(client, &[1]).await, [heard]);
}

/// Without a spawn timeout the fanout waits for the spawner however long it
/// takes, past the response timeout that bounds every reply, and loses
/// nothing.
#[tokio::test(start_paused = true)]
async fn a_fanout_without_a_spawn_timeout_waits_for_a_full_spawner_without_limit() {
    let (silo, gate) = lone_gated(None);
    let client = Client::new(silo);
    publish_into_a_full_spawner(client, &gate).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(heard_by(client, &[1]).await, [vec![]]);
    assert!(TokioChannels::try_send(&gate, Gate::Open).is_ok());
    let heard = vec![(10, 41), (10, 42), (10, 43)];
    assert!(eventually(|| async { heard_by(client, &[1]).await == [heard.clone()] }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_split_across_tasks_still_hear_every_item() {
    let silo = lone_spawning(
        None,
        Fanout::<Chatter, Lone, Shared>::default().knowing::<ListenerApi, Heard>(),
        HostConfig::default(),
        Capacity::from_const(3),
        SiloConfig::default().spawn_timeout,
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

/// A started silo handing out items of its own, and why it gave messages up.
fn lone_source() -> (
    &'static Lone,
    Running<Lone>,
    <TokioChannels as Channels>::Receiver<Loss>,
) {
    let (sender, given_up) = TokioChannels::channel(Capacity::Unbounded);
    let config = SiloConfig::default();
    let (silo, running) = lone_reporting(
        None,
        Fanout::<Chatter, Lone, Shared>::default().knowing::<ListenerApi, Heard>(),
        config.deliveries_per_task,
        config.spawn_timeout,
        |boot| shared::spawner(boot, HostConfig::default()),
        sender,
    );
    (silo, running, given_up)
}

/// Hand `item` of `stream` out to the listeners.
fn hand_out(silo: &'static Lone, stream: u32, item: u32) -> impl Future<Output = HandedOut> + Send {
    shared::hand_out::<Chatter, ListenerApi, Heard, _>(silo, stream, item)
}

#[tokio::test(start_paused = true)]
async fn an_item_handed_out_is_done_once_every_subscriber_answered() {
    let (silo, _running, mut given_up) = lone_source();
    let client = Client::new(silo);
    for key in [1, 2] {
        assert_eq!(ask(client, key, Listen { stream: 5 }).await, Ok(true));
    }
    assert_eq!(hand_out(silo, 5, 42).await, HandedOut::Done);
    let heard = heard_by(client, &[1, 2]).await;
    assert_eq!(heard, [vec![(10, 42)], vec![(20, 42)]]);
    assert_eq!(hand_out(silo, 6, 43).await, HandedOut::Done);
    assert_eq!(TokioChannels::try_recv(&mut given_up), None);
}

/// A subscriber that never answers is reported, once, and does not keep the
/// item from the others nor its source from forgetting it.
#[tokio::test(start_paused = true)]
async fn an_item_handed_out_is_done_once_a_silent_subscriber_was_given_up() {
    const SILENT: u32 = 9;
    let (silo, _running, mut given_up) = lone_source();
    let client = Client::new(silo);
    for key in [1, SILENT] {
        assert_eq!(ask(client, key, Listen { stream: 5 }).await, Ok(true));
    }
    let duration = Duration::from_hours(24);
    assert_eq!(ask(client, SILENT, Stall { duration }).await, Ok(()));
    assert_eq!(hand_out(silo, 5, 42).await, HandedOut::Done);
    assert_eq!(TokioChannels::try_recv(&mut given_up), Some(Loss::Lost));
    assert_eq!(TokioChannels::try_recv(&mut given_up), None);
    assert_eq!(heard_by(client, &[1]).await, [vec![(10, 42)]]);
}

/// A drained silo without peers starts no grain any more, so nobody can tell
/// who subscribed.
#[tokio::test(start_paused = true)]
async fn an_item_whose_roster_cannot_be_read_is_handed_out_again() {
    let (silo, running, mut given_up) = lone_source();
    let client = Client::new(silo);
    assert_eq!(ask(client, 1, Listen { stream: 5 }).await, Ok(true));
    assert!(running.drain(DrainConfig::default()).await.is_clean());
    assert_eq!(hand_out(silo, 5, 42).await, HandedOut::Again);
    assert_eq!(TokioChannels::try_recv(&mut given_up), None);
}
