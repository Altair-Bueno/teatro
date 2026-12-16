//! A silo without a network on a multi-thread runtime, publishing and
//! subscribing through the cluster's own topic backend, typed.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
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
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Publisher;
use teatro_silo::Route;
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

message!(Listen(u32), "lone.listener.listen", bool);
message!(Unlisten(u32), "lone.listener.unlisten", bool);
message!(Logged, "lone.listener.logged", Vec<(u32, u32)>);

/// An item of [`Chatter`], with the context its listener subscribed with.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Heard(u32, u32);

impl Message for Heard {
    const NAME: &'static str = "lone.listener.heard";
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
    const NAME: &'static str = "lone.listener";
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

#[derive(Debug, Default, Clone)]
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
    type Config = SiloConfig;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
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
    ListenerApi => listeners,
    StoreApi<Listener> => listener_store,
    TopicApi<Chatter> => chatter,
    StreamApi<Chatter> => chatter_streams,
    StoreApi<Stream<Chatter>> => chatter_store,
    FanoutApi<Chatter> => chatter_fanout,
    SubscribersApi<Chatter, ListenerApi, Heard> => chatter_subscribers,
    StoreApi<Subscribers<Chatter, ListenerApi, Heard>> => chatter_subscriber_store,
}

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
            .build(),
        spawner: shared::spawner(&mut boot, config()),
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

async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) -> bool {
    for _ in 0..400 {
        if check().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_without_a_network_deliver_topics() {
    let client = Client::new(lone(None));
    assert_eq!(ask(client, 1, Listen(5)).await, Ok(true));
    assert_eq!(ask(client, 2, Listen(5)).await, Ok(true));
    say(client, 5, 42).await;
    assert!(eventually(|| async { ask(client, 1, Logged).await == Ok(vec![(10, 42)]) }).await);
    assert!(eventually(|| async { ask(client, 2, Logged).await == Ok(vec![(20, 42)]) }).await);
    assert_eq!(ask(client, 2, Unlisten(5)).await, Ok(true));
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
    assert_eq!(ask(Client::new(first), 1, Listen(5)).await, Ok(true));
    let client = Client::new(lone(Some(first)));
    say(client, 5, 42).await;
    assert!(eventually(|| async { ask(client, 1, Logged).await == Ok(vec![(10, 42)]) }).await);
}

/// Without peers that may know a type, its items would be lost unnoticed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_without_a_network_refuse_types_of_subscriber_they_do_not_know() {
    let client = Client::new(lone_with(None, Fanout::default()));
    assert_eq!(ask(client, 1, Listen(5)).await, Ok(false));
}
