//! A topic of listener grains that report each item they hear to a channel,
//! hosted by a silo of the multi-threaded tokio binding.

#![expect(
    missing_docs,
    missing_debug_implementations,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    reason = "fixtures that fail loudly, with grains the interface macro generates"
)]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;

use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Virtual;
use teatro::system::Delivery;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_silo::Boot;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Subscribers;
use teatro_silo::TopicConfig;
use teatro_silo::TopicHosts;
use teatro_silo::shared;
use teatro_tokio::MemoryStores;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

pub enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "bench.chatter";
    type Key = u32;
    type Item = u32;
}

#[teatro::interface(
    name = "bench.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait ListenerApi {
    fn listen(stream: u32) -> bool;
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
pub struct Listener;

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl Virtual for Listener {}

pub type Sink = <TokioChannels as teatro_silo::Channels>::Sender<()>;
pub type Inbox = <TokioChannels as teatro_silo::Channels>::Receiver<()>;
/// A silo that hosts listeners.
pub trait Sinks: Silo + Sync {
    /// Where its listeners report what they hear.
    fn sink(&self) -> &Sink;
}

type ListenerCx<S> = teatro_silo::Cx<S, ListenerApi>;

impl<S> LocalHandle<Listen, ListenerCx<S>> for Listener
where
    S: Sinks,
    ListenerCx<S>: LocalSubscriptions<Chatter, ListenerApi, Heard>,
{
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut ListenerCx<S>,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let context = me.key() * 10;
        let subscribed =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, context)
                .await;
        Ok(subscribed.is_ok())
    }
}

impl<S: Sinks> LocalHandle<Heard, ListenerCx<S>> for Listener {
    fn handle(
        &mut self,
        _: Heard,
        cx: &mut ListenerCx<S>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let _receiver_gone = TokioChannels::try_send(cx.silo().sink(), ());
        ready(Ok(()))
    }
}

pub struct Node {
    binding: Tokio,
    config: SiloConfig,
    sink: Sink,
    spawner: Host<SpawnApi<SendTask>, Self>,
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

impl Sinks for Node {
    fn sink(&self) -> &Sink {
        &self.sink
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored ListenerApi = Listener => listeners,
    topic Chatter => chatter,
    stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
});
teatro_silo::tasks!(Node {
    virtual Listener,
});

pub fn start(binding: Tokio, sink: Sink) -> Client<Node> {
    let mut boot = Boot::new();
    let (chatter, listening) = shared::topic(&mut boot, TopicConfig::default(), MemoryStores)
        .subscriber::<ListenerApi, Heard>(StoredConfig::default())
        .finish();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding,
        config: SiloConfig::default(),
        sink,
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        listeners: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        chatter,
        listening,
    }));
    assert!(boot.start(node).is_ok(), "the binding refused a grain");
    Client::new(node)
}

pub async fn heard(inbox: &mut Inbox, count: usize) {
    for _ in 0..count {
        let received = poll_fn(|cx| TokioChannels::poll_recv(inbox, cx)).await;
        assert_eq!(received, Some(()));
    }
}

pub async fn listen(client: Client<Node>, key: u32, stream: u32) {
    let asked = client
        .request(&GrainId::<ListenerApi>::new(key), Listen { stream })
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(true));
}

pub async fn publish(client: Client<Node>, stream: u32, item: u32) {
    let asked = client
        .request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(()));
}
