//! Topic fan-out throughput on the multi-threaded tokio binding: items
//! published without waiting for each, to topics of many subscribers.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use std::time::Instant;

use criterion::Criterion;
use criterion::Throughput;
use futures_util::future::join_all;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Virtual;
use teatro::system::Delivery;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_bench::BenchConfig;
use teatro_silo::Boot;
use teatro_silo::Capacity;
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
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;

const BINDING: &str = "tokio_multi_thread";

enum Chatter {}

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
trait ListenerApi {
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

#[derive(Debug, Default, Clone, Dispatch)]
struct Listener;

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl Virtual for Listener {}

type Sink = <StdChannels as teatro_silo::Channels>::Sender<()>;
type Inbox = <StdChannels as teatro_silo::Channels>::Receiver<()>;
type ListenerCx = teatro_silo::Cx<Node, ListenerApi>;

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

impl Handle<Heard, ListenerCx> for Listener {
    fn handle(
        &mut self,
        _: Heard,
        cx: &mut ListenerCx,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let _receiver_gone = StdChannels::try_send(&cx.silo().sink, ());
        ready(Ok(()))
    }
}

struct Node {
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
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored ListenerApi = Listener => listeners,
    topic Chatter => chatter,
    stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
});

fn start(binding: Tokio, sink: Sink) -> Client<Node> {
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

async fn heard(inbox: &mut Inbox, count: usize) {
    for _ in 0..count {
        let received = poll_fn(|cx| StdChannels::poll_recv(inbox, cx)).await;
        assert_eq!(received, Some(()));
    }
}

async fn listen(client: Client<Node>, key: u32, stream: u32) {
    let asked = client
        .request(&GrainId::<ListenerApi>::new(key), Listen { stream })
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(true));
}

async fn publish(client: Client<Node>, stream: u32, item: u32) {
    let asked = client
        .request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(()));
}

fn throughput(criterion: &mut Criterion, config: &BenchConfig) {
    let burst = config.burst;
    let mut group = criterion.benchmark_group(format!("fanout_throughput/{BINDING}"));
    for &subscribers in &config.subscribers {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.workers.get())
            .enable_all()
            .build()
            .unwrap();
        let (sink, inbox) = StdChannels::channel::<()>(Capacity::Unbounded);
        let client = start(Tokio::new(runtime.handle().clone()), sink);
        let members = u32::try_from(subscribers).unwrap();
        let primed = runtime.spawn(async move {
            let mut inbox = inbox;
            for key in 0..members {
                listen(client, key, 1).await;
            }
            publish(client, 1, 0).await;
            heard(&mut inbox, subscribers).await;
            inbox
        });
        let mut inbox = Some(runtime.block_on(primed).unwrap());
        group.throughput(Throughput::Elements(
            u64::try_from(subscribers * burst).unwrap(),
        ));
        group.bench_function(
            format!("{subscribers}_subscribers/{burst}_items"),
            |bencher| {
                bencher.iter_custom(|iters| {
                    let mut taken = inbox.take().unwrap();
                    let (elapsed, taken) =
                        runtime
                            .block_on(runtime.spawn(async move {
                                let started = Instant::now();
                                for _ in 0..iters {
                                    join_all((0..burst).map(|item| {
                                        publish(client, 1, u32::try_from(item).unwrap())
                                    }))
                                    .await;
                                    heard(&mut taken, subscribers * burst).await;
                                }
                                (started.elapsed(), taken)
                            }))
                            .unwrap();
                    inbox = Some(taken);
                    elapsed
                });
            },
        );
    }
    group.finish();
}

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    throughput(&mut criterion, &config);
    criterion.final_summary();
}
