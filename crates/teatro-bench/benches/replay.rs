//! One-way messages to a stored grain, without a persistent channel and
//! through one whose log is a file, on the multi-threaded tokio binding.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;
use std::time::Instant;

use criterion::Criterion;
use criterion::Throughput;
use duplicate::duplicate;
use futures_util::future::join_all;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Settled;
use teatro::Virtual;
use teatro::system::LogApi;
use teatro::system::SpawnApi;
use teatro_bench::BenchConfig;
use teatro_bench::links::LEFT;
use teatro_bench::links::PoolCluster;
use teatro_bench::on_silo::multi_thread;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_postcard::Postcard;
use teatro_router::beyond::Alone;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::ChannelApi;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::ReplayConfig;
use teatro_silo::Running;
use teatro_silo::Seed;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStores;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use teatro_turso::LogConfig;
use teatro_turso::MessageLog;

teatro_bench::use_jemalloc!();

/// Count this message, and tell the benchmark if it is the last of its sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.replay.count", reply = ())]
struct Count {
    last: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.replay.counted", reply = u64)]
struct Counted;

#[teatro::interface(
    name = "bench.replay.direct",
    version = 1,
    key = usize,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait DirectApi {
    #[accepts]
    fn count(_: Count);
    #[accepts]
    #[query]
    fn counted(_: Counted);
}

#[teatro::interface(
    name = "bench.replay.logged",
    version = 1,
    key = usize,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait LoggedApi {
    #[accepts]
    fn count(_: Count);
    #[accepts]
    #[query]
    fn counted(_: Counted);
}

duplicate! {
    [
        Counter        CounterApi;
        [DirectCounter] [DirectApi];
        [LoggedCounter] [LoggedApi];
    ]
    /// The two differ in their route only: each keeps what it settled, though
    /// nothing is ever settled at the direct one.
    #[derive(Debug, Default, Clone, Dispatch)]
    struct Counter {
        count: u64,
        settled: Settled,
    }

    impl Grain for Counter {
        type Interface = CounterApi;
        type Error = NoReply;
    }

    impl Virtual for Counter {
        fn settled(&mut self) -> Option<&mut Settled> {
            Some(&mut self.settled)
        }
    }

    impl Handle<Count, Cx<Node, CounterApi>> for Counter {
        fn handle(
            &mut self,
            Count { last }: Count,
            cx: &mut Cx<Node, CounterApi>,
        ) -> impl Future<Output = Result<(), NoReply>> + Send {
            self.count += 1;
            if last {
                let _receiver_gone = TokioChannels::try_send(&cx.silo().sink, ());
            }
            ready(Ok(()))
        }
    }

    impl<C> Query<Counted, C> for Counter {
        fn query(
            &self,
            _: Counted,
            _: &mut C,
        ) -> impl Future<Output = Result<u64, NoReply>> + Send {
            ready(Ok(self.count))
        }
    }
}

type Sink = <TokioChannels as Channels>::Sender<()>;
type Inbox = <TokioChannels as Channels>::Receiver<()>;

struct Node {
    binding: Tokio,
    config: SiloConfig,
    sink: Sink,
    spawner: Host<SpawnApi<SendTask>, Self>,
    direct: Stored<DirectCounter, Self>,
    logged: Stored<LoggedCounter, Self>,
    outbox: Host<ChannelApi<Self>, Self>,
    log: Host<LogApi, Self>,
    network: Network<Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = PoolCluster;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored DirectApi = DirectCounter => direct,
    through outbox: stored LoggedApi = LoggedCounter => logged,
    LogApi => log,
});
teatro_silo::tasks!(Node {
    virtual DirectCounter,
    virtual LoggedCounter,
    pinned MessageLog,
    pinned KitLink<Tokio>,
    pinned Alone<Vec<u8>, KitPeer>,
});

fn start(binding: Tokio, sink: Sink, log: MessageLog) -> (Client<Node>, Running<Node>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let links = KitLink::<Tokio>::new(LEFT, Vec::new());
    let joining = Joining {
        me: LEFT,
        codec: Postcard,
        seed: Seed::from_bytes([0x5e; 16]),
        config: ClusterConfig::default(),
        links: shared::pin_all(&mut boot, config(), links),
        directory: shared::pin_all(&mut boot, config(), Alone::new()),
    };
    // Senders may store faster than the grain is handed what they stored, and
    // a full line refuses.
    let replay = ReplayConfig::builder()
        .line(Capacity::Unbounded)
        .room(Capacity::Unbounded)
        .build();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding,
        config: SiloConfig::default(),
        sink,
        spawner: shared::spawner(&mut boot, config()),
        direct: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        logged: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        outbox: shared::channel(&mut boot, replay),
        log: shared::pin_all(&mut boot, config(), log),
        network: shared::network(&mut boot, joining),
    }));
    let running = boot.start(node).unwrap();
    (Client::new(node), running)
}

/// How a message gets to its grain.
#[derive(Debug, Clone, Copy)]
enum Way {
    Direct,
    Channel,
}

impl Way {
    const fn name(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Channel => "channel",
        }
    }

    async fn post(self, client: Client<Node>, key: usize, message: Count) {
        let taken = match self {
            Self::Direct => client.post(&GrainId::<DirectApi>::new(key), message).await,
            Self::Channel => client.post(&GrainId::<LoggedApi>::new(key), message).await,
        };
        taken.unwrap();
    }

    async fn counted(self, client: Client<Node>, key: usize) -> u64 {
        let asked = match self {
            Self::Direct => {
                client
                    .request(&GrainId::<DirectApi>::new(key), Counted)
                    .await
            }
            Self::Channel => {
                client
                    .request(&GrainId::<LoggedApi>::new(key), Counted)
                    .await
            }
        };
        asked.unwrap().reply().await.unwrap()
    }
}

/// Which grains the senders of a benchmark send to.
#[derive(Debug, Clone, Copy)]
enum Target {
    OneGrain,
    GrainEach,
}

impl Target {
    const fn name(self) -> &'static str {
        match self {
            Self::OneGrain => "one_grain",
            Self::GrainEach => "a_grain_each",
        }
    }

    const fn key(self, sender: usize) -> usize {
        match self {
            Self::OneGrain => 0,
            Self::GrainEach => sender,
        }
    }
}

async fn total(way: Way, client: Client<Node>, senders: usize) -> u64 {
    join_all((0..senders).map(|key| way.counted(client, key)))
        .await
        .into_iter()
        .sum()
}

/// Send `messages` from `senders` tasks, each of which awaits that a message
/// was taken before it sends the next, until the grains have run them all.
async fn send(
    way: Way,
    target: Target,
    client: Client<Node>,
    inbox: &mut Inbox,
    senders: usize,
    messages: u64,
) -> Duration {
    let before = total(way, client, senders).await;
    let among = u64::try_from(senders).unwrap();
    let shares = (0..senders).map(|sender| {
        let rest = u64::try_from(sender).unwrap() < messages % among;
        (target.key(sender), messages / among + u64::from(rest))
    });
    let started = Instant::now();
    let sending: Vec<_> = shares
        .filter(|&(_, share)| share > 0)
        .map(|(key, share)| {
            tokio::spawn(async move {
                for left in (0..share).rev() {
                    way.post(client, key, Count { last: left == 0 }).await;
                }
            })
        })
        .collect();
    for sender in sending {
        sender.await.unwrap();
        let ran = poll_fn(|cx| TokioChannels::poll_recv(inbox, cx)).await;
        assert_eq!(ran, Some(()));
    }
    let elapsed = started.elapsed();
    assert_eq!(total(way, client, senders).await, before + messages);
    elapsed
}

fn one_way(criterion: &mut Criterion, config: &BenchConfig) {
    let runtime = multi_thread(config.workers.get());
    let files = Scratch::new("bench-replay", &ScratchSetup::default()).unwrap();
    let path = files.path().join("log.db");
    let log = runtime
        .block_on(MessageLog::open(
            path.to_str().unwrap(),
            &LogConfig::default(),
        ))
        .unwrap();
    let (sink, inbox) = TokioChannels::channel::<()>(Capacity::Unbounded);
    let (client, _running) = start(Tokio::new(runtime.handle().clone()), sink, log);
    let mut inbox = Some(inbox);

    let mut group = criterion.benchmark_group("persistent_channel/tokio_multi_thread");
    group.throughput(Throughput::Elements(1));
    group.sample_size(config.slow_sample_size);
    let many = |target| config.senders.iter().map(move |&senders| (target, senders));
    let cases: Vec<_> = [(Target::OneGrain, 1)]
        .into_iter()
        .chain(many(Target::OneGrain))
        .chain(many(Target::GrainEach))
        .collect();
    for way in [Way::Direct, Way::Channel] {
        for &(target, senders) in &cases {
            let name = format!("{}/{}/{senders}_senders", way.name(), target.name());
            group.bench_function(name, |bencher| {
                bencher.iter_custom(|iters| {
                    let mut ran = inbox.take().unwrap();
                    let sent = runtime.spawn(async move {
                        let took = send(way, target, client, &mut ran, senders, iters).await;
                        (took, ran)
                    });
                    let (elapsed, ran) = runtime.block_on(sent).unwrap();
                    inbox = Some(ran);
                    elapsed
                });
            });
        }
    }
    group.finish();
}

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    one_way(&mut criterion, &config);
    criterion.final_summary();
}
