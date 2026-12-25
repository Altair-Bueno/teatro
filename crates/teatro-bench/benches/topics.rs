//! Topic fan-out throughput on the multi-threaded tokio binding: items
//! published without waiting for each, to topics of one and of many
//! subscribers, kept by the silo's grains or in a stream of a private
//! nats-server. The latter is skipped without a nats-server.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::future::pending;
use std::time::Instant;

use async_nats::jetstream;
use criterion::Criterion;
use criterion::Throughput;
use futures_util::future::join_all;
use teatro::GrainId;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::SubscribersApi;
use teatro::system::TopicApi;
use teatro_bench::BenchConfig;
use teatro_bench::topic::Chatter;
use teatro_bench::topic::Heard;
use teatro_bench::topic::Listen;
use teatro_bench::topic::Listener;
use teatro_bench::topic::ListenerApi;
use teatro_bench::topic::Sink;
use teatro_bench::topic::Sinks;
use teatro_bench::topic::heard;
use teatro_bench::topic::listen;
use teatro_bench::topic::publish;
use teatro_bench::topic::start;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsSetup;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_nats::store::StoreGrain;
use teatro_nats::topic::NatsTopicConfig;
use teatro_nats::topic::TopicStream;
use teatro_nats::topic::TopicStreamConfig;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Sourced;
use teatro_silo::SourcedHosts;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Subscribers;
use teatro_silo::shared;
use teatro_tokio::MemoryStores;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

teatro_bench::use_jemalloc!();

const BINDING: &str = "tokio_multi_thread";

fn throughput(criterion: &mut Criterion, config: &BenchConfig) {
    let burst = config.burst;
    let mut group = criterion.benchmark_group(format!("fanout_throughput/{BINDING}"));
    for &subscribers in &config.subscribers {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.workers.get())
            .enable_all()
            .build()
            .unwrap();
        let (sink, inbox) = TokioChannels::channel::<()>(Capacity::Unbounded);
        let client = start(Tokio::new(runtime.handle().clone()), sink);
        let members = u32::try_from(subscribers).unwrap();
        let priming = client.clone();
        let primed = runtime.spawn(async move {
            let client = &priming;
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
                    let client = client.clone();
                    let (elapsed, taken) =
                        runtime
                            .block_on(runtime.spawn(async move {
                                let started = Instant::now();
                                for _ in 0..iters {
                                    join_all((0..burst).map(|item| {
                                        publish(&client, 1, u32::try_from(item).unwrap())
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

/// A silo whose topic keeps its items in a stream.
struct Streamed {
    binding: Tokio,
    config: SiloConfig,
    sink: Sink,
    spawner: Host<SpawnApi<SendTask>, Self>,
    listeners: Stored<Listener, Self>,
    chatter: SourcedHosts<Chatter, Self>,
    listening: Stored<Subscribers<Chatter, ListenerApi, Heard, Sourced>, Self>,
}

impl Silo for Streamed {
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

impl Sinks for Streamed {
    fn sink(&self) -> &Sink {
        &self.sink
    }
}

teatro_silo::routes!(Streamed {
    SpawnApi<SendTask> => spawner,
    stored ListenerApi = Listener => listeners,
    sourced Chatter => chatter,
    stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard, Sourced> => listening,
});
teatro_silo::tasks!(Streamed {
    virtual Listener,
    pinned StoreGrain<Subscribers<Chatter, ListenerApi, Heard, Sourced>, Postcard>,
});

/// Start a silo that hands out the items of the stream on `nats`. Its listeners
/// are kept in memory, as those of the built-in topic are.
async fn streamed(nats: async_nats::Client, sink: Sink) -> Client<Streamed> {
    let context = jetstream::new(nats);
    let binding = Tokio::current().unwrap();
    let store = NatsStore::open(
        &context,
        &binding,
        Postcard,
        &StoreConfig::builder().build(),
    )
    .await
    .unwrap();
    let config = TopicStreamConfig::default();
    let stream = TopicStream::open(&context, &binding, Postcard, &config)
        .await
        .unwrap();
    let subscribers = stream
        .topic::<Chatter>()
        .subscriber::<ListenerApi, Heard>()
        .open(&NatsTopicConfig::default())
        .await
        .unwrap();
    let mut boot = Boot::new();
    let listeners = shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores);
    let ((chatter, listening), hand_out) = subscribers.host(&mut boot, store);
    let node = Streamed {
        binding,
        config: SiloConfig::default(),
        sink,
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        listeners,
        chatter,
        listening,
    };
    let running = boot.start(node).unwrap();
    let silo = running.handle();
    tokio::spawn(async move {
        hand_out.serve(silo, pending()).await;
    });
    running.client()
}

/// Publish an item to stream 1, and wait until the stream has it.
async fn send(client: &Client<Streamed>, item: u32) {
    let asked = client
        .request(&GrainId::<TopicApi<Chatter>>::new(1), Publish(item))
        .await
        .unwrap();
    assert_eq!(asked.reply().await, Ok(()));
}

fn streamed_throughput(criterion: &mut Criterion, config: &BenchConfig) {
    let burst = config.burst;
    let mut group = criterion.benchmark_group(format!("fanout_throughput/{BINDING}/jetstream"));
    for &subscribers in &config.subscribers {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(config.workers.get())
            .enable_all()
            .build()
            .unwrap();
        // A server each: items of the last silo would be left in its stream.
        let Some(server) = runtime.block_on(Nats::start(NatsSetup::default())) else {
            break;
        };
        let (sink, mut inbox) = TokioChannels::channel::<()>(Capacity::Unbounded);
        let members = u32::try_from(subscribers).unwrap();
        let client = runtime.block_on(async {
            let client = streamed(server.connect().await, sink).await;
            for key in 0..members {
                let id = GrainId::<ListenerApi>::new(key);
                let asked = client.request(&id, Listen { stream: 1 }).await.unwrap();
                assert_eq!(asked.reply().await, Ok(true));
            }
            send(&client, 0).await;
            heard(&mut inbox, subscribers).await;
            client
        });
        let mut inbox = Some(inbox);
        group.throughput(Throughput::Elements(
            u64::try_from(subscribers * burst).unwrap(),
        ));
        group.bench_function(
            format!("{subscribers}_subscribers/{burst}_items"),
            |bencher| {
                bencher.iter_custom(|iters| {
                    let mut taken = inbox.take().unwrap();
                    let client = client.clone();
                    let (elapsed, taken) = runtime
                        .block_on(runtime.spawn(async move {
                            let started = Instant::now();
                            for _ in 0..iters {
                                join_all(
                                    (0..burst)
                                        .map(|item| send(&client, u32::try_from(item).unwrap())),
                                )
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
    streamed_throughput(&mut criterion, &config);
    criterion.final_summary();
}
