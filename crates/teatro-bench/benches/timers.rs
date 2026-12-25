//! Setting and firing reminders on the multi-threaded tokio binding.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;
use std::time::Instant;

use criterion::Criterion;
use criterion::Throughput;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Pinned;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro_bench::BenchConfig;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::MemoryStores;
use teatro_silo::ReminderHosts;
use teatro_silo::RemindersConfig;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

teatro_bench::use_jemalloc!();

const BINDING: &str = "tokio_multi_thread";

type Sink = <TokioChannels as teatro_silo::Channels>::Sender<()>;
type Inbox = <TokioChannels as teatro_silo::Channels>::Receiver<()>;

#[teatro::interface(
    name = "bench.ticks",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
trait TickApi {
    fn tick() -> u32;
}

#[derive(Dispatch)]
struct Ticks {
    sink: Sink,
}

impl Grain for Ticks {
    type Interface = TickApi;
    type Error = Infallible;
}

impl Pinned for Ticks {}

impl<C> Handle<Tick, C> for Ticks {
    fn handle(
        &mut self,
        _: Tick,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> + Send {
        let _receiver_gone = TokioChannels::try_send(&self.sink, ());
        ready(Ok(0))
    }
}

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    ticks: Host<TickApi, Self>,
    reminders: ReminderHosts<TickApi, Self>,
    clock: Host<ClockApi<Shared>, Self>,
}

impl Silo for Node {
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

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    TickApi => ticks,
    SetReminderApi<TickApi, _> => reminders,
    ClockApi<Shared> => clock,
});
teatro_silo::tasks!(Node {
    pinned Ticks,
});

fn names(count: usize) -> Vec<&'static str> {
    (0..count)
        .map(|n| &*Box::leak(format!("reminder-{n}").into_boxed_str()))
        .collect()
}

fn reminder(target: u32, name: &'static str) -> GrainId<SetReminderApi<TickApi>> {
    GrainId::new((GrainId::new(target), ReminderName::new(name)))
}

/// The reminders `names` of one target.
fn of_one_target(names: &[&'static str]) -> Vec<GrainId<SetReminderApi<TickApi>>> {
    names.iter().map(|&name| reminder(1, name)).collect()
}

/// One reminder of each of `count` targets.
fn of_many_targets(count: usize) -> Vec<GrainId<SetReminderApi<TickApi>>> {
    (0..u32::try_from(count).unwrap())
        .map(|target| reminder(target, "reminder"))
        .collect()
}

async fn start_all(
    client: Client<Node>,
    reminders: &[GrainId<SetReminderApi<TickApi>>],
    due: Duration,
) {
    let mut asking = Vec::with_capacity(reminders.len());
    for reminder in reminders {
        let start = Start::new(Schedule::once(due), Tick.into());
        asking.push(client.request(reminder, start).await.unwrap());
    }
    for asked in asking {
        assert_eq!(asked.reply().await, Ok(()));
    }
}

async fn stop_all(client: Client<Node>, reminders: &[GrainId<SetReminderApi<TickApi>>]) {
    for reminder in reminders {
        let asked = client.request(reminder, Stop).await.unwrap();
        assert_eq!(asked.reply().await, Ok(()));
    }
}

async fn ticked(inbox: &mut Inbox, count: usize) {
    for _ in 0..count {
        let tick = poll_fn(|cx| TokioChannels::poll_recv(inbox, cx)).await;
        assert_eq!(tick, Some(()));
    }
}

fn reminders(criterion: &mut Criterion, config: &BenchConfig) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.workers.get())
        .enable_all()
        .build()
        .unwrap();
    let (sink, inbox) = TokioChannels::channel::<()>(Capacity::Unbounded);
    let mut boot = Boot::new();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::new(runtime.handle().clone()),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        ticks: shared::pin_all(&mut boot, HostConfig::default(), Ticks { sink }),
        reminders: shared::host_reminders(&mut boot, RemindersConfig::default(), MemoryStores),
        clock: shared::clock(&mut boot, ClockConfig::default()),
    }));
    assert!(boot.start(node).is_ok(), "the binding refused a grain");
    let client = Client::new(node);
    let mut inbox = Some(inbox);
    let due = config.reminder_due;
    let far = config.reminder_far;
    let mut group = criterion.benchmark_group(format!("timers/{BINDING}"));
    for &count in &config.reminders {
        let one_target = of_one_target(&names(count));
        group.throughput(Throughput::Elements(u64::try_from(count).unwrap()));
        for (case, reminders) in [
            ("set", one_target.clone()),
            ("set_on_as_many_targets", of_many_targets(count)),
        ] {
            group.bench_function(format!("{case}/{count}_timers"), |bencher| {
                bencher.iter_custom(|iters| {
                    let reminders = reminders.clone();
                    runtime
                        .block_on(runtime.spawn(async move {
                            let mut elapsed = Duration::ZERO;
                            for _ in 0..iters {
                                let started = Instant::now();
                                start_all(client, &reminders, far).await;
                                elapsed += started.elapsed();
                                stop_all(client, &reminders).await;
                            }
                            elapsed
                        }))
                        .unwrap()
                });
            });
        }
        group.bench_function(format!("set_and_fire/{count}_timers"), |bencher| {
            bencher.iter_custom(|iters| {
                let reminders = one_target.clone();
                let mut taken = inbox.take().unwrap();
                let (elapsed, taken) = runtime
                    .block_on(runtime.spawn(async move {
                        let started = Instant::now();
                        for _ in 0..iters {
                            start_all(client, &reminders, due).await;
                            ticked(&mut taken, count).await;
                        }
                        (started.elapsed(), taken)
                    }))
                    .unwrap();
                inbox = Some(taken);
                elapsed
            });
        });
    }
    group.finish();
}

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    reminders(&mut criterion, &config);
    criterion.final_summary();
}
