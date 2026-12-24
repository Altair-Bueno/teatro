//! Benchmarks of teatro: delivery to a grain on the silo, topic fan-out, and
//! the cost of a [`Channels`] implementation, which any binding can be measured
//! with through [`bench_channels`]. The fixtures the benchmarks and the
//! harnesses share are in [`on_silo`], [`topic`] and [`links`].

#![expect(clippy::unwrap_used, clippy::panic, reason = "benchmarks fail loudly")]

pub mod adapters;
pub mod allocator;
pub mod links;
pub mod on_silo;
pub mod report;
pub mod topic;

use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::thread;
use std::time::Instant;

use bon::Builder;
use criterion::Criterion;
use criterion::Throughput;
use futures_executor::block_on;
use teatro_silo::Capacity;
use teatro_silo::Channels;

/// What the benchmarks run with.
#[derive(Debug, Clone, Builder)]
pub struct BenchConfig {
    /// Threads running grains, on the multi-threaded bindings.
    #[builder(default = NonZeroUsize::new(4).unwrap())]
    pub workers: NonZeroUsize,
    /// How many subscribers a topic has, one benchmark each.
    #[builder(default = vec![1, 10, 100, 1000])]
    pub subscribers: Vec<usize>,
    /// How many producers send to one channel, one benchmark each.
    #[builder(default = vec![2, 4, 8])]
    pub producers: Vec<usize>,
    /// Room of the channels measured.
    #[builder(default = Capacity::from_const(1024))]
    pub channel_capacity: Capacity,
    /// Grains a delivery benchmark asks at once, one request each.
    #[builder(default = NonZeroUsize::new(64).unwrap())]
    pub in_flight: NonZeroUsize,
    /// How long each benchmark is measured.
    #[builder(default = Duration::from_secs(5))]
    pub measurement_time: Duration,
    /// How long each benchmark runs before it is measured.
    #[builder(default = Duration::from_secs(3))]
    pub warm_up_time: Duration,
    /// How many samples each benchmark takes.
    #[builder(default = 50)]
    pub sample_size: usize,
    /// How many tasks send to one grain at once, one benchmark each.
    #[builder(default = vec![4, 16, 64])]
    pub senders: Vec<usize>,
    /// How many grains one sender spreads its requests over, one benchmark
    /// each.
    #[builder(default = vec![1, 64, 1024])]
    pub grains: Vec<usize>,
    /// How many requests are in flight to one grain at once, one benchmark
    /// each.
    #[builder(default = vec![1, 16, 256])]
    pub pipeline: Vec<usize>,
    /// How many read or write turns one grain is asked for at once.
    #[builder(default = NonZeroUsize::new(16).unwrap())]
    pub turns_in_flight: NonZeroUsize,
    /// How long a turn that waits keeps its grain busy.
    #[builder(default = Duration::from_millis(1))]
    pub turn_wait: Duration,
    /// How many items a topic is published without waiting for each.
    #[builder(default = 100)]
    pub burst: usize,
    /// How many grains one batch of an activation benchmark touches.
    #[builder(default = NonZeroUsize::new(256).unwrap())]
    pub activations: NonZeroUsize,
    /// How long an activation of the activation benchmarks may receive
    /// nothing before it retires.
    #[builder(default = Duration::from_millis(50))]
    pub idle: Duration,
    /// How long a benchmark waits for idle activations to retire.
    #[builder(default = Duration::from_millis(400))]
    pub retire_wait: Duration,
    /// How many reminders are set at once, one benchmark each.
    #[builder(default = vec![100, 1000])]
    pub reminders: Vec<usize>,
    /// How long after it is set a reminder fires.
    #[builder(default = Duration::from_millis(20))]
    pub reminder_due: Duration,
    /// Worker counts of the multi-threaded runtimes the scheduling benchmarks
    /// compare, besides `workers` and the single-threaded runtime.
    #[builder(default = vec![1, 2])]
    pub scheduling_workers: Vec<usize>,
    /// How many tasks one batch of the spawner benchmarks starts.
    #[builder(default = NonZeroUsize::new(256).unwrap())]
    pub spawns: NonZeroUsize,
    /// Bytes in the messages of the encoding and cross-silo benchmarks, one
    /// benchmark each.
    #[builder(default = vec![32, 16384])]
    pub payloads: Vec<usize>,
    /// How many samples the benchmarks of slow iterations take.
    #[builder(default = 20)]
    pub slow_sample_size: usize,
    /// How far ahead the reminders that must not fire are due.
    #[builder(default = Duration::from_secs(3600))]
    pub reminder_far: Duration,
    /// How long the silos of the cross-silo benchmarks await a reply.
    #[builder(default = Duration::from_secs(5))]
    pub response_timeout: Duration,
    /// How often a benchmark checks for something that is yet to happen.
    #[builder(default = Duration::from_millis(1))]
    pub poll_every: Duration,
    /// How long a benchmark waits for something to happen before it fails.
    #[builder(default = Duration::from_secs(10))]
    pub poll_timeout: Duration,
    /// How many messages each scenario of the allocation harness counts.
    #[builder(default = 10_000)]
    pub allocation_messages: u64,
    /// How many messages each scenario of the allocation harness sends
    /// before it starts counting.
    #[builder(default = 1_000)]
    pub allocation_warmup: u64,
    /// How many requests each scenario of the latency harness records.
    #[builder(default = 200_000)]
    pub latency_requests: u64,
    /// How many requests each scenario of the latency harness sends before
    /// it starts recording.
    #[builder(default = 20_000)]
    pub latency_warmup: u64,
    /// The longest latency the histograms of the latency harness can tell
    /// apart; longer ones are recorded as this.
    #[builder(default = Duration::from_secs(60))]
    pub latency_max: Duration,
    /// How many significant decimal digits the latency histograms keep.
    #[builder(default = 3)]
    pub latency_precision: u8,
    /// How many tables of reminder grains the scan harness reads, one
    /// scenario each, in growing order.
    #[builder(default = vec![10_000, 100_000])]
    pub scanned: Vec<u32>,
    /// How many of them a page holds, one scenario each.
    #[builder(default = [64, 256, 1024].map(|page| NonZeroUsize::new(page).unwrap()).to_vec())]
    pub scan_pages: Vec<NonZeroUsize>,
    /// How many times each scenario of the scan harness reads all tables; it
    /// reports the look in the middle.
    #[builder(default = 5)]
    pub scan_looks: usize,
    /// How many grains a silo holds while its term is renewed, one benchmark
    /// each of the directory benchmarks, in growing order.
    #[builder(default = vec![10, 1000])]
    pub directory_claims: Vec<u64>,
    /// The lease of the silos of the directory benchmarks, which do not
    /// renew it while they measure something else: longer than all the
    /// benchmarks of one backend take.
    #[builder(default = Duration::from_secs(600))]
    pub directory_lease: Duration,
    /// Threads of the runtime that reaches the servers of the directory
    /// benchmarks and forwards their connections.
    #[builder(default = NonZeroUsize::new(1).unwrap())]
    pub fixture_workers: NonZeroUsize,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl BenchConfig {
    /// Short runs of fewer sizes, to see that benchmarks work and roughly
    /// where they stand.
    #[must_use]
    pub fn quick() -> Self {
        Self::builder()
            .measurement_time(Duration::from_secs(1))
            .warm_up_time(Duration::from_millis(300))
            .sample_size(10)
            .slow_sample_size(10)
            .subscribers(vec![1, 100])
            .producers(vec![4])
            .senders(vec![8])
            .grains(vec![1, 64])
            .pipeline(vec![1, 16])
            .reminders(vec![100])
            .payloads(vec![32, 4096])
            .allocation_messages(1000)
            .allocation_warmup(100)
            .latency_requests(5000)
            .latency_warmup(500)
            .scanned(vec![1000])
            .scan_looks(1)
            .directory_claims(vec![10])
            .build()
    }

    /// The profile named by `TEATRO_BENCH_PROFILE`: `quick` or `full`, the
    /// default.
    ///
    /// # Panics
    ///
    /// On any other name.
    #[must_use]
    pub fn from_env() -> Self {
        match std::env::var("TEATRO_BENCH_PROFILE").as_deref() {
            Ok("quick") => Self::quick(),
            Ok("full") | Err(_) => Self::default(),
            Ok(other) => panic!("TEATRO_BENCH_PROFILE is `quick` or `full`, not `{other}`"),
        }
    }

    /// A criterion that measures as this configuration says, and reads its
    /// command line.
    #[must_use]
    pub fn criterion(&self) -> Criterion {
        Criterion::default()
            .measurement_time(self.measurement_time)
            .warm_up_time(self.warm_up_time)
            .sample_size(self.sample_size)
            .configure_from_args()
    }
}

/// Measure `C` in `criterion`: `reserve`, `send` and receive on one thread,
/// `try_send` and `try_recv`, and several producer threads sending through
/// one channel to a single receiver. Time is per message.
///
/// # Panics
///
/// When the channel loses or reorders a message.
pub fn bench_channels<C: Channels>(criterion: &mut Criterion, name: &str, config: &BenchConfig)
where
    C::Sender<u64>: Send,
    C::Receiver<u64>: Send,
{
    let mut group = criterion.benchmark_group(format!("channels/{name}"));
    group.measurement_time(config.measurement_time);
    group.throughput(Throughput::Elements(1));
    let capacity = config.channel_capacity;
    group.bench_function("reserve_send_recv", |bencher| {
        bencher.iter_custom(|iters| {
            let (sender, mut receiver) = C::channel::<u64>(capacity);
            block_on(async {
                let started = Instant::now();
                for i in 0..iters {
                    let permit = C::reserve(&sender).await;
                    C::send(permit.unwrap(), i);
                    let next = poll_fn(|cx| C::poll_recv(&mut receiver, cx)).await;
                    assert_eq!(next, Some(i));
                }
                started.elapsed()
            })
        });
    });
    group.bench_function("try_send_try_recv", |bencher| {
        bencher.iter_custom(|iters| {
            let (sender, mut receiver) = C::channel::<u64>(capacity);
            let started = Instant::now();
            for i in 0..iters {
                assert!(C::try_send(&sender, i).is_ok());
                assert_eq!(C::try_recv(&mut receiver), Some(i));
            }
            started.elapsed()
        });
    });
    for &producers in &config.producers {
        let id = format!("reserve_send_recv/{producers}_producers");
        group.bench_function(id, |bencher| {
            bencher.iter_custom(|total| {
                let (sender, mut receiver) = C::channel::<u64>(capacity);
                let producers = u64::try_from(producers).unwrap();
                let started = Instant::now();
                thread::scope(|scope| {
                    for producer in 0..producers {
                        let sender = sender.clone();
                        let share = total / producers + u64::from(producer < total % producers);
                        scope.spawn(move || {
                            block_on(async {
                                for i in 0..share {
                                    let permit = C::reserve(&sender).await;
                                    C::send(permit.unwrap(), i);
                                }
                            });
                        });
                    }
                    drop(sender);
                    block_on(async {
                        let mut count = 0;
                        while poll_fn(|cx| C::poll_recv(&mut receiver, cx))
                            .await
                            .is_some()
                        {
                            count += 1;
                        }
                        assert_eq!(count, total);
                    });
                });
                started.elapsed()
            });
        });
    }
    group.finish();
}
