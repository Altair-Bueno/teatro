//! Benchmarks of teatro: delivery to a local grain, topic fan-out, and the
//! cost of a [`Channels`] implementation, which any binding can be measured
//! with through [`bench_channels`].

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

pub mod adapters;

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
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self::builder().build()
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
