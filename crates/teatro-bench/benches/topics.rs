//! Topic fan-out throughput on the multi-threaded tokio binding: items
//! published without waiting for each, to topics of many subscribers.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use std::time::Instant;

use criterion::Criterion;
use criterion::Throughput;
use futures_util::future::join_all;
use teatro_bench::BenchConfig;
use teatro_bench::topic::heard;
use teatro_bench::topic::listen;
use teatro_bench::topic::publish;
use teatro_bench::topic::start;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;

teatro_bench::select_allocator!();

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
