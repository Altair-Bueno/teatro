//! Latency percentiles of request-reply under contention on the
//! multi-threaded tokio binding, driven from tasks inside the runtime: many
//! senders to one grain, and one sender spreading requests over many grains.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]
#![expect(clippy::print_stdout, reason = "the harness prints its table")]

use core::time::Duration;
use std::time::Instant;

use futures_util::future::join_all;
use hdrhistogram::Histogram;
use teatro_bench::BenchConfig;
use teatro_bench::on_silo::Rig;
use teatro_bench::on_silo::ViaPinned;
use teatro_bench::on_silo::ViaStored;
use teatro_bench::on_silo::key;
use teatro_bench::report::table;

teatro_bench::use_jemalloc!();

struct Scenario {
    name: String,
    samples: Histogram<u64>,
    elapsed: Duration,
}

fn histogram(config: &BenchConfig) -> Histogram<u64> {
    let max = u64::try_from(config.latency_max.as_nanos()).unwrap();
    Histogram::new_with_bounds(1, max, config.latency_precision).unwrap()
}

fn record(samples: &mut Histogram<u64>, latency: Duration) {
    samples.saturating_record(u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX));
}

macro_rules! kind_scenarios {
    ($scenarios:expr, $rig:expr, $config:expr, $name:literal, $module:ident) => {{
        let rig: &Rig = $rig;
        let config: &BenchConfig = $config;
        let client = &rig.client;
        for &senders in &config.senders {
            let name = format!("{}/many_senders_one_grain/{senders}_senders", $name);
            let mut best = None;
            for requests in [config.latency_warmup, config.latency_requests] {
                let empty = histogram(config);
                let senders = u64::try_from(senders).unwrap();
                let (samples, elapsed) = rig.inside(|client| async move {
                    let client = &client;
                    let started = Instant::now();
                    let tasks: Vec<_> = (0..senders)
                        .map(|sender| {
                            let share = requests / senders + u64::from(sender < requests % senders);
                            let mut samples = empty.clone();
                            tokio::spawn(async move {
                                for n in 0..share {
                                    let asked = Instant::now();
                                    $module::ping(client, 0, n).await;
                                    record(&mut samples, asked.elapsed());
                                }
                                samples
                            })
                        })
                        .collect();
                    let mut merged = empty;
                    for task in tasks {
                        merged.add(task.await.unwrap()).unwrap();
                    }
                    (merged, started.elapsed())
                });
                assert_eq!(samples.len(), requests, "requests were not recorded");
                best = Some((samples, elapsed));
            }
            let (samples, elapsed) = best.unwrap();
            $scenarios.push(Scenario {
                name,
                samples,
                elapsed,
            });
        }
        for &grains in &config.grains {
            let name = format!("{}/one_sender_many_grains/{grains}_grains", $name);
            let window = u64::try_from(config.in_flight.get()).unwrap();
            let grains_modulo = u64::try_from(grains).unwrap();
            rig.inside(|client| async move {
                join_all((0..grains).map(|grain| $module::ping(&client, key(grain), 0))).await
            });
            let mut best = None;
            for requests in [config.latency_warmup, config.latency_requests] {
                let empty = histogram(config);
                let (samples, elapsed) = rig.inside(|client| async move {
                    let client = &client;
                    let mut samples = empty;
                    let started = Instant::now();
                    let mut sent = 0;
                    while sent < requests {
                        let burst = window.min(requests - sent);
                        let latencies = join_all((sent..sent + burst).map(|n| async move {
                            let asked = Instant::now();
                            $module::ping(
                                client,
                                key(usize::try_from(n % grains_modulo).unwrap()),
                                n,
                            )
                            .await;
                            asked.elapsed()
                        }))
                        .await;
                        for latency in latencies {
                            record(&mut samples, latency);
                        }
                        sent += burst;
                    }
                    (samples, started.elapsed())
                });
                assert_eq!(samples.len(), requests, "requests were not recorded");
                best = Some((samples, elapsed));
            }
            let (samples, elapsed) = best.unwrap();
            $scenarios.push(Scenario {
                name,
                samples,
                elapsed,
            });
        }
    }};
}

fn micros(nanos: u64) -> String {
    let tenths = nanos / 100;
    format!("{}.{}", tenths / 10, tenths % 10)
}

fn main() {
    let filter = std::env::args().skip(1).find(|arg| !arg.starts_with('-'));
    let config = BenchConfig::from_env();
    let rig = Rig::start(&config, None);
    let mut scenarios = Vec::new();
    kind_scenarios!(scenarios, &rig, &config, "virtual_stored", ViaStored);
    kind_scenarios!(scenarios, &rig, &config, "pinned", ViaPinned);
    let cells: Vec<Vec<String>> = scenarios
        .iter()
        .filter(|scenario| {
            filter
                .as_ref()
                .is_none_or(|filter| scenario.name.contains(filter))
        })
        .map(|scenario| {
            let samples = &scenario.samples;
            let rate =
                u128::from(samples.len()) * 1_000_000_000 / scenario.elapsed.as_nanos().max(1);
            vec![
                scenario.name.clone(),
                samples.len().to_string(),
                micros(samples.value_at_quantile(0.5)),
                micros(samples.value_at_quantile(0.9)),
                micros(samples.value_at_quantile(0.99)),
                micros(samples.value_at_quantile(0.999)),
                micros(samples.max()),
                rate.to_string(),
            ]
        })
        .collect();
    println!(
        "allocator: {}, workers: {}, requests per scenario: {} (after {} of warm-up)",
        teatro_bench::allocator::NAME,
        config.workers,
        config.latency_requests,
        config.latency_warmup,
    );
    println!("latencies in microseconds, from sending a request to receiving its reply");
    println!();
    println!(
        "{}",
        table(
            &[
                "scenario",
                "requests",
                "p50",
                "p90",
                "p99",
                "p99.9",
                "max",
                "requests/s"
            ],
            &cells
        )
    );
}
