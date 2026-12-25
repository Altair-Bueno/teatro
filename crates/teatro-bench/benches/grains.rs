//! What a silo does for its own grains on the multi-threaded tokio binding:
//! delivery from outside the runtime, from a task in it and from another
//! grain, contention, read turns against write turns, activation, the spawner
//! grain, and what it costs that a grain runs on another thread than its
//! caller.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::future::poll_fn;
use core::time::Duration;
use std::time::Instant;

use criterion::BenchmarkGroup;
use criterion::Criterion;
use criterion::Throughput;
use criterion::measurement::WallTime;
use futures_util::future::join_all;
use teatro::GrainId;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro_bench::BenchConfig;
use teatro_bench::on_silo::Bump;
use teatro_bench::on_silo::Drive;
use teatro_bench::on_silo::DriverApi;
use teatro_bench::on_silo::Node;
use teatro_bench::on_silo::Read;
use teatro_bench::on_silo::Rig;
use teatro_bench::on_silo::TallyApi;
use teatro_bench::on_silo::Target;
use teatro_bench::on_silo::ViaPinned;
use teatro_bench::on_silo::ViaStored;
use teatro_bench::on_silo::WorkerApi;
use teatro_bench::on_silo::current_thread;
use teatro_bench::on_silo::key;
use teatro_bench::on_silo::multi_thread;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::SendTask;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

teatro_bench::use_jemalloc!();

const BINDING: &str = "tokio_multi_thread";
fn elements(group: &mut BenchmarkGroup<'_, WallTime>, n: usize) {
    group.throughput(Throughput::Elements(u64::try_from(n).unwrap()));
}

macro_rules! kind_benches {
    ($group:expr, $rig:expr, $name:literal, $module:ident, $target:expr) => {{
        let rig: &Rig = $rig;
        let client = &rig.client;
        let group: &mut BenchmarkGroup<'_, WallTime> = $group;
        rig.inside(|client| async move { $module::ping(&client, 0, 0).await });
        group.bench_function(concat!($name, "/request_reply/outside"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.runtime.block_on(async {
                    let started = Instant::now();
                    for n in 0..iters {
                        $module::ping(client, 0, n).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/request_reply/inside_client"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let started = Instant::now();
                    for n in 0..iters {
                        $module::ping(&client, 0, n).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/request_reply/grain_to_grain"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let drive = Drive {
                        target: $target,
                        ops: iters,
                        depth: 1,
                        one_way: false,
                    };
                    let started = Instant::now();
                    let asked = client
                        .request(&GrainId::<DriverApi>::new(0), drive)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(iters));
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/query/outside"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.runtime.block_on(async {
                    let expected = $module::read(client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        assert_eq!($module::read(client, 0).await, expected);
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/query/inside_client"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let expected = $module::read(&client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        assert_eq!($module::read(&client, 0).await, expected);
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/one_way/outside"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.runtime.block_on(async {
                    let before = $module::read(client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        $module::poke(client, 0).await;
                    }
                    $module::ping(client, 0, 0).await;
                    let elapsed = started.elapsed();
                    assert_eq!($module::read(client, 0).await, before + iters + 1);
                    elapsed
                })
            });
        });
        group.bench_function(concat!($name, "/one_way/inside_client"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let before = $module::read(&client, 0).await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        $module::poke(&client, 0).await;
                    }
                    $module::ping(&client, 0, 0).await;
                    let elapsed = started.elapsed();
                    assert_eq!($module::read(&client, 0).await, before + iters + 1);
                    elapsed
                })
            });
        });
        group.bench_function(concat!($name, "/one_way/grain_to_grain"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let before = $module::read(&client, 0).await;
                    let drive = Drive {
                        target: $target,
                        ops: iters,
                        depth: 1,
                        one_way: true,
                    };
                    let started = Instant::now();
                    let asked = client
                        .request(&GrainId::<DriverApi>::new(0), drive)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(iters));
                    let elapsed = started.elapsed();
                    assert_eq!($module::read(&client, 0).await, before + iters + 1);
                    elapsed
                })
            });
        });
    }};
}

fn on_silo_delivery(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let client = &rig.client;
    let mut group = criterion.benchmark_group(format!("local/{BINDING}"));
    group.throughput(Throughput::Elements(1));
    kind_benches!(
        &mut group,
        &rig,
        "virtual_stored",
        ViaStored,
        Target::Stored
    );
    kind_benches!(&mut group, &rig, "pinned", ViaPinned, Target::Pinned);
    group.bench_function("stateless/request_reply/outside", |bencher| {
        bencher.iter_custom(|iters| {
            rig.runtime.block_on(async {
                let started = Instant::now();
                for _ in 0..iters {
                    let asked = client
                        .request(&GrainId::<WorkerApi>::new(0), Read)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(7));
                }
                started.elapsed()
            })
        });
    });
    group.bench_function("stateless/request_reply/inside_client", |bencher| {
        bencher.iter_custom(|iters| {
            rig.inside(|client| async move {
                let started = Instant::now();
                for _ in 0..iters {
                    let asked = client
                        .request(&GrainId::<WorkerApi>::new(0), Read)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(7));
                }
                started.elapsed()
            })
        });
    });
    group.finish();
}

macro_rules! contention_benches {
    ($group:expr, $rig:expr, $config:expr, $name:literal, $module:ident) => {{
        let rig: &Rig = $rig;
        let config: &BenchConfig = $config;
        let group: &mut BenchmarkGroup<'_, WallTime> = $group;
        for &senders in &config.senders {
            group.throughput(Throughput::Elements(1));
            group.bench_function(
                format!("{}/many_senders_one_grain/{senders}_senders", $name),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        rig.inside(|client| async move {
                            let senders = u64::try_from(senders).unwrap();
                            let started = Instant::now();
                            let tasks = (0..senders).map(|sender| {
                                let share = iters / senders + u64::from(sender < iters % senders);
                                let client = client.clone();
                                tokio::spawn(async move {
                                    for n in 0..share {
                                        $module::ping(&client, 0, n).await;
                                    }
                                })
                            });
                            for task in tasks.collect::<Vec<_>>() {
                                task.await.unwrap();
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
        for &grains in &config.grains {
            group.throughput(Throughput::Elements(1));
            let window = config.in_flight.get();
            rig.inside(|client| async move {
                join_all((0..grains).map(|grain| $module::ping(&client, key(grain), 0))).await
            });
            group.bench_function(
                format!("{}/one_sender_many_grains/{grains}_grains", $name),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        rig.inside(|client| async move {
                            let started = Instant::now();
                            let mut sent = 0;
                            while sent < iters {
                                let burst = u64::try_from(window).unwrap().min(iters - sent);
                                join_all((sent..sent + burst).map(|n| {
                                    $module::ping(
                                        &client,
                                        key(usize::try_from(n).unwrap() % grains),
                                        n,
                                    )
                                }))
                                .await;
                                sent += burst;
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
        for &depth in &config.pipeline {
            group.throughput(Throughput::Elements(u64::try_from(depth).unwrap()));
            group.bench_function(
                format!("{}/pipeline_one_grain/{depth}_in_flight", $name),
                |bencher| {
                    bencher.iter_custom(|iters| {
                        rig.inside(|client| async move {
                            let started = Instant::now();
                            for round in 0..iters {
                                $module::ping_all(&client, 0, depth, round).await;
                            }
                            started.elapsed()
                        })
                    });
                },
            );
        }
    }};
}

fn contention(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let mut group = criterion.benchmark_group(format!("contention/{BINDING}"));
    contention_benches!(&mut group, &rig, config, "virtual_stored", ViaStored);
    contention_benches!(&mut group, &rig, config, "pinned", ViaPinned);
    group.finish();
}

macro_rules! turn_benches {
    ($group:expr, $rig:expr, $config:expr, $name:literal, $module:ident) => {{
        let rig: &Rig = $rig;
        let config: &BenchConfig = $config;
        let group: &mut BenchmarkGroup<'_, WallTime> = $group;
        let turns = config.turns_in_flight.get();
        let wait = config.turn_wait;
        elements(group, turns);
        rig.inside(|client| async move { $module::ping(&client, 0, 0).await });
        group.bench_function(concat!($name, "/cheap/read"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let started = Instant::now();
                    for _ in 0..iters {
                        $module::read_all(&client, 0, turns).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/cheap/write"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let started = Instant::now();
                    for round in 0..iters {
                        $module::ping_all(&client, 0, turns, round).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/wait/read"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let started = Instant::now();
                    for _ in 0..iters {
                        join_all((0..turns).map(|_| $module::hold(&client, 0, wait))).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(concat!($name, "/wait/write"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let started = Instant::now();
                    for _ in 0..iters {
                        join_all((0..turns).map(|_| $module::pause(&client, 0, wait))).await;
                    }
                    started.elapsed()
                })
            });
        });
    }};
}

fn turns(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let mut group = criterion.benchmark_group(format!("turns/{BINDING}"));
    group.sample_size(config.slow_sample_size);
    turn_benches!(&mut group, &rig, config, "virtual_stored", ViaStored);
    turn_benches!(&mut group, &rig, config, "pinned", ViaPinned);
    group.finish();
}

async fn bump_all(client: &Client<Node>, keys: core::ops::Range<u32>, round: u64) {
    let mut asking = Vec::new();
    for key in keys {
        let asked = client
            .request(&GrainId::<TallyApi>::new(key), Bump)
            .await
            .unwrap();
        asking.push(asked);
    }
    for asked in asking {
        let (bumps, activations) = asked.reply().await.unwrap();
        assert_eq!(bumps, round, "a grain lost state");
        assert!(activations >= 1);
    }
}

async fn bump_each(
    client: &Client<Node>,
    keys: core::ops::Range<u32>,
    round: u64,
    activations: Option<u64>,
) {
    for key in keys {
        let asked = client
            .request(&GrainId::<TallyApi>::new(key), Bump)
            .await
            .unwrap();
        let (bumps, activated) = asked.reply().await.unwrap();
        assert_eq!(bumps, round, "a grain lost state");
        if let Some(expected) = activations {
            assert_eq!(activated, expected, "a grain was not activated as expected");
        }
    }
}

fn activation(criterion: &mut Criterion, config: &BenchConfig) {
    let batch = config.activations.get();
    let batch_keys = key(batch);
    let idle = config.idle;
    let retire_wait = config.retire_wait;
    let mut group = criterion.benchmark_group(format!("activation/{BINDING}"));
    group.sample_size(config.slow_sample_size);
    elements(&mut group, batch);

    let warm = Rig::start(config, None);
    warm.inside(|client| async move { bump_all(&client, 0..batch_keys, 1).await });
    let mut round = 1;
    group.bench_function(format!("warm/{batch}_grains"), |bencher| {
        bencher.iter_custom(|iters| {
            let rounds = round..round + iters;
            round += iters;
            warm.inside(|client| async move {
                let started = Instant::now();
                for round in rounds {
                    bump_each(&client, 0..batch_keys, round + 1, Some(1)).await;
                }
                started.elapsed()
            })
        });
    });

    let fresh = Rig::start(config, Some(idle));
    let mut next = 0;
    group.bench_function(format!("cold_new/{batch}_grains"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                let keys = next..next + batch_keys;
                next += batch_keys;
                elapsed += fresh.inside(|client| async move {
                    let started = Instant::now();
                    bump_each(&client, keys, 1, Some(1)).await;
                    started.elapsed()
                });
            }
            elapsed
        });
    });

    let reloading = Rig::start(config, Some(idle));
    reloading.inside(|client| async move { bump_all(&client, 0..batch_keys, 1).await });
    let sentinel = batch_keys;
    reloading.inside(|client| async move {
        bump_each(&client, sentinel..sentinel + 1, 1, Some(1)).await;
    });
    let (mut round, mut probes, mut probed_activations) = (1, 1, 1);
    group.bench_function(format!("cold_reload/{batch}_grains"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                loop {
                    std::thread::sleep(retire_wait);
                    probes += 1;
                    let expected = probes;
                    let activations = reloading.inside(|client| async move {
                        let asked = client
                            .request(&GrainId::<TallyApi>::new(sentinel), Bump)
                            .await
                            .unwrap();
                        let (bumps, activations) = asked.reply().await.unwrap();
                        assert_eq!(bumps, expected, "the sentinel lost state");
                        activations
                    });
                    let retired = activations == probed_activations + 1;
                    probed_activations = activations;
                    if retired {
                        break;
                    }
                }
                round += 1;
                let expected = round;
                elapsed += reloading.inside(|client| async move {
                    let started = Instant::now();
                    bump_each(&client, 0..batch_keys, expected, Some(expected)).await;
                    started.elapsed()
                });
            }
            elapsed
        });
    });
    group.finish();
}

fn task(sink: <TokioChannels as teatro_silo::Channels>::Sender<()>) -> SendTask {
    Box::pin(async move {
        let _receiver_gone = TokioChannels::try_send(&sink, ());
    })
}

type Completions = <TokioChannels as teatro_silo::Channels>::Receiver<()>;

async fn completed(receiver: &mut Completions, count: usize) {
    for _ in 0..count {
        let next = poll_fn(|cx| TokioChannels::poll_recv(receiver, cx)).await;
        assert_eq!(next, Some(()));
    }
}

fn spawner(criterion: &mut Criterion, config: &BenchConfig) {
    let rig = Rig::start(config, None);
    let binding = Tokio::new(rig.runtime.handle().clone());
    let batch = config.spawns.get();
    let mut group = criterion.benchmark_group(format!("spawner/{BINDING}"));
    elements(&mut group, batch);
    let (sink, receiver) = TokioChannels::channel::<()>(Capacity::Unbounded);
    let mut receiver = Some(receiver);
    let spawner = GrainId::<SpawnApi<SendTask>>::new(());
    group.bench_function(format!("via_grain/{batch}_tasks"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut inbox = receiver.take().unwrap();
            let sink = sink.clone();
            let spawner = spawner.clone();
            let (elapsed, inbox) = rig.inside(|client| async move {
                let started = Instant::now();
                for _ in 0..iters {
                    for _ in 0..batch {
                        client
                            .post(&spawner, Spawn(task(sink.clone())))
                            .await
                            .unwrap();
                    }
                    completed(&mut inbox, batch).await;
                }
                (started.elapsed(), inbox)
            });
            receiver = Some(inbox);
            elapsed
        });
    });
    group.bench_function(format!("direct/{batch}_tasks"), |bencher| {
        bencher.iter_custom(|iters| {
            let mut inbox = receiver.take().unwrap();
            let sink = sink.clone();
            let binding = binding.clone();
            let (elapsed, inbox) = rig.inside(|_| async move {
                let started = Instant::now();
                for _ in 0..iters {
                    for _ in 0..batch {
                        drop(binding.spawn(task(sink.clone())));
                    }
                    completed(&mut inbox, batch).await;
                }
                (started.elapsed(), inbox)
            });
            receiver = Some(inbox);
            elapsed
        });
    });
    group.finish();
}

fn scheduling(criterion: &mut Criterion, config: &BenchConfig) {
    let window = config.in_flight.get();
    let mut counts = config.scheduling_workers.clone();
    counts.push(config.workers.get());
    counts.sort_unstable();
    counts.dedup();
    let mut runtimes = vec![(
        "tokio_current_thread",
        "1_thread".to_owned(),
        current_thread(),
    )];
    runtimes.extend(counts.into_iter().map(|workers| {
        let name = if workers == 1 {
            "1_worker".to_owned()
        } else {
            format!("{workers}_workers")
        };
        ("tokio_multi_thread", name, multi_thread(workers))
    }));
    for (binding, parameter, runtime) in runtimes {
        let rig = Rig::start_on(runtime, config, None);
        rig.inside(|client| async move {
            join_all((0..window).map(|grain| ViaStored::ping(&client, key(grain), 0))).await
        });
        let mut group = criterion.benchmark_group(format!("scheduling/{binding}"));
        group.throughput(Throughput::Elements(1));
        group.bench_function(format!("request_reply_one_grain/{parameter}"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let started = Instant::now();
                    for n in 0..iters {
                        ViaStored::ping(&client, 0, n).await;
                    }
                    started.elapsed()
                })
            });
        });
        group.bench_function(
            format!("request_reply_many_grains/{parameter}"),
            |bencher| {
                bencher.iter_custom(|iters| {
                    rig.inside(|client| async move {
                        let started = Instant::now();
                        let mut sent = 0;
                        while sent < iters {
                            let burst = u64::try_from(window).unwrap().min(iters - sent);
                            join_all((sent..sent + burst).map(|n| {
                                ViaStored::ping(
                                    &client,
                                    key(usize::try_from(n).unwrap() % window),
                                    n,
                                )
                            }))
                            .await;
                            sent += burst;
                        }
                        started.elapsed()
                    })
                });
            },
        );
        group.bench_function(format!("grain_to_grain_chain/{parameter}"), |bencher| {
            bencher.iter_custom(|iters| {
                rig.inside(|client| async move {
                    let drive = Drive {
                        target: Target::Stored,
                        ops: iters,
                        depth: 1,
                        one_way: false,
                    };
                    let started = Instant::now();
                    let asked = client
                        .request(&GrainId::<DriverApi>::new(0), drive)
                        .await
                        .unwrap();
                    assert_eq!(asked.reply().await, Ok(iters));
                    started.elapsed()
                })
            });
        });
        group.finish();
    }
}

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    on_silo_delivery(&mut criterion, &config);
    contention(&mut criterion, &config);
    turns(&mut criterion, &config);
    activation(&mut criterion, &config);
    spawner(&mut criterion, &config);
    scheduling(&mut criterion, &config);
    criterion.final_summary();
}
