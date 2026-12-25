//! Allocations per message of the main paths, counted by `dhat`:
//! request-reply and one-way delivery on one silo to virtual stored, pinned and
//! stateless grains, `call` and `call_into` of a pinned one, a request-reply
//! and one-way messages across the in-memory links of two silos, one topic
//! publish to many subscribers, and starting, stopping and firing a reminder.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]
#![expect(clippy::print_stdout, reason = "the harness prints its table")]

use core::future::Future;
use core::time::Duration;

use dhat::Alloc;
use dhat::HeapStats;
use dhat::Profiler;
use teatro::CallInto;
use teatro::Caller;
use teatro::GrainId;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro_bench::BenchConfig;
use teatro_bench::links::Bump;
use teatro_bench::links::Links;
use teatro_bench::links::TallyApi;
use teatro_bench::links::bump;
use teatro_bench::links::counted as settled;
use teatro_bench::links::read as read_remote;
use teatro_bench::on_silo::Ping;
use teatro_bench::on_silo::PinnedApi;
use teatro_bench::on_silo::Poke;
use teatro_bench::on_silo::Ponged;
use teatro_bench::on_silo::Read;
use teatro_bench::on_silo::Rig;
use teatro_bench::on_silo::ViaPinned;
use teatro_bench::on_silo::ViaStored;
use teatro_bench::on_silo::WorkerApi;
use teatro_bench::on_silo::multi_thread;
use teatro_bench::report::table;
use teatro_bench::topic;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

#[global_allocator]
static ALLOCATOR: Alloc = Alloc;

struct Row {
    name: String,
    messages: u64,
    allocations: u64,
    bytes: u64,
    retained: i128,
}

struct Window {
    messages: u64,
    before: HeapStats,
    after: HeapStats,
}

impl Window {
    fn row(&self, name: impl Into<String>) -> Row {
        Row {
            name: name.into(),
            messages: self.messages,
            allocations: self.after.total_blocks - self.before.total_blocks,
            bytes: self.after.total_bytes - self.before.total_bytes,
            retained: i128::try_from(self.after.curr_bytes).unwrap()
                - i128::try_from(self.before.curr_bytes).unwrap(),
        }
    }
}

async fn counted<F, Fut>(warmup: u64, messages: u64, mut run: F) -> Window
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = ()>,
{
    run(warmup).await;
    let before = HeapStats::get();
    run(messages).await;
    let after = HeapStats::get();
    Window {
        messages,
        before,
        after,
    }
}

macro_rules! kind_rows {
    ($rows:expr, $rig:expr, $config:expr, $name:literal, $module:ident) => {{
        let client = &$rig.client;
        let (warmup, messages) = ($config.allocation_warmup, $config.allocation_messages);
        $rig.inside(|client| async move { $module::ping(&client, 0, 0).await });
        let window = $rig.inside(|client| async move {
            let client = &client;
            counted(warmup, messages, |count| async move {
                for n in 0..count {
                    $module::ping(client, 0, n).await;
                }
            })
            .await
        });
        $rows.push(window.row(concat!($name, "/request_reply")));
        let before = $rig.inside(|client| async move { $module::read(&client, 0).await });
        let window = $rig.inside(|client| async move {
            let client = &client;
            counted(warmup, messages, |count| async move {
                for _ in 0..count {
                    $module::poke(client, 0).await;
                }
                $module::ping(client, 0, 0).await;
            })
            .await
        });
        let after = $rig.inside(|client| async move { $module::read(&client, 0).await });
        assert_eq!(
            after,
            before + warmup + 1 + messages + 1,
            "one-way messages were lost"
        );
        let mut row = window.row(concat!($name, "/one_way"));
        row.messages += 1;
        $rows.push(row);
    }};
}

fn on_silo(config: &BenchConfig, rows: &mut Vec<Row>) {
    let rig = Rig::start(config, None);
    kind_rows!(rows, rig, config, "local/virtual_stored", ViaStored);
    kind_rows!(rows, rig, config, "local/pinned", ViaPinned);
    let client = &rig.client;
    let (warmup, messages) = (config.allocation_warmup, config.allocation_messages);
    let window = rig.inside(|client| async move {
        let client = &client;
        counted(warmup, messages, |count| async move {
            for _ in 0..count {
                let asked = client
                    .request(&GrainId::<WorkerApi>::new(0), Read)
                    .await
                    .unwrap();
                assert_eq!(asked.reply().await, Ok(7));
            }
        })
        .await
    });
    rows.push(window.row("local/stateless/request_reply"));
    let window = rig.inside(|client| async move {
        let client = &client;
        counted(warmup, messages, |count| async move {
            let pinged = GrainId::new(0);
            let mut client = client.clone();
            for n in 0..count {
                let pong = Caller::<PinnedApi, _>::call(&mut client, &pinged, Ping(n)).await;
                assert_eq!(pong.unwrap().await, Ok(n));
            }
        })
        .await
    });
    rows.push(window.row("local/pinned/call"));
    let window = rig.inside(|client| async move {
        let client = &client;
        counted(warmup, messages, |count| async move {
            let (pinged, told) = (GrainId::new(0), GrainId::new(1));
            let mut client = client.clone();
            let before = ViaPinned::read(&client, 1).await;
            for n in 0..count {
                let called = CallInto::<PinnedApi, _, PinnedApi, Ponged>::call_into(
                    &mut client,
                    &pinged,
                    Ping(n),
                    &told,
                    n,
                );
                called.await.unwrap();
            }
            while ViaPinned::read(&client, 1).await < before + count {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
    });
    rows.push(window.row("local/pinned/call_into"));
}

/// Start the reminder `name` of pinned grain `key`, due long after the
/// benchmark ends.
async fn start_reminder(
    client: &teatro_silo::Client<teatro_bench::on_silo::Node>,
    key: u32,
    name: &'static str,
) {
    let reminder =
        GrainId::<SetReminderApi<PinnedApi>>::new((GrainId::new(key), ReminderName::new(name)));
    let start = Start::new(Schedule::once(Duration::from_secs(3600)), Poke.into());
    let asked = client.request(&reminder, start).await.unwrap();
    assert_eq!(asked.reply().await, Ok(()));
}

/// Stop the reminder `name` of pinned grain `key`.
async fn stop_reminder(
    client: &teatro_silo::Client<teatro_bench::on_silo::Node>,
    key: u32,
    name: &'static str,
) {
    let reminder =
        GrainId::<SetReminderApi<PinnedApi>>::new((GrainId::new(key), ReminderName::new(name)));
    let asked = client.request(&reminder, Stop).await.unwrap();
    assert_eq!(asked.reply().await, Ok(()));
}

fn names(count: u64) -> &'static [&'static str] {
    let names: Vec<&'static str> = (0..count)
        .map(|n| &*Box::leak(format!("reminder-{n}").into_boxed_str()))
        .collect();
    names.leak()
}

fn reminders(config: &BenchConfig, rows: &mut Vec<Row>) {
    let (warmup, messages) = (config.allocation_warmup, config.allocation_messages);
    // One pinned grain per reminder started on a new target, and grain 0.
    let targets = usize::try_from(warmup + messages).unwrap() + 1;
    let rig = Rig::start(
        &BenchConfig {
            grains: vec![targets],
            ..config.clone()
        },
        None,
    );
    let client = &rig.client;
    let window = rig.inside(|client| async move {
        let client = &client;
        let mut next = 1;
        counted(warmup, messages, move |count| {
            let first = next;
            next += u32::try_from(count).unwrap();
            async move {
                for key in first..first + u32::try_from(count).unwrap() {
                    start_reminder(client, key, "first").await;
                }
            }
        })
        .await
    });
    rows.push(window.row("timers/start_on_a_new_target"));
    let window = rig.inside(|client| async move {
        let client = &client;
        let mut next = 1;
        counted(warmup, messages, move |count| {
            let first = next;
            next += u32::try_from(count).unwrap();
            async move {
                for key in first..first + u32::try_from(count).unwrap() {
                    stop_reminder(client, key, "first").await;
                }
            }
        })
        .await
    });
    rows.push(window.row("timers/stop_the_only_one_of_a_target"));
    let window = rig.inside(|client| async move {
        let client = &client;
        let reminder =
            GrainId::<SetReminderApi<PinnedApi>>::new((GrainId::new(0), ReminderName::new("beat")));
        let period = Duration::from_millis(1);
        let start = Start::new(Schedule::every(period), Poke.into());
        let asked = client.request(&reminder, start).await.unwrap();
        assert_eq!(asked.reply().await, Ok(()));
        let fired = |at_least: u64| async move {
            loop {
                let count = ViaPinned::read(client, 0).await;
                if count >= at_least {
                    return count;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let warm = fired(warmup).await;
        let before = HeapStats::get();
        let after_warm = ViaPinned::read(client, 0).await;
        let done = fired(after_warm + messages).await;
        let after = HeapStats::get();
        let asked = client.request(&reminder, Stop).await.unwrap();
        assert_eq!(asked.reply().await, Ok(()));
        assert!(warm >= warmup);
        Window {
            messages: done - after_warm,
            before,
            after,
        }
    });
    rows.push(window.row("timers/fire_a_periodic_timer"));
    let names = names(warmup + messages);
    let window = rig.inside(|client| async move {
        let client = &client;
        start_reminder(client, 0, "first").await;
        let mut next = 0;
        counted(warmup, messages, move |count| {
            let first = next;
            next += usize::try_from(count).unwrap();
            async move {
                for name in &names[first..next_of(first, count)] {
                    start_reminder(client, 0, name).await;
                }
            }
        })
        .await
    });
    rows.push(window.row("timers/start_another_on_the_same_target"));
}

fn next_of(first: usize, count: u64) -> usize {
    first + usize::try_from(count).unwrap()
}

fn remote(config: &BenchConfig, rows: &mut Vec<Row>) {
    let links = Links::start(config);
    let client = links.remote;
    let (warmup, messages) = (config.allocation_warmup, config.allocation_messages);
    let before = links.inside(|client| async move { read_remote(&client, 0).await.0 });
    let window = links.inside(|client| async move {
        let client = &client;
        counted(warmup, messages, |count| async move {
            for _ in 0..count {
                bump(client, 0, 1).await;
            }
        })
        .await
    });
    let after = links.inside(|client| async move { read_remote(&client, 0).await.0 });
    assert_eq!(
        u64::from(after),
        u64::from(before) + warmup + messages,
        "requests were lost"
    );
    rows.push(window.row("cluster_channels/remote/request_reply"));
    let window = links.inside(|client| async move {
        let client = &client;
        counted(warmup, messages, |count| async move {
            let first = read_remote(client, 1).await.0;
            for _ in 0..count {
                let sent = client.post(&GrainId::<TallyApi>::new(1), Bump(1)).await;
                assert!(sent.is_ok(), "a one-way message came back");
            }
            let expected = first + u32::try_from(count).unwrap();
            let every = Duration::from_millis(1);
            settled(client, 1, expected, every, Duration::from_secs(10)).await;
        })
        .await
    });
    rows.push(window.row("cluster_channels/remote/one_way"));
}

async fn publish_all(
    client: &teatro_silo::Client<topic::Node>,
    inbox: &mut topic::Inbox,
    subscribers: usize,
    count: u64,
) {
    for item in 0..count {
        topic::publish(client, 1, u32::try_from(item & 0xffff).unwrap()).await;
        topic::heard(inbox, subscribers).await;
    }
}

fn topic(config: &BenchConfig, rows: &mut Vec<Row>) {
    for &subscribers in &config.subscribers {
        let runtime = multi_thread(config.workers.get());
        let (sink, inbox) = TokioChannels::channel::<()>(Capacity::Unbounded);
        let client = topic::start(Tokio::new(runtime.handle().clone()), sink);
        let members = u32::try_from(subscribers).unwrap();
        let publishes = (config.allocation_messages / u64::from(members)).max(1);
        let warmup = (config.allocation_warmup / u64::from(members)).max(1);
        let window = runtime
            .block_on(runtime.spawn(async move {
                let mut inbox = inbox;
                for key in 0..members {
                    topic::listen(client, key, 1).await;
                }
                topic::publish(client, 1, 0).await;
                topic::heard(&mut inbox, subscribers).await;
                publish_all(client, &mut inbox, subscribers, warmup).await;
                let before = HeapStats::get();
                publish_all(client, &mut inbox, subscribers, publishes).await;
                let after = HeapStats::get();
                Window {
                    messages: publishes,
                    before,
                    after,
                }
            }))
            .unwrap();
        rows.push(window.row(format!("topic/{subscribers}_subscribers/per_publish")));
        let mut per_delivery = window.row(format!("topic/{subscribers}_subscribers/per_delivery"));
        per_delivery.messages *= u64::from(members);
        rows.push(per_delivery);
    }
}

fn main() {
    let filter = std::env::args().skip(1).find(|arg| !arg.starts_with('-'));
    let config = BenchConfig::from_env();
    let _profiler = Profiler::builder().testing().build();
    let mut rows = Vec::new();
    on_silo(&config, &mut rows);
    remote(&config, &mut rows);
    topic(&config, &mut rows);
    reminders(&config, &mut rows);
    let cells: Vec<Vec<String>> = rows
        .iter()
        .filter(|row| {
            filter
                .as_ref()
                .is_none_or(|filter| row.name.contains(filter))
        })
        .map(|row| {
            let per = |total: u64| {
                let tenths = total * 10 / row.messages;
                format!("{}.{}", tenths / 10, tenths % 10)
            };
            vec![
                row.name.clone(),
                row.messages.to_string(),
                per(row.allocations),
                per(row.bytes),
                row.retained.to_string(),
            ]
        })
        .collect();
    println!("allocations counted by dhat, which replaces jemalloc in this harness");
    println!(
        "messages per scenario: {} (after {} of warm-up), workers: {}",
        config.allocation_messages, config.allocation_warmup, config.workers
    );
    println!();
    println!(
        "{}",
        table(
            &[
                "scenario",
                "messages",
                "allocs/msg",
                "bytes/msg",
                "retained bytes"
            ],
            &cells
        )
    );
    println!();
    println!(
        "peak live bytes of the process: {}",
        HeapStats::get().max_bytes
    );
}
