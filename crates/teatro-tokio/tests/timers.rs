//! Timers on both bindings: periodic deliveries, replacement and stopping,
//! and a client awaiting replies from a thread outside the runtime.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::sync::mpsc;

use duplicate::duplicate;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::runtime::Also;
use teatro::runtime::Decode as _;
use teatro::runtime::Encode;
use teatro::runtime::Postcard;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;
use teatro::system::TimerApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::ClockFlavor;
use teatro_silo::Handled;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::MemoryStores;
use teatro_silo::Pacing;
use teatro_silo::Reminders;
use teatro_silo::RemindersApi;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Spawn;
use teatro_silo::TimerHosts;
use teatro_silo::TimersConfig;
use teatro_silo::local;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use teatro_tokio::TokioLocal;

#[teatro::interface(
    name = "test.ticks",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
trait TickApi {
    fn tick() -> u32;
}

/// Counts the ticks it receives and reports each on a channel.
#[derive(Dispatch, LocalDispatch)]
struct Ticks {
    count: u32,
    ticked: mpsc::Sender<()>,
}

/// The ticks the test has seen so far.
struct Seen {
    ticked: mpsc::Receiver<()>,
    count: u32,
}

impl Seen {
    fn now(&mut self) -> u32 {
        for () in self.ticked.try_iter() {
            self.count += 1;
        }
        self.count
    }
}

fn ticks() -> (Ticks, Seen) {
    let (ticked, seen) = mpsc::channel();
    (
        Ticks { count: 0, ticked },
        Seen {
            ticked: seen,
            count: 0,
        },
    )
}

impl Grain for Ticks {
    type Interface = TickApi;
    type Error = Infallible;
}

impl Pinned for Ticks {}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<C> handle_trait<Tick, C> for Ticks {
        fn handle(&mut self, _: Tick, _: &mut C) -> impl Future<Output = Result<u32, Infallible>> maybe_send {
            self.count += 1;
            let _test_gone = self.ticked.send(());
            ready(Ok(self.count))
        }
    }
}

struct Clocks<B: Binding, K: ClockFlavor> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<K::Task>, Self>,
    ticks: Host<TickApi, Self>,
    timers: TimerHosts<TickApi, Self>,
    clock: Host<ClockApi<K>, Self>,
}

impl<B: Binding, K: ClockFlavor> Silo for Clocks<B, K> {
    type Binding = B;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl<B: Binding, K: ClockFlavor> Route<SpawnApi<K::Task>> for Clocks<B, K> {
    type Mail = <SpawnApi<K::Task> as GrainInterface>::Request;
    type Implements = Also<SpawnApi<K::Task>, Infallible>;

    fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
        match request {
            Also::Here(request) => request,
            Also::There(never) => match never {},
        }
    }

    fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
        Also::Here(mail)
    }

    fn host(&self) -> &Host<SpawnApi<K::Task>, Self> {
        &self.spawner
    }
}

impl<B: Binding, K: ClockFlavor> Route<TickApi> for Clocks<B, K> {
    type Mail = <TickApi as GrainInterface>::Request;
    type Implements = Also<TickApi, Infallible>;

    fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
        match request {
            Also::Here(request) => request,
            Also::There(never) => match never {},
        }
    }

    fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
        Also::Here(mail)
    }

    fn host(&self) -> &Host<TickApi, Self> {
        &self.ticks
    }
}

impl<B: Binding, K: ClockFlavor> Route<TimerApi<TickApi>> for Clocks<B, K> {
    type Mail = <TimerApi<TickApi> as GrainInterface>::Request;
    type Implements = Also<TimerApi<TickApi>, Infallible>;

    fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
        match request {
            Also::Here(request) => request,
            Also::There(never) => match never {},
        }
    }

    fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
        Also::Here(mail)
    }

    fn host(&self) -> &Host<TimerApi<TickApi>, Self> {
        &self.timers.front
    }
}

macro_rules! route {
    ($interface:ty => $($field:ident).+) => {
        impl<B: Binding, K: ClockFlavor> Route<$interface> for Clocks<B, K>
        {
            type Mail = <$interface as GrainInterface>::Request;
            type Implements = Also<$interface, Infallible>;

            fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
                match request {
                    Also::Here(request) => request,
                    Also::There(never) => match never {},
                }
            }

            fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
                Also::Here(mail)
            }

            fn host(&self) -> &Host<$interface, Self> {
                &self.$($field).+
            }
        }
    };
}

route!(RemindersApi<TickApi> => timers.reminders.grains);
route!(StoreApi<Reminders<TickApi>> => timers.reminders.store);
route!(ClockApi<K> => clock);

fn local_clocks(binding: TokioLocal, timers: bool) -> (&'static Clocks<TokioLocal, Local>, Seen) {
    let (ticks, seen) = ticks();
    let mut boot = Boot::new();
    let silo = Box::leak(Box::new(Clocks {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        ticks: local::pin_all(&mut boot, HostConfig::default(), ticks),
        clock: local::clock(&mut boot, ClockConfig::default()),
        timers: if timers {
            local::host_timers(&mut boot, TimersConfig::default(), MemoryStores)
        } else {
            TimerHosts::nothing()
        },
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    (silo, seen)
}

fn shared_clocks(binding: Tokio, timers: bool) -> (&'static Clocks<Tokio, Shared>, Seen) {
    shared_clocks_with(binding, timers.then(TimersConfig::default).as_ref())
}

fn shared_clocks_with<B: Spawn + Binding<Channels = TokioChannels, Sleep: Send> + Send + Sync>(
    binding: B,
    timers: Option<&TimersConfig>,
) -> (&'static Clocks<B, Shared>, Seen) {
    let (ticks, seen) = ticks();
    let mut boot = Boot::new();
    let silo = Box::leak(Box::new(Clocks {
        binding,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        ticks: shared::pin_all(&mut boot, HostConfig::default(), ticks),
        clock: shared::clock(&mut boot, ClockConfig::default()),
        timers: timers.map_or_else(TimerHosts::nothing, |timers| {
            shared::host_timers(&mut boot, *timers, MemoryStores)
        }),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    (silo, seen)
}

fn timer(name: &'static str) -> GrainId<TimerApi<TickApi>> {
    GrainId::new((GrainId::new(1), name))
}

fn every(due: u64, period: Option<u64>) -> Start<TickApi> {
    Start::new(
        Duration::from_secs(due),
        period.map(Duration::from_secs),
        Tick.into(),
    )
}

async fn start<B: Binding, K: ClockFlavor>(
    client: Client<Clocks<B, K>>,
    name: &'static str,
    start: Start<TickApi>,
) {
    let awaiting = client.request_local(&timer(name), start).await.unwrap();
    assert_eq!(awaiting.reply().await, Ok(()));
}

async fn stop<B: Binding, K: ClockFlavor>(client: Client<Clocks<B, K>>, name: &'static str) {
    let awaiting = client.request_local(&timer(name), Stop).await.unwrap();
    assert_eq!(awaiting.reply().await, Ok(()));
}

async fn wait(secs: f64) {
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
}

#[tokio::test(start_paused = true)]
async fn local_timers_fire_until_replaced_or_stopped() {
    let (silo, mut seen) = local_clocks(TokioLocal::current().unwrap(), true);
    let client = Client::new(silo);
    silo.binding()
        .run_until(async {
            start(client, "beat", every(1, Some(1))).await;
            wait(3.5).await;
            assert_eq!(seen.now(), 3);
            start(client, "beat", every(10, None)).await;
            wait(5.0).await;
            assert_eq!(seen.now(), 3, "the replaced timer was aborted");
            wait(6.0).await;
            assert_eq!(seen.now(), 4);
            wait(20.0).await;
            assert_eq!(seen.now(), 4, "a timer without period fires once");
            start(client, "beat", every(1, Some(1))).await;
            wait(2.5).await;
            assert_eq!(seen.now(), 6);
            stop(client, "beat").await;
            wait(10.0).await;
            assert_eq!(seen.now(), 6, "the stopped timer was aborted");
        })
        .await;
}

#[tokio::test(start_paused = true)]
async fn shared_timers_fire_until_stopped() {
    let (silo, mut seen) = shared_clocks(Tokio::current().unwrap(), true);
    let client = Client::new(silo);
    start(client, "beat", every(1, Some(1))).await;
    start(client, "once", every(2, None)).await;
    wait(3.5).await;
    assert_eq!(seen.now(), 4);
    stop(client, "beat").await;
    wait(10.0).await;
    assert_eq!(seen.now(), 4, "the stopped timer was aborted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_timers_fire_on_a_multi_thread_runtime() {
    let (silo, mut seen) = shared_clocks(Tokio::current().unwrap(), true);
    let client = Client::new(silo);
    let fast = Start::new(
        Duration::from_millis(10),
        Some(Duration::from_millis(10)),
        Tick.into(),
    );
    start(client, "beat", fast).await;
    let mut waited = 0;
    while seen.now() < 3 && waited < 200 {
        wait(0.01).await;
        waited += 1;
    }
    assert!(seen.now() >= 3, "fired {} times", seen.now());
    stop(client, "beat").await;
    wait(0.05).await;
    let stopped = seen.now();
    wait(0.1).await;
    assert_eq!(seen.now(), stopped, "the stopped timer was aborted");
}

#[tokio::test(start_paused = true)]
async fn missed_ticks_collapse_into_one_delivery() {
    let (silo, mut seen) = shared_clocks(Tokio::current().unwrap(), true);
    let client = Client::new(silo);
    start(client, "beat", every(1, Some(1))).await;
    tokio::time::advance(Duration::from_secs(10)).await;
    wait(0.5).await;
    assert_eq!(seen.now(), 1, "ten missed ticks are delivered once");
    wait(1.0).await;
    assert_eq!(seen.now(), 2);
}

#[test]
fn local_silos_are_built_and_called_before_the_set_runs() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (silo, _seen) = local_clocks(TokioLocal::new(runtime.handle().clone()), false);
    let client = Client::new(silo);
    let called = client.request_local(&GrainId::<TickApi>::new(1), Tick);
    let reply = runtime.block_on(
        silo.binding()
            .run_until(async { called.await.unwrap().reply().await }),
    );
    assert_eq!(reply, Ok(1));
}

#[test]
fn clients_outside_the_runtime_await_replies() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (silo, _seen) = shared_clocks(Tokio::new(runtime.handle().clone()), false);
    let client = Client::new(silo);
    let replies = std::thread::spawn(move || {
        (0..3)
            .map(|_| {
                futures_executor::block_on(async {
                    let awaiting = client.request(&GrainId::<TickApi>::new(1), Tick);
                    awaiting.await.unwrap().reply().await
                })
            })
            .collect::<Vec<_>>()
    })
    .join()
    .unwrap();
    assert_eq!(replies, [Ok(1), Ok(2), Ok(3)]);
    assert!(silo.binding().now() < Duration::from_secs(1));
}

struct Lagging {
    inner: Tokio,
    lag: Duration,
}

impl Binding for Lagging {
    type Channels = TokioChannels;
    type Sleep = tokio::time::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.inner.sleep(duration + self.lag)
    }
}

impl Spawn for Lagging {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        Spawn::spawn(&self.inner, task)
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        self.inner.offer(task)
    }
}

async fn ticks_by_the_clock(pacing: Pacing) -> u32 {
    let binding = Lagging {
        inner: Tokio::current().unwrap(),
        lag: Duration::from_secs(2),
    };
    let timers = TimersConfig::builder().pacing(pacing).build();
    let (silo, mut seen) = shared_clocks_with(binding, Some(&timers));
    let client = Client::new(silo);
    start(client, "beat", every(10, Some(10))).await;
    wait(35.0).await;
    seen.now()
}

#[tokio::test(start_paused = true)]
async fn a_fixed_rate_timer_does_not_drift_when_sleeps_oversleep() {
    assert_eq!(ticks_by_the_clock(Pacing::FixedRate).await, 3);
}

#[tokio::test(start_paused = true)]
async fn a_fixed_delay_timer_waits_a_full_period_after_each_delivery() {
    assert_eq!(ticks_by_the_clock(Pacing::FixedDelay).await, 2);
}

#[tokio::test(start_paused = true)]
async fn fixed_rate_is_the_default_pacing() {
    assert_eq!(TimersConfig::default().pacing, Pacing::FixedRate);
}

/// The outcome of a firing that crossed silos carries the encoded reply to
/// whichever message the timer delivered.
#[test]
fn any_encoded_reply_reads_back_as_handled() {
    fn read_back<T>(reply: &T) -> Handled
    where
        Postcard: Encode<T>,
    {
        let mut buf = [0; 64];
        let written = Postcard.encode(reply, &mut buf).unwrap();
        Postcard.decode(&buf[..written]).unwrap()
    }
    assert_eq!(read_back(&()), Handled);
    assert_eq!(read_back(&u32::MAX), Handled);
    assert_eq!(read_back(&Some("struck".to_owned())), Handled);
    assert_eq!(read_back(&Handled), Handled);
}
