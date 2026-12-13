//! Timers on both bindings: periodic deliveries, replacement and stopping,
//! and a client awaiting replies from a thread outside the runtime.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use alloc::sync::Arc;
use core::convert::Infallible;
use core::future::{Future, ready};
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use teatro::runtime::{Access, Dispatch, LocalDispatch, Respond};
use teatro::system::{SpawnApi, Start, Stop, TimerApi};
use teatro::{Accepts, Anywhere, Grain, GrainId, GrainInterface, Message, Pinned};
use teatro_silo::{
    Binding, Boot, Client, Host, HostConfig, LocalTask, Route, SendTask, Silo, SiloConfig, local,
    shared,
};
use teatro_tokio::{Timers, Tokio, TokioLocal};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Tick;

impl Message for Tick {
    const NAME: &'static str = "test.ticks.tick";
    type Reply = u32;
}

#[derive(Debug)]
enum TickApi {}

impl GrainInterface for TickApi {
    const NAME: &'static str = "test.ticks";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = Tick;
    type Placement = Anywhere;
}

impl Accepts<Tick> for TickApi {}

/// Counts the ticks it receives.
struct Ticks(Arc<AtomicU32>);

impl Grain for Ticks {
    type Interface = TickApi;
    type Error = Infallible;
}

impl Pinned for Ticks {}

impl Ticks {
    fn tick<R: Respond<Tick>>(&self, responder: &mut R) {
        let count = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        responder.respond(count);
    }
}

impl<C, R: Respond<Tick>> LocalDispatch<C, R> for Ticks {
    fn access(_: &Tick) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        _: Tick,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.tick(responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: Tick,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, Tick>> {
        ready(Err(request))
    }
}

impl<C, R: Respond<Tick>> Dispatch<C, R> for Ticks {
    fn access(_: &Tick) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        _: Tick,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.tick(responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: Tick,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, Tick>> + Send {
        ready(Err(request))
    }
}

struct Clocks<B: Binding, F: Future<Output = ()> + 'static> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<F>, Self>,
    ticks: Host<TickApi, Self>,
    timers: Host<TimerApi<TickApi>, Self>,
}

impl<B: Binding, F: Future<Output = ()> + 'static> Silo for Clocks<B, F> {
    type Binding = B;
    type Config = SiloConfig;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl<B: Binding, F: Future<Output = ()> + 'static> Route<SpawnApi<F>> for Clocks<B, F> {
    fn host(&self) -> &Host<SpawnApi<F>, Self> {
        &self.spawner
    }
}

impl<B: Binding, F: Future<Output = ()> + 'static> Route<TickApi> for Clocks<B, F> {
    fn host(&self) -> &Host<TickApi, Self> {
        &self.ticks
    }
}

impl<B: Binding, F: Future<Output = ()> + 'static> Route<TimerApi<TickApi>> for Clocks<B, F> {
    fn host(&self) -> &Host<TimerApi<TickApi>, Self> {
        &self.timers
    }
}

fn local_clocks(
    binding: TokioLocal,
    count: &Arc<AtomicU32>,
    timers: bool,
) -> &'static Clocks<TokioLocal, LocalTask> {
    let mut boot = Boot::new();
    let silo = Box::leak(Box::new(Clocks {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        ticks: local::pin_all(&mut boot, HostConfig::default(), Ticks(Arc::clone(count))),
        timers: if timers {
            local::pin_all(
                &mut boot,
                HostConfig::default(),
                Timers::<TickApi>::default(),
            )
        } else {
            Host::nothing()
        },
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    silo
}

fn shared_clocks(
    binding: Tokio,
    count: &Arc<AtomicU32>,
    timers: bool,
) -> &'static Clocks<Tokio, SendTask> {
    let mut boot = Boot::new();
    let silo = Box::leak(Box::new(Clocks {
        binding,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        ticks: shared::pin_all(&mut boot, HostConfig::default(), Ticks(Arc::clone(count))),
        timers: if timers {
            shared::pin_all(
                &mut boot,
                HostConfig::default(),
                Timers::<TickApi>::default(),
            )
        } else {
            Host::nothing()
        },
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    silo
}

fn timer(name: &'static str) -> GrainId<TimerApi<TickApi>> {
    GrainId::new((GrainId::new(1), name))
}

fn every(due: u64, period: Option<u64>) -> Start<TickApi> {
    Start {
        due: Duration::from_secs(due),
        period: period.map(Duration::from_secs),
        request: Tick,
    }
}

async fn start<B: Binding, F: Future<Output = ()> + 'static>(
    client: Client<Clocks<B, F>>,
    name: &'static str,
    start: Start<TickApi>,
) {
    let awaiting = client.request(&timer(name), start).unwrap();
    assert_eq!(awaiting.reply().await, Ok(()));
}

async fn stop<B: Binding, F: Future<Output = ()> + 'static>(
    client: Client<Clocks<B, F>>,
    name: &'static str,
) {
    let awaiting = client.request(&timer(name), Stop).unwrap();
    assert_eq!(awaiting.reply().await, Ok(()));
}

async fn wait(secs: f64) {
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
}

#[tokio::test(start_paused = true)]
async fn local_timers_fire_until_replaced_or_stopped() {
    let count = Arc::new(AtomicU32::new(0));
    let silo = local_clocks(TokioLocal::current().unwrap(), &count, true);
    let client = Client::new(silo);
    let seen = || count.load(Ordering::SeqCst);
    silo.binding()
        .run_until(async {
            start(client, "beat", every(1, Some(1))).await;
            wait(3.5).await;
            assert_eq!(seen(), 3);
            start(client, "beat", every(10, None)).await;
            wait(5.0).await;
            assert_eq!(seen(), 3, "the replaced timer was aborted");
            wait(6.0).await;
            assert_eq!(seen(), 4);
            wait(20.0).await;
            assert_eq!(seen(), 4, "a timer without period fires once");
            start(client, "beat", every(1, Some(1))).await;
            wait(2.5).await;
            assert_eq!(seen(), 6);
            stop(client, "beat").await;
            wait(10.0).await;
            assert_eq!(seen(), 6, "the stopped timer was aborted");
        })
        .await;
}

#[tokio::test(start_paused = true)]
async fn shared_timers_fire_until_stopped() {
    let count = Arc::new(AtomicU32::new(0));
    let silo = shared_clocks(Tokio::current().unwrap(), &count, true);
    let client = Client::new(silo);
    let seen = || count.load(Ordering::SeqCst);
    start(client, "beat", every(1, Some(1))).await;
    start(client, "once", every(2, None)).await;
    wait(3.5).await;
    assert_eq!(seen(), 4);
    stop(client, "beat").await;
    wait(10.0).await;
    assert_eq!(seen(), 4, "the stopped timer was aborted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_timers_fire_on_a_multi_thread_runtime() {
    let count = Arc::new(AtomicU32::new(0));
    let silo = shared_clocks(Tokio::current().unwrap(), &count, true);
    let client = Client::new(silo);
    let seen = || count.load(Ordering::SeqCst);
    let fast = Start {
        due: Duration::from_millis(10),
        period: Some(Duration::from_millis(10)),
        request: Tick,
    };
    start(client, "beat", fast).await;
    let mut waited = 0;
    while seen() < 3 && waited < 200 {
        wait(0.01).await;
        waited += 1;
    }
    assert!(seen() >= 3, "fired {} times", seen());
    stop(client, "beat").await;
    wait(0.05).await;
    let stopped = seen();
    wait(0.1).await;
    assert_eq!(seen(), stopped, "the stopped timer was aborted");
}

#[tokio::test(start_paused = true)]
async fn missed_ticks_collapse_into_one_delivery() {
    let count = Arc::new(AtomicU32::new(0));
    let silo = shared_clocks(Tokio::current().unwrap(), &count, true);
    let client = Client::new(silo);
    let seen = || count.load(Ordering::SeqCst);
    start(client, "beat", every(1, Some(1))).await;
    tokio::time::advance(Duration::from_secs(10)).await;
    wait(0.5).await;
    assert_eq!(seen(), 1, "ten missed ticks are delivered once");
    wait(1.0).await;
    assert_eq!(seen(), 2);
}

#[test]
fn local_silos_are_built_and_called_before_the_set_runs() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let count = Arc::new(AtomicU32::new(0));
    let silo = local_clocks(TokioLocal::new(runtime.handle().clone()), &count, false);
    let client = Client::new(silo);
    let awaiting = client.request(&GrainId::<TickApi>::new(1), Tick).unwrap();
    let reply = runtime.block_on(silo.binding().run_until(awaiting.reply()));
    assert_eq!(reply, Ok(1));
}

#[test]
fn clients_outside_the_runtime_await_replies() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let count = Arc::new(AtomicU32::new(0));
    let silo = shared_clocks(Tokio::new(runtime.handle().clone()), &count, false);
    let client = Client::new(silo);
    let replies = std::thread::spawn(move || {
        (0..3)
            .map(|_| {
                let awaiting = client.request(&GrainId::<TickApi>::new(1), Tick).unwrap();
                futures_executor::block_on(awaiting.reply())
            })
            .collect::<Vec<_>>()
    })
    .join()
    .unwrap();
    assert_eq!(replies, [Ok(1), Ok(2), Ok(3)]);
    assert!(silo.binding().now() < Duration::from_secs(1));
}
