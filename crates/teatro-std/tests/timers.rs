//! Timers on the thread-pool binding, which the conformance suite does not
//! run: periodic and single deliveries, replacement and stopping.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::sync::mpsc;

use futures_executor::ThreadPool;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_std::Threads;
use teatro_std::Timers;
use teatro_std::block_on;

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

/// Counts the ticks it receives and reports each on a channel.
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

impl Ticks {
    fn tick<R: Respond<Tick>>(&mut self, responder: &mut R) {
        self.count += 1;
        let _test_gone = self.ticked.send(());
        responder.respond(self.count);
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

struct Clocks {
    binding: Threads,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    ticks: Host<TickApi, Self>,
    timers: Host<TimerApi<TickApi>, Self>,
}

impl Silo for Clocks {
    type Binding = Threads;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Threads {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl Route<SpawnApi<SendTask>> for Clocks {
    fn host(&self) -> &Host<SpawnApi<SendTask>, Self> {
        &self.spawner
    }
}

impl Route<TickApi> for Clocks {
    fn host(&self) -> &Host<TickApi, Self> {
        &self.ticks
    }
}

impl Route<TimerApi<TickApi>> for Clocks {
    fn host(&self) -> &Host<TimerApi<TickApi>, Self> {
        &self.timers
    }
}

fn clocks(binding: Threads) -> (&'static Clocks, Seen) {
    let (ticks, seen) = ticks();
    let mut boot = Boot::new();
    let silo = Box::leak(Box::new(Clocks {
        binding,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        ticks: shared::pin_all(&mut boot, HostConfig::default(), ticks),
        timers: shared::pin_all(
            &mut boot,
            HostConfig::default(),
            Timers::<TickApi>::default(),
        ),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    (silo, seen)
}

const PERIOD: Duration = Duration::from_millis(10);

/// Long enough for a delivery under way to arrive, and for a timer that
/// should be gone to fire again.
const SETTLED: Duration = Duration::from_millis(100);

fn start(due: Duration, period: Option<Duration>) -> Start<TickApi> {
    Start {
        due,
        period,
        request: Tick,
    }
}

async fn ask<M>(silo: &'static Clocks, msg: M)
where
    M: Message<Reply = ()>,
    TimerApi<TickApi>: Accepts<M>,
{
    let timer = GrainId::<TimerApi<TickApi>>::new((GrainId::new(1), "beat"));
    let awaiting = Client::new(silo).request_local(&timer, msg).await;
    assert_eq!(awaiting.map_err(drop).unwrap().reply().await, Ok(()));
}

async fn wait_for(binding: &Threads, seen: &mut Seen, count: u32) {
    for _ in 0..500 {
        if seen.now() >= count {
            return;
        }
        binding.sleep(PERIOD).await;
    }
    assert!(seen.now() >= count, "fired {} times", seen.now());
}

async fn assert_silent(binding: &Threads, seen: &mut Seen) {
    binding.sleep(SETTLED).await;
    let settled = seen.now();
    binding.sleep(SETTLED).await;
    assert_eq!(seen.now(), settled, "a timer that is gone fired");
}

async fn scenario(silo: &'static Clocks, mut seen: Seen) {
    let binding = &silo.binding;
    ask(silo, start(PERIOD, Some(PERIOD))).await;
    wait_for(binding, &mut seen, 3).await;

    ask(silo, start(Duration::from_secs(3600), None)).await;
    assert_silent(binding, &mut seen).await;

    let before = seen.now();
    ask(silo, start(PERIOD, None)).await;
    wait_for(binding, &mut seen, before + 1).await;
    binding.sleep(SETTLED).await;
    assert_eq!(seen.now(), before + 1, "a timer without period fires once");

    ask(silo, start(PERIOD, Some(PERIOD))).await;
    wait_for(binding, &mut seen, before + 3).await;
    ask(silo, Stop).await;
    assert_silent(binding, &mut seen).await;
}

#[test]
fn timers_fire_until_replaced_or_stopped() {
    let (silo, seen) = clocks(Threads::new(ThreadPool::new().unwrap()));
    block_on(scenario(silo, seen));
}
