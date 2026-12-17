//! Timers deliver periodically until stopped, also on a real embassy
//! executor.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;
use std::sync::mpsc;

use embassy_executor::Executor;
use embassy_executor::Spawner;
use futures_executor::block_on;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Accepts;
use teatro::Activation;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Access;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro_embassy::Embassy;
use teatro_embassy::Tasks;
use teatro_embassy::Timers;
use teatro_embassy::drive;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Route;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;

#[derive(Debug, Clone, Copy)]
struct Tick;

impl Message for Tick {
    const NAME: &'static str = "test.tick";
    type Reply = ();
}

#[derive(Debug, Clone, Copy)]
struct Count;

impl Message for Count {
    const NAME: &'static str = "test.count";
    type Reply = u32;
}

#[derive(Debug)]
enum TickApi {}

impl GrainInterface for TickApi {
    const NAME: &'static str = "test.ticker";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = TickRequest;
    type Placement = SiloOnly;
}

#[derive(Debug, Clone)]
enum TickRequest {
    Tick(Tick),
    Count(Count),
}

impl From<Tick> for TickRequest {
    fn from(tick: Tick) -> Self {
        Self::Tick(tick)
    }
}

impl From<Count> for TickRequest {
    fn from(count: Count) -> Self {
        Self::Count(count)
    }
}

impl Accepts<Tick> for TickApi {}

impl Accepts<Count> for TickApi {}

#[derive(Default)]
struct Ticker(u32);

impl Grain for Ticker {
    type Interface = TickApi;
    type Error = Infallible;
}

impl Pinned for Ticker {}

impl<C, R> LocalDispatch<C, R> for Ticker
where
    C: Activation<Interface = TickApi>,
    R: Respond<Tick> + Respond<Count>,
{
    fn access(_: &TickRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TickRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        match request {
            TickRequest::Tick(Tick) => {
                self.0 += 1;
                Respond::<Tick>::respond(responder, ());
            }
            TickRequest::Count(Count) => Respond::<Count>::respond(responder, self.0),
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TickRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TickRequest>> {
        ready(Err(request))
    }
}

struct Clock {
    binding: Embassy,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    tickers: Host<TickApi, Self>,
    timers: Host<TimerApi<TickApi>, Self>,
}

impl Silo for Clock {
    type Binding = Embassy;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Embassy {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl Route<SpawnApi<LocalTask>> for Clock {
    fn host(&self) -> &Host<SpawnApi<LocalTask>, Self> {
        &self.spawner
    }
}

impl Route<TickApi> for Clock {
    fn host(&self) -> &Host<TickApi, Self> {
        &self.tickers
    }
}

impl Route<TimerApi<TickApi>> for Clock {
    fn host(&self) -> &Host<TimerApi<TickApi>, Self> {
        &self.timers
    }
}

fn clock() -> (&'static Clock, Tasks) {
    let (binding, tasks) = Embassy::new();
    let mut boot = Boot::new();
    let silo: &'static Clock = Box::leak(Box::new(Clock {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        tickers: local::pin(&mut boot, HostConfig::default(), [(1, Ticker::default())]),
        timers: local::pin_all(
            &mut boot,
            HostConfig::default(),
            Timers::<TickApi>::default(),
        ),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    (silo, tasks)
}

async fn tick_until_stopped(silo: &'static Clock) {
    let client = Client::new(silo);
    let ticker = GrainId::<TickApi>::new(1);
    let timer = GrainId::<TimerApi<TickApi>>::new((ticker.clone(), "tick"));
    let ticks = async || {
        client
            .request_local(&ticker, Count)
            .await
            .unwrap()
            .reply()
            .await
            .unwrap()
    };
    let start = Start {
        due: Duration::from_millis(10),
        period: Some(Duration::from_millis(20)),
        request: TickRequest::Tick(Tick),
    };
    assert_eq!(
        client
            .request_local(&timer, start)
            .await
            .unwrap()
            .reply()
            .await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(120)).await;
    assert_eq!(
        client
            .request_local(&timer, Stop)
            .await
            .unwrap()
            .reply()
            .await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(30)).await;
    let stopped_at = ticks().await;
    assert!(stopped_at >= 3, "ticked {stopped_at} times");
    silo.binding().sleep(Duration::from_millis(100)).await;
    assert_eq!(ticks().await, stopped_at, "the stopped timer kept ticking");
}

#[test]
fn a_stopped_timer_delivers_no_more() {
    let (silo, tasks) = clock();
    match block_on(select(pin!(tick_until_stopped(silo)), pin!(drive(tasks)))) {
        Either::Left(((), _)) => {}
        Either::Right((never, _)) => match never {},
    }
}

#[embassy_executor::task]
async fn driver(tasks: Tasks) -> ! {
    drive(tasks).await
}

#[embassy_executor::task]
async fn scenario(silo: &'static Clock, done: mpsc::Sender<()>) {
    tick_until_stopped(silo).await;
    assert!(done.send(()).is_ok(), "the executor stopped waiting");
}

#[test]
fn a_stopped_timer_delivers_no_more_on_an_embassy_executor() {
    let (silo, tasks) = clock();
    let (done, finished) = mpsc::channel();
    let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
    executor.run_until(
        |spawner: Spawner| {
            spawner.spawn(driver(tasks).unwrap());
            spawner.spawn(scenario(silo, done).unwrap());
        },
        || finished.try_recv().is_ok(),
    );
}
