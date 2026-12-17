//! Scenarios for the timer grain of a binding.
//!
//! A binding that has one implements [`TimerHarness`] and expands
//! [`timer_tests!`](crate::timer_tests) next to
//! [`conformance_tests!`](crate::conformance_tests):
//!
//! ```ignore
//! impl TimerHarness for Harness {
//!     type Timers = my_binding::Timers<BellApi>;
//! }
//!
//! teatro_silo::timer_tests!(Harness);
//! ```
//!
//! Bindings choose whether late deliveries delay the next ones, so no
//! scenario counts the deliveries of a periodic timer over a time. A
//! delivery under way when its timer is stopped or replaced may still
//! arrive.

use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;
use teatro::system::TimerApi;

use super::Harness;
use super::KitStore;
use crate::Binding;
use crate::Boot;
use crate::Client;
use crate::Cx;
use crate::Host;
use crate::HostConfig;
use crate::LocalTask;
use crate::Responder;
use crate::Route;
use crate::Silo;
use crate::SiloConfig;
use crate::SpawnLocal;
use crate::Standalone;
use crate::local;

/// Runs the timer scenarios on a binding.
pub trait TimerHarness: Harness {
    /// The timer grain under test, pinned for every key.
    type Timers: Pinned<Interface = TimerApi<BellApi>>
        + Default
        + LocalDispatch<
            Cx<Tower<Self::Binding>, TimerApi<BellApi>>,
            Responder<Tower<Self::Binding>, TimerApi<BellApi>>,
        >;
}

message!(Strike(u32), "kit.bell.strike", ());
message!(Listen, "kit.bell.listen", Struck);

/// What a bell was struck with so far.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Struck {
    /// Sum of all strikes.
    pub total: u32,
    /// Which activation of the bell took the last strike, from 1.
    pub activation: u32,
}

/// A virtual grain timers deliver to.
#[derive(Debug)]
pub enum BellApi {}

impl GrainInterface for BellApi {
    const NAME: &'static str = "kit.bell";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = BellRequest;
    type Placement = Anywhere;
}

/// Mailbox of [`BellApi`].
#[derive(Debug, Clone)]
pub enum BellRequest {
    /// See [`Strike`].
    Strike(Strike),
    /// See [`Listen`].
    Listen(Listen),
    /// See [`Activated`].
    Activated(Activated),
}

impl From<Strike> for BellRequest {
    fn from(msg: Strike) -> Self {
        Self::Strike(msg)
    }
}

impl From<Listen> for BellRequest {
    fn from(msg: Listen) -> Self {
        Self::Listen(msg)
    }
}

impl From<Activated> for BellRequest {
    fn from(msg: Activated) -> Self {
        Self::Activated(msg)
    }
}

impl Accepts<Strike> for BellApi {}

impl Accepts<Listen> for BellApi {}

impl Accepts<Activated> for BellApi {}

/// Adds up its strikes.
#[derive(Debug, Default, Clone)]
pub struct Bell {
    struck: Struck,
    activations: u32,
}

impl Grain for Bell {
    type Interface = BellApi;
    type Error = Infallible;
}

impl Virtual for Bell {}

impl<C, R> LocalDispatch<C, R> for Bell
where
    R: Respond<Strike> + Respond<Listen> + Respond<Activated>,
{
    fn access(_: &BellRequest) -> Access {
        Access::Write
    }

    fn activated() -> Option<BellRequest> {
        Some(crate::activated().into())
    }

    fn dispatch(
        &mut self,
        request: BellRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        match request {
            BellRequest::Strike(Strike(n)) => {
                self.struck.total += n;
                self.struck.activation = self.activations;
                Respond::<Strike>::respond(responder, ());
            }
            BellRequest::Listen(_) => Respond::<Listen>::respond(responder, self.struck),
            BellRequest::Activated(_) => {
                self.activations += 1;
                Respond::<Activated>::respond(responder, ());
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: BellRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, BellRequest>> {
        ready(Err(request))
    }
}

/// The silo the timer scenarios run.
pub struct Tower<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    bells: Host<BellApi, Self>,
    store: Host<StoreApi<Bell>, Self>,
    timers: Host<TimerApi<BellApi>, Self>,
}

impl<B: Binding> fmt::Debug for Tower<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tower")
    }
}

impl<B: Binding> Silo for Tower<B> {
    type Binding = B;
    type Config = SiloConfig;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

macro_rules! routes {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl<B: Binding> Route<$interface> for Tower<B> {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes! {
    SpawnApi<LocalTask> => spawner,
    BellApi => bells,
    StoreApi<Bell> => store,
    TimerApi<BellApi> => timers,
}

/// Time between deliveries of the periodic timers.
const PERIOD: Duration = Duration::from_millis(10);

/// Many periods: a delivery under way arrives, and a timer still running
/// fires again.
const SETTLED: Duration = Duration::from_millis(100);

/// How often a scenario looks for deliveries it expects, once per
/// [`PERIOD`].
const ATTEMPTS: u32 = 500;

const BELL: u32 = 1;

impl<B: Binding + SpawnLocal> Tower<B> {
    fn start<H: TimerHarness<Binding = B>>(binding: B, idle: Option<Duration>) -> &'static Self {
        let mut boot = Boot::new();
        let silo: &'static Self = Box::leak(Box::new(Self {
            binding,
            config: SiloConfig::default(),
            spawner: local::spawner(&mut boot, HostConfig::default()),
            bells: local::host_virtual::<Bell, _>(
                &mut boot,
                HostConfig::builder().idle(idle).build(),
            ),
            store: local::pin_all(
                &mut boot,
                HostConfig::default(),
                KitStore::<Bell>::default(),
            ),
            timers: local::pin_all(&mut boot, HostConfig::default(), H::Timers::default()),
        }));
        assert!(
            boot.start(silo).is_ok(),
            "the binding refused a suite grain"
        );
        silo
    }
}

impl<B: Binding> Tower<B> {
    async fn timer<M>(&'static self, bell: u32, name: &'static str, msg: M)
    where
        M: Message<Reply = ()>,
        TimerApi<BellApi>: Accepts<M>,
    {
        let timer = GrainId::<TimerApi<BellApi>>::new((GrainId::new(bell), name));
        let reply = match Client::new(self).request_local(&timer, msg).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        };
        assert_eq!(reply, Ok(()), "the timer grain did not answer");
    }

    async fn every(&'static self, bell: u32, name: &'static str, period: Duration, strike: u32) {
        let start = Start {
            due: period,
            period: Some(period),
            request: Strike(strike).into(),
        };
        self.timer(bell, name, start).await;
    }

    async fn once(&'static self, bell: u32, name: &'static str, due: Duration, strike: u32) {
        let start = Start {
            due,
            period: None,
            request: Strike(strike).into(),
        };
        self.timer(bell, name, start).await;
    }

    async fn ask<M>(&'static self, bell: u32, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message<Reply: Send>,
        BellApi: Accepts<M>,
    {
        match Client::new(self)
            .request_local(&GrainId::<BellApi>::new(bell), msg)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        }
    }

    async fn total(&'static self, bell: u32) -> u32 {
        let struck = self.ask(bell, Listen).await;
        assert!(struck.is_ok(), "bell {bell} did not answer");
        struck.map_or(0, |struck| struck.total)
    }

    async fn settle(&'static self) {
        self.binding.sleep(SETTLED).await;
    }

    /// Wait until `bell` was struck with at least `total`.
    async fn reaches(&'static self, bell: u32, total: u32) {
        for _ in 0..ATTEMPTS {
            if self.total(bell).await >= total {
                return;
            }
            self.binding.sleep(PERIOD).await;
        }
        let reached = self.total(bell).await;
        assert!(reached >= total, "struck with {reached} of {total}");
    }

    /// Check that nothing strikes `bell` once deliveries under way arrived,
    /// and return what it was struck with.
    async fn silent(&'static self, bell: u32) -> u32 {
        self.settle().await;
        let settled = self.total(bell).await;
        self.settle().await;
        assert_eq!(
            self.total(bell).await,
            settled,
            "a timer that is gone fired"
        );
        settled
    }
}

/// A timer with a period delivers again and again.
pub async fn periodic_timers_keep_firing<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start::<H>(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 5).await;
}

/// A timer without a period delivers once, not before it is due.
pub async fn timers_without_period_fire_once<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start::<H>(binding, None);
    let due = SETTLED;
    let earliest = silo.binding.now() + due;
    silo.once(BELL, "once", due, 1).await;
    silo.reaches(BELL, 1).await;
    assert!(silo.binding.now() >= earliest, "fired early");
    assert_eq!(silo.silent(BELL).await, 1);
}

/// Starting a timer again replaces it, whether it has a period or not.
pub async fn started_timers_replace_their_namesake<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start::<H>(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 3).await;
    silo.once(BELL, "beat", SETTLED * 100, 1).await;
    let before = silo.silent(BELL).await;
    silo.once(BELL, "beat", PERIOD, 1000).await;
    silo.reaches(BELL, before + 1000).await;
    assert_eq!(silo.silent(BELL).await, before + 1000);
}

/// A stopped timer delivers no more, and may be started again.
pub async fn stopped_timers_stay_silent<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start::<H>(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 3).await;
    silo.timer(BELL, "beat", Stop).await;
    let before = silo.silent(BELL).await;
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, before + 3).await;
}

/// Stopping a timer before it is due cancels its only delivery.
pub async fn timers_stopped_before_they_are_due_never_fire<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start::<H>(binding, None);
    silo.once(BELL, "once", SETTLED, 1).await;
    silo.timer(BELL, "once", Stop).await;
    assert_eq!(silo.silent(BELL).await, 0);
}

/// Stopping a timer that never started, or already ended, is answered.
pub async fn stopping_absent_timers_is_harmless<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start::<H>(binding, None);
    silo.timer(BELL, "never", Stop).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.reaches(BELL, 1).await;
    silo.timer(BELL, "once", Stop).await;
    silo.timer(BELL, "once", Stop).await;
    assert_eq!(silo.silent(BELL).await, 1);
}

/// Timers of one grain with different names, and timers of different grains
/// with one name, run on when another is stopped.
pub async fn timers_are_told_apart_by_grain_and_name<H: TimerHarness>(binding: H::Binding) {
    const OTHER: u32 = 2;
    const CHIME: u32 = 10_000;
    let silo = Tower::start::<H>(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.every(BELL, "chime", PERIOD, CHIME).await;
    silo.every(OTHER, "beat", PERIOD, 1).await;
    silo.reaches(BELL, CHIME * 2).await;
    silo.reaches(OTHER, 2).await;

    silo.timer(BELL, "beat", Stop).await;
    silo.settle().await;
    let struck = silo.total(BELL).await;
    let other = silo.total(OTHER).await;
    silo.reaches(BELL, struck + CHIME * 3).await;
    silo.reaches(OTHER, other + 3).await;
    assert_eq!(
        silo.total(BELL).await % CHIME,
        struck % CHIME,
        "the stopped timer fired"
    );
}

/// A delivery activates its grain again when it retired meanwhile.
pub async fn timers_wake_retired_grains<H: TimerHarness>(binding: H::Binding) {
    let idle = Duration::from_millis(50);
    let silo = Tower::start::<H>(binding, Some(idle));
    assert_eq!(silo.ask(BELL, Strike(1)).await, Ok(()));
    silo.once(BELL, "wake", idle * 8, 1).await;
    silo.binding.sleep(idle * 12).await;
    assert_eq!(
        silo.ask(BELL, Listen).await,
        Ok(Struck {
            total: 2,
            activation: 2
        })
    );
}

/// Expands one `#[test]` per timer scenario for a [`TimerHarness`].
#[macro_export]
macro_rules! timer_tests {
    ($harness:ty) => {
        $crate::timer_tests!($harness;
            periodic_timers_keep_firing,
            timers_without_period_fire_once,
            started_timers_replace_their_namesake,
            stopped_timers_stay_silent,
            timers_stopped_before_they_are_due_never_fire,
            stopping_absent_timers_is_harmless,
            timers_are_told_apart_by_grain_and_name,
            timers_wake_retired_grains,
        );
    };
    ($harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::conformance::Harness>::run(
                    $crate::conformance::timers::$scenario::<$harness>,
                );
            }
        )*
    };
}
