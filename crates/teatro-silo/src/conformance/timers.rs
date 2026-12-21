//! Scenarios for the timers of a binding: the [`Timers`](crate::Timers) and
//! [`Reminders`] grains and the silo's [`Clock`](crate::Clock), on its channels
//! and its clock.
//!
//! A binding implements [`TimerHarness`] and expands
//! [`timer_tests!`](crate::timer_tests) next to
//! [`conformance_tests!`](crate::conformance_tests):
//!
//! ```ignore
//! impl TimerHarness for Harness {}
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
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::system::Load;
use teatro::system::LocalSetTimer;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;
use teatro::system::TimerApi;

use super::Harness;
use super::KitStore;
use crate::Binding;
use crate::Boot;
use crate::Capacity;
use crate::Client;
use crate::ClockApi;
use crate::ClockConfig;
use crate::Cx;
use crate::Due;
use crate::Host;
use crate::HostConfig;
use crate::Local;
use crate::LocalTask;
use crate::MemoryStores;
use crate::Reminders;
use crate::RemindersApi;
use crate::Silo;
use crate::SiloConfig;
use crate::Slots;
use crate::SpawnLocal;
use crate::Standalone;
use crate::TimerHosts;
use crate::TimersConfig;
use crate::local;

/// Runs the timer scenarios on a binding.
pub trait TimerHarness: Harness {
    /// Whether the binding's clock moves only while every task waits, so
    /// that a timer fires exactly at its deadline, as a paused clock does.
    const EXACT_CLOCK: bool = false;
}

/// What a bell was struck with so far.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Struck {
    /// Sum of all strikes.
    pub total: u32,
    /// Which activation of the bell took the last strike, from 1.
    pub activation: u32,
}

/// A virtual grain timers deliver to.
#[teatro::interface(
    name = "kit.bell",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
pub trait BellApi {
    /// Suite message `kit.bell.listen`.
    fn listen() -> Struck;
    /// Suite message `kit.bell.ring`: the bell strikes itself with `n`
    /// after `due`, then every `period`, on the timer called `ring`.
    fn ring(due: Duration, period: Option<Duration>, n: u32) -> Result<(), NoReply>;
    /// Suite message `kit.bell.struck_at`: when, on the binding's clock,
    /// the bell took its last strike.
    fn struck_at() -> Option<Duration>;
    /// Suite message `kit.bell.slowest_arm`: the longest a bell waited to
    /// set a timer in a turn a [`Chain`] started.
    fn slowest_arm() -> Duration;
}

/// What only a bell's timers deliver to it, which no other grain can send.
#[teatro::interface(
    private,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone))
)]
pub trait BellTimers {
    /// Suite message `kit.bell.strike`.
    #[message(name = "kit.bell.strike")]
    fn strike(n: u32);
    /// Suite message `kit.bell.relay`: the bell strikes itself with `n`,
    /// and, in the same turn, sets its timer `relayed` to strike it with
    /// `n` again after the suite's period between deliveries.
    #[message(name = "kit.bell.relay")]
    fn relay(n: u32);
    /// Suite message `kit.bell.chain`: the bell strikes itself with `n`,
    /// and, in the same turn, sets its timer `chained`, due long after the
    /// scenario, keeping how long that took.
    #[message(name = "kit.bell.chain")]
    fn chain(n: u32);
}

/// What a bell takes: the requests of [`BellApi`], [`Activated`] and those of
/// [`BellTimers`].
pub type BellMail = <Bell as Interfaces>::Mailbox;

/// Adds up its strikes.
#[derive(Debug, Default, Clone, LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi, BellTimers)]
pub struct Bell {
    struck: Struck,
    activations: u32,
    struck_at: Option<Duration>,
    slowest_arm: Duration,
}

impl Grain for Bell {
    type Interface = BellApi;
    type Error = Infallible;
}

impl Virtual for Bell {}

impl<B: Binding> LocalHandle<Strike, Cx<Tower<B>, BellApi>> for Bell {
    fn handle(
        &mut self,
        Strike { n }: Strike,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.struck.total += n;
        self.struck.activation = self.activations;
        self.struck_at = Some(cx.silo().binding.now());
        ready(Ok(()))
    }
}

impl<C> LocalHandle<StruckAt, C> for Bell {
    fn handle(
        &mut self,
        StruckAt: StruckAt,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Duration>, Infallible>> {
        ready(Ok(self.struck_at))
    }
}

impl<C> LocalHandle<SlowestArm, C> for Bell {
    fn handle(
        &mut self,
        SlowestArm: SlowestArm,
        _: &mut C,
    ) -> impl Future<Output = Result<Duration, Infallible>> {
        ready(Ok(self.slowest_arm))
    }
}

impl<B: Binding> LocalHandle<Chain, Cx<Tower<B>, BellApi>> for Bell
where
    Cx<Tower<B>, BellApi>: LocalSetTimer<Self>,
{
    async fn handle(
        &mut self,
        Chain { n }: Chain,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> Result<(), Infallible> {
        self.struck.total += n;
        let started = cx.silo().binding.now();
        let _kept_or_not = cx.after("chained", SETTLED * 100, Strike { n }).await;
        let waited = cx.silo().binding.now().saturating_sub(started);
        self.slowest_arm = self.slowest_arm.max(waited);
        Ok(())
    }
}

impl<C: LocalSetTimer<Self>> LocalHandle<Relay, C> for Bell {
    async fn handle(&mut self, Relay { n }: Relay, cx: &mut C) -> Result<(), Infallible> {
        self.struck.total += n;
        self.struck.activation = self.activations;
        let relayed = cx.after("relayed", PERIOD, Strike { n }).await;
        assert_eq!(relayed, Ok(()), "a bell could not set a timer as one fired");
        Ok(())
    }
}

impl<C> LocalHandle<Listen, C> for Bell {
    fn handle(
        &mut self,
        Listen: Listen,
        _: &mut C,
    ) -> impl Future<Output = Result<Struck, Infallible>> {
        ready(Ok(self.struck))
    }
}

impl<C: LocalSetTimer<Self>> LocalHandle<Ring, C> for Bell {
    async fn handle(
        &mut self,
        Ring { due, period, n }: Ring,
        cx: &mut C,
    ) -> Result<Result<(), NoReply>, Infallible> {
        let strike = Strike { n };
        Ok(match period {
            Some(period) => cx.every("ring", due, period, strike).await,
            None => cx.after("ring", due, strike).await,
        })
    }
}

impl<C> LocalHandle<Activated, C> for Bell {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

/// The silo the timer scenarios run.
pub struct Tower<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    bells: Host<BellApi, Self, BellMail>,
    store: Host<StoreApi<Bell>, Self>,
    clock: Host<ClockApi<Local>, Self>,
    timers: TimerHosts<BellApi, Self, BellMail>,
}

/// The reminder grains keeping the timers of bells.
type BellReminders = Reminders<BellApi, BellMail>;

impl<B: Binding> fmt::Debug for Tower<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tower")
    }
}

impl<B: Binding> Silo for Tower<B> {
    type Binding = B;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

crate::routes!(impl<B: Binding> Tower<B> {
    SpawnApi<LocalTask> => spawner,
    BellApi => bells as Bell,
    StoreApi<Bell> => store,
    ClockApi<Local> => clock,
    TimerApi<BellApi, _> => timers,
});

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
    fn start(binding: B, idle: Option<Duration>) -> &'static Self {
        Self::start_with(
            binding,
            idle,
            &TimersConfig::default(),
            ClockConfig::default(),
        )
    }

    fn start_with(
        binding: B,
        idle: Option<Duration>,
        timers: &TimersConfig,
        clock: ClockConfig,
    ) -> &'static Self {
        let bells = HostConfig::builder().idle(idle).build();
        Self::assembled(binding, bells, timers, clock, SiloConfig::default())
    }

    /// A tower whose bells' mailboxes hold `mailbox` requests, set up by
    /// `silo`.
    fn start_full(
        binding: B,
        mailbox: Capacity,
        timers: &TimersConfig,
        clock: ClockConfig,
        silo: SiloConfig,
    ) -> &'static Self {
        let bells = HostConfig::builder().mailbox(mailbox).build();
        Self::assembled(binding, bells, timers, clock, silo)
    }

    fn assembled(
        binding: B,
        bells: HostConfig,
        timers: &TimersConfig,
        clock: ClockConfig,
        config: SiloConfig,
    ) -> &'static Self {
        let mut boot = Boot::new();
        let silo: &'static Self = Box::leak(Box::new(Self {
            binding,
            config,
            spawner: local::spawner(&mut boot, HostConfig::default()),
            bells: local::host_virtual::<Bell, _>(&mut boot, bells),
            store: local::pin_all(
                &mut boot,
                HostConfig::default(),
                KitStore::<Bell>::default(),
            ),
            clock: local::clock(&mut boot, clock),
            timers: local::host_timers(&mut boot, *timers, MemoryStores),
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
        TimerApi<BellApi, BellMail>: Accepts<M>,
    {
        let reply = self.try_timer(bell, name, msg).await;
        assert_eq!(reply, Ok(()), "the timer grain did not answer");
    }

    async fn try_timer<M>(
        &'static self,
        bell: u32,
        name: &'static str,
        msg: M,
    ) -> Result<(), NoReply>
    where
        M: Message<Reply = ()>,
        TimerApi<BellApi, BellMail>: Accepts<M>,
    {
        let timer = GrainId::<TimerApi<BellApi, BellMail>>::new((GrainId::new(bell), name));
        match Client::new(self).request_local(&timer, msg).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        }
    }

    /// Whether the store holds a table for the reminder grain of `bell`.
    async fn stored(&'static self, bell: u32) -> bool {
        let table = GrainId::<StoreApi<BellReminders>>::new(GrainId::new(bell));
        let loaded = match Client::new(self).request_local(&table, Load::new()).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        };
        assert!(loaded.is_ok(), "the reminder grains' store did not answer");
        loaded.is_ok_and(|loaded| loaded.is_some())
    }

    /// How many grains the silo's clock holds an entry for.
    async fn slots(&'static self) -> usize {
        let clock = GrainId::<ClockApi<Local>>::new(());
        let slots = match Client::new(self).request_local(&clock, Slots).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        };
        assert!(slots.is_ok(), "the clock did not answer");
        slots.unwrap_or_default()
    }

    /// Send the reminder grain of `bell` a [`Due`] of no clock.
    async fn due(&'static self, bell: u32) {
        let reminders = GrainId::<RemindersApi<BellApi, BellMail>>::new(bell);
        let sent = Client::new(self).post_local(&reminders, Due).await;
        assert!(sent.is_ok(), "the reminder grain took no Due");
    }

    /// Wait until the silo's clock holds `slots` entries.
    async fn slots_reach(&'static self, slots: usize) {
        for _ in 0..ATTEMPTS {
            if self.slots().await == slots {
                return;
            }
            self.binding.sleep(PERIOD).await;
        }
        assert_eq!(self.slots().await, slots, "the clock kept other entries");
    }

    async fn every(&'static self, bell: u32, name: &'static str, period: Duration, strike: u32) {
        let start = Start::new(period, Some(period), Bell::mail(Strike { n: strike }));
        self.timer(bell, name, start).await;
    }

    async fn once(&'static self, bell: u32, name: &'static str, due: Duration, strike: u32) {
        self.once_mail(bell, name, due, Bell::mail(Strike { n: strike }))
            .await;
    }

    async fn once_mail(
        &'static self,
        bell: u32,
        name: &'static str,
        due: Duration,
        mail: BellMail,
    ) {
        self.timer(bell, name, Start::new(due, None, mail)).await;
    }

    async fn ask<M>(&'static self, bell: u32, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message<Reply: Send>,
        BellApi: Accepts<M> + Decodes<M>,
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
    let silo = Tower::start(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 5).await;
}

/// A timer without a period delivers once, not before it is due.
pub async fn timers_without_period_fire_once<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    let due = SETTLED;
    let earliest = silo.binding.now() + due;
    silo.once(BELL, "once", due, 1).await;
    silo.reaches(BELL, 1).await;
    assert!(silo.binding.now() >= earliest, "fired early");
    assert_eq!(silo.silent(BELL).await, 1);
}

/// Starting a timer again replaces it, whether it has a period or not.
pub async fn started_timers_replace_their_namesake<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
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
    let silo = Tower::start(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 3).await;
    silo.timer(BELL, "beat", Stop).await;
    let before = silo.silent(BELL).await;
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, before + 3).await;
}

/// Stopping a timer before it is due cancels its only delivery.
pub async fn timers_stopped_before_they_are_due_never_fire<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    silo.once(BELL, "once", SETTLED, 1).await;
    silo.timer(BELL, "once", Stop).await;
    assert_eq!(silo.silent(BELL).await, 0);
}

/// Stopping a timer that never started, or already ended, is answered.
pub async fn stopping_absent_timers_is_harmless<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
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
    let silo = Tower::start(binding, None);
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
    let silo = Tower::start(binding, Some(idle));
    silo.once(BELL, "first", Duration::ZERO, 1).await;
    silo.reaches(BELL, 1).await;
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

/// A grain sets timers on itself, once or with a period, for messages
/// only it takes.
pub async fn grains_set_their_own_timers<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    let once = Ring {
        due: PERIOD,
        period: None,
        n: 1,
    };
    assert_eq!(silo.ask(BELL, once).await, Ok(Ok(())));
    silo.reaches(BELL, 1).await;
    assert_eq!(silo.silent(BELL).await, 1);
    let every = Ring {
        due: PERIOD,
        period: Some(PERIOD),
        n: 1,
    };
    assert_eq!(silo.ask(BELL, every).await, Ok(Ok(())));
    silo.reaches(BELL, 4).await;
}

/// The reminder grain keeping a timer retires once idle, and the timer
/// still fires, once, waking it.
pub async fn armed_grains_idle_out_and_still_fire<H: TimerHarness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let timers = TimersConfig::builder()
        .reminders(HostConfig::builder().idle(Some(idle)).build())
        .build();
    let silo = Tower::start_with(binding, None, &timers, ClockConfig::default());
    silo.once(BELL, "late", idle * 10, 1).await;
    silo.reaches(BELL, 1).await;
    assert_eq!(silo.silent(BELL).await, 1);
    assert!(!silo.stored(BELL).await, "the fired one-shot stayed stored");
    assert_eq!(silo.slots().await, 0, "the clock kept the reminder grain");
}

/// A [`Due`] finding nothing due delivers nothing, and leaves nothing
/// behind for a grain without timers.
pub async fn stale_dues_fire_nothing<H: TimerHarness>(binding: H::Binding) {
    const IDLE: u32 = 7;
    let silo = Tower::start(binding, None);
    silo.due(IDLE).await;
    silo.settle().await;
    assert!(!silo.stored(IDLE).await, "a Due stored a reminder grain");
    assert_eq!(silo.slots().await, 0, "a Due left a clock entry");
    silo.once(BELL, "once", SETTLED * 3, 1).await;
    silo.due(BELL).await;
    silo.due(BELL).await;
    silo.settle().await;
    assert_eq!(silo.total(BELL).await, 0, "a Due fired a timer not yet due");
    silo.reaches(BELL, 1).await;
    silo.due(BELL).await;
    assert_eq!(silo.silent(BELL).await, 1);
    assert!(!silo.stored(BELL).await, "the fired one-shot stayed stored");
    silo.slots_reach(0).await;
}

/// One clock wakes the reminder grains of many grains, holding one entry
/// for each however many timers it keeps, each at its earliest deadline: a
/// timer started again for earlier fires first, a stopped one never fires,
/// and each fires at its deadline, exactly on a clock that moves only while
/// every task waits.
pub async fn one_clock_wakes_many_reminder_grains_at_their_deadlines<H: TimerHarness>(
    binding: H::Binding,
) {
    const BELLS: u32 = 6;
    const STOPPED: u32 = 2;
    let silo = Tower::start(binding, None);
    let mut expected = alloc::vec::Vec::new();
    for bell in 1..=BELLS {
        let due = PERIOD * (10 + bell);
        expected.push(silo.binding.now() + due);
        silo.once(bell, "late", due, 1).await;
    }
    let last = silo.binding.now() + PERIOD * 40;
    silo.once(BELL, "later", PERIOD * 40, 10).await;
    assert_eq!(
        silo.slots().await,
        6,
        "the clock holds an entry per timer rather than per grain"
    );
    let earlier = silo.binding.now() + PERIOD * 2;
    silo.once(BELLS, "late", PERIOD * 2, 1).await;
    silo.timer(STOPPED, "late", Stop).await;
    assert_eq!(silo.slots().await, 5, "a stopped grain kept its entry");
    silo.reaches(BELLS, 1).await;
    assert_eq!(silo.total(1).await, 0, "a later timer fired first");
    silo.reaches(BELL, 11).await;
    for bell in 3..BELLS {
        silo.reaches(bell, 1).await;
    }
    assert_eq!(silo.silent(STOPPED).await, 0, "the stopped timer fired");
    silo.slots_reach(0).await;
    let mut instants = alloc::vec![(BELL, last), (BELLS, earlier)];
    instants.extend((3..BELLS).zip(expected.iter().skip(2).copied()));
    for (bell, at) in instants {
        let struck = silo.ask(bell, StruckAt).await;
        if H::EXACT_CLOCK {
            assert_eq!(struck, Ok(Some(at)), "bell {bell} fired off its deadline");
        } else {
            assert!(
                struck.is_ok_and(|struck| struck >= Some(at)),
                "bell {bell} fired early"
            );
        }
    }
}

/// A clock holding as many entries as its configuration allows refuses a
/// timer for one more grain, which then keeps nothing, and still takes the
/// timers of the grains it holds an entry for.
pub async fn full_clocks_refuse_timers_and_keep_nothing<H: TimerHarness>(binding: H::Binding) {
    let clock = ClockConfig::builder()
        .entries(Capacity::from_const(2))
        .build();
    let silo = Tower::start_with(binding, None, &TimersConfig::default(), clock);
    silo.once(1, "far", SETTLED * 100, 1).await;
    silo.once(2, "far", SETTLED * 100, 1).await;
    let near = |n| Start::new(PERIOD, None, Bell::mail(Strike { n }));
    assert_eq!(
        silo.try_timer(3, "near", near(1)).await,
        Err(NoReply),
        "a full clock took a grain more"
    );
    assert!(!silo.stored(3).await, "the refused timer was stored");
    assert_eq!(silo.slots().await, 2);
    assert_eq!(silo.silent(3).await, 0, "the refused timer fired");
    silo.once(1, "near", PERIOD, 1).await;
    silo.reaches(1, 1).await;
    silo.timer(2, "far", Stop).await;
    silo.once(3, "near", PERIOD, 1).await;
    silo.reaches(3, 1).await;
    assert_eq!(silo.silent(3).await, 1);
}

/// A grain that, in the turn a firing caused, sets a timer of its own is
/// answered at once: it waits for no timeout, and the new timer fires.
pub async fn a_target_arming_during_its_firing_does_not_wait<H: TimerHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    let started = silo.binding.now();
    silo.once_mail(BELL, "relay", PERIOD, Bell::mail(Relay { n: 1 }))
        .await;
    silo.reaches(BELL, 2).await;
    assert!(
        silo.binding.now().saturating_sub(started) < SETTLED * 5,
        "setting a timer from a firing waited"
    );
}

/// A grain whose mailbox holds one request sets a timer in the turn a
/// firing caused while more firings of its reminder grain wait for room in
/// that mailbox: it is answered at once rather than after the response
/// timeout, and every firing arrives.
pub async fn grains_arming_while_firings_fill_their_mailbox_do_not_wait<H: TimerHarness>(
    binding: H::Binding,
) {
    const CHAINED: u32 = 3;
    let response = SETTLED * 5;
    let silo = Tower::start_full(
        binding,
        Capacity::from_const(1),
        &TimersConfig::default(),
        ClockConfig::default(),
        SiloConfig::builder().response_timeout(response).build(),
    );
    for name in ["a", "b", "c"] {
        silo.once_mail(BELL, name, PERIOD * 5, Bell::mail(Chain { n: 1 }))
            .await;
    }
    silo.reaches(BELL, CHAINED - 1).await;
    assert!(
        silo.ask(BELL, SlowestArm)
            .await
            .is_ok_and(|waited| waited < response / 2),
        "setting a timer waited for the response timeout"
    );
    silo.reaches(BELL, CHAINED).await;
}

/// Expands one `#[test]` per timer scenario for a [`TimerHarness`], and
/// one ignored `#[test]` per open scenario, which fails today, with the
/// reason it is open.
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
            grains_set_their_own_timers,
            armed_grains_idle_out_and_still_fire,
            a_target_arming_during_its_firing_does_not_wait,
            stale_dues_fire_nothing,
            one_clock_wakes_many_reminder_grains_at_their_deadlines,
            full_clocks_refuse_timers_and_keep_nothing,
        );
        $crate::timer_tests!(@open $harness;
            grains_arming_while_firings_fill_their_mailbox_do_not_wait =>
                "open: a firing waits for room in its grain's mailbox inside the reminder grain's turn (reminder lane 4)",
        );
    };
    (@open $harness:ty; $($scenario:ident => $reason:literal),* $(,)?) => {
        $(
            #[test]
            #[ignore = $reason]
            fn $scenario() {
                <$harness as $crate::conformance::Harness>::run(
                    $crate::conformance::timers::$scenario::<$harness>,
                );
            }
        )*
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
