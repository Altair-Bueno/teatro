//! Scenarios for the reminders of a binding: the [`ReminderFront`](teatro_silo::ReminderFront) and
//! [`Reminders`] grains and the silo's [`Clock`](teatro_silo::Clock), on its channels
//! and its clock.
//!
//! A binding implements [`ReminderHarness`] and expands
//! [`reminder_tests!`](crate::reminder_tests) next to
//! [`conformance_tests!`](crate::conformance_tests):
//!
//! ```ignore
//! impl ReminderHarness for Harness {}
//!
//! teatro_conformance::reminder_tests!(Harness);
//! ```
//!
//! Bindings choose whether late deliveries delay the next ones, so no
//! scenario counts the deliveries of a periodic reminder over a time. A
//! delivery under way when its reminder is stopped or replaced may still
//! arrive.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hasher;
use core::ops::Deref;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::join;
use futures_util::future::join_all;
use lookouts::KitScanner;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::runtime::Fingerprint;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::ReminderName;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::ScanApi;
use teatro::system::Schedule;
use teatro::system::SetReminder;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Due;
use teatro_silo::FiringConfig;
use teatro_silo::Flavor;
use teatro_silo::Flush;
use teatro_silo::Flushed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::MemoryStore;
use teatro_silo::MemoryStores;
use teatro_silo::Missed;
use teatro_silo::ReminderHosts;
use teatro_silo::Reminders;
use teatro_silo::RemindersApi;
use teatro_silo::RemindersConfig;
use teatro_silo::Running;
use teatro_silo::ScanConfig;
use teatro_silo::Scans;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Sleeping;
use teatro_silo::Slots;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::Stores;
use teatro_silo::Told;
use teatro_silo::Undeliverable;
use teatro_silo::Wake;
use teatro_silo::WakeAt;
use teatro_silo::local;

use super::Add;
use super::Counter;
use super::CounterFront;
use super::Harness;
use super::KitStore;
use super::LastingStores;
use super::RESPONSE_TIMEOUT;
use super::Role;
use super::Tap;
use super::ended_within;
use super::in_time;
use super::started;

pub mod clocks;
pub use clocks::clocks_still_to_hear_of_a_grain_hold_up_no_drain;
pub use clocks::clocks_whose_mailbox_stayed_full_wake_their_grains;
pub use clocks::drains_a_full_clock_did_not_answer_wait_for_its_grains;
pub use clocks::drains_a_full_clock_did_not_hear_of_tell_its_grains;
pub use clocks::drains_wait_for_a_grain_that_asked_anew_before_a_late_answer;
pub use clocks::drains_without_a_clock_return;
pub use clocks::grains_a_full_clock_did_not_hear_of_are_told_again;
pub use clocks::grains_told_by_a_drain_leave_a_full_clock;
pub use clocks::lookouts_a_full_clock_did_not_hear_of_go_on_looking;
pub use clocks::reminders_with_an_undrained_clock_do_not_start;
pub use clocks::sleepers_waiting_for_a_full_clock_tell_grains_and_hold_up_no_drain;
pub mod expiry;
pub use expiry::messages_without_a_time_to_live_are_delivered_late;
pub use expiry::one_shots_taken_before_they_expire_are_no_loss;
pub use expiry::one_shots_that_expire_as_their_grain_is_busy_are_given_up_once;
pub use expiry::one_shots_that_ran_are_never_told_as_refused;
pub use expiry::periodic_reminders_skip_a_period_that_expires_as_their_grain_is_busy;
pub use expiry::reminders_expire_by_the_time_to_live_of_their_message;
pub(crate) mod cluster;
pub(crate) mod draining;
pub(crate) mod failing;
pub mod lookouts;
pub(crate) use lookouts::Withheld;
pub use lookouts::draining_silos_stop_looking;
pub use lookouts::draining_silos_whose_clock_is_full_stop_looking;
pub use lookouts::drains_do_not_wait_for_the_grains_a_look_woke;
pub use lookouts::grains_that_do_not_answer_hold_up_no_look;
pub use lookouts::later_looks_find_what_is_due_by_then;
pub use lookouts::looks_refused_by_a_full_spawner_hold_up_no_drain;
pub use lookouts::pages_the_store_fails_are_asked_for_again;
pub use lookouts::periodic_reminders_of_a_crashed_silo_catch_up_once;
pub use lookouts::reminders_a_full_clock_refused_are_found_again;
pub use lookouts::reminders_of_a_crashed_silo_fire_untouched;
pub use lookouts::silos_looking_through_one_store_fire_a_reminder_once;
pub use lookouts::silos_that_cannot_host_the_grains_do_not_look;
pub use lookouts::silos_that_do_not_look_cost_nothing;
pub use lookouts::silos_whose_clock_is_full_as_they_start_go_on_looking;
pub use lookouts::silos_whose_spawner_is_full_at_their_first_look_look_again;

/// Runs the reminder scenarios on a binding, which must tell the
/// [time since the epoch](Binding::since_epoch): most scenarios keep their
/// reminders in a store that counts as outliving the silo.
pub trait ReminderHarness: Harness {
    /// Whether the binding's clock moves only while every task waits, so
    /// that a reminder fires exactly at its deadline, as a paused clock does.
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

/// A virtual grain reminders deliver to.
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
    /// after `due`, then every `period`, on the reminder called `ring`.
    fn ring(due: Duration, period: Option<Duration>, n: u32) -> Result<(), CallError>;
    /// Suite message `kit.bell.struck_at`: when, on the binding's clock,
    /// the bell took its last strike.
    fn struck_at() -> Option<Duration>;
    /// Suite message `kit.bell.slowest_arm`: the longest a bell waited to
    /// set a reminder in a turn a [`Chain`] started.
    fn slowest_arm() -> Duration;
    /// Suite message `kit.bell.plod`: the bell takes `duration` over its
    /// turn, taking nothing else meanwhile.
    fn plod(duration: Duration);
    /// Suite message `kit.bell.stumbles`: when, on the binding's clock,
    /// each turn a [`Stumble`] started failed.
    fn stumbles() -> Vec<Duration>;
    /// Suite message `kit.bell.ring_moot`: the bell sets its reminder `moot`,
    /// due at once and then every `period`, to deliver it a [`Moot`].
    fn ring_moot(period: Option<Duration>) -> Result<(), CallError>;
}

/// What only a bell's reminders deliver to it, which no other grain can send.
#[teatro::interface(
    private,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone))
)]
pub trait BellOwnReminders {
    /// Suite message `kit.bell.strike`.
    #[message(name = "kit.bell.strike")]
    fn strike(n: u32);
    /// Suite message `kit.bell.relay`: the bell strikes itself with `n`,
    /// and, in the same turn, sets its reminder `relayed` to strike it with
    /// `n` again after the suite's period between deliveries.
    #[message(name = "kit.bell.relay")]
    fn relay(n: u32);
    /// Suite message `kit.bell.chain`: the bell strikes itself with `n`,
    /// and, in the same turn, sets its reminder `chained`, due long after the
    /// scenario, keeping how long that took.
    #[message(name = "kit.bell.chain")]
    fn chain(n: u32);
    /// Suite message `kit.bell.stumble`: the bell fails its turn, keeping
    /// when, until `failures` of them failed, and then strikes itself with 1.
    #[message(name = "kit.bell.stumble")]
    fn stumble(failures: usize);
    /// Suite message `kit.bell.toll`: the bell strikes itself with `n`, in a
    /// turn that ends when the scenario says so, if it listens.
    #[message(name = "kit.bell.toll")]
    fn toll(n: u32);
    /// Suite message `kit.bell.moot`: a strike with 1 that is worth nothing
    /// once it is due.
    #[message(name = "kit.bell.moot", ttl = Duration::ZERO)]
    fn moot();
}

/// What a bell takes: the requests of [`BellApi`], [`Activated`] and those of
/// [`BellOwnReminders`].
pub type BellMail = <Bell as Interfaces>::Mailbox;

/// Adds up its strikes.
#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(LifecycleApi, BellOwnReminders)]
pub struct Bell {
    struck: Struck,
    activations: u32,
    struck_at: Option<Duration>,
    slowest_arm: Duration,
    stumbles: Vec<Duration>,
}

impl Grain for Bell {
    type Interface = BellApi;
    type Error = NoReply;
}

impl Virtual for Bell {}

impl<B: Binding> Handle<Strike, Cx<Tower<B>, BellApi>> for Bell {
    fn handle(
        &mut self,
        Strike { n }: Strike,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.struck.total += n;
        self.struck.activation = self.activations;
        self.struck_at = Some(cx.silo().binding.now());
        ready(Ok(()))
    }
}

impl<B: Binding> Handle<Toll, Cx<Tower<B>, BellApi>> for Bell {
    async fn handle(
        &mut self,
        Toll { n }: Toll,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> Result<(), NoReply> {
        if let Some(ears) = &cx.silo().ears {
            let (release, mut released) = B::Channels::channel(Capacity::ONE);
            let _test_gone = B::Channels::try_send(&ears.tolls, release);
            let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
        }
        self.struck.total += n;
        Ok(())
    }
}

impl<C> Handle<StruckAt, C> for Bell {
    fn handle(
        &mut self,
        StruckAt: StruckAt,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Duration>, NoReply>> {
        ready(Ok(self.struck_at))
    }
}

impl<B: Binding> Handle<Plod, Cx<Tower<B>, BellApi>> for Bell {
    async fn handle(
        &mut self,
        Plod { duration }: Plod,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> Result<(), NoReply> {
        cx.silo().binding.sleep(duration).await;
        Ok(())
    }
}

impl<B: Binding> Handle<Stumble, Cx<Tower<B>, BellApi>> for Bell {
    fn handle(
        &mut self,
        Stumble { failures }: Stumble,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let now = cx.silo().binding.now();
        if self.stumbles.len() < failures {
            self.stumbles.push(now);
            return ready(Err(NoReply));
        }
        self.struck.total += 1;
        self.struck_at = Some(now);
        ready(Ok(()))
    }
}

impl<C> Handle<Stumbles, C> for Bell {
    fn handle(
        &mut self,
        Stumbles: Stumbles,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<Duration>, NoReply>> {
        ready(Ok(self.stumbles.clone()))
    }
}

impl<C> Handle<SlowestArm, C> for Bell {
    fn handle(
        &mut self,
        SlowestArm: SlowestArm,
        _: &mut C,
    ) -> impl Future<Output = Result<Duration, NoReply>> {
        ready(Ok(self.slowest_arm))
    }
}

impl<B: Binding> Handle<Chain, Cx<Tower<B>, BellApi>> for Bell
where
    Cx<Tower<B>, BellApi>: SetReminder<Self>,
{
    async fn handle(
        &mut self,
        Chain { n }: Chain,
        cx: &mut Cx<Tower<B>, BellApi>,
    ) -> Result<(), NoReply> {
        self.struck.total += n;
        let started = cx.silo().binding.now();
        let later = Schedule::once(SETTLED * 100);
        let chained = ReminderName::new("chained");
        let _kept_or_not = cx.remind(chained, later, Strike { n }).await;
        let waited = cx.silo().binding.now().saturating_sub(started);
        self.slowest_arm = self.slowest_arm.max(waited);
        Ok(())
    }
}

impl<C: SetReminder<Self>> Handle<Relay, C> for Bell {
    async fn handle(&mut self, Relay { n }: Relay, cx: &mut C) -> Result<(), NoReply> {
        self.struck.total += n;
        self.struck.activation = self.activations;
        let relayed = ReminderName::new("relayed");
        let relayed = cx
            .remind(relayed, Schedule::once(PERIOD), Strike { n })
            .await;
        assert_eq!(
            relayed,
            Ok(()),
            "a bell could not set a reminder as one fired"
        );
        Ok(())
    }
}

impl<C> Handle<Listen, C> for Bell {
    fn handle(
        &mut self,
        Listen: Listen,
        _: &mut C,
    ) -> impl Future<Output = Result<Struck, NoReply>> {
        ready(Ok(self.struck))
    }
}

impl<C: SetReminder<Self>> Handle<Ring, C> for Bell {
    async fn handle(
        &mut self,
        Ring { due, period, n }: Ring,
        cx: &mut C,
    ) -> Result<Result<(), CallError>, NoReply> {
        let schedule = Schedule { due, period };
        Ok(cx
            .remind(ReminderName::new("ring"), schedule, Strike { n })
            .await)
    }
}

impl<C: SetReminder<Self>> Handle<RingMoot, C> for Bell {
    async fn handle(
        &mut self,
        RingMoot { period }: RingMoot,
        cx: &mut C,
    ) -> Result<Result<(), CallError>, NoReply> {
        let due = Duration::ZERO;
        let schedule = Schedule { due, period };
        Ok(cx.remind(ReminderName::new("moot"), schedule, Moot).await)
    }
}

impl<C> Handle<Moot, C> for Bell {
    fn handle(&mut self, Moot: Moot, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.struck.total += 1;
        ready(Ok(()))
    }
}

impl<C> Handle<Activated, C> for Bell {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

/// Where a test refuses the saves of a [`LossyStore`] with `true`, and lets
/// them through again with `false`.
pub type Refuse<B> = <<B as Binding>::Channels as Channels>::Sender<bool>;

/// The reminder grains' store of a tower whose saves a test can refuse, as
/// the store of a silo that crashed before it saved: it keeps tables in a
/// [`MemoryStore`], and reads what the test sent on `refused` before each
/// save.
#[derive(Dispatch)]
pub struct LossyStore<B: Binding> {
    store: MemoryStore<BellReminders>,
    refused: <B::Channels as Channels>::Receiver<bool>,
    refusing: bool,
}

impl<B: Binding> fmt::Debug for LossyStore<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LossyStore")
            .field("refusing", &self.refusing)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for LossyStore<B> {
    type Interface = StoreApi<BellReminders>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for LossyStore<B> {}

impl<B, C> Handle<Load<BellReminders>, C> for LossyStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<BellReminders>>,
{
    fn handle(
        &mut self,
        load: Load<BellReminders>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(BellReminders, ETag)>, Infallible>> {
        Handle::handle(&mut self.store, load, cx)
    }
}

impl<B, C> Handle<Clear<BellReminders>, C> for LossyStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<BellReminders>>,
{
    fn handle(
        &mut self,
        clear: Clear<BellReminders>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, Infallible>> {
        Handle::handle(&mut self.store, clear, cx)
    }
}

impl<B, C> Handle<Save<BellReminders>, C> for LossyStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<BellReminders>>,
{
    async fn handle(
        &mut self,
        save: Save<BellReminders>,
        cx: &mut C,
    ) -> Result<Saved<BellReminders>, Infallible> {
        while let Some(refusing) = B::Channels::try_recv(&mut self.refused) {
            self.refusing = refusing;
        }
        if self.refusing {
            return Ok(Saved {
                grain: save.grain,
                outcome: Err(Conflict),
            });
        }
        Handle::handle(&mut self.store, save, cx).await
    }
}

/// Hands out one [`LossyStore`], and tells the test what refuses its saves.
struct LossyStores<B: Binding> {
    refuse: <B::Channels as Channels>::Sender<Refuse<B>>,
    outlives_silo: bool,
}

impl<B: Binding> LossyStores<B> {
    /// What `host` makes of such a store, which counts as outliving its silo or
    /// not, and what refuses or lets through that store's saves.
    fn hosted<T>(outlives_silo: bool, host: impl FnOnce(Self) -> T) -> (T, Refuse<B>) {
        let (refuse, mut refusing) = B::Channels::channel(Capacity::ONE);
        let hosted = host(Self {
            refuse,
            outlives_silo,
        });
        let Some(refuse) = B::Channels::try_recv(&mut refusing) else {
            unreachable!("hosting the reminders asks for their store");
        };
        (hosted, refuse)
    }
}

impl<B: Binding> Stores<BellReminders> for LossyStores<B> {
    type Grain = LossyStore<B>;

    fn grain(&self) -> LossyStore<B> {
        let (refuse, refused) = B::Channels::channel(Capacity::Unbounded);
        let _test_gone = B::Channels::try_send(&self.refuse, refuse);
        LossyStore {
            store: MemoryStore::default(),
            refused,
            refusing: false,
        }
    }

    fn outlives_silo(&self) -> bool {
        self.outlives_silo
    }
}

impl<B: Binding> Scans<BellReminders> for LossyStores<B> {
    type Scanner = KitScanner<BellReminders>;

    fn scanner(&self) -> KitScanner<BellReminders> {
        KitScanner::default()
    }
}

/// What lets one save held by a [`GatedStore`] through, or one [`Toll`] end.
pub type Release<B> = <<B as Binding>::Channels as Channels>::Sender<()>;

/// A store for the reminder grains of a tower that takes requests side by
/// side, as one in front of a remote database does, and holds each save of
/// the table of bell [`HELD`] until the test lets it through with what the
/// store sent it. It keeps nothing: it is for reminder grains that are not
/// activated again.
#[derive(Dispatch)]
#[dispatch(reads)]
pub struct GatedStore<B: Binding> {
    held: <B::Channels as Channels>::Sender<Release<B>>,
}

impl<B: Binding> fmt::Debug for GatedStore<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GatedStore")
    }
}

impl<B: Binding> Grain for GatedStore<B> {
    type Interface = StoreApi<BellReminders>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for GatedStore<B> {}

impl<B: Binding, C> Query<Load<BellReminders>, C> for GatedStore<B> {
    fn query(
        &self,
        _: Load<BellReminders>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<(BellReminders, ETag)>, Infallible>> {
        ready(Ok(None))
    }
}

impl<B: Binding, C> Query<Clear<BellReminders>, C> for GatedStore<B> {
    fn query(
        &self,
        _: Clear<BellReminders>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, Infallible>> {
        ready(Ok(Ok(())))
    }
}

impl<B, C> Query<Save<BellReminders>, C> for GatedStore<B>
where
    B: Binding,
    C: teatro::Activation<Interface = StoreApi<BellReminders>>,
{
    async fn query(
        &self,
        Save { grain, .. }: Save<BellReminders>,
        cx: &mut C,
    ) -> Result<Saved<BellReminders>, Infallible> {
        if *cx.id().key().key() == HELD {
            let (release, mut released) = B::Channels::channel(Capacity::ONE);
            let _test_gone = B::Channels::try_send(&self.held, release);
            let _released_or_gone = B::Channels::recv(&mut released).await;
        }
        Ok(Saved {
            grain,
            outcome: Ok(ETag(1)),
        })
    }
}

/// Hands out a [`GatedStore`].
struct GatedStores<B: Binding> {
    held: <B::Channels as Channels>::Sender<Release<B>>,
}

impl<B: Binding> Stores<BellReminders> for GatedStores<B> {
    type Grain = GatedStore<B>;

    fn grain(&self) -> GatedStore<B> {
        GatedStore {
            held: self.held.clone(),
        }
    }
}

impl<B: Binding> Scans<BellReminders> for GatedStores<B> {
    type Scanner = KitScanner<BellReminders>;

    fn scanner(&self) -> KitScanner<BellReminders> {
        KitScanner::default()
    }
}

/// The silo the reminder scenarios run.
pub struct Tower<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    bells: Host<BellApi, Self, BellMail>,
    store: Host<StoreApi<Bell>, Self>,
    clock: Host<ClockApi<Local>, Self>,
    reminders: ReminderHosts<BellApi, Self>,
    /// Where the test hears of the silo, when it asked.
    ears: Option<Ears<B>>,
}

/// Settings of the hosts of a [`Tower`].
#[derive(Clone, Copy)]
struct Hosts {
    spawner: HostConfig,
    bells: HostConfig,
}

impl Hosts {
    /// Bells hosted as `bells` says, and a spawner that is never full.
    fn of(bells: HostConfig) -> Self {
        Self {
            spawner: HostConfig::default(),
            bells,
        }
    }
}

/// Where a scenario hears of its [`Tower`].
struct Ears<B: Binding> {
    /// The messages the silo gave up.
    told: <B::Channels as Channels>::Sender<Undeliverable<Infallible>>,
    /// What ends each [`Toll`] that began.
    tolls: <B::Channels as Channels>::Sender<Release<B>>,
}

/// The scenario's end of its [`Ears`].
struct Hearing<B: Binding> {
    told: <B::Channels as Channels>::Receiver<Undeliverable<Infallible>>,
    tolls: <B::Channels as Channels>::Receiver<Release<B>>,
}

impl<B: Binding> Ears<B> {
    fn open() -> (Self, Hearing<B>) {
        let (told, hearing) = B::Channels::channel(Capacity::Unbounded);
        let (tolls, tolling) = B::Channels::channel(Capacity::Unbounded);
        let hearing = Hearing {
            told: hearing,
            tolls: tolling,
        };
        (Self { told, tolls }, hearing)
    }
}

/// The reminder grains keeping the reminders of bells.
type BellReminders = Reminders<BellApi, BellMail>;

impl<B: Binding> fmt::Debug for Tower<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tower")
    }
}

impl<B: Binding> Silo for Tower<B> {
    type Binding = B;
    type Flavor = Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn undelivered(silo: &SiloHandle<Self>, lost: &Undeliverable<Infallible>) {
        if let Some(ears) = &silo.ears {
            let _test_gone = B::Channels::try_send(&ears.told, lost.clone());
        }
    }
}

teatro_silo::routes!(impl<B: Binding> Tower<B> {
    SpawnApi<LocalTask> => spawner,
    BellApi => bells as Bell,
    StoreApi<Bell> => store,
    ClockApi<Local> => clock,
    SetReminderApi<BellApi, _> => reminders,
});

/// Time between deliveries of the periodic reminders.
const PERIOD: Duration = Duration::from_millis(10);

/// Many periods: a delivery under way arrives, and a reminder still running
/// fires again.
const SETTLED: Duration = Duration::from_millis(100);

/// How often a scenario looks for deliveries it expects, once per
/// [`PERIOD`].
const ATTEMPTS: u32 = 500;

const BELL: u32 = 1;

/// The bell whose reminder grain's saves a [`GatedStore`] holds.
pub const HELD: u32 = 2;

impl<B: Binding + SpawnLocal> Tower<B> {
    /// A tower with the default reminders, their tables in a store that ends
    /// with the silo.
    fn start(binding: B, idle: Option<Duration>) -> Belfry<B> {
        Self::assembled(
            binding,
            HostConfig::builder().idle(idle).build(),
            &unscanned(),
            ClockConfig::default(),
            SiloConfig::default(),
            MemoryStores,
        )
    }

    /// A tower whose reminder grains' store counts as outliving it.
    fn start_with(
        binding: B,
        idle: Option<Duration>,
        reminders: &RemindersConfig,
        clock: ClockConfig,
    ) -> Belfry<B> {
        let bells = HostConfig::builder().idle(idle).build();
        Self::assembled(
            binding,
            bells,
            reminders,
            clock,
            SiloConfig::default(),
            LastingStores,
        )
    }

    /// A tower whose bells' mailboxes hold `mailbox` requests, set up by
    /// `silo`, its reminder grains' store counting as outliving it.
    fn start_full(
        binding: B,
        mailbox: Capacity,
        reminders: &RemindersConfig,
        clock: ClockConfig,
        silo: SiloConfig,
    ) -> Belfry<B> {
        let bells = HostConfig::builder().mailbox(mailbox).build();
        Self::assembled(binding, bells, reminders, clock, silo, LastingStores)
    }

    /// A tower whose reminder grains keep their tables in a [`LossyStore`],
    /// which counts as outliving the silo or not, and what refuses or lets
    /// through that store's saves.
    fn start_lossy(
        binding: B,
        reminders: &RemindersConfig,
        outlives_silo: bool,
    ) -> (Belfry<B>, Refuse<B>) {
        LossyStores::<B>::hosted(outlives_silo, |stores| {
            Self::start_storing(binding, reminders, stores)
        })
    }

    /// A tower whose reminder grains keep their tables in what `stores`
    /// hands out.
    fn start_storing<P, G, C>(binding: B, reminders: &RemindersConfig, stores: P) -> Belfry<B>
    where
        P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
        G: local::PinAll<Self, Interface = StoreApi<BellReminders>>,
        C: local::PinAll<Self, Interface = ScanApi<BellReminders>>,
    {
        let bells = HostConfig::default();
        let clock = ClockConfig::default();
        Self::assembled(
            binding,
            bells,
            reminders,
            clock,
            SiloConfig::default(),
            stores,
        )
    }

    fn assembled<P, G, C>(
        binding: B,
        bells: HostConfig,
        reminders: &RemindersConfig,
        clock: ClockConfig,
        config: SiloConfig,
        stores: P,
    ) -> Belfry<B>
    where
        P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
        G: local::PinAll<Self, Interface = StoreApi<BellReminders>>,
        C: local::PinAll<Self, Interface = ScanApi<BellReminders>>,
    {
        Self::draining(binding, bells, reminders, clock, config, stores).0
    }

    /// [`assembled`](Self::assembled), with the handle that drains the tower.
    fn draining<P, G, C>(
        binding: B,
        bells: HostConfig,
        reminders: &RemindersConfig,
        clock: ClockConfig,
        config: SiloConfig,
        stores: P,
    ) -> (Belfry<B>, Running<Self>)
    where
        P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
        G: local::PinAll<Self, Interface = StoreApi<BellReminders>>,
        C: local::PinAll<Self, Interface = ScanApi<BellReminders>>,
    {
        let hosts = Hosts::of(bells);
        Self::hearing(binding, hosts, reminders, clock, config, stores, None)
    }

    /// [`draining`](Self::draining), telling `ears` of the silo, when given.
    fn hearing<P, G, C>(
        binding: B,
        hosts: Hosts,
        reminders: &RemindersConfig,
        clock: ClockConfig,
        config: SiloConfig,
        stores: P,
        ears: Option<Ears<B>>,
    ) -> (Belfry<B>, Running<Self>)
    where
        P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
        G: local::PinAll<Self, Interface = StoreApi<BellReminders>>,
        C: local::PinAll<Self, Interface = ScanApi<BellReminders>>,
    {
        let mut boot = Boot::new();
        let silo = Self {
            binding,
            config,
            ears,
            spawner: local::spawner(&mut boot, hosts.spawner),
            bells: local::host_virtual::<Bell, _>(&mut boot, hosts.bells),
            store: local::pin_all(
                &mut boot,
                HostConfig::default(),
                KitStore::<Bell>::default(),
            ),
            clock: local::clock(&mut boot, clock),
            reminders: local::host_reminders(&mut boot, *reminders, stores),
        };
        let running = started(boot.start(silo));
        (Belfry(running.handle()), running)
    }
}

/// A running [`Tower`], as a scenario drives it.
#[derive_where(Clone)]
struct Belfry<B: Binding>(SiloHandle<Tower<B>>);

impl<B: Binding> Deref for Belfry<B> {
    type Target = SiloHandle<Tower<B>>;

    fn deref(&self) -> &SiloHandle<Tower<B>> {
        &self.0
    }
}

impl<B: Binding> Belfry<B> {
    async fn reminder<M>(&self, bell: u32, name: &'static str, msg: M)
    where
        M: Message<Reply = ()>,
        SetReminderApi<BellApi, BellMail>: Accepts<M>,
    {
        let reply = self.try_reminder(bell, name, msg).await;
        assert_eq!(reply, Ok(()), "the reminder grain did not answer");
    }

    async fn try_reminder<M>(&self, bell: u32, name: &'static str, msg: M) -> Result<(), CallError>
    where
        M: Message<Reply = ()>,
        SetReminderApi<BellApi, BellMail>: Accepts<M>,
    {
        let reminder = GrainId::<SetReminderApi<BellApi, BellMail>>::new((
            GrainId::new(bell),
            ReminderName::new(name),
        ));
        match Client::new(&self.0).request_local(&reminder, msg).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        }
    }

    /// Whether the store holds a table for the reminder grain of `bell`.
    async fn stored(&self, bell: u32) -> bool {
        self.tag(bell).await.is_some()
    }

    /// The tag of the table the store holds for the reminder grain of
    /// `bell`, which every save changes.
    async fn tag(&self, bell: u32) -> Option<ETag> {
        self.load(bell).await.map(|(_, tag)| tag)
    }

    /// The table the store holds for the reminder grain of `bell`.
    async fn table(&self, bell: u32) -> BellReminders {
        let loaded = self.load(bell).await;
        assert!(loaded.is_some(), "the store holds no table");
        loaded.map_or_else(Default::default, |(table, _)| table)
    }

    /// Store `table` for the reminder grain of `bell`, which never ran here.
    async fn restore(&self, bell: u32, table: BellReminders) {
        let store = GrainId::<StoreApi<BellReminders>>::new(GrainId::new(bell));
        let save = Save {
            grain: table,
            expected: None,
        };
        let saved = match Client::new(&self.0).request_local(&store, save).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        assert!(
            saved.is_ok_and(|saved| saved.outcome.is_ok()),
            "the store took no table"
        );
    }

    async fn load(&self, bell: u32) -> Option<(BellReminders, ETag)> {
        let table = GrainId::<StoreApi<BellReminders>>::new(GrainId::new(bell));
        let loaded = match Client::new(&self.0)
            .request_local(&table, Load::new())
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        assert!(loaded.is_ok(), "the reminder grains' store did not answer");
        loaded.ok().flatten()
    }

    /// Wait until `at` on the binding's clock.
    async fn sleep_until(&self, at: Duration) {
        self.0.binding.sleep_until(at).await;
    }

    /// How many grains the silo's clock holds an entry for.
    async fn slots(&self) -> usize {
        let clock = GrainId::<ClockApi<Local>>::new(());
        let slots = match Client::new(&self.0).request_local(&clock, Slots).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        assert!(slots.is_ok(), "the clock did not answer");
        slots.unwrap_or_default()
    }

    /// Send the reminder grain of `bell` a [`Due`] of no clock.
    async fn due(&self, bell: u32) {
        let reminders = GrainId::<RemindersApi<BellApi, BellMail>>::new(bell);
        let sent = Client::new(&self.0).post_local(&reminders, Due).await;
        assert!(sent.is_ok(), "the reminder grain took no Due");
    }

    /// Wait until the silo's clock holds `slots` entries.
    async fn slots_reach(&self, slots: usize) {
        for _ in 0..ATTEMPTS {
            if self.slots().await == slots {
                return;
            }
            self.0.binding.sleep(PERIOD).await;
        }
        assert_eq!(self.slots().await, slots, "the clock kept other entries");
    }

    async fn every(&self, bell: u32, name: &'static str, period: Duration, strike: u32) {
        let start = Start::new(Schedule::every(period), Bell::mail(Strike { n: strike }));
        self.reminder(bell, name, start).await;
    }

    async fn once(&self, bell: u32, name: &'static str, due: Duration, strike: u32) {
        self.once_mail(bell, name, due, Bell::mail(Strike { n: strike }))
            .await;
    }

    async fn once_mail(&self, bell: u32, name: &'static str, due: Duration, mail: BellMail) {
        self.reminder(bell, name, Start::new(Schedule::once(due), mail))
            .await;
    }

    async fn ask<M>(&self, bell: u32, msg: M) -> Result<M::Reply, CallError>
    where
        M: Message<Reply: Send>,
        BellApi: Accepts<M> + Decodes<M>,
    {
        match Client::new(&self.0)
            .request_local(&GrainId::<BellApi>::new(bell), msg)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        }
    }

    /// Keep `bell` busy for `duration`, its mailbox, which holds one
    /// request, full behind that turn.
    async fn busy(&self, bell: u32, duration: Duration) {
        self.plod(bell, duration).await;
        self.plod(bell, Duration::ZERO).await;
    }

    /// Keep `bell` busy for `duration`, its mailbox empty behind that turn.
    async fn plod(&self, bell: u32, duration: Duration) {
        let bell = GrainId::<BellApi>::new(bell);
        let sent = Client::new(&self.0)
            .post_local(&bell, Plod { duration })
            .await;
        assert!(sent.is_ok(), "the bell took no plod");
    }

    async fn total(&self, bell: u32) -> u32 {
        let struck = self.ask(bell, Listen).await;
        assert!(struck.is_ok(), "bell {bell} did not answer");
        struck.map_or(0, |struck| struck.total)
    }

    async fn settle(&self) {
        self.0.binding.sleep(SETTLED).await;
    }

    /// Wait until `bell` was struck with at least `total`.
    async fn reaches(&self, bell: u32, total: u32) {
        for _ in 0..ATTEMPTS {
            if self.total(bell).await >= total {
                return;
            }
            self.0.binding.sleep(PERIOD).await;
        }
        let reached = self.total(bell).await;
        assert!(reached >= total, "struck with {reached} of {total}");
    }

    /// Check that nothing strikes `bell` once deliveries under way arrived,
    /// and return what it was struck with.
    async fn silent(&self, bell: u32) -> u32 {
        self.settle().await;
        let settled = self.total(bell).await;
        self.settle().await;
        assert_eq!(
            self.total(bell).await,
            settled,
            "a reminder that is gone fired"
        );
        settled
    }
}

/// A reminder with a period delivers again and again.
pub async fn periodic_reminders_keep_firing<H: ReminderHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 5).await;
}

/// A reminder without a period delivers once, not before it is due.
pub async fn reminders_without_period_fire_once<H: ReminderHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    let due = SETTLED;
    let earliest = silo.binding.now() + due;
    silo.once(BELL, "once", due, 1).await;
    silo.reaches(BELL, 1).await;
    assert!(silo.binding.now() >= earliest, "fired early");
    assert_eq!(silo.silent(BELL).await, 1);
}

/// Starting a reminder again replaces it, whether it has a period or not.
pub async fn started_reminders_replace_their_namesake<H: ReminderHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 3).await;
    silo.once(BELL, "beat", SETTLED * 100, 1).await;
    let before = silo.silent(BELL).await;
    silo.once(BELL, "beat", PERIOD, 1000).await;
    silo.reaches(BELL, before + 1000).await;
    assert_eq!(silo.silent(BELL).await, before + 1000);
}

/// A stopped reminder delivers no more, and may be started again.
pub async fn stopped_reminders_stay_silent<H: ReminderHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 3).await;
    silo.reminder(BELL, "beat", Stop).await;
    let before = silo.silent(BELL).await;
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, before + 3).await;
}

/// Stopping a reminder before it is due cancels its only delivery.
pub async fn reminders_stopped_before_they_are_due_never_fire<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = Tower::start(binding, None);
    silo.once(BELL, "once", SETTLED, 1).await;
    silo.reminder(BELL, "once", Stop).await;
    assert_eq!(silo.silent(BELL).await, 0);
}

/// Stopping a reminder that never started, or already ended, is answered.
pub async fn stopping_absent_reminders_is_harmless<H: ReminderHarness>(binding: H::Binding) {
    let silo = Tower::start(binding, None);
    silo.reminder(BELL, "never", Stop).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.reaches(BELL, 1).await;
    silo.reminder(BELL, "once", Stop).await;
    silo.reminder(BELL, "once", Stop).await;
    assert_eq!(silo.silent(BELL).await, 1);
}

/// Reminders of one grain with different names, and reminders of different
/// grains with one name, run on when another is stopped.
pub async fn reminders_are_told_apart_by_grain_and_name<H: ReminderHarness>(binding: H::Binding) {
    const OTHER: u32 = 2;
    const CHIME: u32 = 10_000;
    let silo = Tower::start(binding, None);
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.every(BELL, "chime", PERIOD, CHIME).await;
    silo.every(OTHER, "beat", PERIOD, 1).await;
    silo.reaches(BELL, CHIME * 2).await;
    silo.reaches(OTHER, 2).await;

    silo.reminder(BELL, "beat", Stop).await;
    silo.settle().await;
    let struck = silo.total(BELL).await;
    let other = silo.total(OTHER).await;
    silo.reaches(BELL, struck + CHIME * 3).await;
    silo.reaches(OTHER, other + 3).await;
    assert_eq!(
        silo.total(BELL).await % CHIME,
        struck % CHIME,
        "the stopped reminder fired"
    );
}

/// A delivery activates its grain again when it retired meanwhile.
pub async fn reminders_wake_retired_grains<H: ReminderHarness>(binding: H::Binding) {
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

/// A grain sets reminders on itself, once or with a period, for messages
/// only it takes.
pub async fn grains_set_their_own_reminders<H: ReminderHarness>(binding: H::Binding) {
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

/// The reminder grain keeping a reminder retires once idle, and the reminder
/// still fires, once, waking it.
pub async fn armed_grains_idle_out_and_still_fire<H: ReminderHarness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let mut reminders = unscanned();
    reminders.reminders.idle = Some(idle);
    let silo = Tower::start_with(binding, None, &reminders, ClockConfig::default());
    silo.once(BELL, "late", idle * 10, 1).await;
    silo.reaches(BELL, 1).await;
    assert_eq!(silo.silent(BELL).await, 1);
    assert!(!silo.stored(BELL).await, "the fired one-shot stayed stored");
    assert_eq!(silo.slots().await, 0, "the clock kept the reminder grain");
}

/// A [`Due`] finding nothing due delivers nothing, and leaves nothing
/// behind for a grain without reminders.
pub async fn stale_dues_fire_nothing<H: ReminderHarness>(binding: H::Binding) {
    const IDLE: u32 = 7;
    let silo = Tower::start_with(binding, None, &unscanned(), ClockConfig::default());
    silo.due(IDLE).await;
    silo.settle().await;
    assert!(!silo.stored(IDLE).await, "a Due stored a reminder grain");
    assert_eq!(silo.slots().await, 0, "a Due left a clock entry");
    silo.once(BELL, "once", SETTLED * 3, 1).await;
    silo.due(BELL).await;
    silo.due(BELL).await;
    silo.settle().await;
    assert_eq!(
        silo.total(BELL).await,
        0,
        "a Due fired a reminder not yet due"
    );
    silo.reaches(BELL, 1).await;
    silo.due(BELL).await;
    assert_eq!(silo.silent(BELL).await, 1);
    assert!(!silo.stored(BELL).await, "the fired one-shot stayed stored");
    silo.slots_reach(0).await;
}

/// One clock wakes the reminder grains of many grains, holding one entry
/// for each however many reminders it keeps, each at its earliest deadline: a
/// reminder started again for earlier fires first, a stopped one never fires,
/// and each fires at its deadline, exactly on a clock that moves only while
/// every task waits.
pub async fn one_clock_wakes_many_reminder_grains_at_their_deadlines<H: ReminderHarness>(
    binding: H::Binding,
) {
    const BELLS: u32 = 6;
    const STOPPED: u32 = 2;
    let silo = Tower::start(binding, None);
    let mut expected = Vec::new();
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
        "the clock holds an entry per reminder rather than per grain"
    );
    let earlier = silo.binding.now() + PERIOD * 2;
    silo.once(BELLS, "late", PERIOD * 2, 1).await;
    silo.reminder(STOPPED, "late", Stop).await;
    assert_eq!(silo.slots().await, 5, "a stopped grain kept its entry");
    silo.reaches(BELLS, 1).await;
    assert_eq!(silo.total(1).await, 0, "a later reminder fired first");
    silo.reaches(BELL, 11).await;
    for bell in 3..BELLS {
        silo.reaches(bell, 1).await;
    }
    assert_eq!(silo.silent(STOPPED).await, 0, "the stopped reminder fired");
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
/// reminder for one more grain, which then keeps nothing, and still takes the
/// reminders of the grains it holds an entry for.
pub async fn full_clocks_refuse_reminders_and_keep_nothing<H: ReminderHarness>(
    binding: H::Binding,
) {
    let clock = ClockConfig::builder()
        .entries(Capacity::from_const(2))
        .build();
    let silo = Tower::start_with(binding, None, &unscanned(), clock);
    silo.once(1, "far", SETTLED * 100, 1).await;
    silo.once(2, "far", SETTLED * 100, 1).await;
    let near = |n| Start::new(Schedule::once(PERIOD), Bell::mail(Strike { n }));
    assert_eq!(
        silo.try_reminder(3, "near", near(1)).await,
        Err(CallError::NoReply),
        "a full clock took a grain more"
    );
    assert!(!silo.stored(3).await, "the refused reminder was stored");
    assert_eq!(silo.slots().await, 2);
    assert_eq!(silo.silent(3).await, 0, "the refused reminder fired");
    silo.once(1, "near", PERIOD, 1).await;
    silo.reaches(1, 1).await;
    silo.reminder(2, "far", Stop).await;
    silo.once(3, "near", PERIOD, 1).await;
    silo.reaches(3, 1).await;
    assert_eq!(silo.silent(3).await, 1);
}

/// A grain that, in the turn a firing caused, sets a reminder of its own is
/// answered at once: it waits for no timeout, and the new reminder fires.
pub async fn a_target_arming_during_its_firing_does_not_wait<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = Tower::start(binding, None);
    let started = silo.binding.now();
    silo.once_mail(BELL, "relay", PERIOD, Bell::mail(Relay { n: 1 }))
        .await;
    silo.reaches(BELL, 2).await;
    assert!(
        silo.binding.now().saturating_sub(started) < SETTLED * 5,
        "setting a reminder from a firing waited"
    );
}

/// A periodic firing changes no reminder the reminder grain keeps, and writes
/// nothing to its store while the grain stays active.
pub async fn periodic_firings_write_nothing_to_the_store<H: ReminderHarness>(binding: H::Binding) {
    let silo = Tower::start_with(binding, None, &unscanned(), ClockConfig::default());
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 2).await;
    let saved = silo.tag(BELL).await;
    assert!(saved.is_some(), "the armed reminder was not saved");
    silo.reaches(BELL, 6).await;
    assert_eq!(
        silo.tag(BELL).await,
        saved,
        "a periodic firing wrote to the store"
    );
}

/// The default reminders of a silo that never looks through its store, so that
/// its clock wakes only the reminder grains of the scenario.
fn unscanned() -> RemindersConfig {
    let scan = ScanConfig::builder().every(None).build();
    RemindersConfig::builder().scan(scan).build()
}

/// Period of the reminders whose reminder grains idle out between firings.
const SLOW: Duration = Duration::from_millis(400);

/// The default reminders, their reminder grains idling out well within
/// [`SLOW`].
fn idling_reminders() -> RemindersConfig {
    let mut reminders = unscanned();
    reminders.reminders.idle = Some(PERIOD * 3);
    reminders
}

/// A reminder grain that idles out between periodic firings saves its
/// table as it retires, so that a reload between firings neither repeats
/// nor skips one.
pub async fn reminder_grains_save_their_table_as_they_idle_out<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = Tower::start_with(binding, None, &idling_reminders(), ClockConfig::default());
    let armed = silo.binding.now();
    silo.every(BELL, "beat", SLOW, 1).await;
    silo.sleep_until(armed + SLOW / 2).await;
    let saved = silo.tag(BELL).await;
    silo.sleep_until(armed + SLOW * 3 / 2).await;
    assert_ne!(
        silo.tag(BELL).await,
        saved,
        "the reminder grain did not save its table as it idled out"
    );
    silo.once(BELL, "far", SETTLED * 100, 1000).await;
    silo.sleep_until(armed + SLOW * 7 / 2).await;
    assert_eq!(
        silo.total(BELL).await,
        3,
        "a reload repeated or skipped a firing"
    );
    silo.reminder(BELL, "beat", Stop).await;
}

/// A reminder grain whose deferred save was lost, as a silo that crashed
/// before saving loses it, still fires its periodic reminder after a reload,
/// and repeats only the firing made since its last save, once.
pub async fn a_lost_deferred_save_repeats_the_last_firing_once<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, refuse) = Tower::start_lossy(binding, &idling_reminders(), true);
    let armed = silo.binding.now();
    silo.every(BELL, "beat", SLOW, 1).await;
    silo.sleep_until(armed + SLOW * 5 / 2).await;
    assert!(<<H::Binding as Binding>::Channels as Channels>::try_send(&refuse, true).is_ok());
    silo.sleep_until(armed + SLOW * 7 / 2).await;
    assert!(<<H::Binding as Binding>::Channels as Channels>::try_send(&refuse, false).is_ok());
    assert_eq!(silo.total(BELL).await, 3);
    silo.once(BELL, "far", SETTLED * 100, 1000).await;
    silo.sleep_until(armed + SLOW * 9 / 2).await;
    assert_eq!(
        silo.total(BELL).await,
        5,
        "not exactly the firing since the last save repeated"
    );
    silo.reminder(BELL, "beat", Stop).await;
}

/// A grain whose mailbox holds one request sets a reminder in the turn a
/// firing caused while more firings of its reminder grain wait for room in
/// that mailbox: it is answered at once rather than after the response
/// timeout, and every firing arrives.
pub async fn grains_arming_while_firings_fill_their_mailbox_do_not_wait<H: ReminderHarness>(
    binding: H::Binding,
) {
    const CHAINED: u32 = 3;
    let response = SETTLED * 5;
    let silo = Tower::start_full(
        binding,
        Capacity::from_const(1),
        &unscanned(),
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
        "setting a reminder waited for the response timeout"
    );
    silo.reaches(BELL, CHAINED).await;
}

/// The response timeout of the towers whose bells stay busy past it.
const BUSY_RESPONSE: Duration = Duration::from_millis(300);

/// Longer than a reminder grain waits, by default, before it delivers again
/// a firing its grain had no room for.
const RETRIED: Duration = Duration::from_millis(2_500);

/// A tower whose bells' mailboxes hold one request, and whose senders wait
/// [`BUSY_RESPONSE`] for room, with the reminders `reminders`.
fn busy_tower<B: Binding + SpawnLocal>(binding: B, reminders: &RemindersConfig) -> Belfry<B> {
    let clock = ClockConfig::default();
    Tower::start_full(binding, Capacity::ONE, reminders, clock, busy_config())
}

/// The settings of a tower whose bells are busy.
fn busy_config() -> SiloConfig {
    SiloConfig::builder()
        .response_timeout(BUSY_RESPONSE)
        .build()
}

/// A one-shot reminder whose grain has no room for its firing until the
/// response timeout is not lost: it is delivered again once the grain has
/// room, and then not again.
pub async fn firings_a_busy_grain_had_no_room_for_are_retried<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = busy_tower(binding, &unscanned());
    let busy = silo.binding.now() + BUSY_RESPONSE * 2;
    silo.busy(BELL, BUSY_RESPONSE * 2).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.sleep_until(busy + PERIOD).await;
    silo.reaches(BELL, 1).await;
    assert_eq!(silo.silent(BELL).await, 1, "the firing was delivered twice");
    silo.slots_reach(0).await;
}

/// A reminder stopped while its grain has no room for its firing is stopped at
/// once, without waiting for that grain, and the firing is not delivered
/// again.
pub async fn stops_win_over_firings_on_their_way<H: ReminderHarness>(binding: H::Binding) {
    let silo = busy_tower(binding, &unscanned());
    silo.busy(BELL, BUSY_RESPONSE * 2).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.binding.sleep(PERIOD * 3).await;
    let asked = silo.binding.now();
    silo.reminder(BELL, "once", Stop).await;
    assert!(
        silo.binding.now().saturating_sub(asked) < BUSY_RESPONSE / 3,
        "the stop waited for the firing on its way"
    );
    silo.binding.sleep(BUSY_RESPONSE * 2 + RETRIED).await;
    assert_eq!(
        silo.silent(BELL).await,
        0,
        "the stopped reminder's firing was delivered again"
    );
    silo.slots_reach(0).await;
}

/// A periodic reminder whose grain stays busy for many periods piles no
/// firings up for it: once the grain is free again, it catches up with one
/// firing, then keeps its pace.
pub async fn periodic_reminders_of_a_busy_grain_catch_up_once<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = busy_tower(binding, &unscanned());
    silo.every(BELL, "beat", PERIOD, 1).await;
    silo.reaches(BELL, 2).await;
    let before = silo.total(BELL).await;
    let started = silo.binding.now();
    let plod = BUSY_RESPONSE * 2;
    silo.busy(BELL, plod).await;
    silo.sleep_until(started + plod + PERIOD * 3).await;
    let caught_up = silo.total(BELL).await.saturating_sub(before);
    assert!(
        caught_up <= 8,
        "{caught_up} firings over {} periods: they piled up while the bell was busy",
        (plod + PERIOD * 3).as_millis() / PERIOD.as_millis()
    );
    silo.reaches(BELL, before + caught_up + 3).await;
}

/// Reminders whose firings are delivered again [`PERIOD`] after one was not,
/// and are given up after `attempts`, waiting `ack_wait` to hear whether a
/// firing was delivered.
fn firing_reminders(attempts: Capacity, ack_wait: Duration) -> RemindersConfig {
    let firings = FiringConfig::builder()
        .retry_every(PERIOD)
        .attempts(attempts)
        .ack_wait(ack_wait)
        .build();
    RemindersConfig {
        firings,
        ..unscanned()
    }
}

/// A one-shot reminder whose grain had no room for its firing as many times as
/// its attempts allow is given up: it is gone from its reminder grain, which
/// leaves nothing behind, and its firing never arrives.
pub async fn one_shots_whose_attempts_run_out_are_given_up<H: ReminderHarness>(
    binding: H::Binding,
) {
    let reminders = firing_reminders(Capacity::from_const(2), SETTLED * 100);
    let (ears, mut hearing) = Ears::open();
    let bells = HostConfig::builder().mailbox(Capacity::ONE).build();
    let (silo, _running) = Tower::hearing(
        binding,
        Hosts::of(bells),
        &reminders,
        ClockConfig::default(),
        busy_config(),
        LastingStores,
        Some(ears),
    );
    let plod = BUSY_RESPONSE * 3;
    let busy = silo.binding.now() + plod;
    silo.busy(BELL, plod).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.sleep_until(busy + PERIOD).await;
    assert_eq!(silo.silent(BELL).await, 0, "the given-up firing arrived");
    silo.slots_reach(0).await;
    assert!(
        !silo.stored(BELL).await,
        "the given-up reminder stayed stored"
    );
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing.told);
    let lost = lost.map(|lost| (lost.header.interface, lost.loss));
    let bell = Fingerprint::interface::<BellApi>();
    assert_eq!(lost, Some((bell, Loss::Refused)));
}

/// Wait until a turn of bell [`BELL`] on `silo` failed, and return when the
/// first did, and the table the store of the reminder grains holds by then;
/// `None` once it holds none.
async fn stumbled<B: Binding + SpawnLocal>(silo: &Belfry<B>) -> Option<(Duration, BellReminders)> {
    for _ in 0..ATTEMPTS {
        let stumbles = silo.ask(BELL, Stumbles).await.unwrap_or_default();
        let (table, _) = silo.load(BELL).await?;
        if let Some(first) = stumbles.first() {
            return Some((*first, table));
        }
        silo.binding.sleep(PERIOD).await;
    }
    unreachable!("the reminder neither fired nor was given up");
}

/// A one-shot reminder with a limit on its attempts, each of whose silos ends
/// right after a firing left, as when the firing ends it, is given up after
/// that many firings across all of them: each is counted in the store before
/// it leaves. The next silo takes it as one that may still run, and waits for
/// its `ack_wait` before it fires again.
pub async fn limits_on_attempts_count_across_silos_that_end_as_they_fire<H: ReminderHarness>(
    binding: H::Binding,
) {
    const LIMIT: usize = 2;
    let ack_wait = PERIOD * 5;
    let mut reminders = firing_reminders(Capacity::from_const(LIMIT), ack_wait);
    // Long enough that no silo fires again before it counts as ended.
    reminders.firings.retry_every = SETTLED * 5;
    let tower = || Tower::start_with(binding.clone(), None, &reminders, ClockConfig::default());
    let silo = tower();
    let failures = usize::MAX;
    silo.once_mail(BELL, "once", PERIOD, Bell::mail(Stumble { failures }))
        .await;
    let mut ended = stumbled(&silo).await;
    let mut firings = 0;
    while let Some((fired, table)) = ended {
        firings += 1;
        assert!(firings <= LIMIT, "the limit did not outlast the silos");
        let silo = tower();
        silo.restore(BELL, table).await;
        silo.due(BELL).await;
        ended = stumbled(&silo).await;
        if let Some((again, _)) = &ended {
            assert!(*again >= fired + ack_wait, "fired while it may still run");
        }
    }
    assert_eq!(firings, LIMIT, "given up too early");
}

/// A firing whose outcome its reminder grain did not hear of within its
/// `ack_wait` is delivered again, while the first delivery may still arrive:
/// firings are at least once, and a grain busy for longer than `ack_wait`
/// may take the firing once per `ack_wait` it was busy, and no more.
pub async fn firings_heard_of_late_may_arrive_more_than_once<H: ReminderHarness>(
    binding: H::Binding,
) {
    let ack_wait = PERIOD * 5;
    let reminders = firing_reminders(Capacity::Unbounded, ack_wait);
    let silo = Tower::start_with(binding, None, &reminders, ClockConfig::default());
    let plod = BUSY_RESPONSE * 2 / 3;
    let busy = silo.binding.now() + plod;
    silo.plod(BELL, plod).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.sleep_until(busy + PERIOD).await;
    silo.reaches(BELL, 2).await;
    let most = u32::try_from(plod.as_millis() / ack_wait.as_millis()).unwrap_or(u32::MAX) + 1;
    let struck = silo.silent(BELL).await;
    assert!(
        (2..=most).contains(&struck),
        "the firing arrived {struck} times, not between twice and {most} times"
    );
    silo.slots_reach(0).await;
}

/// Check that `waits` passed between `instants`: exactly, on a clock that
/// moves only while every task waits, and at least that long on any other,
/// where a late task only makes them longer.
fn spaced<H: ReminderHarness>(instants: &[Duration], waits: &[Duration]) {
    let gaps = instants
        .iter()
        .zip(instants.iter().skip(1))
        .map(|(from, to)| to.saturating_sub(*from));
    let gaps: Vec<_> = gaps.collect();
    assert_eq!(gaps.len(), waits.len(), "{gaps:?}");
    if H::EXACT_CLOCK {
        assert_eq!(gaps, waits);
    } else {
        assert!(
            gaps.iter().zip(waits).all(|(gap, wait)| gap >= wait),
            "fired again after {gaps:?}, sooner than {waits:?}"
        );
    }
}

/// The firings of a one-shot reminder whose turn keeps failing are delivered
/// again after waits that double up to `retry_max`, until one is delivered;
/// the reminder started after that waits `retry_every` again.
pub async fn one_shots_whose_turn_keeps_failing_wait_longer_each_time<H: ReminderHarness>(
    binding: H::Binding,
) {
    const FAILURES: usize = 5;
    let mut reminders = firing_reminders(Capacity::Unbounded, SETTLED * 100);
    reminders.firings.retry_max = PERIOD * 4;
    let silo = Tower::start_with(binding, None, &reminders, ClockConfig::default());
    let stumble = |failures| Bell::mail(Stumble { failures });
    silo.once_mail(BELL, "once", PERIOD, stumble(FAILURES))
        .await;
    silo.reaches(BELL, 1).await;
    let mut fired = silo.ask(BELL, Stumbles).await.unwrap_or_default();
    fired.extend(silo.ask(BELL, StruckAt).await.ok().flatten());
    spaced::<H>(&fired, &[1, 2, 4, 4, 4].map(|periods| PERIOD * periods));
    silo.once_mail(BELL, "once", PERIOD, stumble(FAILURES + 1))
        .await;
    silo.reaches(BELL, 2).await;
    let failed = silo.ask(BELL, Stumbles).await.unwrap_or_default();
    let struck = silo.ask(BELL, StruckAt).await.ok().flatten();
    let again: Vec<_> = failed.into_iter().skip(FAILURES).chain(struck).collect();
    spaced::<H>(&again, &[PERIOD]);
    silo.slots_reach(0).await;
}

/// A firing whose outcome does not come within `ack_wait` counts as one
/// that failed: each time, the next is delivered after a longer wait, so
/// that a grain busy for long finds few of them in its mailbox.
pub async fn one_shots_nobody_hears_of_wait_longer_each_time<H: ReminderHarness>(
    binding: H::Binding,
) {
    let mut reminders = firing_reminders(Capacity::Unbounded, PERIOD * 2);
    reminders.firings.retry_max = PERIOD * 100;
    let silo = Tower::start_with(binding, None, &reminders, ClockConfig::default());
    let busy = silo.binding.now() + PERIOD * 21;
    silo.plod(BELL, PERIOD * 21).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.sleep_until(busy).await;
    silo.reaches(BELL, 1).await;
    let struck = silo.silent(BELL).await;
    if H::EXACT_CLOCK {
        // Fired after 1 period, then 2 + 1, 2 + 2, 2 + 4 and 2 + 8 later.
        assert_eq!(struck, 4, "firings for a grain busy for 21 periods");
    }
    silo.slots_reach(0).await;
}

/// A grain that has no room for a one-shot reminder's firing, however often,
/// makes no later wait longer: it takes the firing within `retry_every` of
/// having room.
pub async fn full_mailboxes_do_not_make_firings_wait_longer<H: ReminderHarness>(
    binding: H::Binding,
) {
    let mut reminders = firing_reminders(Capacity::Unbounded, SETTLED * 100);
    reminders.firings.retry_max = SETTLED * 100;
    let silo = busy_tower(binding, &reminders);
    let plod = PERIOD * 25;
    let free = silo.binding.now() + plod;
    silo.busy(BELL, plod).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.sleep_until(free).await;
    silo.reaches(BELL, 1).await;
    let struck = silo.ask(BELL, StruckAt).await.ok().flatten();
    if H::EXACT_CLOCK {
        assert!(
            struck.is_some_and(|struck| struck <= free + PERIOD),
            "struck at {struck:?}, although there was room from {free:?}"
        );
    }
    silo.slots_reach(0).await;
}

/// A reminder started again while the firing of the one it replaces is on its
/// way keeps its own schedule: the outcome of that firing, which arrives,
/// changes nothing for the new reminder, which fires once at its own deadline.
pub async fn reminders_started_again_while_a_firing_is_on_its_way_keep_their_schedule<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    let silo = busy_tower(binding, &unscanned());
    let plod = BUSY_RESPONSE / 2;
    silo.plod(BELL, plod).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.binding.sleep(PERIOD * 3).await;
    silo.once(BELL, "once", plod * 3, 1000).await;
    silo.binding.sleep(plod * 2).await;
    assert_eq!(silo.total(BELL).await, 1, "the firing on its way was lost");
    silo.reaches(BELL, 1001).await;
    assert_eq!(silo.silent(BELL).await, 1001, "a reminder fired twice");
    silo.slots_reach(0).await;
}

/// A reminder stopped while its firing is on its way, whose reminder grain
/// then forgot everything as it idled out with an empty table, and started
/// again before that firing's outcome comes: the outcome does not end the
/// new reminder, which fires at its own deadline.
pub async fn outcomes_of_a_stopped_reminder_do_not_end_its_successor<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = busy_tower(binding, &idling_reminders());
    let plod = BUSY_RESPONSE * 2 / 3;
    silo.plod(BELL, plod).await;
    silo.once(BELL, "once", PERIOD, 1).await;
    silo.binding.sleep(PERIOD * 3).await;
    silo.reminder(BELL, "once", Stop).await;
    silo.binding.sleep(PERIOD * 8).await;
    silo.once(BELL, "once", plod * 2, 1000).await;
    silo.binding.sleep(plod).await;
    assert_eq!(silo.total(BELL).await, 1, "the firing on its way was lost");
    silo.reaches(BELL, 1001).await;
    assert_eq!(silo.silent(BELL).await, 1001, "a reminder fired twice");
    silo.slots_reach(0).await;
}

/// A periodic reminder whose grain has no room for its firing delivers it
/// again after `retry_every` rather than a whole period later, once.
pub async fn periodic_firings_a_busy_grain_had_no_room_for_do_not_wait_a_period<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    let reminders = firing_reminders(Capacity::Unbounded, SETTLED * 100);
    let silo = busy_tower(binding, &reminders);
    silo.busy(BELL, BUSY_RESPONSE / 2).await;
    let start = Start::new(
        Schedule::every(SETTLED * 100).starting_after(PERIOD),
        Bell::mail(Strike { n: 1 }),
    );
    silo.reminder(BELL, "beat", start).await;
    silo.binding.sleep(BUSY_RESPONSE).await;
    silo.reaches(BELL, 1).await;
    assert_eq!(silo.silent(BELL).await, 1, "the firing was delivered twice");
    silo.reminder(BELL, "beat", Stop).await;
}

/// A start and a stop for one grain are answered while the store still holds
/// the save of a start for another grain.
pub async fn starts_do_not_wait_for_saves_of_other_grains<H: ReminderHarness>(binding: H::Binding) {
    let (held, mut saves) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let stores = GatedStores::<H::Binding> { held };
    let silo = Tower::start_storing(binding, &unscanned(), stores);
    let far = || Start::new(Schedule::once(SETTLED * 100), Bell::mail(Strike { n: 1 }));
    let reminder = GrainId::<SetReminderApi<BellApi, BellMail>>::new((
        GrainId::new(HELD),
        ReminderName::new("far"),
    ));
    let Ok(waiting) = Client::new(&silo).request_local(&reminder, far()).await else {
        unreachable!("the reminder grain's mailbox is unbounded");
    };
    let Some(release) = <H::Binding as Binding>::Channels::recv(&mut saves).await else {
        unreachable!("the store outlives the scenario");
    };
    assert_eq!(
        silo.try_reminder(BELL, "far", far()).await,
        Ok(()),
        "a start waited for the save of another grain's table"
    );
    assert_eq!(
        silo.try_reminder(BELL, "far", Stop).await,
        Ok(()),
        "a stop waited for the save of another grain's table"
    );
    assert!(
        <H::Binding as Binding>::Channels::try_send(&release, ()).is_ok(),
        "the held save ended by itself"
    );
    assert_eq!(waiting.reply().await, Ok(()));
}

/// With a store that ends with the silo, a start is answered with nothing
/// saved, even one the store would refuse to save, while a stop still saves
/// the table at once.
pub async fn starts_defer_their_save_to_a_store_that_ends_with_the_silo<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, refuse) = Tower::start_lossy(binding, &unscanned(), false);
    assert!(<<H::Binding as Binding>::Channels as Channels>::try_send(&refuse, true).is_ok());
    silo.once(BELL, "far", SETTLED * 100, 1).await;
    silo.once(BELL, "farther", SETTLED * 200, 1).await;
    assert!(<<H::Binding as Binding>::Channels as Channels>::try_send(&refuse, false).is_ok());
    assert!(!silo.stored(BELL).await, "a start saved the table");
    silo.reminder(BELL, "far", Stop).await;
    assert!(silo.stored(BELL).await, "a stop deferred its save");
}

/// With a store that outlives the silo, a start is answered only once the
/// table is saved: one the store refuses to save gets no reply.
pub async fn starts_are_saved_first_in_a_store_that_outlives_the_silo<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, refuse) = Tower::start_lossy(binding, &unscanned(), true);
    let far = || Start::new(Schedule::once(SETTLED * 100), Bell::mail(Strike { n: 1 }));
    assert!(<<H::Binding as Binding>::Channels as Channels>::try_send(&refuse, true).is_ok());
    assert_eq!(
        silo.try_reminder(BELL, "far", far()).await,
        Err(CallError::NoReply),
        "a start was answered although its save failed"
    );
    assert!(<<H::Binding as Binding>::Channels as Channels>::try_send(&refuse, false).is_ok());
    assert_eq!(silo.try_reminder(BELL, "far", far()).await, Ok(()));
    assert!(silo.stored(BELL).await, "the start was not saved");
}

/// A start whose save was deferred is saved as its reminder grain idles
/// out, and its reminder goes on firing after the reload.
pub async fn deferred_starts_are_saved_as_their_reminder_grain_idles_out<H: ReminderHarness>(
    binding: H::Binding,
) {
    let silo = Tower::start_storing(binding, &idling_reminders(), MemoryStores);
    silo.every(BELL, "beat", SLOW, 1).await;
    for _ in 0..ATTEMPTS {
        if silo.stored(BELL).await {
            break;
        }
        silo.binding.sleep(PERIOD).await;
    }
    assert!(silo.stored(BELL).await, "the deferred start was not saved");
    let struck = silo.total(BELL).await;
    silo.reaches(BELL, struck + 2).await;
}

/// A tower that stores no reminders of its own, and the handle that drains it.
fn drainable<B: Binding + SpawnLocal>(binding: B) -> (Belfry<B>, Running<Tower<B>>) {
    Tower::draining(
        binding,
        HostConfig::default(),
        &unscanned(),
        ClockConfig::default(),
        SiloConfig::builder()
            .response_timeout(RESPONSE_TIMEOUT)
            .build(),
        MemoryStores,
    )
}

/// Where a scenario answers how telling a [`Scripted`] grain went.
type Answer<B> = <<B as Binding>::Channels as Channels>::Sender<Told>;

/// Wakes the grain `0`, which exists only in the scenario: each time the
/// clock tells it as its silo drains, the scenario says how that went.
struct Scripted<B: Binding>(u32, <B::Channels as Channels>::Sender<Answer<B>>);

impl<B: Binding> Wake<Local> for Scripted<B> {
    fn due(&self, _: Duration) -> LocalTask {
        Box::pin(ready(()))
    }

    fn tell(&self) -> <Local as Flavor>::Boxed<Told> {
        let asks = self.1.clone();
        Box::pin(async move {
            let (answer, mut answered) = B::Channels::channel(Capacity::ONE);
            let asked = B::Channels::try_send(&asks, answer).is_ok();
            assert!(asked, "the scenario no longer answers");
            let told = B::Channels::recv(&mut answered).await;
            told.unwrap_or(Told::Answered)
        })
    }

    fn another(&self) -> Box<dyn Wake<Local>> {
        Box::new(Self(self.0, self.1.clone()))
    }

    fn hash_into(&self, state: &mut dyn Hasher) {
        state.write_u32(self.0);
    }

    fn same(&self, other: &dyn Any) -> bool {
        other
            .downcast_ref::<Self>()
            .is_some_and(|other| other.0 == self.0)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Ask the clock of `silo` to wake the [`Scripted`] grain `grain` far in the
/// future, and hand back where it asks how telling the grain went.
async fn scripted<B: Binding + SpawnLocal>(
    silo: &Belfry<B>,
    grain: u32,
) -> <B::Channels as Channels>::Receiver<Answer<B>> {
    let (asks, asked) = B::Channels::channel(Capacity::ONE);
    let wake = WakeAt::<Local> {
        at: Some(silo.binding.now() + RESPONSE_TIMEOUT * 100),
        wake: Box::new(Scripted::<B>(grain, asks)),
    };
    let taken = ask_clock(silo, wake).await;
    assert_eq!(taken, Ok(Ok(())), "the clock took no deadline");
    asked
}

/// Another [`Wake`] of the [`Scripted`] grain `grain`, which asks nobody.
fn namesake<B: Binding>(grain: u32) -> Box<dyn Wake<Local>> {
    Box::new(Scripted::<B>(grain, B::Channels::channel(Capacity::ONE).0))
}

/// Ask the clock of `silo` with `msg`.
async fn ask_clock<B, M>(silo: &Belfry<B>, msg: M) -> Result<M::Reply, CallError>
where
    B: Binding + SpawnLocal,
    M: Message<Reply: Send>,
    ClockApi<Local>: Accepts<M>,
{
    let clock = GrainId::<ClockApi<Local>>::new(());
    match Client::new(silo).request_local(&clock, msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    }
}

/// Flush the clock of `silo` as another drain does, and take the tasks telling
/// its grains.
async fn handed_over<B: Binding + SpawnLocal>(silo: &Belfry<B>) -> Vec<LocalTask> {
    let (hands, mut handed) = B::Channels::channel(Capacity::ONE);
    let flush = Flush::<Local> {
        hand_over: Box::new(move |Flushed { due, .. }| {
            assert!(B::Channels::try_send(&hands, due).is_ok());
        }),
    };
    assert_eq!(ask_clock(silo, flush).await, Ok(()));
    let due = B::Channels::recv(&mut handed).await;
    assert!(due.is_some(), "the clock handed nothing over");
    due.unwrap_or_default()
}

/// Answer the next telling of the grain behind `asked` with `told`.
async fn answer<B: Binding>(
    asked: &mut <B::Channels as Channels>::Receiver<Answer<B>>,
    told: Told,
) {
    let answer = B::Channels::recv(asked).await;
    assert!(answer.is_some(), "the clock told the grain no more");
    let sent = answer.is_some_and(|answer| B::Channels::try_send(&answer, told).is_ok());
    assert!(sent, "the clock stopped waiting for the grain");
}

/// A draining clock tells a grain again for as long as some silo may take it,
/// and gives it up once none can.
pub async fn draining_clocks_tell_grains_until_no_silo_can_host_them<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, running) = drainable(binding);
    let mut asked = scripted(&silo, 1).await;
    let answering = async {
        for told in [Told::Missed, Told::Missed, Told::Nowhere] {
            answer::<H::Binding>(&mut asked, told).await;
        }
    };
    let (drained, ()) = join(running.drain(DrainConfig::default()), answering).await;
    assert_eq!(drained, Drained::default());
    let again = <H::Binding as Binding>::Channels::recv(&mut asked).await;
    assert!(again.is_none(), "the clock told a grain it gave up");
}

/// What a flushed clock handed over, run outside of the silo's tasks as a drain
/// may, ends once those tasks ended, although the grain missed what it was
/// told.
pub async fn tellings_of_a_drain_end_with_the_tasks_of_their_silo<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, _running) = drainable(binding.clone());
    let mut asked = scripted(&silo, 1).await;
    let telling = handed_over(&silo).await;
    let ending = async {
        silo.binding.end().await;
        answer::<H::Binding>(&mut asked, Told::Missed).await;
    };
    let told = join(join_all(telling), ending);
    in_time(&binding, "telling a grain after the end", told).await;
}

/// A grain that asks a clock for a deadline once its silo drains is told as
/// well, and the drain waits for that, however long it takes, and reports it
/// as it does any other.
pub async fn drains_hear_of_grains_that_ask_a_draining_clock<H: ReminderHarness>(
    binding: H::Binding,
) {
    for (told, unwoken) in [(Told::Answered, 0), (Told::Nowhere, 0), (Told::Lost, 1)] {
        let (silo, running) = drainable(binding.clone());
        let mut first = scripted(&silo, 1).await;
        let answering = async {
            let flushed = <H::Binding as Binding>::Channels::recv(&mut first).await;
            let mut late = scripted(&silo, 2).await;
            let sent = flushed.map(|flushed| {
                <H::Binding as Binding>::Channels::try_send(&flushed, Told::Answered).is_ok()
            });
            assert_eq!(sent, Some(true), "the drain told the first grain nothing");
            let telling = <H::Binding as Binding>::Channels::recv(&mut late).await;
            silo.binding.sleep(RESPONSE_TIMEOUT * 3).await;
            let sent = telling
                .map(|telling| <H::Binding as Binding>::Channels::try_send(&telling, told).is_ok());
            assert_eq!(sent, Some(true), "the drain told the late grain nothing");
        };
        let (drained, ()) = join(running.drain(DrainConfig::default()), answering).await;
        let expected = Drained {
            unwoken,
            ..Drained::default()
        };
        assert_eq!(drained, expected, "{told:?}");
    }
}

/// A grain given up while the drain still waits for another counts once,
/// although it asks the clock for a deadline again, and not at all once it
/// asks for none any more.
pub async fn drains_count_grains_given_up_once_and_only_while_they_want_a_deadline<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    let lost = Told::Lost;
    for (forgets, unwoken) in [(false, 1), (true, 0)] {
        let (silo, running) = drainable(binding.clone());
        let mut first = scripted(&silo, 1).await;
        let answering = async {
            let telling = <H::Binding as Binding>::Channels::recv(&mut first).await;
            assert!(telling.is_some(), "the drain told the first grain nothing");
            let early = handed_over(&silo).await;
            let late = handed_over(&silo).await;
            let mut other = scripted(&silo, 2).await;
            // Each ends once the clock was sent how it went.
            join(join_all(early), answer::<H::Binding>(&mut first, lost)).await;
            let _asked = scripted(&silo, 1).await;
            join(join_all(late), answer::<H::Binding>(&mut first, lost)).await;
            if forgets {
                let forget = WakeAt::<Local> {
                    at: None,
                    wake: namesake::<H::Binding>(1),
                };
                assert_eq!(ask_clock(&silo, forget).await, Ok(Ok(())));
            }
            let sent = telling
                .map(|telling| <H::Binding as Binding>::Channels::try_send(&telling, lost).is_ok());
            assert_eq!(sent, Some(true), "the drain stopped telling the grain");
            answer::<H::Binding>(&mut other, Told::Answered).await;
        };
        let (drained, ()) = join(running.drain(DrainConfig::default()), answering).await;
        let expected = Drained {
            unwoken,
            ..Drained::default()
        };
        assert_eq!(drained, expected, "forgets: {forgets}");
    }
}

/// A clock that hears, once its silo drains, that a grain missed what it was
/// told before starts no sleeper, which nothing would end.
pub async fn draining_clocks_start_no_sleeper_for_a_late_miss<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, running) = drainable(binding);
    let mut asked = scripted(&silo, 1).await;
    let answering = async {
        let telling = <H::Binding as Binding>::Channels::recv(&mut asked).await;
        let missed = Missed::<Local> {
            wake: namesake::<H::Binding>(1),
        };
        assert_eq!(ask_clock(&silo, missed).await, Ok(()));
        assert_eq!(ask_clock(&silo, Sleeping).await, Ok(false));
        let sent = telling.map(|telling| {
            <H::Binding as Binding>::Channels::try_send(&telling, Told::Answered).is_ok()
        });
        assert_eq!(sent, Some(true), "the drain told the grain nothing");
    };
    let (drained, ()) = join(running.drain(DrainConfig::default()), answering).await;
    assert_eq!(drained, Drained::default());
    assert_eq!(ask_clock(&silo, Sleeping).await, Ok(false));
}

/// A drain after one that its window cut short waits for the grains the clock
/// still tells, and reports those given up, before that window passed too.
pub async fn later_drains_report_the_reminders_an_earlier_one_left<H: ReminderHarness>(
    binding: H::Binding,
) {
    let lost = Told::Lost;
    let (silo, running) = drainable(binding);
    let mut early = scripted(&silo, 1).await;
    let mut late = scripted(&silo, 2).await;
    let window = DrainConfig::builder().window(Some(SETTLED)).build();
    let answering = answer::<H::Binding>(&mut early, lost);
    let (cut, ()) = join(running.drain(window), answering).await;
    assert!(cut.cut_short, "the drain did not wait for the second grain");
    assert_eq!(cut.unwoken, 0, "a cut drain counted what it left out");
    let answering = answer::<H::Binding>(&mut late, lost);
    let (drained, ()) = join(running.drain(DrainConfig::default()), answering).await;
    let expected = Drained {
        unwoken: 2,
        ..Drained::default()
    };
    assert_eq!(drained, expected);
    let drained = running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default(), "a loss was told twice");
}

/// Drain a silo without a network whose bell has a reminder armed, its table in
/// what `stores` hands out, and tell how that went.
async fn drained_while_armed<B, P, G, C>(binding: B, stores: P) -> Option<Drained>
where
    B: Binding + SpawnLocal,
    P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
    G: local::PinAll<Tower<B>, Interface = StoreApi<BellReminders>>,
    C: local::PinAll<Tower<B>, Interface = ScanApi<BellReminders>>,
{
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .build();
    let (silo, running) = Tower::draining(
        binding,
        HostConfig::default(),
        &unscanned(),
        ClockConfig::default(),
        config,
        stores,
    );
    silo.once(BELL, "late", RESPONSE_TIMEOUT * 100, 1).await;
    let drain = running.drain(DrainConfig::default());
    ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain).await
}

/// A silo without a network drains although a reminder is armed: its table
/// outlives the silo, so nothing is lost.
pub async fn silos_without_a_network_drain_while_reminders_are_armed<H: ReminderHarness>(
    binding: H::Binding,
) {
    let drained = drained_while_armed(binding, LastingStores).await;
    assert_eq!(drained, Some(Drained::default()));
}

/// A silo without a network whose reminders end with it says so as it drains.
pub async fn silos_without_a_network_tell_of_the_reminders_that_end_with_them<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    let drained = drained_while_armed(binding, MemoryStores).await;
    let expected = Drained {
        unwoken: 1,
        ..Drained::default()
    };
    assert_eq!(drained, Some(expected));
}

/// End the turn or the save that `release` holds.
fn let_go<B: Binding>(release: Option<Release<B>>) {
    let released = release.is_some_and(|release| B::Channels::try_send(&release, ()).is_ok());
    assert!(released, "nothing was held");
}

/// Drain a silo without a network while the bell runs the turn of a firing of
/// its reminder, which repeats every `period` when given, its table in a store
/// that outlives the silo. That turn ends only once the reminder grain
/// retired, which saves the firing on its way with its mailbox closed already.
async fn drains_cleanly_with_a_firing_under_way<H: ReminderHarness>(
    binding: H::Binding,
    period: Option<Duration>,
) {
    let (held, mut saves) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (ears, mut hearing) = Ears::open();
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .build();
    let (silo, running) = Tower::hearing(
        binding,
        Hosts::of(HostConfig::default()),
        &unscanned(),
        ClockConfig::default(),
        config,
        GatedStores::<H::Binding> { held },
        Some(ears),
    );
    let start = Start::new(
        Schedule {
            due: PERIOD,
            period,
        },
        Bell::mail(Toll { n: 1 }),
    );
    let arming = silo.reminder(HELD, "toll", start);
    let armed = <H::Binding as Binding>::Channels::recv(&mut saves);
    join(arming, async { let_go::<H::Binding>(armed.await) }).await;
    let turn = <H::Binding as Binding>::Channels::recv(&mut hearing.tolls).await;
    assert!(turn.is_some(), "the reminder did not fire");
    let retiring = async {
        let retired = <H::Binding as Binding>::Channels::recv(&mut saves).await;
        let_go::<H::Binding>(turn);
        let_go::<H::Binding>(retired);
    };
    let drain = running.drain(DrainConfig::default());
    let drain = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain);
    let (drained, ()) = join(drain, retiring).await;
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing.told);
    assert_eq!((drained, lost), (Some(Drained::default()), None));
}

/// A silo without a network drains cleanly, and hears of nothing it gave up,
/// although the reminder grain of a one-shot retired before the turn of its
/// firing ended: the reminder is still in its table.
pub async fn silos_without_a_network_drain_cleanly_as_a_one_shot_fires<H: ReminderHarness>(
    binding: H::Binding,
) {
    drains_cleanly_with_a_firing_under_way::<H>(binding, None).await;
}

/// The same goes for a reminder with a period.
pub async fn silos_without_a_network_drain_cleanly_as_a_periodic_reminder_fires<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    drains_cleanly_with_a_firing_under_way::<H>(binding, Some(SETTLED * 100)).await;
}

/// The binding of a silo in another process: its monotonic clock runs `ahead`
/// of the one it wraps, and it tells the time since the epoch if `dated`.
#[derive(Debug, Clone)]
pub struct Elsewhere<B> {
    inner: B,
    ahead: Duration,
    /// How much later it is than on the binding it wraps.
    later: Duration,
    dated: bool,
}

impl<B> Elsewhere<B> {
    /// `inner`, its monotonic clock running `ahead`, telling the time since
    /// the epoch as `inner` does.
    pub const fn new(inner: B, ahead: Duration) -> Self {
        Self {
            inner,
            ahead,
            later: Duration::ZERO,
            dated: true,
        }
    }
}

impl<B: Binding> Binding for Elsewhere<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now() + self.ahead
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        let inner = self.inner.since_epoch().filter(|_| self.dated)?;
        inner.checked_add(self.later)
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: SpawnLocal> SpawnLocal for Elsewhere<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.inner.spawn_local(task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.inner.offer_local(task)
    }
}

/// A table saved by one silo and read by another whose monotonic clock has
/// another origin, as after a restart, fires at the deadline it was started
/// with, once something touches its reminder grain.
pub async fn tables_read_on_another_clock_keep_their_deadlines<H: ReminderHarness>(
    binding: H::Binding,
) {
    let far = SETTLED * 36_000;
    for (saver, reader) in [(Duration::ZERO, far), (far, Duration::ZERO)] {
        let tower = |ahead| {
            let binding = Elsewhere::new(binding.clone(), ahead);
            let clock = ClockConfig::default();
            Tower::start_with(binding, None, &unscanned(), clock)
        };
        let (saver, reader) = (tower(saver), tower(reader));
        let at = reader.binding.now() + SETTLED * 3;
        saver.once(BELL, "once", SETTLED * 3, 1).await;
        reader.restore(BELL, saver.table(BELL).await).await;
        reader.once(BELL, "far", far, 1000).await;
        reader.reaches(BELL, 1).await;
        let struck = reader.ask(BELL, StruckAt).await;
        if H::EXACT_CLOCK {
            assert_eq!(struck, Ok(Some(at)), "the reminder fired off its deadline");
        } else {
            assert!(
                struck.is_ok_and(|struck| struck >= Some(at)),
                "the reminder fired early"
            );
        }
    }
}

/// On a binding that does not know the time since the epoch, a store that
/// outlives the silo keeps no reminder, and one that ends with it keeps them as
/// on any other.
pub async fn reminders_kept_longer_than_the_silo_need_the_time_since_the_epoch<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    let undated = Elsewhere {
        inner: binding,
        ahead: Duration::ZERO,
        later: Duration::ZERO,
        dated: false,
    };
    let reminders = unscanned();
    let silo = Tower::start_with(undated.clone(), None, &reminders, ClockConfig::default());
    let near = Start::new(Schedule::once(PERIOD), Bell::mail(Strike { n: 1 }));
    assert_eq!(
        silo.try_reminder(BELL, "near", near).await,
        Err(CallError::NoReply),
        "a reminder was kept at an unknown time"
    );
    assert!(!silo.stored(BELL).await, "the refused reminder was stored");
    assert_eq!(silo.silent(BELL).await, 0, "the refused reminder fired");
    silo.reminder(BELL, "near", Stop).await;
    let silo = Tower::start(undated, None);
    silo.once(BELL, "near", PERIOD, 1).await;
    silo.reaches(BELL, 1).await;
}

/// A silo that does not know the time since the epoch fires nothing of the
/// overdue table it is told is due, and keeps it for one that does.
pub async fn tables_are_kept_by_silos_without_the_time_since_the_epoch<H: ReminderHarness>(
    binding: H::Binding,
) {
    // Long enough that the table is read before the saver's own clock fires.
    let due = SETTLED * 10;
    let dated = || {
        let reminders = unscanned();
        Tower::start_with(binding.clone(), None, &reminders, ClockConfig::default())
    };
    let undated = Elsewhere {
        inner: binding.clone(),
        ahead: Duration::ZERO,
        later: Duration::ZERO,
        dated: false,
    };
    let saver = dated();
    let at = saver.binding.now() + due;
    saver.once(BELL, "once", due, 1).await;
    let table = saver.table(BELL).await;
    let reminders = unscanned();
    let silo = Tower::start_with(undated, None, &reminders, ClockConfig::default());
    silo.restore(BELL, table).await;
    silo.sleep_until(at + SETTLED).await;
    silo.due(BELL).await;
    // Answered once the reminder grain took the `Due` sent before it.
    silo.reminder(BELL, "other", Stop).await;
    assert_eq!(silo.silent(BELL).await, 0, "fired at an unknown time");
    let reader = dated();
    reader.restore(BELL, silo.table(BELL).await).await;
    reader.once(BELL, "far", due * 100, 1000).await;
    reader.reaches(BELL, 1).await;
}

/// A silo with a network keeps no reminder in a store that outlives it unless
/// its codec encodes the message, although the reminder's grain lives here.
pub async fn reminders_kept_longer_than_the_silo_must_be_encodable<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, _) = super::cluster::<H>(binding, Role::Host, Role::Host, None);
    let reminder = GrainId::<CounterFront>::new((GrainId::new(BELL), ReminderName::new("tap")));
    let start = |mail| async {
        let start = Start::new(Schedule::once(SETTLED * 100), mail);
        match Client::new(&silo).request_local(&reminder, start).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        }
    };
    assert_eq!(start(Counter::mail(Add(1))).await, Ok(()));
    assert_eq!(
        start(Counter::mail(Tap)).await,
        Err(CallError::NoReply),
        "a reminder was kept that its store cannot encode"
    );
}

/// Expands one `#[test]` per reminder scenario for a [`ReminderHarness`], and
/// one ignored `#[test]` per open scenario, which fails today, with the
/// reason it is open.
#[macro_export]
macro_rules! reminder_tests {
    ($harness:ty) => {
        $crate::reminder_tests!($harness;
            periodic_reminders_keep_firing,
            reminders_without_period_fire_once,
            started_reminders_replace_their_namesake,
            stopped_reminders_stay_silent,
            reminders_stopped_before_they_are_due_never_fire,
            stopping_absent_reminders_is_harmless,
            reminders_are_told_apart_by_grain_and_name,
            reminders_wake_retired_grains,
            grains_set_their_own_reminders,
            armed_grains_idle_out_and_still_fire,
            a_target_arming_during_its_firing_does_not_wait,
            stale_dues_fire_nothing,
            one_clock_wakes_many_reminder_grains_at_their_deadlines,
            full_clocks_refuse_reminders_and_keep_nothing,
            clocks_whose_mailbox_stayed_full_wake_their_grains,
            sleepers_waiting_for_a_full_clock_tell_grains_and_hold_up_no_drain,
            grains_a_full_clock_did_not_hear_of_are_told_again,
            lookouts_a_full_clock_did_not_hear_of_go_on_looking,
            clocks_still_to_hear_of_a_grain_hold_up_no_drain,
            drains_a_full_clock_did_not_hear_of_tell_its_grains,
            grains_told_by_a_drain_leave_a_full_clock,
            drains_a_full_clock_did_not_answer_wait_for_its_grains,
            drains_wait_for_a_grain_that_asked_anew_before_a_late_answer,
            drains_without_a_clock_return,
            reminders_with_an_undrained_clock_do_not_start,
            periodic_firings_write_nothing_to_the_store,
            reminder_grains_save_their_table_as_they_idle_out,
            a_lost_deferred_save_repeats_the_last_firing_once,
            periodic_reminders_of_a_busy_grain_catch_up_once,
            grains_arming_while_firings_fill_their_mailbox_do_not_wait,
            firings_a_busy_grain_had_no_room_for_are_retried,
            stops_win_over_firings_on_their_way,
            one_shots_whose_attempts_run_out_are_given_up,
            limits_on_attempts_count_across_silos_that_end_as_they_fire,
            firings_heard_of_late_may_arrive_more_than_once,
            one_shots_whose_turn_keeps_failing_wait_longer_each_time,
            one_shots_nobody_hears_of_wait_longer_each_time,
            full_mailboxes_do_not_make_firings_wait_longer,
            reminders_started_again_while_a_firing_is_on_its_way_keep_their_schedule,
            outcomes_of_a_stopped_reminder_do_not_end_its_successor,
            periodic_firings_a_busy_grain_had_no_room_for_do_not_wait_a_period,
            starts_do_not_wait_for_saves_of_other_grains,
            starts_defer_their_save_to_a_store_that_ends_with_the_silo,
            starts_are_saved_first_in_a_store_that_outlives_the_silo,
            deferred_starts_are_saved_as_their_reminder_grain_idles_out,
            draining_clocks_tell_grains_until_no_silo_can_host_them,
            tellings_of_a_drain_end_with_the_tasks_of_their_silo,
            drains_hear_of_grains_that_ask_a_draining_clock,
            later_drains_report_the_reminders_an_earlier_one_left,
            drains_count_grains_given_up_once_and_only_while_they_want_a_deadline,
            draining_clocks_start_no_sleeper_for_a_late_miss,
            silos_without_a_network_drain_while_reminders_are_armed,
            silos_without_a_network_tell_of_the_reminders_that_end_with_them,
            silos_without_a_network_drain_cleanly_as_a_one_shot_fires,
            silos_without_a_network_drain_cleanly_as_a_periodic_reminder_fires,
            tables_read_on_another_clock_keep_their_deadlines,
            reminders_kept_longer_than_the_silo_need_the_time_since_the_epoch,
            tables_are_kept_by_silos_without_the_time_since_the_epoch,
            reminders_kept_longer_than_the_silo_must_be_encodable,
            messages_without_a_time_to_live_are_delivered_late,
            one_shots_taken_before_they_expire_are_no_loss,
            one_shots_that_ran_are_never_told_as_refused,
            one_shots_that_expire_as_their_grain_is_busy_are_given_up_once,
            periodic_reminders_skip_a_period_that_expires_as_their_grain_is_busy,
            reminders_expire_by_the_time_to_live_of_their_message,
            reminders_of_a_crashed_silo_fire_untouched,
            periodic_reminders_of_a_crashed_silo_catch_up_once,
            pages_the_store_fails_are_asked_for_again,
            later_looks_find_what_is_due_by_then,
            reminders_a_full_clock_refused_are_found_again,
            silos_that_do_not_look_cost_nothing,
            silos_whose_clock_is_full_as_they_start_go_on_looking,
            silos_whose_spawner_is_full_at_their_first_look_look_again,
            looks_refused_by_a_full_spawner_hold_up_no_drain,
            draining_silos_stop_looking,
            draining_silos_whose_clock_is_full_stop_looking,
            drains_do_not_wait_for_the_grains_a_look_woke,
            grains_that_do_not_answer_hold_up_no_look,
            silos_looking_through_one_store_fire_a_reminder_once,
            silos_that_cannot_host_the_grains_do_not_look,
        );
        $crate::reminder_tests!(@open $harness;);
    };
    (@open $harness:ty; $($scenario:ident => $reason:literal),* $(,)?) => {
        $(
            #[test]
            #[ignore = $reason]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::reminders::$scenario::<$harness>,
                );
            }
        )*
    };
    ($harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::reminders::$scenario::<$harness>,
                );
            }
        )*
    };
}
