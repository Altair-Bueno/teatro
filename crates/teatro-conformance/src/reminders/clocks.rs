//! Scenarios for the [`Clock`] of a silo when it is kept from its turns, so
//! that its mailbox stays full.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::hash::Hasher;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::Grain;
use teatro::GrainId;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::system::ScanApi;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Clock;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Flavor;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStores;
use teatro_silo::NotStarted;
use teatro_silo::RemindersConfig;
use teatro_silo::Running;
use teatro_silo::Scans;
use teatro_silo::Slots;
use teatro_silo::SpawnLocal;
use teatro_silo::Stores;
use teatro_silo::Told;
use teatro_silo::Wake;
use teatro_silo::WakeAt;
use teatro_silo::local;

use super::BELL;
use super::BUSY_RESPONSE;
use super::Belfry;
use super::Bell;
use super::BellReminders;
use super::PERIOD;
use super::ReminderHarness;
use super::SLOW;
use super::Tower;
use super::Withheld;
use super::ask_clock;
use super::busy_config;
use super::lookouts::LeftBehind;
use super::lookouts::looking;
use super::lookouts::next;
use super::unscanned;
use crate::KitStore;
use crate::RESPONSE_TIMEOUT;
use crate::ended_within;
use crate::started;

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;
type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// A [`Clock`] that a scenario can keep from its turns: once it was sent a
/// channel, it waits for a word on it before each turn and after it, from the
/// next turn on, until that channel closes.
struct HeldClock<B: Binding> {
    clock: Clock<Local, B::Channels>,
    holds: Receiver<B, Receiver<B, ()>>,
    until: Option<Receiver<B, ()>>,
}

impl<B: Binding> fmt::Debug for HeldClock<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.clock.fmt(f)
    }
}

impl<B: Binding> HeldClock<B> {
    async fn wait(&mut self) {
        if let Some(until) = &mut self.until
            && B::Channels::recv(until).await.is_none()
        {
            self.until = None;
        }
    }
}

impl<B: Binding> Grain for HeldClock<B> {
    type Interface = ClockApi<Local>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for HeldClock<B> {}

impl<B: Binding, C, R> Dispatch<C, R> for HeldClock<B>
where
    Clock<Local, B::Channels>: Dispatch<C, R, Interface = ClockApi<Local>, Error = NoReply>,
{
    type Mailbox = <Clock<Local, B::Channels> as Dispatch<C, R>>::Mailbox;

    fn access(request: &Self::Mailbox) -> Access {
        <Clock<Local, B::Channels> as Dispatch<C, R>>::access(request)
    }

    async fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NoReply> {
        if let Some(held) = B::Channels::try_recv(&mut self.holds) {
            self.until = Some(held);
        }
        self.wait().await;
        let handled = self.clock.dispatch(request, cx, responder).await;
        self.wait().await;
        handled
    }

    async fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), NoReply>, Self::Mailbox> {
        self.clock.query(request, cx, responder).await
    }
}

/// Wakes the grain `0`, which exists only in the scenario: each time the
/// clock, or a drain, tells it that it is due, the scenario gets what ends the
/// telling.
struct Rung<B: Binding>(u32, Sender<B, Sender<B, ()>>);

impl<B: Binding> Rung<B> {
    /// Ring, and wait until the scenario ends the telling.
    fn ring(&self) -> impl Future<Output = ()> + use<B> {
        let rings = self.1.clone();
        async move {
            let (answer, mut answered) = B::Channels::channel(Capacity::ONE);
            let _heard = B::Channels::try_send(&rings, answer).is_ok();
            B::Channels::recv(&mut answered).await;
        }
    }
}

impl<B: Binding> Wake<Local> for Rung<B> {
    fn due(&self, _: Duration) -> LocalTask {
        Box::pin(self.ring())
    }

    fn tell(&self) -> <Local as Flavor>::Boxed<Told> {
        let ring = self.ring();
        Box::pin(async move {
            ring.await;
            Told::Answered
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

/// What wakes the grain `grain` at `at`, and where it rings.
pub(super) fn rung<B: Binding>(
    grain: u32,
    at: Duration,
) -> (WakeAt<Local>, Receiver<B, Sender<B, ()>>) {
    let (rings, ringing) = B::Channels::channel(Capacity::Unbounded);
    let wake: Box<dyn Wake<Local>> = Box::new(Rung::<B>(grain, rings));
    (WakeAt { at: Some(at), wake }, ringing)
}

/// A silo whose clock was kept from its turns, its mailbox full, for longer
/// than the response timeout after its sleeper had to ask what is due.
struct Stuck<B: Binding> {
    silo: Belfry<B>,
    running: Running<Tower<B>>,
    /// Keeps the clock from its turns until it is dropped.
    hold: Sender<B, ()>,
    /// The deadline the sleeper asks for, which passed.
    asked: Duration,
    /// Rings at that deadline.
    ringing: Receiver<B, Sender<B, ()>>,
    /// Ends the telling of a grain that was due before.
    telling: Sender<B, ()>,
}

/// A silo with a [`HeldClock`] clock, and where to send it what holds it.
type HeldTower<B> = (Belfry<B>, Running<Tower<B>>, Sender<B, Receiver<B, ()>>);

/// A tower whose clock tells a grain again, and asks again, after `retry`,
/// and whose reminder grains keep their tables in what `stores` hands out.
fn held_tower<B, P, G, C>(
    binding: B,
    retry: Duration,
    reminders: &RemindersConfig,
    stores: P,
) -> HeldTower<B>
where
    B: Binding + SpawnLocal,
    P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
    G: local::PinAll<Tower<B>, Interface = StoreApi<BellReminders>>,
    C: local::PinAll<Tower<B>, Interface = ScanApi<BellReminders>>,
{
    let mailbox = HostConfig::builder().mailbox(Capacity::ONE).build();
    let config = ClockConfig::builder().retry(retry).host(mailbox).build();
    let (keep, holds) = B::Channels::channel(Capacity::ONE);
    let mut boot = Boot::new();
    local::drain_clock(&mut boot, retry);
    let clock = HeldClock::<B> {
        clock: Clock::new(&config),
        holds,
        until: None,
    };
    let clock = local::pin_all(&mut boot, config.host, clock);
    let (silo, boot) = tower(binding, boot, clock, reminders, stores);
    let running = started(boot.start(silo));
    (Belfry(running.handle()), running, keep)
}

/// A tower to start with the boot returned, whose grains ask `clock` for their
/// deadlines.
fn tower<B, P, G, C>(
    binding: B,
    mut boot: Boot<Tower<B>>,
    clock: Host<ClockApi<Local>, Tower<B>>,
    reminders: &RemindersConfig,
    stores: P,
) -> (Tower<B>, Boot<Tower<B>>)
where
    B: Binding + SpawnLocal,
    P: Stores<BellReminders, Grain = G> + Scans<BellReminders, Scanner = C>,
    G: local::PinAll<Tower<B>, Interface = StoreApi<BellReminders>>,
    C: local::PinAll<Tower<B>, Interface = ScanApi<BellReminders>>,
{
    let silo = Tower {
        binding,
        config: busy_config(),
        ears: None,
        spawner: local::spawner(&mut boot, HostConfig::default()),
        bells: local::host_virtual::<Bell, _>(&mut boot, HostConfig::default()),
        store: local::pin_all(
            &mut boot,
            HostConfig::default(),
            KitStore::<Bell>::default(),
        ),
        clock,
        reminders: local::host_reminders(&mut boot, *reminders, stores),
    };
    (silo, boot)
}

/// Fill the mailbox of a clock that asks again after `retry` until its
/// sleeper gave up asking once.
async fn stuck<B: Binding + SpawnLocal>(binding: B, retry: Duration) -> Stuck<B> {
    let (silo, running, keep) = held_tower(binding, retry, &unscanned(), MemoryStores);
    let far = silo.binding.now() + RESPONSE_TIMEOUT * 1_000;
    assert_eq!(ask_clock(&silo, rung::<B>(1, far).0).await, Ok(Ok(())));
    let telling = asleep(&silo).await;

    let (hold, until) = B::Channels::channel(Capacity::Unbounded);
    assert!(B::Channels::try_send(&keep, until).is_ok());
    let clock = GrainId::<ClockApi<Local>>::new(());
    let client = &Client::new(&silo);
    let asked = silo.binding.now();
    let (wake, ringing) = rung::<B>(3, asked);
    assert!(client.post_local(&clock, wake).await.is_ok());
    // It has room once the clock took the deadline, which waits for its turn.
    assert!(client.post_local(&clock, Slots).await.is_ok());
    assert!(B::Channels::try_send(&hold, ()).is_ok());
    silo.binding.sleep(BUSY_RESPONSE * 2).await;
    Stuck {
        silo,
        running,
        hold,
        asked,
        ringing,
        telling,
    }
}

/// Wait until the sleeper asks nothing until it is poked, or the next deadline
/// comes, and hand back what ends the telling that showed it.
async fn asleep<B: Binding + SpawnLocal>(silo: &Belfry<B>) -> Sender<B, ()> {
    let (wake, mut ringing) = rung::<B>(2, silo.binding.now());
    assert_eq!(ask_clock(silo, wake).await, Ok(Ok(())));
    rings(silo, &mut ringing).await
}

/// Let the clock of `silo` tell the grain whose deadline comes within
/// `within`, and then keep it from its turns, its mailbox full, until what
/// this returns is dropped. The grain cannot ask for a deadline and so does not
/// answer, and the clock had no room to hear of that for longer than the
/// response timeout.
async fn unheard<B: Binding + SpawnLocal>(
    silo: &Belfry<B>,
    keep: &Sender<B, Receiver<B, ()>>,
    within: Duration,
) -> Sender<B, ()> {
    drop(asleep(silo).await);
    let (hold, until) = B::Channels::channel(Capacity::Unbounded);
    assert!(B::Channels::try_send(keep, until).is_ok());
    let clock = GrainId::<ClockApi<Local>>::new(());
    let client = &Client::new(silo);
    assert!(client.post_local(&clock, Slots).await.is_ok());
    // While that waits for its turn, the sleeper asks what is due.
    silo.binding.sleep(within + PERIOD).await;
    // Takes the room of the sleeper's question as the clock answers that.
    let filler = client.post_local(&clock, Slots);
    let answering = async {
        silo.binding.sleep(PERIOD).await;
        // The whole first turn, and the start of the one that answers.
        for _ in 0..3 {
            assert!(B::Channels::try_send(&hold, ()).is_ok());
        }
    };
    let (_full_or_filled, ()) = join(filler, answering).await;
    silo.binding.sleep(BUSY_RESPONSE * 4).await;
    hold
}

/// Wait until the grain behind `ringing` is told that it is due, and hand
/// back what ends that.
async fn rings<B: Binding>(
    silo: &Belfry<B>,
    ringing: &mut Receiver<B, Sender<B, ()>>,
) -> Sender<B, ()> {
    let rang = ended_within(
        &silo.binding,
        RESPONSE_TIMEOUT * 10,
        B::Channels::recv(ringing),
    );
    let rang = rang.await.flatten();
    assert!(rang.is_some(), "the clock did not wake the grain");
    let Some(rang) = rang else {
        unreachable!("asserted above");
    };
    rang
}

/// A clock whose mailbox stayed full for longer than the response timeout
/// wakes its grains once it takes turns again: the one that was due
/// meanwhile, and one that asks later, whether its deadline comes after those
/// the clock knew or before them.
pub async fn clocks_whose_mailbox_stayed_full_wake_their_grains<H: ReminderHarness>(
    binding: H::Binding,
) {
    for earlier in [false, true] {
        let mut stuck = stuck(binding.clone(), PERIOD).await;
        let silo = stuck.silo;
        drop(stuck.hold);
        if earlier {
            let (wake, mut ringing) = rung::<H::Binding>(4, stuck.asked.saturating_sub(PERIOD));
            assert_eq!(ask_clock(&silo, wake).await, Ok(Ok(())));
            rings(&silo, &mut ringing).await;
        } else {
            silo.once(BELL, "later", PERIOD, 1).await;
            silo.reaches(BELL, 1).await;
        }
        rings(&silo, &mut stuck.ringing).await;
    }
}

/// While the sleeper of a clock whose mailbox stayed full waits to ask again,
/// it goes on telling the grains that were due before, and a drain does not
/// wait for it.
pub async fn sleepers_waiting_for_a_full_clock_tell_grains_and_hold_up_no_drain<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    let stuck = stuck(binding, RESPONSE_TIMEOUT * 1_000).await;
    let silo = stuck.silo;
    let answered = <H::Binding as Binding>::Channels::try_send(&stuck.telling, ());
    assert!(answered.is_ok(), "the clock stopped telling the grain");
    let told = <H::Binding as Binding>::Channels::reserve(&stuck.telling);
    let told = ended_within(&silo.binding, RESPONSE_TIMEOUT, told).await;
    assert!(told.is_some(), "nothing went on telling the grain");

    drop(stuck.hold);
    drop(stuck.ringing);
    let drain = stuck.running.drain(DrainConfig::default());
    let drained = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain).await;
    assert_eq!(drained, Some(Drained::default()), "the sleeper held it up");
}

/// A reminder grain that did not answer as it was told that it is due, while
/// the clock had no room to hear of it for longer than the response timeout,
/// is told again once the clock takes turns.
pub async fn grains_a_full_clock_did_not_hear_of_are_told_again<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, _running, keep) = held_tower(binding, PERIOD, &unscanned(), MemoryStores);
    silo.every(BELL, "beat", SLOW, 1).await;
    let hold = unheard(&silo, &keep, SLOW).await;
    drop(hold);
    let struck = silo.total(BELL).await;
    silo.reaches(BELL, struck + 3).await;
}

/// A lookout that did not answer as it was told to look, while the clock had
/// no room to hear of it for longer than the response timeout, goes on
/// looking once the clock takes turns.
pub async fn lookouts_a_full_clock_did_not_hear_of_go_on_looking<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (stores, mut pages) = LeftBehind::new(Vec::new());
    let (silo, _running, keep) = held_tower(binding, PERIOD, &looking(SLOW), stores);
    next::<H::Binding>(&mut pages).await;
    // The first look ends.
    silo.settle().await;
    let hold = unheard(&silo, &keep, SLOW).await;
    while <H::Binding as Binding>::Channels::try_recv(&mut pages).is_some() {}
    drop(hold);
    for _ in 0..3 {
        let page = next::<H::Binding>(&mut pages);
        let looked = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, page).await;
        assert!(looked.is_some(), "the lookout looks no more");
    }
}

/// A clock that is still to hear that a grain did not answer holds up no
/// drain, however long it is until it is told so again.
pub async fn clocks_still_to_hear_of_a_grain_hold_up_no_drain<H: ReminderHarness>(
    binding: H::Binding,
) {
    let retry = RESPONSE_TIMEOUT * 1_000;
    let (silo, running, keep) = held_tower(binding, retry, &unscanned(), MemoryStores);
    silo.every(BELL, "beat", SLOW, 1).await;
    let hold = unheard(&silo, &keep, SLOW).await;
    drop(hold);
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain).await;
    // The bell's reminders end with the silo's own store.
    let forgotten = Drained {
        unwoken: 1,
        ..Drained::default()
    };
    assert_eq!(drained, Some(forgotten), "the clock's task held it up");
}

/// Which message of a drain finds no room in the mailbox of the clock.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unheard {
    /// The one that has the clock hand over its grains.
    Flush,
    /// The one that a grain was told.
    Ended,
    /// The one that asks the clock whether every grain was told.
    Settle,
}

/// Drain a silo whose clock wakes one grain, once with a window and once
/// without, its mailbox full from before `unheard` for longer than the response
/// timeout: the drain returns once the grain was told, and not before, and
/// leaves nothing in the clock.
async fn drains_with_a_full_clock<B: Binding + SpawnLocal + Clone>(binding: B, unheard: Unheard) {
    for window in [None, Some(RESPONSE_TIMEOUT * 20)] {
        let (silo, running, keep) = held_tower(binding.clone(), PERIOD, &unscanned(), MemoryStores);
        let far = silo.binding.now() + RESPONSE_TIMEOUT * 1_000;
        let (wake, mut ringing) = rung::<B>(1, far);
        assert_eq!(ask_clock(&silo, wake).await, Ok(Ok(())));
        drop(asleep(&silo).await);
        let (hold, until) = B::Channels::channel(Capacity::Unbounded);
        assert!(B::Channels::try_send(&keep, until).is_ok());
        let clock = GrainId::<ClockApi<Local>>::new(());
        let client = &Client::new(&silo);
        if unheard == Unheard::Flush {
            assert!(client.post_local(&clock, Slots).await.is_ok());
            assert!(client.post_local(&clock, Slots).await.is_ok());
        }

        let drain = pin!(running.drain(DrainConfig { window }));
        let telling = async {
            let mut told = None;
            if unheard != Unheard::Flush {
                // It has room once the clock took what the drain sent it, which
                // waits for its turn.
                assert!(client.post_local(&clock, Slots).await.is_ok());
                assert!(B::Channels::try_send(&hold, ()).is_ok());
                told = Some(rings(&silo, &mut ringing).await);
            }
            if unheard == Unheard::Ended {
                told = None;
            }
            silo.binding.sleep(BUSY_RESPONSE * 4).await;
            drop(hold);
            if unheard == Unheard::Flush {
                told = Some(rings(&silo, &mut ringing).await);
            }
            drop(told);
        };
        let waiting = match select(drain, pin!(telling)).await {
            Either::Left(_) => None,
            Either::Right(((), drain)) => Some(drain),
        };
        assert!(
            waiting.is_some(),
            "the drain left the clock's grains behind"
        );
        let Some(drain) = waiting else {
            unreachable!("asserted above");
        };
        let drained = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain).await;
        assert_eq!(drained, Some(Drained::default()), "the clock held it up");
        assert_eq!(
            ask_clock(&silo, Slots).await,
            Ok(0),
            "the clock kept a grain"
        );
    }
}

/// A drain that finds the clock without room, for longer than the response
/// timeout, as it asks for the clock's grains still tells them.
pub async fn drains_a_full_clock_did_not_hear_of_tell_its_grains<H: ReminderHarness>(
    binding: H::Binding,
) {
    drains_with_a_full_clock(binding, Unheard::Flush).await;
}

/// A clock that had no room, for longer than the response timeout, to hear
/// that a grain was told as its silo drains lets go of that grain later, and
/// the drain returns.
pub async fn grains_told_by_a_drain_leave_a_full_clock<H: ReminderHarness>(binding: H::Binding) {
    drains_with_a_full_clock(binding, Unheard::Ended).await;
}

/// A drain that finds the clock without room, for longer than the response
/// timeout, as it asks whether every grain was told waits for them all the
/// same.
pub async fn drains_a_full_clock_did_not_answer_wait_for_its_grains<H: ReminderHarness>(
    binding: H::Binding,
) {
    drains_with_a_full_clock(binding, Unheard::Settle).await;
}

/// Two drains tell the same grain, and the clock has no room, for longer than
/// the response timeout, to hear that the first of them did, so that it hears
/// so only once the second told the grain too and the grain asked for a
/// deadline anew: the drains still wait until the grain was told of that one.
pub async fn drains_wait_for_a_grain_that_asked_anew_before_a_late_answer<H: ReminderHarness>(
    binding: H::Binding,
) {
    // Long enough for the grain to ask anew before the clock hears again.
    let retry = RESPONSE_TIMEOUT * 4;
    let (silo, running, keep) = held_tower(binding, retry, &unscanned(), MemoryStores);
    let far = silo.binding.now() + RESPONSE_TIMEOUT * 1_000;
    let (wake, mut ringing) = rung::<H::Binding>(1, far);
    assert_eq!(ask_clock(&silo, wake).await, Ok(Ok(())));
    // Has the drains wait while the first grain is in no entry.
    let (wake, mut others) = rung::<H::Binding>(2, far);
    assert_eq!(ask_clock(&silo, wake).await, Ok(Ok(())));

    let drains = pin!(join(
        running.drain(DrainConfig::default()),
        running.drain(DrainConfig::default()),
    ));
    let asking = async {
        let first = rings(&silo, &mut ringing).await;
        let second = rings(&silo, &mut ringing).await;
        let other = [
            rings(&silo, &mut others).await,
            rings(&silo, &mut others).await,
        ];

        let (hold, until) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
        assert!(<H::Binding as Binding>::Channels::try_send(&keep, until).is_ok());
        let clock = GrainId::<ClockApi<Local>>::new(());
        let client = &Client::new(&silo);
        while client.post_local(&clock, Slots).await.is_ok() {}
        drop(first);
        silo.binding.sleep(BUSY_RESPONSE * 2).await;
        drop(hold);

        drop(second);
        let let_go = async {
            while ask_clock(&silo, Slots).await != Ok(1) {
                silo.binding.sleep(PERIOD).await;
            }
        };
        let let_go = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, let_go).await;
        assert!(let_go.is_some(), "the clock kept the grain that was told");
        let (wake, mut ringing) = rung::<H::Binding>(1, far);
        assert_eq!(ask_clock(&silo, wake).await, Ok(Ok(())));
        let anew = rings(&silo, &mut ringing).await;

        // The clock hears of the first telling.
        silo.binding.sleep(retry).await;
        drop(other);
        silo.binding.sleep(RESPONSE_TIMEOUT).await;
        anew
    };
    let waiting = match select(drains, pin!(asking)).await {
        Either::Left(_) => None,
        Either::Right((anew, drains)) => Some((anew, drains)),
    };
    assert!(
        waiting.is_some(),
        "the drains returned while the grain was told anew"
    );
    let Some((anew, drains)) = waiting else {
        unreachable!("asserted above");
    };
    drop(anew);
    let drained = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drains).await;
    let clean = (Drained::default(), Drained::default());
    assert_eq!(drained, Some(clean), "the clock held them up");
    assert_eq!(
        ask_clock(&silo, Slots).await,
        Ok(0),
        "the clock kept a grain"
    );
}

/// A drain without a window returns when the silo's clock is gone, cut short
/// as nobody tells whether the clock left a grain behind.
pub async fn drains_without_a_clock_return<H: ReminderHarness>(binding: H::Binding) {
    let mut boot = Boot::new();
    local::drain_clock(&mut boot, ClockConfig::default().retry);
    let mut never_started = Boot::new();
    let clock = local::clock(&mut never_started, ClockConfig::default());
    drop(never_started);
    let (silo, boot) = tower(binding, boot, clock, &unscanned(), MemoryStores);
    let running = started(boot.start(silo));
    let silo = running.handle();
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, drain).await;
    let uncounted = Drained {
        cut_short: true,
        ..Drained::default()
    };
    assert_eq!(drained, Some(uncounted), "it waited for no clock");
}

/// A silo with reminders does not start when its drains would not ask the clock
/// it pinned, as they would lose those reminders without a word.
pub async fn reminders_with_an_undrained_clock_do_not_start<H: ReminderHarness>(
    binding: H::Binding,
) {
    let mut boot = Boot::new();
    let config = ClockConfig::default();
    let clock = local::pin_all(&mut boot, config.host, Clock::new(&config));
    let (first, mut withheld) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let binding = Withheld {
        inner: binding,
        first,
    };
    let (silo, boot) = tower(binding, boot, clock, &unscanned(), MemoryStores);
    let refused = boot.start(silo).err();
    assert!(
        matches!(refused, Some(NotStarted::UndrainedClock { .. })),
        "{refused:?}"
    );
    let task = <H::Binding as Binding>::Channels::try_recv(&mut withheld);
    assert!(task.is_none(), "the clock was started");
}
