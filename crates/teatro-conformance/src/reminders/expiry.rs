//! Scenarios for reminders whose message has a [time to live](teatro::Message::TTL).

use core::time::Duration;

use teatro::Interfaces as _;
use teatro::system::Schedule;
use teatro::system::Start;
use teatro::system::Stop;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::ClockConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Loss;
use teatro_silo::MemoryStores;
use teatro_silo::Running;
use teatro_silo::SpawnLocal;

use super::BELL;
use super::Bell;
use super::BellApi;
use super::BellMail;
use super::Ears;
use super::Hearing;
use super::Hosts;
use super::LastingStores;
use super::LossyStores;
use super::PERIOD;
use super::Release;
use super::ReminderHarness;
use super::RingMoot;
use super::SETTLED;
use super::SLOW;
use super::Strike;
use super::StruckAt;
use super::Toll;
use super::Tower;
use super::busy_config;
use super::let_go;
use super::unscanned;
use crate::Harness;
use crate::RESPONSE_TIMEOUT;
use crate::ended_within;

/// A tower that says what it gives up, the mailboxes of its bells holding
/// `mailbox` requests, over a store that counts as outliving it or not.
fn listened<B: Binding + SpawnLocal>(
    binding: B,
    mailbox: Capacity,
    outlives_silo: bool,
) -> (&'static Tower<B>, Running<Tower<B>>, Hearing<B>) {
    let (ears, hearing) = Ears::open();
    let bells = Hosts::of(HostConfig::builder().mailbox(mailbox).build());
    let clock = ClockConfig::default();
    let (reminders, config, ears) = (&unscanned(), busy_config(), Some(ears));
    let (silo, running) = if outlives_silo {
        Tower::hearing(
            binding,
            bells,
            reminders,
            clock,
            config,
            LastingStores,
            ears,
        )
    } else {
        Tower::hearing(binding, bells, reminders, clock, config, MemoryStores, ears)
    };
    (silo, running, hearing)
}

/// A strike of `n` on `schedule`, worth it for `ttl` after it was due.
fn strike(schedule: Schedule, ttl: Option<Duration>, n: u32) -> Start<BellApi, BellMail> {
    Start::new(schedule, Bell::mail(Strike { n })).with_ttl(ttl)
}

/// Keep [`BELL`] in a turn, which adds nothing to its strikes, until what
/// this returns is let go.
async fn held<B: Binding + SpawnLocal>(
    silo: &'static Tower<B>,
    hearing: &mut Hearing<B>,
) -> Option<Release<B>> {
    silo.once_mail(BELL, "hold", Duration::ZERO, Bell::mail(Toll { n: 0 }))
        .await;
    let turn = B::Channels::recv(&mut hearing.tolls).await;
    assert!(turn.is_some(), "the bell took no turn to be held in");
    turn
}

/// The next loss `silo` tells, or `None` when it tells none in a long time.
async fn told<B: Binding + SpawnLocal>(
    silo: &'static Tower<B>,
    hearing: &mut Hearing<B>,
) -> Option<Loss> {
    let told = B::Channels::recv(&mut hearing.told);
    let told = ended_within(&silo.binding, RESPONSE_TIMEOUT * 10, told).await;
    told.flatten().map(|lost| lost.loss)
}

/// Check that `silo` ends without giving up anything more, all of its reminders
/// having ended.
async fn ends_cleanly<B: Binding + SpawnLocal>(
    silo: &'static Tower<B>,
    running: &Running<Tower<B>>,
    mut hearing: Hearing<B>,
) {
    silo.slots_reach(0).await;
    assert!(!silo.stored(BELL).await, "a reminder stayed stored");
    let drained = running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    let lost = B::Channels::try_recv(&mut hearing.told);
    assert_eq!(lost, None, "a loss was told that is none, or twice");
}

/// A one-shot reminder whose grain is busy until its message expired is given
/// up, which its silo tells once, and the grain never handles it: neither
/// when its mailbox had no room for the firing, nor when that waited there.
pub async fn one_shots_that_expire_as_their_grain_is_busy_are_given_up_once<H: ReminderHarness>(
    binding: H::Binding,
) {
    for (full, outlives_silo) in [(false, false), (false, true), (true, false), (true, true)] {
        let mailbox = if full {
            Capacity::ONE
        } else {
            Capacity::Unbounded
        };
        let (silo, running, mut hearing) = listened(binding.clone(), mailbox, outlives_silo);
        let turn = held(silo, &mut hearing).await;
        if full {
            silo.plod(BELL, Duration::ZERO).await;
        }
        let start = strike(Schedule::once(PERIOD), Some(PERIOD * 2), 1);
        silo.reminder(BELL, "once", start).await;
        let expired = silo.binding.now() + PERIOD * 4;
        silo.sleep_until(expired).await;
        let_go::<H::Binding>(turn);
        let lost = told(silo, &mut hearing).await;
        assert_eq!(lost, Some(Loss::Refused), "full: {full}");
        assert_eq!(silo.silent(BELL).await, 0, "handled an expired message");
        ends_cleanly(silo, &running, hearing).await;
    }
}

/// A periodic reminder whose grain is busy until the message of a period
/// expired skips that period, of which nobody is told, and fires again in a
/// later one.
pub async fn periodic_reminders_skip_a_period_that_expires_as_their_grain_is_busy<
    H: ReminderHarness,
>(
    binding: H::Binding,
) {
    for full in [false, true] {
        let mailbox = if full {
            Capacity::ONE
        } else {
            Capacity::Unbounded
        };
        let (silo, _running, mut hearing) = listened(binding.clone(), mailbox, true);
        let turn = held(silo, &mut hearing).await;
        if full {
            silo.plod(BELL, Duration::ZERO).await;
        }
        let started = silo.binding.now();
        let start = strike(Schedule::every(SLOW), Some(PERIOD), 1);
        silo.reminder(BELL, "beat", start).await;
        silo.sleep_until(silo.binding.now() + SLOW + PERIOD * 2)
            .await;
        let_go::<H::Binding>(turn);
        silo.reaches(BELL, 1).await;
        let struck_at = silo.ask(BELL, StruckAt).await.ok().flatten();
        assert!(
            struck_at.is_some_and(|at| at >= started + SLOW * 2),
            "handled the expired message of the first period"
        );
        let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing.told);
        assert_eq!(lost, None, "told of a period skipped");
    }
}

/// A one-shot reminder whose message was taken in time, and expired before the
/// turn that took it ended, was delivered: nothing is told as lost, and it
/// is not delivered again.
pub async fn one_shots_taken_before_they_expire_are_no_loss<H: ReminderHarness>(
    binding: H::Binding,
) {
    for outlives_silo in [false, true] {
        let (silo, running, mut hearing) =
            listened(binding.clone(), Capacity::Unbounded, outlives_silo);
        // Long enough for a slow machine to begin the turn.
        let ttl = SETTLED * 20;
        let toll = Start::new(Schedule::once(PERIOD), Bell::mail(Toll { n: 1 }));
        silo.reminder(BELL, "toll", toll.with_ttl(Some(ttl))).await;
        let turn = <H::Binding as Binding>::Channels::recv(&mut hearing.tolls).await;
        assert!(turn.is_some(), "the reminder did not fire");
        silo.sleep_until(silo.binding.now() + PERIOD * 2 + ttl)
            .await;
        let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing.told);
        assert_eq!(lost, None, "given up while its firing ran");
        let_go::<H::Binding>(turn);
        assert_eq!(silo.silent(BELL).await, 1);
        ends_cleanly(silo, &running, hearing).await;
    }
}

/// A one-shot reminder whose firing ran is told as lost, not as refused, when
/// the save that ends the reminder is lost and its message expired before its
/// table is loaded again: whoever hears `Refused` may send the message once
/// more.
pub async fn one_shots_that_ran_are_never_told_as_refused<H: ReminderHarness>(binding: H::Binding) {
    type Sends<H> = <<H as Harness>::Binding as Binding>::Channels;

    // Long enough for a slow machine to begin the turn.
    let ttl = SETTLED * 20;
    let mut reminders = unscanned();
    reminders.firings.ack_wait = ttl;
    let (ears, mut hearing) = Ears::open();
    let ((silo, running), refuse) = LossyStores::<H::Binding>::hosted(true, |stores| {
        let bells = Hosts::of(HostConfig::default());
        let clock = ClockConfig::default();
        Tower::hearing(
            binding.clone(),
            bells,
            &reminders,
            clock,
            busy_config(),
            stores,
            Some(ears),
        )
    });
    // Keeps the table from being cleared, which the store would not refuse.
    let far = strike(Schedule::once(Duration::from_secs(3600)), None, 1);
    silo.reminder(BELL, "far", far).await;
    let toll = Start::new(Schedule::once(PERIOD), Bell::mail(Toll { n: 1 }));
    silo.reminder(BELL, "toll", toll.with_ttl(Some(ttl))).await;
    let turn = Sends::<H>::recv(&mut hearing.tolls).await;
    assert!(turn.is_some(), "the reminder did not fire");
    assert!(Sends::<H>::try_send(&refuse, true).is_ok());
    let_go::<H::Binding>(turn);

    let until = binding.now() + ttl * 10;
    let mut lost = None;
    while lost.is_none() && binding.now() < until {
        // A stop of no reminder loads the table, once the refused save ended
        // the activation.
        silo.reminder(BELL, "none", Stop).await;
        binding.sleep(PERIOD).await;
        lost = Sends::<H>::try_recv(&mut hearing.told);
    }
    assert_eq!(lost.map(|lost| lost.loss), Some(Loss::Lost));

    assert!(Sends::<H>::try_send(&refuse, false).is_ok());
    silo.reminder(BELL, "far", Stop).await;
    silo.slots_reach(0).await;
    while let Some(lost) = Sends::<H>::try_recv(&mut hearing.told) {
        assert_eq!(lost.loss, Loss::Lost, "told otherwise after a lost save");
    }
    assert_eq!(silo.silent(BELL).await, 1, "ran again");
    ends_cleanly(silo, &running, hearing).await;
}

/// A one-shot reminder whose message has no time to live is delivered, however
/// late its grain is.
pub async fn messages_without_a_time_to_live_are_delivered_late<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, running, mut hearing) = listened(binding, Capacity::Unbounded, true);
    let turn = held(silo, &mut hearing).await;
    let start = strike(Schedule::once(PERIOD), None, 1);
    silo.reminder(BELL, "once", start).await;
    silo.settle().await;
    let_go::<H::Binding>(turn);
    silo.reaches(BELL, 1).await;
    ends_cleanly(silo, &running, hearing).await;
}

/// A reminder takes the time to live of its message from the message: one
/// worth nothing once it is due is never delivered. It is given up at once
/// when it comes only once, and skips every period otherwise.
pub async fn reminders_expire_by_the_time_to_live_of_their_message<H: ReminderHarness>(
    binding: H::Binding,
) {
    let (silo, running, mut hearing) = listened(binding, Capacity::Unbounded, true);
    let rung = silo.ask(BELL, RingMoot { period: None }).await;
    assert_eq!(rung, Ok(Ok(())));
    assert_eq!(told(silo, &mut hearing).await, Some(Loss::Refused));
    let period = Some(PERIOD);
    assert_eq!(silo.ask(BELL, RingMoot { period }).await, Ok(Ok(())));
    assert_eq!(silo.silent(BELL).await, 0, "handled an expired message");
    silo.reminder(BELL, "moot", Stop).await;
    ends_cleanly(silo, &running, hearing).await;
}
