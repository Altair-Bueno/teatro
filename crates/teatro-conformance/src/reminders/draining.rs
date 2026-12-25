//! Reminders whose silo drains.

use alloc::boxed::Box;
use core::future::Future;
use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Hosting;
use teatro::system::Stop;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Local;
use teatro_silo::Sleeping;
use teatro_silo::SpawnLocal;

use super::clocks::rung;
use crate::Advertises;
use crate::Busy;
use crate::CounterApi;
use crate::CounterReminders;
use crate::Ear;
use crate::HELD;
use crate::Harness;
use crate::Kit;
use crate::LEFT;
use crate::Outage;
use crate::Pair;
use crate::REMINDER_PERIOD;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
use crate::RIGHT;
use crate::Role;
use crate::Tuning;
use crate::adding;
use crate::advertised;
use crate::clock_slots;
use crate::cluster;
use crate::count;
use crate::directory;
use crate::drain_fully;
use crate::draining_cluster;
use crate::ended_within;
use crate::eventually;
use crate::gated_lone_silo;
use crate::lone_silo;
use crate::per_silo_cluster;
use crate::reminders_gone;
use crate::reminders_held;
use crate::save_gate;
use crate::time;
use crate::tuned_cluster;

/// Due of the reminder the stop scenarios arm on [`LEFT`]: long after its
/// reminder grain idled out.
pub(crate) const IDLED_OUT_DUE: Duration = Duration::from_millis(600);

/// Arm a one-shot on [`LEFT`] for counter `key`, let its reminder grain
/// idle out, then stop the reminder from [`RIGHT`]: the stop is answered, and
/// a reminder grain on [`RIGHT`] took it.
pub(crate) async fn stop_from_right_after_idling_out<B: Binding + SpawnLocal>(
    binding: &B,
    (left, right): (&Client<Kit<B>>, &Client<Kit<B>>),
    key: u32,
) {
    time(left, key, "once", adding(IDLED_OUT_DUE, None, 1)).await;
    assert_eq!(reminders_held(left, key).await, Some(LEFT));
    assert!(
        eventually(binding, || async {
            reminders_held(left, key).await.is_none()
        })
        .await,
        "the reminder grain did not idle out"
    );
    time(right, key, "once", Stop).await;
    assert_eq!(reminders_held(left, key).await, Some(RIGHT));
}

/// A known limitation of stores of each silo's own: once a reminder grain
/// idled out, a stop taken by another silo misses the reminder, whose table
/// stayed in the store of the silo that armed it, and the reminder still fires
/// once there.
pub async fn stops_from_another_silo_miss_reminders_kept_in_per_silo_stores<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, _running) = per_silo_cluster::<H>(binding.clone(), None);
    let clients = (Client::new(&left), Client::new(&right));
    stop_from_right_after_idling_out(&binding, (&clients.0, &clients.1), 50).await;
    binding.sleep(IDLED_OUT_DUE).await;
    assert!(
        eventually(&binding, || async { count(&clients.0, 50).await == Ok(1) }).await,
        "the reminder the stop missed did not fire"
    );
    binding.sleep(IDLED_OUT_DUE).await;
    assert_eq!(
        count(&clients.0, 50).await,
        Ok(1),
        "the reminder fired twice"
    );
}

/// With a store all silos share, a stop taken by another silo after the
/// reminder grain idled out finds the reminder, and nothing fires.
pub async fn stops_from_another_silo_win_with_a_shared_store<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let clients = (Client::new(&left), Client::new(&right));
    stop_from_right_after_idling_out(&binding, (&clients.0, &clients.1), 51).await;
    binding.sleep(IDLED_OUT_DUE * 2).await;
    assert_eq!(
        count(&clients.0, 51).await,
        Ok(0),
        "the stopped reminder fired"
    );
    reminders_gone(&binding, &clients.0, 51).await;
}

/// A reminder whose reminder grain's silo drained before it was due still
/// fires, from the table a shared store kept, although the `Due` of the
/// drained silo's clock found no reminder grain to wake.
pub async fn reminders_whose_due_finds_their_silo_drained_still_fire<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time(right, 52, "once", adding(REMINDER_PERIOD * 30, None, 1)).await;
    assert_eq!(reminders_held(right, 52).await, Some(RIGHT));
    drain_fully(&running).await;
    binding.sleep(REMINDER_PERIOD * 60).await;
    assert!(
        eventually(&binding, || async { count(left, 52).await == Ok(1) }).await,
        "the reminder was never woken after its Due was lost"
    );
}

/// Whether the sleeper task of the clock of the silo of `client` runs.
pub(crate) async fn clock_sleeping<B: Binding>(client: &Client<Kit<B>>) -> Result<bool, CallError> {
    let clock = GrainId::<ClockApi<Local>>::new(());
    match client.request_local(&clock, Sleeping).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    }
}

/// Check, as soon as the drain of the silo of `drained` returned, that its
/// clock wakes no grain and its sleeper ended: whatever it was to wake was
/// handed over.
pub(crate) async fn clock_handed_over<B: Binding>(drained: &Client<Kit<B>>) {
    assert_eq!(
        clock_slots(drained).await,
        Ok(0),
        "the drained silo's clock kept entries"
    );
    assert_eq!(
        clock_sleeping(drained).await,
        Ok(false),
        "the drained silo's clock kept its sleeper"
    );
}

/// A one-shot reminder armed on a silo that drains before it is due is woken
/// on the silo its reminder grain lives on next, as the drain hands it
/// over, and fires there once, at its deadline.
pub async fn one_shots_armed_on_a_drained_silo_fire_once<H: Harness>(binding: H::Binding) {
    one_shot_moves_at_a_drain::<H>(binding, Tuning::LOOSE).await;
}

/// A `ListClock` of the kit, written with what the engine offers everybody,
/// hands its grains over as [`Clock`](teatro_silo::Clock) does.
pub async fn one_shots_of_a_clock_written_from_scratch_fire_once_after_a_drain<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        own_clock: true,
        ..Tuning::LOOSE
    };
    one_shot_moves_at_a_drain::<H>(binding, tuning).await;
}

/// A `ListClock` of the kit, asked for a far deadline once its silo drained,
/// tells the grain at once, as [`Clock`](teatro_silo::Clock) does, and lets go of
/// it once it answered.
pub async fn clocks_written_from_scratch_tell_grains_that_ask_after_a_drain<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        own_clock: true,
        ..Tuning::LOOSE
    };
    let (_left, right, running) = two_hosts::<H>(binding.clone(), tuning);
    let right = &Client::new(&right);
    drain_fully(&running).await;
    let far = binding.now() + RESPONSE_TIMEOUT * 1_000;
    let (wake, mut ringing) = rung::<H::Binding>(1, far);
    let clock = GrainId::<ClockApi<Local>>::new(());
    assert!(right.post_local(&clock, wake).await.is_ok());
    let rings = <H::Binding as Binding>::Channels::recv(&mut ringing);
    let told = ended_within(&binding, RESPONSE_TIMEOUT, rings).await;
    assert_eq!(clock_slots(right).await, Ok(1), "it forgot the grain early");
    // The grain answers as this ends.
    assert!(told.flatten().is_some(), "the clock kept the deadline");
    assert!(
        eventually(&binding, || async { clock_slots(right).await == Ok(0) }).await,
        "the clock kept a grain that answered"
    );
}

/// The silos of a cluster tuned so, where both host counters.
fn two_hosts<H: Harness>(binding: H::Binding, tuning: Tuning) -> Pair<H::Binding> {
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    tuned_cluster::<H>(binding, roles, None, config, tuning, None, None)
}

/// Arm a one-shot on [`RIGHT`], which drains before it is due: it fires on
/// [`LEFT`] once, at its deadline.
async fn one_shot_moves_at_a_drain<H: Harness>(binding: H::Binding, tuning: Tuning) {
    let (left, right, running) = two_hosts::<H>(binding.clone(), tuning);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = REMINDER_PERIOD * 30;
    let armed = binding.now();
    time(right, 200, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 200).await, Some(RIGHT));
    drain_fully(&running).await;
    clock_handed_over(right).await;
    assert!(
        eventually(&binding, || async {
            reminders_held(left, 200).await == Some(LEFT) && clock_slots(left).await == Ok(1)
        })
        .await,
        "the reminder grain was not woken on the next silo"
    );
    assert_eq!(count(left, 200).await, Ok(0), "the reminder fired early");
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 200).await == Ok(1) }).await,
        "the reminder never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 200).await, Ok(1), "the reminder fired twice");
}

/// Period of the reminder whose schedule a drain must keep.
pub(crate) const SCHEDULE_PERIOD: Duration = Duration::from_millis(80);

/// A periodic reminder keeps its schedule across a drain of the silo that
/// held its reminder grain: none of its firings is skipped and none
/// repeats. The drain saves the firings the reminder grain deferred as it
/// retires, so with a shared store no firing since the last save repeats;
/// only a final save that failed would make them repeat once, collapsed
/// into one.
pub async fn periodic_reminders_keep_their_schedule_across_a_drain<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let period = SCHEDULE_PERIOD;
    time(right, 201, "beat", adding(period, Some(period), 1)).await;
    let armed = binding.now();
    binding
        .sleep((armed + period * 5 / 2).saturating_sub(binding.now()))
        .await;
    drain_fully(&running).await;
    clock_handed_over(right).await;
    binding
        .sleep((armed + period * 17 / 2).saturating_sub(binding.now()))
        .await;
    assert_eq!(
        count(left, 201).await,
        Ok(8),
        "the reminder skipped or repeated a firing across the drain"
    );
}

/// A periodic reminder firing every few milliseconds, so that a `Due` is on
/// its way while the silo holding its reminder grain drains, keeps firing
/// on the next silo.
pub async fn reminders_firing_while_their_silo_drains_keep_firing<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time(
        right,
        202,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 202).await.is_ok_and(|n| n >= 2)
        })
        .await
    );
    drain_fully(&running).await;
    clock_handed_over(right).await;
    let before = count(left, 202).await.unwrap_or(0);
    assert!(
        eventually(&binding, || async {
            count(left, 202).await.is_ok_and(|n| n >= before + 5)
        })
        .await,
        "the reminder stopped firing after the drain"
    );
}

/// A stop sent after the drain of the silo that held a periodic reminder's
/// reminder grain wins: the reminder delivers no more, and nothing is left of
/// its reminder grain.
pub async fn stops_sent_after_a_drain_win<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time(
        right,
        203,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 203).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    drain_fully(&running).await;
    clock_handed_over(right).await;
    time(left, 203, "beat", Stop).await;
    binding.sleep(REMINDER_PERIOD * 5).await;
    let settled = count(left, 203).await;
    binding.sleep(REMINDER_PERIOD * 20).await;
    assert_eq!(
        count(left, 203).await,
        settled,
        "the stopped reminder fired"
    );
    reminders_gone(&binding, left, 203).await;
}

/// How many grains' reminders the drain scenario for many grains arms.
pub(crate) const MANY: u32 = 40;

/// The one-shot reminders of many grains, armed on a silo that drains before
/// they are due, all move to the next silo and each fires once.
pub async fn reminders_of_many_grains_all_move_at_a_drain<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = RESPONSE_TIMEOUT * 2;
    let keys = 300..300 + MANY;
    for key in keys.clone() {
        time(right, key, "once", adding(due, None, 1)).await;
    }
    let armed = binding.now();
    drain_fully(&running).await;
    clock_handed_over(right).await;
    let woken = usize::try_from(MANY).unwrap_or(usize::MAX);
    assert!(
        eventually(&binding, || async { clock_slots(left).await == Ok(woken) }).await,
        "{:?} of {MANY} reminder grains were woken on the next silo",
        clock_slots(left).await
    );
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    for key in keys {
        assert!(
            eventually(&binding, || async { count(left, key).await == Ok(1) }).await,
            "the reminder of counter {key} did not fire once: {:?}",
            count(left, key).await
        );
    }
}

/// A one-shot reminder armed on a silo just as it starts draining fires once,
/// whether its reminder grain took it before or after the drain began.
pub async fn reminders_armed_as_their_silo_drains_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let reminders = Fingerprint::interface::<CounterReminders>();
    let taking_over = eventually(&binding, || async {
        directory(left, Advertises(LEFT, reminders)).await == Ok(Some(Hosting::Open))
    })
    .await;
    assert!(taking_over, "the other silo never advertised its reminders");
    time(right, 204, "warm", adding(REMINDER_PERIOD * 300, None, 1)).await;
    let due = REMINDER_PERIOD * 30;
    join(
        drain_fully(&running),
        time(right, 204, "once", adding(due, None, 10)),
    )
    .await;
    clock_handed_over(right).await;
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 204).await == Ok(10) }).await,
        "the reminder armed as the silo drained did not fire once: {:?}",
        count(left, 204).await
    );
}

/// A known limitation of stores of each silo's own: the tables of the drained
/// silo's reminder grains stay in that silo's store, so the reminders never
/// fire, although another silo could host the grain. The drain counts the
/// grain, and leaves nothing behind on the other silo.
pub async fn reminders_of_a_drained_silo_with_its_own_store_are_lost<H: Harness>(
    binding: H::Binding,
) {
    one_shot_is_lost_at_a_drain::<H>(binding, false).await;
}

/// A drain counts the grain that a `ListClock` of the kit lost, as it does
/// those of [`Clock`](teatro_silo::Clock).
pub async fn drains_count_the_grains_a_clock_written_from_scratch_lost<H: Harness>(
    binding: H::Binding,
) {
    one_shot_is_lost_at_a_drain::<H>(binding, true).await;
}

/// Arm a one-shot on [`RIGHT`], whose store is its own, and drain it: the drain
/// counts the grain, and the reminder does not fire on [`LEFT`].
async fn one_shot_is_lost_at_a_drain<H: Harness>(binding: H::Binding, own_clock: bool) {
    let tuning = Tuning {
        per_silo_stores: true,
        own_clock,
        ..Tuning::LOOSE
    };
    let (left, right, running) = two_hosts::<H>(binding.clone(), tuning);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = REMINDER_PERIOD * 30;
    time(right, 205, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 205).await, Some(RIGHT));
    let drained = running.drain(DrainConfig::default()).await;
    let expected = Drained {
        unwoken: 1,
        ..Drained::default()
    };
    assert_eq!(drained, expected);
    clock_handed_over(right).await;
    binding.sleep(due * 2).await;
    assert_eq!(
        count(left, 205).await,
        Ok(0),
        "the reminder moved without its store"
    );
    reminders_gone(&binding, left, 205).await;
}

/// With a store of each silo's own, a drain counts the grain whose reminder is
/// still armed, and neither one whose last reminder was stopped nor one whose
/// one-shot fired.
pub async fn drains_count_no_reminders_that_ended_before<H: Harness>(binding: H::Binding) {
    let (_left, right, running) = per_silo_cluster::<H>(binding.clone(), None);
    let right = &Client::new(&right);
    time(right, 212, "armed", adding(DRAINED * 100, None, 1)).await;
    time(right, 213, "stopped", adding(DRAINED * 100, None, 1)).await;
    time(right, 214, "fired", adding(REMINDER_PERIOD, None, 1)).await;
    for key in [212, 213] {
        assert_eq!(reminders_held(right, key).await, Some(RIGHT));
    }
    time(right, 213, "stopped", Stop).await;
    assert!(
        eventually(&binding, || async {
            count(right, 214).await == Ok(1) && clock_slots(right).await == Ok(1)
        })
        .await,
        "the clock kept the entry of a reminder that ended"
    );
    let drained = running.drain(DrainConfig::default()).await;
    let expected = Drained {
        unwoken: 1,
        ..Drained::default()
    };
    assert_eq!(drained, expected);
}

/// A drain cut short by its window while the reminder grains of the
/// drained silo still retire, or wait to be woken on the next silo: the
/// reminders they keep still fire once, at their deadline.
pub async fn reminders_of_a_drain_cut_short_still_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = REMINDER_PERIOD * 30;
    let keys = 220..230;
    for key in keys.clone() {
        time(right, key, "once", adding(due, None, 1)).await;
    }
    let armed = binding.now();
    let cut = DrainConfig::builder().window(Some(Duration::ZERO)).build();
    let drained = running.drain(cut).await;
    assert!(drained.cut_short, "the drain was not cut short");
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    for key in keys {
        assert!(
            eventually(&binding, || async { count(left, key).await == Ok(1) }).await,
            "the reminder of counter {key} did not fire once after a drain cut short: {:?}",
            count(left, key).await
        );
    }
}

/// A drain whose window passes while the `Due` handing a reminder over waits
/// for the directory to say where its reminder grain lives next: the drain
/// gives that `Due` up, and the reminder is still to fire once, at its
/// deadline, once the directory answers again.
pub async fn reminders_whose_hand_over_waits_past_the_window_still_fire<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = RESPONSE_TIMEOUT * 2;
    time(right, 231, "once", adding(due, None, 1)).await;
    let armed = binding.now();
    assert!(
        eventually(&binding, || async {
            reminders_held(left, 231).await.is_none()
        })
        .await,
        "the reminder grain did not idle out"
    );
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    let window = DrainConfig::builder()
        .window(Some(REMINDER_PERIOD * 5))
        .build();
    let drained = running.drain(window).await;
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert!(drained.cut_short, "the drain was not cut short");
    assert!(
        eventually(&binding, || async { count(left, 231).await == Ok(0) }).await,
        "the counter was not reachable once the directory answered: {:?}",
        count(left, 231).await
    );
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 231).await == Ok(1) }).await,
        "the reminder whose hand-over was given up never fired: {:?}",
        count(left, 231).await
    );
}

/// Longer than any drain of the scenarios below may take.
pub(crate) const DRAINED: Duration = Duration::from_secs(10);

/// The last silo of a cluster drains without a window although a reminder is
/// armed, and cleanly, as the reminder's table outlives the silo. As the silos
/// here do not look through their store, the reminder sleeps there until
/// something touches its reminder grain, and then fires once.
pub async fn last_silos_drain_while_reminders_are_armed<H: Harness>(binding: H::Binding) {
    let (ref right, running, late) =
        lone_silo::<H>(binding.clone(), false, ClusterConfig::default());
    let due = REMINDER_PERIOD * 30;
    time(right, 206, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 206).await, Some(RIGHT));
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
    clock_handed_over(right).await;
    let left = &late.join();
    advertised(&binding, left).await;
    binding.sleep(due * 2).await;
    assert_eq!(count(left, 206).await, Ok(0), "something woke the reminder");
    time(left, 206, "other", adding(DRAINED * 100, None, 10)).await;
    assert!(
        eventually(&binding, || async { count(left, 206).await == Ok(1) }).await,
        "the reminder did not fire once its reminder grain was touched"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 206).await, Ok(1), "the reminder fired twice");
}

/// The last silo of a cluster drains cleanly, and hears of nothing it gave
/// up, although the reminder grain retired before the turn of a firing
/// ended, whose outcome no silo takes then.
pub async fn last_silos_drain_cleanly_as_a_reminder_fires<H: Harness>(binding: H::Binding) {
    let (saves, (mut entering, release)) = save_gate::<H::Binding>();
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (Some(saves), None, None, Some(Ear::Told(ear)), None);
    let config = ClusterConfig::default();
    let (ref right, running, _late) =
        gated_lone_silo::<H>(binding.clone(), Tuning::LOOSE, config, gates, None);
    time(right, HELD, "once", adding(REMINDER_PERIOD, None, 1)).await;
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the reminder did not fire");
    let retiring = async {
        let retired = eventually(&binding, || async {
            reminders_held(right, HELD).await.is_none()
        });
        assert!(retired.await, "the reminder grain did not retire");
        let _store_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
    };
    let drain = running.drain(DrainConfig::default());
    let (drained, ()) = join(ended_within(&binding, DRAINED, drain), retiring).await;
    let lost = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert_eq!((drained, lost), (Some(Drained::default()), None));
}

/// The last silo of a cluster whose reminders' tables end with it drains
/// without a window, and tells how many grains had reminders.
pub async fn last_silos_tell_of_the_reminders_that_end_with_them<H: Harness>(binding: H::Binding) {
    let (ref right, running, _late) =
        lone_silo::<H>(binding.clone(), true, ClusterConfig::default());
    for (key, name) in [(207, "one"), (207, "two"), (208, "one")] {
        time(right, key, name, adding(DRAINED * 100, None, 1)).await;
    }
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    let expected = Drained {
        unwoken: 2,
        ..Drained::default()
    };
    assert_eq!(drained, Some(expected));
    clock_handed_over(right).await;
}

/// A silo that joins while the last one drains, once that one gave up its
/// reminder grain, takes the reminder over, which fires once.
pub async fn silos_joining_as_the_last_one_drains_take_its_reminders<H: Harness>(
    binding: H::Binding,
) {
    let (ref right, running, late) =
        lone_silo::<H>(binding.clone(), false, ClusterConfig::default());
    let due = RESPONSE_TIMEOUT * 2;
    time(right, 209, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 209).await, Some(RIGHT));
    let armed = binding.now();
    let joining = async {
        let released = eventually(&binding, || async {
            reminders_held(right, 209).await.is_none()
        });
        assert!(released.await, "the reminder grain did not retire");
        late.join()
    };
    let drain = running.drain(DrainConfig::default());
    let (drained, ref left) = join(ended_within(&binding, DRAINED, drain), joining).await;
    assert_eq!(drained, Some(Drained::default()));
    assert_eq!(reminders_held(right, 209).await, Some(LEFT));
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 209).await == Ok(1) }).await,
        "the reminder never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 209).await, Ok(1), "the reminder fired twice");
}

/// A directory that does not answer says nothing of who may host a grain:
/// the drain goes on telling the reminder grain for longer than a round, and
/// the silo that joins once the directory answers again takes the reminder.
pub async fn drains_keep_reminders_while_the_directory_is_silent<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .renew_every(RESPONSE_TIMEOUT / 5)
        .build();
    let (ref right, running, late) = lone_silo::<H>(binding.clone(), false, config);
    time(right, 210, "late", adding(DRAINED * 100, None, 1)).await;
    let released = eventually(&binding, || async {
        reminders_held(right, 210).await.is_none()
    });
    assert!(released.await, "the reminder grain did not idle out");
    assert_eq!(directory(right, Outage(true)).await, Ok(()));
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    let drained = ended_within(&binding, RESPONSE_TIMEOUT * 4, drain.as_mut()).await;
    assert_eq!(drained, None, "the drain ended on a directory's silence");
    assert_eq!(directory(right, Outage(false)).await, Ok(()));
    let left = &late.join();
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained.map(|drained| drained.unwoken), Some(0));
    assert!(
        eventually(&binding, || async {
            reminders_held(right, 210).await == Some(LEFT) && clock_slots(left).await == Ok(1)
        })
        .await,
        "the reminder did not move once the directory answered"
    );
}

/// A grain is given up only once every answer during a whole response timeout
/// named no silo: a directory that was silent for the first part of it leaves
/// a silo that comes back after it as long as ever to take the reminder.
pub async fn drains_count_the_wait_for_a_silo_from_when_the_directory_answers<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .renew_every(RESPONSE_TIMEOUT / 10)
        .fenced_retry(RESPONSE_TIMEOUT / 50)
        .build();
    let (ref right, running, late) = lone_silo::<H>(binding.clone(), false, config);
    time(right, 211, "late", adding(DRAINED * 100, None, 1)).await;
    let released = eventually(&binding, || async {
        reminders_held(right, 211).await.is_none()
    });
    assert!(released.await, "the reminder grain did not idle out");
    assert_eq!(directory(right, Outage(true)).await, Ok(()));
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    let silent = RESPONSE_TIMEOUT * 9 / 10;
    let drained = ended_within(&binding, silent, drain.as_mut()).await;
    assert_eq!(drained, None, "the drain ended on a directory's silence");
    assert_eq!(directory(right, Outage(false)).await, Ok(()));
    let drained = ended_within(&binding, RESPONSE_TIMEOUT / 3, drain.as_mut()).await;
    assert_eq!(drained, None, "the silence counted as an answer");
    let left = &late.join();
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
    assert_eq!(reminders_held(right, 211).await, Some(LEFT));
    assert_eq!(clock_slots(left).await, Ok(1), "the reminder did not move");
}

/// Settings of a cluster whose directory misses the release of the grains a
/// drain retires: a silo soon tells it again what it did not hear.
pub(crate) fn missed_release() -> ClusterConfig {
    ClusterConfig::builder()
        .renew_every(RESPONSE_TIMEOUT / 10)
        .fenced_retry(RESPONSE_TIMEOUT / 50)
        .build()
}

/// Start `drain` while the directory fails, until the reminder grain of
/// counter `key` retired and its release was lost, and have the directory
/// answer again.
pub(crate) async fn release_lost<B: Binding>(
    binding: &B,
    right: &Client<Kit<B>>,
    key: u32,
    drain: impl Future<Output = Drained> + Unpin,
) {
    assert_eq!(reminders_held(right, key).await, Some(RIGHT));
    assert_eq!(directory(right, Outage(true)).await, Ok(()));
    let drained = ended_within(binding, RESPONSE_TIMEOUT / 2, drain).await;
    assert_eq!(drained, None, "the drain ended without a directory");
    assert_eq!(reminders_held(right, key).await, Some(RIGHT));
    assert_eq!(directory(right, Outage(false)).await, Ok(()));
}

/// A directory that missed the release of a grain a drain retired goes on
/// naming the draining silo: that one releases it again, so that a silo
/// that joins takes the grain, its reminder and its messages during the drain.
pub async fn drains_free_grains_whose_release_was_lost<H: Harness>(binding: H::Binding) {
    let (ref right, running, late) = lone_silo::<H>(binding.clone(), false, missed_release());
    let due = RESPONSE_TIMEOUT * 2;
    assert_eq!(count(right, 212).await, Ok(0));
    time(right, 212, "once", adding(due, None, 1)).await;
    let armed = binding.now();
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    release_lost(&binding, right, 212, &mut drain).await;
    let left = &late.join();
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
    assert_eq!(reminders_held(right, 212).await, Some(LEFT));
    binding
        .sleep((armed + due).saturating_sub(binding.now()))
        .await;
    assert!(
        eventually(&binding, || async { count(left, 212).await == Ok(1) }).await,
        "the reminder never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 212).await, Ok(1), "the reminder fired twice");
}

/// The last silo of a cluster ends its drain although the directory missed
/// the release of a grain with a reminder.
pub async fn last_silos_drain_although_a_release_was_lost<H: Harness>(binding: H::Binding) {
    let (ref right, running, _late) = lone_silo::<H>(binding.clone(), false, missed_release());
    time(right, 213, "late", adding(DRAINED * 100, None, 1)).await;
    let mut drain = Box::pin(running.drain(DrainConfig::default()));
    release_lost(&binding, right, 213, &mut drain).await;
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
}

/// The last silo drained again, after a turn outlasted its first drain and
/// left it fenced for good, still ends although a reminder is armed.
pub async fn last_silos_left_fenced_drain_while_reminders_are_armed<H: Harness>(
    binding: H::Binding,
) {
    let (ref right, running, _late) =
        lone_silo::<H>(binding.clone(), false, ClusterConfig::default());
    time(right, 214, "late", adding(DRAINED * 100, None, 1)).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT,
    };
    let grain = GrainId::<CounterApi>::new(215);
    assert!(right.post_local(&grain, busy).await.is_ok());
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let drained = running.drain(window).await;
    assert!(drained.cut_short, "the turn did not outlast the drain");
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    assert_eq!(drained, Some(Drained::default()));
}
