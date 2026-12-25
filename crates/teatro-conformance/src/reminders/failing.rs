//! Reminders that meet a slow directory, a failing turn or a fence.

use core::time::Duration;

use teatro::CallError;
use teatro::GrainId;
use teatro::Interfaces as _;
use teatro::Refusal;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::Start;
use teatro::system::Stop;
use teatro_silo::Binding as _;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;

use crate::Counter;
use crate::CounterApi;
use crate::CounterFront;
use crate::FENCE_MARGIN;
use crate::Fail;
use crate::Hang;
use crate::Harness;
use crate::LEFT;
use crate::MANY;
use crate::NEVER_RECEIVED;
use crate::Outage;
use crate::Plod;
use crate::REFUSED;
use crate::REMINDER_IDLE;
use crate::REMINDER_PERIOD;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::Tight;
use crate::Tuning;
use crate::adding;
use crate::advertised;
use crate::clock_handed_over;
use crate::clock_slots;
use crate::count;
use crate::directory;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;
use crate::reminders_gone;
use crate::reminders_held;
use crate::time;
use crate::tuned_cluster;

/// The one-shot reminders of many grains move at a drain through views of the
/// directory whose mailboxes hold only a few requests: each still fires
/// once.
pub async fn reminders_of_many_grains_move_through_a_narrow_directory<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        directory: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = RESPONSE_TIMEOUT * 2;
    let keys = 400..400 + MANY;
    for key in keys.clone() {
        time(right, key, "once", adding(due, None, 1)).await;
    }
    let armed = binding.now();
    drain_fully(&running).await;
    clock_handed_over(right).await;
    assert_eq!(
        clock_slots(left).await,
        Ok(usize::try_from(MANY).unwrap_or(usize::MAX)),
        "the drain returned before every reminder grain was woken on the next silo"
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

/// A stop from another silo reaches its reminder grain as a call, which
/// the reminder grain takes at once while the grain of the reminder is busy:
/// no turn of the reminder grain waits for that grain, so a busy grain
/// fills no reminder grain's mailbox. The reminder fires no more once the
/// firing still on its way arrived.
pub async fn stops_from_another_silo_win_while_the_reminder_s_grain_is_busy<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        reminders: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time(
        left,
        241,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(left, 241).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    assert_eq!(reminders_held(left, 241).await, Some(LEFT));
    let plodding = RESPONSE_TIMEOUT / 2;
    let counter = GrainId::<CounterApi>::new(241);
    assert!(
        left.post_local(&counter, Plod { duration: plodding })
            .await
            .is_ok()
    );
    binding.sleep(REMINDER_PERIOD * 6).await;
    let reminder = GrainId::<CounterFront>::new((GrainId::new(241), ReminderName::new("beat")));
    let asked = binding.now();
    let stopped = match right.request_local(&reminder, Stop).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    };
    assert_eq!(stopped, Ok(()), "the reminder grain did not take the stop");
    assert!(
        binding.now() < asked + plodding / 2,
        "the stop waited for the busy grain of the reminder"
    );
    binding.sleep(plodding).await;
    binding.sleep(REMINDER_PERIOD * 5).await;
    let settled = count(left, 241).await;
    binding.sleep(REMINDER_PERIOD * 10).await;
    assert_eq!(
        count(left, 241).await,
        settled,
        "the stopped reminder fired"
    );
}

/// A stop is taken at once while the firings of its reminder grain wait
/// for the grain of the reminders on another silo: one for room in that
/// grain's mailbox, the other for a place among the requests on their way
/// to that silo. The stopped reminder fires at most once more, and the other
/// one once.
pub async fn stops_win_while_the_reminder_s_grain_is_busy_elsewhere<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let plodding = RESPONSE_TIMEOUT / 2;
    let counter = GrainId::<CounterApi>::new(246);
    for duration in [plodding, Duration::ZERO] {
        assert!(right.post_local(&counter, Plod { duration }).await.is_ok());
    }
    time(left, 246, "kept", adding(REMINDER_PERIOD, None, 1)).await;
    assert_eq!(reminders_held(left, 246).await, Some(LEFT));
    time(left, 246, "stopped", adding(REMINDER_PERIOD, None, 1000)).await;
    binding.sleep(REMINDER_PERIOD * 3).await;
    let asked = binding.now();
    time(left, 246, "stopped", Stop).await;
    assert!(
        binding.now() < asked + plodding / 2,
        "the stop waited for the busy grain of the reminders"
    );
    binding.sleep(plodding).await;
    let counts = || async { count(right, 246).await.unwrap_or(0) };
    assert!(
        eventually(&binding, || async { counts().await % 1000 >= 3 }).await,
        "the firing on its way was lost: {}",
        counts().await
    );
    binding.sleep(REMINDER_PERIOD * 20).await;
    let total = counts().await;
    assert!(
        [3, 1003].contains(&total),
        "a reminder fired twice: {total}"
    );
}

/// A one-shot reminder whose firing its grain had no room for as often as the
/// silo's firing attempts allow is given up: the reminder is gone, its firing
/// never arrives, and the silo's undelivered hooks hear of it as a one-way
/// message its grain refused.
pub async fn one_shots_given_up_are_reported<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        firing_attempts: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let (left, _right, _running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let left = &Client::new(&left);
    let refused = count(left, REFUSED).await.unwrap_or(0);
    let counter = GrainId::<CounterApi>::new(243);
    let plodding = RESPONSE_TIMEOUT * 3;
    for duration in [plodding, Duration::ZERO] {
        assert!(left.post_local(&counter, Plod { duration }).await.is_ok());
    }
    time(left, 243, "once", adding(REMINDER_PERIOD, None, 1000)).await;
    binding.sleep(plodding + REMINDER_PERIOD * 5).await;
    assert!(
        eventually(&binding, || async {
            count(left, REFUSED).await == Ok(refused + 1)
        })
        .await,
        "the given-up firing was not reported: {:?}",
        count(left, REFUSED).await
    );
    reminders_gone(&binding, left, 243).await;
    binding.sleep(REMINDER_PERIOD * 10).await;
    assert_eq!(
        count(left, 243).await,
        Ok(2),
        "the given-up firing arrived, or a plod was lost"
    );
}

/// Arm on [`LEFT`] a one-shot reminder of counter `key`, which lives there or
/// `elsewhere`, on [`RIGHT`], delivering [`Fail`], whose turn always fails,
/// with two attempts, and check that the reminder grain gives it up and reports
/// it as lost, so that each attempt was a turn that failed rather than a
/// message taken into the counter's mailbox.
pub(crate) async fn failing_firing_is_given_up<H: Harness>(
    binding: H::Binding,
    elsewhere: bool,
    key: u32,
) {
    let tuning = Tuning {
        firing_attempts: Capacity::from_const(2),
        ..Tuning::LOOSE
    };
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let counter = if elsewhere { right } else { left };
    assert_eq!(count(counter, key).await, Ok(0));
    let lost = count(left, NEVER_RECEIVED).await.unwrap_or(0);
    let failing = Start::new(Schedule::once(REMINDER_PERIOD), Counter::mail(Fail));
    time(left, key, "once", failing).await;
    assert_eq!(reminders_held(left, key).await, Some(LEFT));
    assert!(
        eventually(&binding, || async {
            count(left, NEVER_RECEIVED).await == Ok(lost + 1)
        })
        .await,
        "the firing whose turn failed was not delivered again and given up: {:?}",
        count(left, NEVER_RECEIVED).await
    );
    reminders_gone(&binding, left, key).await;
}

/// A firing whose grain on the same silo takes it but fails its turn is
/// delivered again: a firing is acknowledged by the turn that handles it.
pub async fn firings_whose_turn_fails_are_delivered_again<H: Harness>(binding: H::Binding) {
    failing_firing_is_given_up::<H>(binding, false, 244).await;
}

/// A firing whose grain on another silo takes it but fails its turn is
/// delivered again, as on the grain's own silo.
pub async fn firings_whose_turn_fails_elsewhere_are_delivered_again<H: Harness>(
    binding: H::Binding,
) {
    failing_firing_is_given_up::<H>(binding, true, 245).await;
}

/// A reminder grain whose silo drains is woken on a silo whose clock wakes
/// as many grains as it may: its reminder fires still, once, as the drained
/// silo's clock, which the reminder grain does not answer while no clock
/// keeps its deadline, tells it again that it is due.
pub async fn reminders_moved_onto_a_full_clock_still_fire<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        clock: Capacity::from_const(1),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time(left, 206, "once", adding(REMINDER_PERIOD * 200, None, 1)).await;
    let due = REMINDER_PERIOD * 30;
    time(right, 207, "once", adding(due, None, 1)).await;
    drain_fully(&running).await;
    clock_handed_over(right).await;
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 207).await == Ok(1) }).await,
        "the reminder moved onto a full clock never fired"
    );
    binding.sleep(due).await;
    assert_eq!(count(left, 207).await, Ok(1), "the reminder fired twice");
}

/// The lease settings of the fence scenarios for reminders: a short lease, so
/// that a silo cut off from the directory is fenced within the scenario.
pub(crate) fn short_lease() -> ClusterConfig {
    ClusterConfig::builder()
        .lease(Duration::from_millis(100))
        .renew_every(Duration::from_millis(40))
        .fence_margin(Duration::from_millis(10))
        .fenced_retry(FENCE_MARGIN)
        .build()
}

/// A one-shot reminder due while the silo holding its reminder grain is
/// fenced fires once that silo serves again: its clock's `Due` waits out
/// the fence and reaches the grain where it lives next.
pub async fn reminders_due_while_their_silo_is_fenced_fire_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, short_lease());
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = REMINDER_PERIOD * 5;
    time(right, 208, "once", adding(due, None, 1)).await;
    running.fencer().fence();
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 208).await == Ok(1) }).await,
        "the reminder due during the fence never fired"
    );
    binding.sleep(due * 4).await;
    assert_eq!(count(right, 208).await, Ok(1), "the reminder fired twice");
}

/// A periodic reminder whose reminder grain's silo is fenced keeps firing
/// once that silo serves again.
pub async fn periodic_reminders_keep_firing_across_a_fence<H: Harness>(binding: H::Binding) {
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, short_lease());
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time(
        right,
        209,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 209).await.is_ok_and(|n| n >= 2)
        })
        .await
    );
    running.fencer().fence();
    binding.sleep(REMINDER_PERIOD * 5).await;
    let before = count(left, 209).await.unwrap_or(0);
    assert!(
        eventually(&binding, || async {
            count(left, 209).await.is_ok_and(|n| n >= before + 5)
        })
        .await,
        "the reminder stopped firing after the fence"
    );
}

/// A one-shot reminder due while the silo holding its retired reminder grain
/// cannot renew its lease, and stays fenced, past the response timeout
/// fires once all the same: the clock's `Due`, given up while it waited,
/// is sent again, and reaches the grain where it lives next.
pub async fn reminders_due_while_their_silo_stays_fenced_past_the_response_timeout_fire_once<
    H: Harness,
>(
    binding: H::Binding,
) {
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, short_lease());
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let due = REMINDER_IDLE * 3;
    time(right, 211, "once", adding(due, None, 1)).await;
    binding.sleep(REMINDER_IDLE * 2).await;
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert!(
        eventually(&binding, || async { count(left, 211).await == Ok(1) }).await,
        "the reminder whose Due was given up during the fence never fired: {:?}",
        count(left, 211).await
    );
    binding.sleep(due * 4).await;
    assert_eq!(count(right, 211).await, Ok(1), "the reminder fired twice");
}

/// A reminder whose reminder grain's silo is cut off from the directory for
/// good, as a silo that crashed is, fires on another silo that already runs,
/// once that silo's claims lapsed: its looks before then find the reminder, and
/// lose nothing by not reaching it. The cut-off silo's clock cannot reach it.
pub async fn reminders_of_a_silo_cut_off_for_good_fire_elsewhere<H: Harness>(binding: H::Binding) {
    let config = short_lease();
    let due = config.lease * 4;
    let tuning = Tuning {
        scan: Some(config.lease / 2),
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(right, 210, "once", adding(due, None, 1)).await;
    assert_eq!(reminders_held(right, 210).await, Some(RIGHT));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(due).await;
    assert!(
        eventually(&binding, || async { count(left, 210).await == Ok(1) }).await,
        "the reminder of the cut-off silo never fired: {:?}",
        count(left, 210).await
    );
}
