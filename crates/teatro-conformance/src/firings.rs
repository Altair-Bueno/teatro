//! Scenarios for the firings of reminders in a cluster: what a reminder grain
//! learns of one its grain takes on another silo, and which silos hold
//! reminder grains.

use core::time::Duration;

use teatro::CallError;
use teatro::GrainId;
use teatro::Interfaces as _;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Hosting;
use teatro::system::Kind;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::Start;
use teatro::system::Stop;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::SpawnLocal;

use super::Add;
use super::Advertises;
use super::BUS;
use super::Busy;
use super::Chime;
use super::Counter;
use super::CounterApi;
use super::CounterFront;
use super::CounterMail;
use super::CounterReminders;
use super::DRAINED;
use super::GaugeApi;
use super::Get;
use super::HELD;
use super::Harness;
use super::Kit;
use super::LEFT;
use super::Mishap;
use super::NEVER_RECEIVED;
use super::Plod;
use super::REFUSED;
use super::REMINDER_PERIOD;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Role;
use super::SaveGate;
use super::Steer;
use super::Swell;
use super::Tuning;
use super::adding;
use super::advertised;
use super::ask;
use super::clock_handed_over;
use super::cluster;
use super::count;
use super::directory;
use super::drain_fully;
use super::ended_within;
use super::eventually;
use super::hosted;
use super::reminders_held;
use super::reminders_stored;
use super::steered_cluster;
use super::time;
use super::tuned_cluster;

/// How long after a firing that did not count the suite's reminder grains
/// deliver it again.
const RETRY: Duration = Duration::from_millis(50);

/// Every silo hosts counters.
const HOSTS: (Role, Role) = (Role::Host, Role::Host);

/// A one-shot delivering `mail` after one period.
fn once(mail: CounterMail) -> Start<CounterApi, CounterMail> {
    Start::new(Schedule::once(REMINDER_PERIOD), mail)
}

/// Start `start` on [`LEFT`] for counter `key`, which lives on [`RIGHT`]
/// already, so that its reminder grain and the counter are on different silos.
async fn time_apart<B: Binding + SpawnLocal>(
    (left, right): (&Client<Kit<B>>, &Client<Kit<B>>),
    key: u32,
    start: Start<CounterApi, CounterMail>,
) {
    assert_eq!(count(right, key).await, Ok(0));
    time(left, key, "once", start).await;
    assert_eq!(
        reminders_held(left, key).await,
        Some(LEFT),
        "the reminder grain is not apart from its grain"
    );
}

/// Check that the reminder of counter `key` ends: the store holds no table of
/// its reminder grain any more. The outcome of a firing may end it on
/// another silo than the one it was sent from, whose clock then still tells
/// the grain once that it is due, with nothing to fire.
async fn ends<B: Binding>(binding: &B, client: &Client<Kit<B>>, key: u32) {
    let ended = eventually(binding, || async { !reminders_stored(client, key).await });
    assert!(ended.await, "the reminder of counter {key} goes on");
}

/// A one-shot whose turn on another silo replies with more than a frame
/// holds counts as handled, and fires once: a firing asks whether it was
/// handled, not for the reply.
pub async fn one_shots_whose_reply_exceeds_the_frame_limit_fire_once<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    time_apart((left, right), 260, once(Counter::mail(Swell { n: 1 }))).await;
    assert!(eventually(&binding, || async { count(right, 260).await == Ok(1) }).await);
    ends(&binding, left, 260).await;
    binding.sleep(RETRY * 4).await;
    assert_eq!(count(right, 260).await, Ok(1), "the firing was repeated");
}

/// A firing whose turn on another silo takes longer than the response
/// timeout, but ends within the reminder grain's `ack_wait`, runs once.
pub async fn firings_whose_turn_outlasts_the_response_timeout_run_once<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let duration = RESPONSE_TIMEOUT * 2;
    let plod = once(Counter::mail(Plod { duration }));
    time_apart((left, right), 261, plod).await;
    binding.sleep(REMINDER_PERIOD + duration).await;
    assert!(eventually(&binding, || async { count(right, 261).await == Ok(1) }).await);
    ends(&binding, left, 261).await;
    binding.sleep(duration + RETRY * 2).await;
    assert_eq!(count(right, 261).await, Ok(1), "the firing was repeated");
}

/// What a firing carries to another silo is what is left of its message's time
/// to live: the grain there, kept in a turn until that passed, does not handle
/// it, and the reminder is given up, which is told once, as nothing of it ran.
pub async fn firings_that_expire_on_another_silo_are_not_handled<H: Harness>(binding: H::Binding) {
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let saves = SaveGate {
        entered,
        release: released,
    };
    // The held save must outlast the time to live.
    let tuning = Tuning {
        response_timeout: RESPONSE_TIMEOUT * 20,
        ack_wait: Duration::from_secs(90),
        ..Tuning::LOOSE
    };
    let ((ref left, ref right), _plan, mut firings) =
        steered::<H>(binding.clone(), tuning, Some(saves));
    assert_eq!(count(right, HELD).await, Ok(0));
    let counter = GrainId::<CounterApi>::new(HELD);
    assert!(right.post_local(&counter, Add(1)).await.is_ok());
    let saving = <H::Binding as Binding>::Channels::recv(&mut entering).await;
    assert_eq!(saving, Some(HELD), "the turn never saved");

    // Long enough for a slow machine to send the firing.
    let ttl = RESPONSE_TIMEOUT * 4;
    let start = adding(REMINDER_PERIOD, None, 1).with_ttl(Some(ttl));
    time(left, HELD, "once", start).await;
    let expired = binding.now() + REMINDER_PERIOD * 2 + ttl;
    assert_eq!(reminders_held(left, HELD).await, Some(LEFT));
    let seen = <H::Binding as Binding>::Channels::recv(&mut firings).await;
    assert_eq!(seen, Some(Kind::Send), "the firing never reached the silo");
    binding.sleep(expired.saturating_sub(binding.now())).await;
    drop(release);

    ends(&binding, left, HELD).await;
    assert!(eventually(&binding, || async { count(left, REFUSED).await == Ok(1) }).await);
    assert_eq!(count(right, HELD).await, Ok(1), "handled after it expired");
    binding.sleep(RETRY * 4).await;
    let given_up = (
        count(left, REFUSED).await,
        count(left, NEVER_RECEIVED).await,
    );
    assert_eq!(given_up, (Ok(1), Ok(0)), "told more than once");
}

/// A reminder started from another silo than the one that holds its reminder
/// grain keeps the time to live of its message: one worth nothing once it is
/// due is given up there, which is told once, and never delivered.
pub async fn reminders_started_from_another_silo_expire<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let start = adding(REMINDER_PERIOD, None, 1).with_ttl(Some(Duration::ZERO));
    time(left, 269, "once", start).await;
    assert!(eventually(&binding, || async { count(right, REFUSED).await == Ok(1) }).await);
    ends(&binding, right, 269).await;
    assert_eq!(count(right, 269).await, Ok(0), "handled after it expired");
}

/// The silos of [`steered`], where the test plans what happens to the
/// firings [`RIGHT`] reads, and where it hears of each.
type Steered<B> = (
    (Client<Kit<B>>, Client<Kit<B>>),
    <<B as Binding>::Channels as Channels>::Sender<Mishap>,
    <<B as Binding>::Channels as Channels>::Receiver<Kind>,
);

/// Two silos hosting counters, set up by `tuning`, whose saves wait at `saves`,
/// when given.
fn steered<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    saves: Option<SaveGate<H::Binding>>,
) -> Steered<H::Binding> {
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, firings) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        interface: Fingerprint::interface::<CounterApi>(),
        unfollowed: false,
        plans,
        seen,
    };
    let (left, right, _running) = steered_cluster::<H>(
        binding,
        HOSTS,
        None,
        ClusterConfig::default(),
        tuning,
        (saves, (None, None), Some(steer), None, None),
    );
    ((Client::new(&left), Client::new(&right)), plan, firings)
}

/// A firing whose link never told whether it arrived may still be running,
/// so it is not delivered again after the retry wait of one that failed, and
/// the turn that handled it ends the reminder.
pub async fn firings_that_may_still_run_are_not_repeated_before_the_ack_wait<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        ack_wait: Duration::from_secs(90),
        ..Tuning::LOOSE
    };
    let (clients, plan, mut firings) = steered::<H>(binding.clone(), tuning, None);
    assert!(<H::Binding as Binding>::Channels::try_send(&plan, Mishap::Mute).is_ok());
    let duration = RETRY * 4;
    time_apart(
        (&clients.0, &clients.1),
        262,
        once(Counter::mail(Plod { duration })),
    )
    .await;
    let seen = <H::Binding as Binding>::Channels::recv(&mut firings).await;
    assert_eq!(seen, Some(Kind::Send));
    binding.sleep(duration).await;
    ends(&binding, &clients.0, 262).await;
    binding.sleep(duration).await;
    assert_eq!(count(&clients.1, 262).await, Ok(1), "the firing ran twice");
}

/// A firing nobody can tell the fate of is delivered again once the reminder
/// grain waited `ack_wait` for it, and no sooner.
pub async fn firings_nobody_hears_of_are_repeated_after_the_ack_wait<H: Harness>(
    binding: H::Binding,
) {
    let ack_wait = RETRY * 5;
    let tuning = Tuning {
        ack_wait,
        ..Tuning::LOOSE
    };
    let (clients, plan, mut firings) = steered::<H>(binding.clone(), tuning, None);
    assert!(<H::Binding as Binding>::Channels::try_send(&plan, Mishap::Lose).is_ok());
    let sent = binding.now() + REMINDER_PERIOD;
    time_apart(
        (&clients.0, &clients.1),
        263,
        adding(REMINDER_PERIOD, None, 1),
    )
    .await;
    for _ in 0..2 {
        let seen = <H::Binding as Binding>::Channels::recv(&mut firings).await;
        assert_eq!(seen, Some(Kind::Send));
    }
    assert!(
        binding.now() >= sent + ack_wait,
        "the firing was repeated while it might still run"
    );
    ends(&binding, &clients.0, 263).await;
    assert_eq!(count(&clients.1, 263).await, Ok(1));
}

/// A silo that cannot decode what a reminder delivers, as one of an older
/// version, keeps the reminder without using up any of its attempts, until its
/// reminder grain lives on a silo that can: it then fires once.
pub async fn messages_a_silo_cannot_decode_wait_for_one_that_can<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        firing_attempts: Capacity::ONE,
        older: Some(RIGHT),
        ..Tuning::LOOSE
    };
    let config = ClusterConfig::default();
    let (left, right, running) =
        tuned_cluster::<H>(binding.clone(), HOSTS, None, config, tuning, None, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(count(left, 264).await, Ok(0));
    time(right, 264, "once", once(Counter::mail(Chime { n: 1 }))).await;
    assert_eq!(reminders_held(left, 264).await, Some(RIGHT));
    binding.sleep(REMINDER_PERIOD + RETRY * 5).await;
    assert_eq!(count(left, 264).await, Ok(0), "RIGHT decoded the message");
    assert_eq!(reminders_held(left, 264).await, Some(RIGHT));
    drain_fully(&running).await;
    assert!(
        eventually(&binding, || async { count(left, 264).await == Ok(1) }).await,
        "the reminder did not fire on the silo that knows its message"
    );
    ends(&binding, left, 264).await;
    let given_up = (
        count(left, REFUSED).await,
        count(left, NEVER_RECEIVED).await,
    );
    assert_eq!(given_up, (Ok(0), Ok(0)), "the reminder was given up");
}

/// Have [`RIGHT`] take the reminder grain of counter `key` once [`LEFT`]
/// retired it.
async fn moved_to_right<B: Binding + SpawnLocal>(
    binding: &B,
    (left, right): (&Client<Kit<B>>, &Client<Kit<B>>),
    key: u32,
) {
    let released = eventually(binding, || async {
        reminders_held(left, key).await.is_none()
    });
    assert!(released.await, "the reminder grain did not idle out");
    time(right, key, "other", Stop).await;
    assert_eq!(reminders_held(left, key).await, Some(RIGHT));
}

/// A reminder given up on a silo that cannot decode what it delivers is still
/// reported, and as lost rather than refused, as one of its firings may have
/// run.
pub async fn reminders_given_up_are_reported_by_silos_that_cannot_decode_them<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        firing_attempts: Capacity::ONE,
        ack_wait: RESPONSE_TIMEOUT,
        older: Some(RIGHT),
        ..Tuning::LOOSE
    };
    let config = ClusterConfig::default();
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), HOSTS, None, config, tuning, None, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(count(left, 265).await, Ok(0));
    let duration = RESPONSE_TIMEOUT * 3;
    let counter = GrainId::<CounterApi>::new(265);
    assert!(left.post_local(&counter, Busy { duration }).await.is_ok());
    time(left, 265, "once", once(Counter::mail(Chime { n: 1 }))).await;
    moved_to_right(&binding, (left, right), 265).await;
    // Kept there until it gave the reminder up, as either silo's clock may wake
    // it.
    let given_up = async || {
        time(right, 265, "other", Stop).await;
        count(left, NEVER_RECEIVED).await == Ok(1)
    };
    let until = binding.now() + RESPONSE_TIMEOUT * 2;
    while binding.now() < until && !given_up().await {
        binding.sleep(REMINDER_PERIOD).await;
    }
    assert!(
        given_up().await,
        "the reminder given up was not reported as lost: {:?}",
        count(left, NEVER_RECEIVED).await
    );
    ends(&binding, left, 265).await;
}

/// A silo that only reaches a grain hands the starts and stops of its reminders
/// on to one that may host it, never holds its reminder grain, and does not
/// advertise that it could.
pub async fn silos_that_only_reach_a_grain_never_hold_its_reminders<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(left, 266, "once", adding(REMINDER_PERIOD, None, 1)).await;
    time(left, 266, "stopped", adding(RETRY * 2, None, 1000)).await;
    assert_eq!(reminders_held(left, 266).await, Some(RIGHT));
    time(left, 266, "stopped", Stop).await;
    assert!(eventually(&binding, || async { count(right, 266).await == Ok(1) }).await);
    binding.sleep(RETRY * 2).await;
    assert_eq!(count(right, 266).await, Ok(1), "the stopped reminder fired");
    let reminders = Fingerprint::interface::<CounterReminders>();
    for (silo, advertised) in [(LEFT, None), (RIGHT, Some(Hosting::Open))] {
        assert_eq!(
            directory(left, Advertises(silo, reminders)).await,
            Ok(advertised)
        );
    }
}

/// When the last silo that may host a grain drains, no silo takes its
/// reminder grain, although others reach the grain: the drain still ends,
/// and tells of the reminders that end with the silo.
pub async fn drains_end_when_only_silos_that_reach_a_grain_are_left<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        per_silo_stores: true,
        ..Tuning::LOOSE
    };
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(left, 267, "once", adding(DRAINED * 100, None, 1)).await;
    let drain = running.drain(DrainConfig::default());
    let drained = ended_within(&binding, DRAINED, drain).await;
    let expected = Drained {
        unwoken: 1,
        ..Drained::default()
    };
    assert_eq!(drained, Some(expected));
    clock_handed_over(right).await;
}

/// A start for a grain no silo hosts is answered with an error, rather than
/// kept as a reminder that can never fire.
pub async fn starts_for_grains_no_silo_hosts_are_refused<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding, Role::Remote, Role::Remote, None);
    let left = &Client::new(&left);
    let reminder = GrainId::<CounterFront>::new((GrainId::new(268), ReminderName::new("once")));
    let started = match left
        .request_local(&reminder, adding(REMINDER_PERIOD, None, 1))
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    };
    assert_eq!(started, Err(CallError::NoReply), "the reminder was kept");
}

/// A grain placed as those of another interface lives only on silos where the
/// one with its key may live, by the placement of that interface too: here
/// next to a bus that each silo pins for one key.
pub async fn grains_placed_as_others_live_only_where_those_may<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let left = &Client::new(&left);
    let gauges = Fingerprint::interface::<GaugeApi>();
    assert!(eventually(&binding, || hosted(left, gauges, BUS)).await);
    assert!(!hosted(left, gauges, BUS + 1).await, "advertised any key");
    assert_eq!(ask::<_, GaugeApi, _>(left, BUS, Get).await, Ok(1));
    assert_eq!(
        ask::<_, GaugeApi, _>(left, BUS + 1, Get).await,
        Err(CallError::Refused(Refusal::Other))
    );
}
