//! Reminders of grains on several silos.

use core::time::Duration;

use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::Interfaces as _;
use teatro::Message;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Load;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClusterConfig;
use teatro_silo::Local;
use teatro_silo::Reminders;
use teatro_silo::Slots;
use teatro_silo::SpawnLocal;

use crate::Activations;
use crate::Add;
use crate::Arm;
use crate::Counter;
use crate::CounterApi;
use crate::CounterFront;
use crate::CounterMail;
use crate::CounterReminders;
use crate::Harness;
use crate::Holder;
use crate::Kit;
use crate::KitPeer;
use crate::RIGHT;
use crate::Role;
use crate::advertised;
use crate::ask;
use crate::claim_as;
use crate::cluster;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;

/// Time between deliveries of the suite's periodic reminders.
pub(crate) const REMINDER_PERIOD: Duration = Duration::from_millis(10);

/// Ask the reminder `name` of counter `key`, on the silo of `client`, with
/// `msg`.
pub(crate) async fn time<B, M>(client: &Client<Kit<B>>, key: u32, name: &'static str, msg: M)
where
    B: Binding + SpawnLocal,
    M: Message<Reply = ()>,
    CounterFront: Accepts<M>,
{
    let reminder = GrainId::<CounterFront>::new((GrainId::new(key), ReminderName::new(name)));
    let reply = match client.request_local(&reminder, msg).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    };
    assert_eq!(reply, Ok(()), "the reminder grain did not answer");
}

/// A reminder adding `n` to its counter after `due`, then every `period`.
pub(crate) fn adding(
    due: Duration,
    period: Option<Duration>,
    n: u32,
) -> Start<CounterApi, CounterMail> {
    Start::new(Schedule { due, period }, Counter::mail(Add(n)))
}

/// A reminder set on one silo for a grain another silo holds delivers there.
pub async fn reminders_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(left, 31, "once", adding(REMINDER_PERIOD, None, 3)).await;
    assert!(eventually(&binding, || async { count(right, 31).await == Ok(3) }).await);
    assert_eq!(ask::<_, CounterApi, _>(right, 31, Activations).await, Ok(1));
}

/// A reminder a grain started for a message only it takes follows the grain
/// to the silo that holds it by the time the reminder fires.
pub async fn reminders_follow_their_grain_to_another_silo<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle));
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let armed = ask::<_, CounterApi, _>(left, 32, Arm { due: idle * 25 }).await;
    assert_eq!(armed, Ok(()));
    binding.sleep(idle * 10).await;
    claim_as(right, RIGHT, 32).await;
    binding.sleep(idle * 20).await;
    assert!(eventually(&binding, || async { count(right, 32).await == Ok(2) }).await);
}

/// A periodic reminder set on one silo keeps delivering to its grain on
/// another.
pub async fn periodic_reminders_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(
        left,
        33,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 33).await.is_ok_and(|n| n >= 3)
        })
        .await
    );
}

/// A reminder stopped from any silo, the one that set it or another, delivers
/// to its grain no more, and one stopped before it is due never does.
pub async fn stopped_reminders_stay_silent_across_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(
        left,
        34,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 34).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    time(right, 34, "beat", Stop).await;
    binding.sleep(REMINDER_PERIOD * 10).await;
    let settled = count(right, 34).await;
    binding.sleep(REMINDER_PERIOD * 10).await;
    assert_eq!(
        count(right, 34).await,
        settled,
        "the stopped reminder fired"
    );
    time(left, 35, "once", adding(REMINDER_PERIOD * 5, None, 1)).await;
    time(left, 35, "once", Stop).await;
    binding.sleep(REMINDER_PERIOD * 20).await;
    assert_eq!(count(right, 35).await, Ok(0), "the stopped reminder fired");
}

/// What a reminder started again adds to its counter at each delivery, unlike
/// the reminder it replaces.
pub(crate) const RESTARTED: u32 = 1000;

/// What counter `key`, on the silo of `client`, gains over `periods` periods
/// of [`REMINDER_PERIOD`], once a reminder started again delivered to it and
/// the deliveries already on their way from the one it replaced landed.
pub(crate) async fn gained<B: Binding + SpawnLocal>(
    binding: &B,
    client: &Client<Kit<B>>,
    key: u32,
    periods: u32,
) -> u32 {
    assert!(
        eventually(binding, || async {
            count(client, key).await.is_ok_and(|n| n >= RESTARTED)
        })
        .await,
        "the reminder started again never delivered"
    );
    binding.sleep(REMINDER_PERIOD * 2).await;
    let before = count(client, key).await;
    binding.sleep(REMINDER_PERIOD * periods).await;
    let after = count(client, key).await;
    assert!(
        before.is_ok() && after.is_ok(),
        "the counter did not answer"
    );
    after.unwrap_or(0).saturating_sub(before.unwrap_or(0))
}

/// A periodic reminder started on one silo and started again on the other, as a
/// grain that moved between them does, is one reminder: only the second start
/// delivers from then on, once per period.
pub async fn a_reminder_started_again_after_a_move_fires_once<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let beat = |n| adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), n);
    time(left, 36, "beat", beat(1)).await;
    assert!(
        eventually(&binding, || async {
            count(right, 36).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    time(right, 36, "beat", beat(RESTARTED)).await;
    let periods = 10;
    let gained = gained(&binding, right, 36, periods).await;
    assert_eq!(
        gained % RESTARTED,
        0,
        "the reminder started first still fires"
    );
    assert!(
        gained / RESTARTED <= periods + 1,
        "the reminder fired more than once per period"
    );
}

/// A periodic reminder started on one silo is stopped from the other, as by a
/// grain that moved between them, and delivers no more.
pub async fn a_reminder_stopped_from_another_silo_stops<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(
        left,
        37,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 37).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    time(right, 37, "beat", Stop).await;
    binding.sleep(REMINDER_PERIOD * 10).await;
    let settled = count(right, 37).await;
    binding.sleep(REMINDER_PERIOD * 10).await;
    assert_eq!(
        count(right, 37).await,
        settled,
        "the stopped reminder fired"
    );
}

/// A reminder started again from another silo with another period replaces
/// the first one's schedule wherever it ran: only the new schedule delivers.
pub async fn a_reminder_started_again_replaces_the_schedule<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(
        left,
        38,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 38).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    let slower = REMINDER_PERIOD * 4;
    time(right, 38, "beat", adding(slower, Some(slower), RESTARTED)).await;
    let periods = 16;
    let gained = gained(&binding, right, 38, periods).await;
    assert_eq!(gained % RESTARTED, 0, "the first schedule still delivers");
    assert!(
        gained / RESTARTED <= periods / 4 + 1,
        "the reminder kept the first schedule's period"
    );
}

/// A silo that drains leaves no reminder of its own behind: a reminder it ran,
/// started again from the other silo, delivers only what the new start
/// asked.
pub async fn a_reminder_started_again_after_its_silo_drained_fires_once<H: Harness>(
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
    let beat = |n| adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), n);
    time(right, 39, "beat", beat(1)).await;
    assert!(
        eventually(&binding, || async {
            count(right, 39).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    drain_fully(&running).await;
    time(left, 39, "beat", beat(RESTARTED)).await;
    let periods = 10;
    let gained = gained(&binding, left, 39, periods).await;
    assert_eq!(
        gained % RESTARTED,
        0,
        "the drained silo's reminder still fires"
    );
    assert!(
        gained / RESTARTED <= periods + 1,
        "the reminder fired more than once per period"
    );
}

/// The silo holding the claim of the reminder grain of counter `key`, as
/// the suite's directory tells `client`.
pub(crate) async fn reminders_held<B: Binding>(
    client: &Client<Kit<B>>,
    key: u32,
) -> Option<KitPeer> {
    let holder = Holder {
        interface: Fingerprint::interface::<CounterReminders>(),
        key: counter_key(key),
    };
    directory(client, holder).await.ok().flatten()
}

/// Whether the reminder grains' store of the silo of `client` holds a table
/// for counter `key`.
pub(crate) async fn reminders_stored<B: Binding>(client: &Client<Kit<B>>, key: u32) -> bool {
    let table = GrainId::<StoreApi<Reminders<CounterApi, CounterMail>>>::new(GrainId::new(key));
    let loaded = match client.request_local(&table, Load::new()).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    };
    assert!(loaded.is_ok(), "the reminder grains' store did not answer");
    loaded.is_ok_and(|loaded| loaded.is_some())
}

/// How many grains the clock of the silo of `client` holds an entry for.
pub(crate) async fn clock_slots<B: Binding>(client: &Client<Kit<B>>) -> Result<usize, CallError> {
    let clock = GrainId::<ClockApi<Local>>::new(());
    match client.request_local(&clock, Slots).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    }
}

/// Stop the reminder `name` of counter `key`, whose firing is on its way, so
/// that a drain waits for no host of its reminder grain. Nothing else may be
/// armed on the silo of `client`.
pub(crate) async fn disarm<B>(binding: &B, client: &Client<Kit<B>>, key: u32, name: &'static str)
where
    B: Binding + SpawnLocal,
{
    time(client, key, name, Stop).await;
    let idle = eventually(binding, || async { clock_slots(client).await == Ok(0) });
    assert!(idle.await, "the clock kept an entry");
}

/// Check that nothing is left of the reminder grain of counter `key` on the
/// silo of `client`: no claim, no stored table, and no clock entry.
pub(crate) async fn reminders_gone<B: Binding>(binding: &B, client: &Client<Kit<B>>, key: u32) {
    assert!(
        eventually(binding, || async {
            reminders_held(client, key).await.is_none()
        })
        .await,
        "the reminder grain of counter {key} stayed with nothing armed"
    );
    assert!(
        !reminders_stored(client, key).await,
        "the reminder grain of counter {key} left its table stored"
    );
    assert!(
        eventually(binding, || async { clock_slots(client).await == Ok(0) }).await,
        "the clock kept an entry"
    );
}

/// A counter's reminders, stopped from the silo that started them, leave no
/// reminder grain behind: neither an activation holding a claim nor a
/// stored table.
pub async fn stopped_reminders_leave_no_grain_no_claim_no_stored_value<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(
        left,
        40,
        "beat",
        adding(REMINDER_PERIOD, Some(REMINDER_PERIOD), 1),
    )
    .await;
    assert!(
        eventually(&binding, || async {
            count(right, 40).await.is_ok_and(|n| n >= 1)
        })
        .await
    );
    assert!(
        reminders_held(left, 40).await.is_some(),
        "no reminder grain kept the reminder"
    );
    time(left, 41, "once", adding(REMINDER_PERIOD * 50, None, 1)).await;
    time(left, 40, "beat", Stop).await;
    time(left, 41, "once", Stop).await;
    for key in [40, 41] {
        reminders_gone(&binding, left, key).await;
    }
}

/// A one-shot reminder that fired leaves no reminder grain behind.
pub async fn fired_one_shots_leave_nothing<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    time(left, 42, "once", adding(REMINDER_PERIOD, None, 3)).await;
    assert!(eventually(&binding, || async { count(right, 42).await == Ok(3) }).await);
    reminders_gone(&binding, left, 42).await;
    assert_eq!(count(right, 42).await, Ok(3));
}
