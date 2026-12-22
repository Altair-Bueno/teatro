use core::time::Duration;
use std::time::Instant;

use async_nats::jetstream;
use async_nats::jetstream::consumer::PullConsumer;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::runtime::Fingerprint;
use teatro::system::Schedule;
use teatro_nats::ReminderConfig;
use teatro_silo::Capacity;

use crate::server::Server;
use crate::server::nats;
use crate::silo::Plan;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::eventually;
use crate::silo::start;
use crate::tally::Arm;
use crate::tally::ArmChime;
use crate::tally::ArmLapse;
use crate::tally::ArmNap;
use crate::tally::ArmUnknown;
use crate::tally::Bump;
use crate::tally::Disarm;
use crate::tally::Nap;
use crate::tally::Read;
use crate::tally::TallyApi;

const KEY: u32 = 300;

/// Settings that notice failures soon.
fn hasty() -> ReminderConfig {
    ReminderConfig::builder()
        .ack_wait(Duration::from_secs(1))
        .retry_every(Duration::from_millis(100))
        .build()
}

async fn alone(server: &Server) -> Started {
    start(
        server,
        Plan {
            hosts: true,
            reminders: hasty(),
            ..Plan::default()
        },
    )
    .await
}

async fn arm(silo: &Started, schedule: Schedule, by: u32, failures: u32) {
    let bump = Bump { by, failures };
    assert_eq!(
        ask(silo.client, KEY, Arm { schedule, bump }).await,
        Ok(true),
        "the reminder was refused"
    );
}

async fn arm_chime(silo: &Started, schedule: Schedule, by: u32, failures: u32) {
    let arm = ArmChime {
        schedule,
        by,
        failures,
    };
    assert_eq!(
        ask(silo.client, KEY, arm).await,
        Ok(true),
        "the reminder was refused"
    );
}

async fn count(silo: &Started) -> u32 {
    ask(silo.client, KEY, Read {}).await.unwrap().0
}

async fn counts(silo: &Started, wanted: u32) -> bool {
    eventually(|| async { count(silo).await == wanted }).await
}

async fn stream(server: &Server) -> jetstream::stream::Stream {
    jetstream::new(server.connect().await)
        .get_stream("teatro-reminders")
        .await
        .unwrap()
}

/// How many messages the stream of reminders holds: schedules, and firings
/// not settled yet.
pub(crate) async fn stored(server: &Server) -> u64 {
    stream(server)
        .await
        .get_info()
        .await
        .unwrap()
        .state
        .messages
}

const fn millis(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_shots_fire_once(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    let armed = Instant::now();
    arm(&silo, Schedule::Once(millis(700)), 1, 0).await;
    assert!(counts(&silo, 1).await);
    assert!(armed.elapsed() >= millis(700), "{:?}", armed.elapsed());
    tokio::time::sleep(millis(1_500)).await;
    assert_eq!(count(&silo).await, 1);
    assert_eq!(stored(&server).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_reminders_fire_until_forgotten(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    arm(&silo, Schedule::Every(Duration::from_secs(1)), 1, 0).await;
    assert!(counts(&silo, 3).await);
    assert_eq!(ask(silo.client, KEY, Disarm {}).await, Ok(true));
    assert!(eventually(|| async { stored(&server).await == 0 }).await);
    let forgotten = count(&silo).await;
    tokio::time::sleep(millis(2_500)).await;
    assert_eq!(count(&silo).await, forgotten);
    assert_eq!(stored(&server).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registering_again_replaces_the_reminder(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    arm(&silo, Schedule::Once(Duration::ZERO), 100, 0).await;
    assert!(eventually(|| async { stored(&server).await == 1 }).await);
    tokio::time::sleep(millis(300)).await;
    arm(&silo, Schedule::Once(millis(300)), 1, 0).await;
    let _reminding = silo.remind();
    assert!(counts(&silo, 1).await, "{}", count(&silo).await);
    assert_eq!(stored(&server).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_schedules_cannot_express_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let silo = alone(&server).await;
    for schedule in [
        Schedule::Every(millis(1_500)),
        Schedule::Every(Duration::ZERO),
        Schedule::Once(Duration::MAX),
    ] {
        let bump = Bump { by: 1, failures: 0 };
        assert_eq!(
            ask(silo.client, KEY, Arm { schedule, bump }).await,
            Ok(false)
        );
    }
    assert_eq!(ask(silo.client, KEY, ArmUnknown {}).await, Ok(false));
    assert_eq!(stored(&server).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_are_delivered_again_until_the_grain_answers(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    arm(&silo, Schedule::Once(Duration::ZERO), 1, 3).await;
    assert!(counts(&silo, 1).await);
    assert_eq!(ask(silo.client, KEY, Read {}).await, Ok((1, 3)));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_are_given_up_after_the_last_attempt(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = start(
        &server,
        Plan {
            hosts: true,
            reminders: ReminderConfig::builder()
                .retry_every(millis(50))
                .delivery_attempts(Capacity::from_const(2))
                .build(),
            ..Plan::default()
        },
    )
    .await;
    let _reminding = silo.remind();
    arm(&silo, Schedule::Once(Duration::ZERO), 1, u32::MAX).await;
    let failed = || async { ask(silo.client, KEY, Read {}).await == Ok((0, 2)) };
    assert!(eventually(failed).await);
    assert!(eventually(|| async { stored(&server).await == 0 }).await);
    tokio::time::sleep(millis(300)).await;
    assert!(failed().await, "delivered after it was given up");
}

/// Another silo, and the grain reactivated there, take over what a silo
/// that went away had registered.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_outlive_the_silo_that_registered_them(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut survivor = alone(&server).await;
    let registrar = start(
        &server,
        Plan {
            hosts: true,
            shared: Some(survivor.silo),
            reminders: hasty(),
            ..Plan::default()
        },
    )
    .await;
    arm(&registrar, Schedule::Once(Duration::from_secs(1)), 1, 0).await;
    let gone = registrar.me.clone();
    registrar.vanish().await;
    crate::silo::forget(survivor.client, gone, KEY).await;
    let _reminding = survivor.remind();
    assert!(counts(&survivor, 1).await);
}

/// The test takes the firing as a silo would, and never settles it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn firings_held_by_a_silo_that_died_go_to_another(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    arm(&silo, Schedule::Once(Duration::ZERO), 1, 0).await;
    let consumer: PullConsumer = stream(&server)
        .await
        .get_consumer(&format!(
            "{:016x}",
            Fingerprint::interface::<TallyApi>().get()
        ))
        .await
        .unwrap();
    let held = consumer.messages().await.unwrap().next().await;
    assert!(held.unwrap().is_ok());
    let _reminding = silo.remind();
    tokio::time::sleep(millis(300)).await;
    assert_eq!(
        count(&silo).await,
        0,
        "delivered while another silo held it"
    );
    assert!(counts(&silo, 1).await);
}

/// The turn takes longer than a silo may keep a firing without a word.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_turns_are_not_delivered_again(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    let nap = Nap { millis: 2_500 };
    assert_eq!(ask(silo.client, KEY, ArmNap { nap }).await, Ok(true));
    assert!(eventually(|| async { stored(&server).await == 0 }).await);
    assert!(counts(&silo, 1).await);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(count(&silo).await, 1);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn firings_nobody_delivers_collapse_into_one(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let silo = alone(&server).await;
    arm(&silo, Schedule::Every(Duration::from_secs(1)), 1, 0).await;
    assert!(eventually(|| async { stored(&server).await == 2 }).await);
    tokio::time::sleep(millis(2_500)).await;
    assert_eq!(stored(&server).await, 2, "the schedule and one firing");
}

/// The reminder falls due while NATS is down. A crash that came later than
/// that, as on a loaded machine, tested nothing: the test tries again with
/// another tally.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_shots_survive_nats_crashing(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else {
        return;
    };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    let due = Duration::from_secs(1);
    let mut key = KEY;
    loop {
        let armed = Instant::now();
        let arm = || Arm {
            schedule: Schedule::Once(due),
            bump: Bump { by: 1, failures: 0 },
        };
        assert!(eventually(|| async { ask(silo.client, key, arm()).await == Ok(true) }).await);
        server.crash().await;
        if armed.elapsed() < due {
            break;
        }
        assert!(
            key < KEY + 10,
            "NATS never crashed before the reminder fell due"
        );
        server.restart().await;
        key += 1;
    }
    tokio::time::sleep(millis(1_500)).await;
    assert_eq!(
        ask(silo.client, key, Read {}).await.map(|(count, _)| count),
        Ok(0)
    );
    server.restart().await;
    assert!(
        eventually(|| async { ask(silo.client, key, Read {}).await == Ok((1, 0)) }).await,
        "the overdue reminder never came"
    );
}

/// What a missed period turns into: one late delivery, and then the pace
/// again. NATS must have stopped cleanly: a lone server that crashed may
/// skip the missed period instead.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_reminders_catch_up_once_after_nats_was_down(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else {
        return;
    };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    arm(&silo, Schedule::Every(Duration::from_secs(4)), 1, 0).await;
    server.stop().await;
    tokio::time::sleep(Duration::from_secs(9)).await;
    server.restart().await;
    let back = Instant::now();
    assert!(counts(&silo, 1).await);
    assert!(
        back.elapsed() < Duration::from_secs(3),
        "{:?}",
        back.elapsed()
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(count(&silo).await, 1, "missed periods did not collapse");
    assert!(counts(&silo, 2).await, "the reminder lost its pace");
}

/// A grain reminds itself of a message of an interface only it implements:
/// the silo decodes it into the grain's mailbox when it fires, and delivers
/// it again until the grain answers.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_deliver_messages_only_their_grain_takes(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = alone(&server).await;
    let _reminding = silo.remind();
    arm_chime(&silo, Schedule::Once(Duration::ZERO), 3, 1).await;
    assert!(counts(&silo, 3).await);
    assert_eq!(ask(silo.client, KEY, Read {}).await, Ok((3, 1)));
}

/// The silo that delivers the firing does not hold the grain: it sends the
/// stored message on as it is, and the silo that holds the grain decodes it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_of_messages_only_their_grain_takes_reach_it_on_another_silo(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let holder = alone(&server).await;
    let mut courier = start(
        &server,
        Plan {
            shared: Some(holder.silo),
            reminders: hasty(),
            ..Plan::default()
        },
    )
    .await;
    arm_chime(&holder, Schedule::Once(Duration::ZERO), 2, 1).await;
    let _reminding = courier.remind();
    assert!(counts(&holder, 2).await);
    assert_eq!(ask(holder.client, KEY, Read {}).await, Ok((2, 1)));
}

/// A reminder's message keeps its time to live: one that expired before
/// its turn is never handled, however often it is delivered.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_of_expired_messages_are_not_handled(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut silo = start(
        &server,
        Plan {
            hosts: true,
            reminders: ReminderConfig::builder()
                .retry_every(millis(50))
                .delivery_attempts(Capacity::from_const(2))
                .build(),
            ..Plan::default()
        },
    )
    .await;
    let _reminding = silo.remind();
    assert_eq!(ask(silo.client, KEY, ArmLapse {}).await, Ok(true));
    assert!(eventually(|| async { stored(&server).await == 0 }).await);
    tokio::time::sleep(millis(300)).await;
    assert_eq!(count(&silo).await, 0, "handled after it expired");
}
