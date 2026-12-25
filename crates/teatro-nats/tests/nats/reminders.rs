//! Reminders whose tables are kept in NATS, for all silos.

use core::time::Duration;
use std::time::Instant;

use rstest::rstest;
use teatro::GrainId;
use teatro::Interfaces as _;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::Start;
use teatro_silo::RemindersConfig;
use teatro_silo::ScanConfig;
use tokio::sync::oneshot;

use crate::server::Server;
use crate::server::connect;
use crate::server::nats;
use crate::silo::Plan;
use crate::silo::Shares;
use crate::silo::ask;
use crate::silo::eventually;
use crate::silo::start;
use crate::silo::start_on;
use crate::tally::Bump;
use crate::tally::Read;
use crate::tally::Tally;
use crate::tally::TallyApi;
use crate::tally::TallyMail;

/// How often the silos look for reminders that no clock wakes.
const EVERY: Duration = Duration::from_millis(500);

fn plan() -> Plan {
    let scan = ScanConfig::builder().every(Some(EVERY)).build();
    Plan {
        hosts: true,
        shares: Shares::Nats(1),
        reminders: Some(RemindersConfig::builder().scan(scan).build()),
        ..Plan::default()
    }
}

/// Run a silo in a runtime of its own that arms a reminder for each of `keys`,
/// due after `due`, and end that runtime on `die`: the silo drains nothing
/// and withdraws nothing. Returns once no task of it runs any more.
fn doomed(
    nats: String,
    keys: &[u32],
    due: Duration,
    armed: oneshot::Sender<()>,
    die: oneshot::Receiver<()>,
) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let silo = Box::pin(start_on(connect(nats).await, plan())).await;
        for key in keys {
            let reminder = GrainId::<SetReminderApi<TallyApi, TallyMail>>::new((
                GrainId::new(*key),
                ReminderName::new("late"),
            ));
            let arm = || async {
                let bump = Bump { by: 1, failures: 0 };
                let start = Start::new(Schedule::once(due), Tally::mail(bump));
                match silo.client.request(&reminder, start).await {
                    Ok(arming) => arming.reply().await.is_ok(),
                    Err(_undelivered) => false,
                }
            };
            assert!(eventually(arm).await, "reminder {key} was not armed");
        }
        armed.send(()).unwrap();
        die.await.unwrap();
    });
    drop(runtime);
}

/// The reminders of a silo that died fire on one that was running already,
/// although nothing asks for them there.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_of_a_silo_that_died_fire_on_another(#[future(awt)] nats: Option<Server>) {
    const KEYS: [u32; 3] = [70, 71, 72];
    let Some(server) = nats else { return };
    let survivor = Box::pin(start(&server, plan())).await;
    let (armed, arming) = oneshot::channel();
    let (kill, die) = oneshot::channel();
    let address = server.address();
    let due = Duration::from_secs(5);
    let before = Instant::now();
    let dying = std::thread::spawn(move || doomed(address, &KEYS, due, armed, die));
    arming.await.unwrap();
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    assert!(
        before.elapsed() < due,
        "a reminder may have fired before its silo died"
    );
    for key in KEYS {
        let fired = eventually(|| async {
            matches!(ask(&survivor.client, key, Read {}).await, Ok((count, _)) if count > 0)
        });
        assert!(fired.await, "the reminder of tally {key} did not fire");
    }
}

/// Reminders are kept in NATS: they outlive the silo that armed them and a
/// crash of the NATS server after it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_survive_nats_crashing(#[future(awt)] nats: Option<Server>) {
    const KEYS: [u32; 1] = [73];
    let Some(mut server) = nats else { return };
    let (armed, arming) = oneshot::channel();
    let (kill, die) = oneshot::channel();
    let address = server.address();
    let due = Duration::from_secs(5);
    let before = Instant::now();
    let dying = std::thread::spawn(move || doomed(address, &KEYS, due, armed, die));
    arming.await.unwrap();
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    assert!(
        before.elapsed() < due,
        "the reminder may have fired before its silo died"
    );
    server.crash().await;
    server.restart().await;
    let survivor = Box::pin(start(&server, plan())).await;
    let fired = eventually(|| async {
        matches!(ask(&survivor.client, KEYS[0], Read {}).await, Ok((count, _)) if count > 0)
    });
    assert!(fired.await, "the reminder did not survive");
}

/// A silo that runs through an outage of NATS fires the reminders that fell due
/// meanwhile late, and a periodic one does not make up for the periods it
/// missed. Firings are at least once.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_silo_fires_its_reminders_after_nats_was_down(
    #[future(awt)] nats: Option<Server>,
) {
    const ONCE: u32 = 74;
    const PACED: u32 = 75;
    const PERIOD: Duration = Duration::from_secs(2);
    let Some(mut server) = nats else { return };
    let silo = Box::pin(start(&server, plan())).await;
    let armed = Instant::now();
    for (key, schedule) in [
        (ONCE, Schedule::once(PERIOD)),
        (PACED, Schedule::every(PERIOD)),
    ] {
        let reminder = GrainId::<SetReminderApi<TallyApi, TallyMail>>::new((
            GrainId::new(key),
            ReminderName::new("late"),
        ));
        let bump = Bump { by: 1, failures: 0 };
        let start = Start::new(schedule, Tally::mail(bump));
        let arming = silo.client.request(&reminder, start).await.ok();
        arming.expect("arming").reply().await.unwrap();
    }
    server.stop().await;
    assert!(
        armed.elapsed() < PERIOD,
        "a reminder may have fired already"
    );
    tokio::time::sleep(PERIOD * 5).await;
    server.restart().await;

    let counted = async |key| match ask(&silo.client, key, Read {}).await {
        Ok((count, _)) => count,
        Err(_) => 0,
    };
    let once = eventually(async || counted(ONCE).await > 0);
    assert!(once.await, "the one-shot reminder did not fire");
    let paced = eventually(async || counted(PACED).await > 0);
    assert!(paced.await, "the periodic reminder did not fire");
    let first = Instant::now();
    tokio::time::sleep(PERIOD * 2).await;
    let count = counted(PACED).await;
    let paces = first.elapsed().as_secs() / PERIOD.as_secs();
    // The late firing, one for each period since and two to spare, for one
    // already due and one delivered again: not the five that were missed.
    assert!(count >= 2, "the periodic reminder did not go on");
    assert!(
        u64::from(count) <= paces + 3,
        "{count} firings in {paces} periods"
    );
}
