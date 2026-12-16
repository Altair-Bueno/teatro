//! Silos with nothing in common but NATS, for links, state and reminders,
//! and etcd, for their directory.

use core::time::Duration;

use teatro::system::Schedule;
use teatro_nats::ReminderConfig;
use tokio::sync::oneshot;

use crate::etcd::etcd;
use crate::server::connect;
use crate::server::server;
use crate::silo::Plan;
use crate::silo::ask;
use crate::silo::eventually;
use crate::silo::start;
use crate::silo::start_on;
use crate::tally::Arm;
use crate::tally::Bump;
use crate::tally::Read;

const fn bump(by: u32) -> Bump {
    Bump { by, failures: 0 }
}

fn plan(etcd: &str) -> Plan {
    Plan {
        hosts: true,
        etcd: Some(etcd.to_owned()),
        reminders: ReminderConfig::builder()
            .ack_wait(Duration::from_secs(1))
            .retry_every(Duration::from_millis(100))
            .build(),
        ..Plan::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_share_grains_through_etcd_and_nats() {
    let Some(server) = server().await else { return };
    let Some(etcd) = etcd().await else { return };
    let left = Box::pin(start(&server, plan(&etcd.endpoint))).await;
    let right = Box::pin(start(&server, plan(&etcd.endpoint))).await;
    assert!(eventually(|| async { ask(left.client, 99, Read {}).await.is_ok() }).await);
    assert!(eventually(|| async { ask(right.client, 99, Read {}).await.is_ok() }).await);
    for key in 0..16 {
        let (from_left, from_right) = tokio::join!(
            ask(left.client, key, bump(1)),
            ask(right.client, key, bump(1))
        );
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(left.client, key, Read {}).await, Ok((2, 0)));
        assert_eq!(ask(right.client, key, Read {}).await, Ok((2, 0)));
    }
}

/// Run a silo that hosts tally 4, counted to 2 and to be reminded of 10
/// more, in a runtime of its own. Tell `ready` once it is set up, and kill
/// the runtime on `die`: the silo drains nothing, withdraws nothing, and no
/// task of it runs again.
fn doomed(nats: String, etcd: &str, ready: oneshot::Sender<()>, die: oneshot::Receiver<()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let nats = connect(nats).await;
        let silo = Box::pin(start_on(nats, plan(etcd))).await;
        assert!(eventually(|| async { ask(silo.client, 4, Read {}).await.is_ok() }).await);
        assert_eq!(ask(silo.client, 4, bump(2)).await, Ok(2));
        let arm = Arm {
            schedule: Schedule::Once(Duration::from_secs(1)),
            bump: bump(10),
        };
        assert_eq!(ask(silo.client, 4, arm).await, Ok(true));
        ready.send(()).unwrap();
        die.await.unwrap();
    });
    runtime.shutdown_background();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_of_a_silo_that_died_go_on_elsewhere_with_their_state() {
    let Some(server) = server().await else { return };
    let Some(etcd) = etcd().await else { return };
    let (ready, set_up) = oneshot::channel();
    let (kill, die) = oneshot::channel();
    let (address, endpoint) = (server.address(), etcd.endpoint.clone());
    let dying = std::thread::spawn(move || doomed(address, &endpoint, ready, die));
    set_up.await.unwrap();
    let mut survivor = Box::pin(start(&server, plan(&etcd.endpoint))).await;
    assert_eq!(ask(survivor.client, 4, Read {}).await, Ok((2, 0)));
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    assert!(
        ask(survivor.client, 4, Read {}).await.is_err(),
        "the grain was not on the silo that died"
    );
    let _reminding = survivor.remind();
    assert!(
        eventually(|| async { ask(survivor.client, 4, Read {}).await == Ok((12, 0)) }).await,
        "{:?}",
        ask(survivor.client, 4, Read {}).await
    );
    assert_eq!(ask(survivor.client, 4, bump(1)).await, Ok(13));
}
