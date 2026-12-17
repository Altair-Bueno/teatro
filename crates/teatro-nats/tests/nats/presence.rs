//! Silos leaving a directory kept in NATS.

use std::time::Instant;

use async_nats::jetstream;
use futures_util::StreamExt as _;

use crate::server::Server;
use crate::server::server;
use crate::silo::LEASE;
use crate::silo::Plan;
use crate::silo::Shares;
use crate::silo::ask;
use crate::silo::eventually;
use crate::silo::start;
use crate::tally::Bump;

fn plan() -> Plan {
    Plan {
        hosts: true,
        shares: Shares::Nats(1),
        ..Plan::default()
    }
}

/// The records of `kind` in the directory that stand for something.
async fn standing(server: &Server, kind: &str) -> usize {
    let stream = jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap();
    let subjects: Vec<_> = stream
        .info_with_subjects(format!("teatro.directory.{kind}.>"))
        .await
        .unwrap()
        .collect()
        .await;
    let mut standing = 0;
    for subject in subjects {
        let (subject, _) = subject.unwrap();
        let found = stream.get_last_raw_message_by_subject(&subject).await;
        if found.is_ok_and(|found| !found.payload.is_empty()) {
            standing += 1;
        }
    }
    standing
}

/// The silo keeps running, upkeep included, and must not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_leave_end_their_session_at_once() {
    let Some(server) = server().await else { return };
    let leaving = Box::pin(start(&server, plan())).await;
    let _staying = Box::pin(start(&server, plan())).await;
    let bump = || Bump { by: 1, failures: 0 };
    assert!(eventually(|| async { ask(leaving.client, 3, bump()).await.is_ok() }).await);
    assert_eq!(standing(&server, "session").await, 2);
    leaving.leave().await;
    assert_eq!(standing(&server, "session").await, 1, "the session lingers");
    let left = Instant::now();
    while left.elapsed() < LEASE * 2 {
        assert_eq!(
            standing(&server, "session").await,
            1,
            "back after {:?}",
            left.elapsed()
        );
        tokio::time::sleep(LEASE / 10).await;
    }
    leaving.leave().await;
    assert_eq!(standing(&server, "session").await, 1);
}
