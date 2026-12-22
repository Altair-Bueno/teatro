use core::time::Duration;
use std::time::Instant;

use futures_util::future::join_all;
use rstest::rstest;
use teatro::CallError;
use teatro::GrainId;
use teatro::system::Loss;
use teatro::system::Undeliverable;
use teatro_nats::Peer;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;

use crate::server::Server;
use crate::server::nats;
use crate::silo::Node;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::ask;
use crate::silo::cluster;
use crate::silo::eventually;
use crate::silo::start;
use crate::tally::Bump;
use crate::tally::Nap;
use crate::tally::Read;
use crate::tally::TallyApi;

/// One-way messages posted at once, more than the link, the ingress and
/// the tally's mailbox hold together.
const POSTS: u32 = 24;

/// How long the tally takes over each.
const NAP: u64 = 25;

/// Frames on their way to one peer at once.
const IN_FLIGHT: usize = 2;

/// How a burst of one-way messages to a slow tally fared.
#[derive(Debug)]
struct Burst {
    delivered: u32,
    handed_back: u32,
    lost: Vec<Loss>,
    longest_post: Duration,
}

/// A tally that holds two requests at most.
fn tight() -> HostConfig {
    HostConfig::builder()
        .mailbox(Capacity::from_const(2))
        .build()
}

/// A cluster whose silos send [`IN_FLIGHT`] requests to a peer at once.
fn narrow() -> ClusterConfig {
    ClusterConfig {
        in_flight: Capacity::from_const(IN_FLIGHT),
        ..cluster()
    }
}

/// Post [`POSTS`] naps at once from `sender` to tally `key`, which
/// `receiver` hosts, and wait until each arrived, came back or was reported
/// on `lost`.
async fn burst(
    sender: Client<Node>,
    receiver: Client<Node>,
    key: u32,
    lost: &mut UnboundedReceiver<Undeliverable<Peer>>,
) -> Burst {
    let to = GrainId::<TallyApi>::new(key);
    let posts = join_all((0..POSTS).map(|_| {
        let to = to.clone();
        async move {
            let posted = Instant::now();
            let sent = sender.post(&to, Nap { millis: NAP }).await;
            (sent.is_ok(), posted.elapsed())
        }
    }))
    .await;
    let handed_back = u32::try_from(posts.iter().filter(|(sent, _)| !sent).count()).unwrap();
    let longest_post = posts.iter().map(|&(_, waited)| waited).max().unwrap();
    let mut losses = Vec::new();
    let settled = Instant::now();
    let mut delivered = 0;
    while settled.elapsed() < Duration::from_secs(15) {
        while let Ok(undeliverable) = lost.try_recv() {
            losses.push(undeliverable.loss);
        }
        delivered = ask(receiver, key, Read {})
            .await
            .map_or(0, |(count, _)| count);
        let accounted = delivered + handed_back + u32::try_from(losses.len()).unwrap();
        if accounted >= POSTS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    while let Ok(undeliverable) = lost.try_recv() {
        losses.push(undeliverable.loss);
    }
    Burst {
        delivered,
        handed_back,
        lost: losses,
        longest_post,
    }
}

fn plan(hosts: bool, lost: &UnboundedSender<Undeliverable<Peer>>) -> Plan {
    Plan {
        hosts,
        cluster: Some(narrow()),
        lost: Some(lost.clone()),
        tallies: Some(tight()),
        ..Plan::default()
    }
}

/// A sender on the tally's own silo waits for room, and every message
/// arrives: the reference the remote case must match.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_senders_wait_for_slow_grains(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (tx, mut rx) = unbounded_channel();
    let only = start(&server, plan(true, &tx)).await;
    let burst = burst(only.client, only.client, 1, &mut rx).await;
    eprintln!("local: {burst:?}");
    assert_eq!(burst.delivered, POSTS, "{burst:?}");
    assert_eq!(burst.handed_back, 0, "{burst:?}");
    assert!(burst.lost.is_empty(), "{burst:?}");
    assert!(
        burst.longest_post >= Duration::from_millis(NAP),
        "{burst:?}"
    );
}

/// A call to a tally on another silo that has no room for it is reported
/// refused at once, and never handled; one whose turn outlasts the response
/// timeout got no reply.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_a_full_grain_refused_are_told_apart_from_no_reply(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (tx, _lost) = unbounded_channel();
    let left = Box::pin(start(&server, plan(false, &tx))).await;
    let right = Box::pin(start(
        &server,
        Plan {
            shared: Some(left.silo),
            ..plan(true, &tx)
        },
    ))
    .await;
    let bump = |by| Bump { by, failures: 0 };
    let nap = u64::try_from(RESPONSE_TIMEOUT.as_millis()).unwrap() + 500;
    let napping = tokio::spawn(ask(left.client, 1, Nap { millis: nap }));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let to = GrainId::<TallyApi>::new(1);
    for _ in 0..2 {
        assert!(right.client.post(&to, bump(1)).await.is_ok());
    }
    let asked = Instant::now();
    assert_eq!(ask(left.client, 1, bump(10)).await, Err(CallError::Refused));
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(napping.await.unwrap(), Err(CallError::NoReply));
    let handled = || async { ask(right.client, 1, Read {}).await.map(|(count, _)| count) };
    assert!(eventually(|| async { handled().await == Ok(3) }).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(handled().await, Ok(3), "the refused call was handled");
}

/// A sender on another silo than the tally's waits for room as a local one
/// does, and every message arrives.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_senders_wait_for_slow_grains(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (tx, mut rx) = unbounded_channel();
    let left = Box::pin(start(&server, plan(false, &tx))).await;
    let right = Box::pin(start(
        &server,
        Plan {
            shared: Some(left.silo),
            ..plan(true, &tx)
        },
    ))
    .await;
    let burst = burst(left.client, right.client, 1, &mut rx).await;
    eprintln!("remote: {burst:?}");
    assert_eq!(burst.delivered, POSTS, "{burst:?}");
    assert_eq!(burst.handed_back, 0, "{burst:?}");
    assert!(burst.lost.is_empty(), "{burst:?}");
    assert!(
        burst.longest_post >= Duration::from_millis(NAP),
        "{burst:?}"
    );
}
