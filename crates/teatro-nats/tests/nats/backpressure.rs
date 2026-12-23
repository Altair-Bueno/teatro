use core::time::Duration;
use std::time::Instant;

use async_nats::Request;
use async_nats::RequestErrorKind;
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::future::join_all;
use rstest::rstest;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Decode as _;
use teatro::runtime::Encode as _;
use teatro::runtime::Fingerprint;
use teatro::runtime::Postcard;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::Undeliverable;
use teatro_nats::Parcel;
use teatro_nats::Peer;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

use crate::gate::GateApi;
use crate::gate::Pass;
use crate::server::Server;
use crate::server::nats;
use crate::silo::Node;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::ask;
use crate::silo::cluster;
use crate::silo::encoded;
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

/// A call to a tally on another silo that has no room for it until the
/// response timeout passed is refused then, and never handled; one whose turn
/// outlasts that timeout got no reply.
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
    let nap = u64::try_from(RESPONSE_TIMEOUT.as_millis()).unwrap() + 2_000;
    let napping = tokio::spawn(ask(left.client, 1, Nap { millis: nap }));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let to = GrainId::<TallyApi>::new(1);
    for _ in 0..2 {
        assert!(right.client.post(&to, bump(1)).await.is_ok());
    }
    let asked = Instant::now();
    assert_eq!(ask(left.client, 1, bump(10)).await, Err(CallError::Refused));
    assert!(
        asked.elapsed() > RESPONSE_TIMEOUT / 2,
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

/// One-way messages held by a full tally: more than a listener used to
/// take in at once, which was 1024.
const HELD: u32 = 1_100;

/// Longer than the test may take: how long the full tally stays busy, and
/// how long its silo lets a message wait for room.
const BUSY: Duration = Duration::from_secs(120);

/// Frames waiting for room in a full grain do not keep its silo from
/// reading those for an idle one.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_waiting_for_room_do_not_hold_up_others(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let test = tokio::time::timeout(Duration::from_secs(30), idle_grain_answers(&server));
    test.await.unwrap();
}

async fn idle_grain_answers(server: &Server) {
    let unbounded = || ClusterConfig {
        in_flight: Capacity::Unbounded,
        ..cluster()
    };
    let left = Box::pin(start(
        server,
        Plan {
            cluster: Some(unbounded()),
            ..Plan::default()
        },
    ))
    .await;
    let right = Box::pin(start(
        server,
        Plan {
            hosts: true,
            shared: Some(left.silo),
            cluster: Some(unbounded()),
            tallies: Some(tight()),
            response_timeout: Some(BUSY),
            ..Plan::default()
        },
    ))
    .await;
    // The server copies each frame to this and to the right silo's
    // listener, in the order the left silo published them.
    let spy = server.connect().await;
    let mut published = spy
        .subscribe(format!(
            "teatro.link.{}.{:016x}.{}.{:016x}",
            right.me.name, right.me.incarnation, left.me.name, left.me.incarnation
        ))
        .await
        .unwrap();
    spy.flush().await.unwrap();

    let full = GrainId::<TallyApi>::new(1);
    let millis = u64::try_from(BUSY.as_millis()).unwrap();
    let posts = join_all((0..HELD).map(|_| left.client.post(&full, Nap { millis }))).await;
    assert!(posts.iter().all(Result::is_ok));
    let mut seen = 0;
    while seen < HELD {
        let message = published.next().await.unwrap();
        let parcel: Parcel = Postcard.decode(&message.payload).unwrap();
        let header = parcel.frame.header;
        if header.kind == Kind::Send && header.interface == Fingerprint::interface::<TallyApi>() {
            seen += 1;
        }
    }

    // Published after every post, so the right silo reads it after them.
    let bump = Bump { by: 1, failures: 0 };
    assert_eq!(ask(left.client, 2, bump.clone()).await, Ok(1));
    // The posts still wait: the tally has no room.
    assert_eq!(ask(left.client, 1, bump).await, Err(CallError::Refused));
}

/// A one-way message for the gate, as `from` sends it.
fn pass_parcel(from: Peer) -> Bytes {
    let header = Header {
        interface: Fingerprint::interface::<GateApi>(),
        version: 1,
        message: Fingerprint::message::<Pass>(),
        kind: Kind::Send,
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: None,
    };
    let frame = Frame {
        header,
        key: encoded(1),
        payload: Bytes::new(),
        continuation: None,
        peer: None,
    };
    let mut buf = [0; 128];
    let written = Postcard.encode(&Parcel { from, frame }, &mut buf).unwrap();
    Bytes::copy_from_slice(&buf[..written])
}

/// A silo that stops listening does so at once, even while a full grain
/// keeps it from taking a frame, which it still takes later.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silo_that_stops_listening_still_takes_the_frames_it_holds(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let test = tokio::time::timeout(Duration::from_secs(30), stop_while_holding(&server));
    test.await.unwrap();
}

async fn stop_while_holding(server: &Server) {
    let (open, shut) = oneshot::channel();
    let mut right = Box::pin(start(
        server,
        Plan {
            response_timeout: Some(BUSY),
            gate: Some(shut),
            ..Plan::default()
        },
    ))
    .await;
    // The test is the only sender, so no frame it has no receipt for can
    // take a place at the gate.
    let sender = Peer {
        name: "sender".into(),
        incarnation: 1,
    };
    let subject = format!(
        "teatro.link.{}.{:016x}.{}.{:016x}",
        right.me.name, right.me.incarnation, sender.name, sender.incarnation
    );
    let pass = pass_parcel(sender);
    let spy = server.connect().await;
    let send = |payload: Bytes, patience: Duration| {
        let request = Request::new().payload(payload).timeout(Some(patience));
        spy.send_request(subject.clone(), request)
    };

    // One turn waits at the gate and the mailbox holds one more: the second
    // is accepted only once the first has left the mailbox for its turn.
    for _ in 0..2 {
        let taken = send(pass.clone(), BUSY).await.unwrap();
        assert_eq!(taken.payload.as_ref(), b"accepted");
    }
    let inbox = spy.new_inbox();
    let mut receipt = spy.subscribe(inbox.clone()).await.unwrap();
    spy.publish_with_reply(subject.clone(), inbox, pass)
        .await
        .unwrap();
    // The server has `held` before this probe, and so the right silo reads
    // it first.
    spy.flush().await.unwrap();
    let probe = |patience| send(Bytes::from_static(b"probe"), patience);
    let listening = probe(BUSY).await.unwrap();
    assert_eq!(listening.payload.as_ref(), b"unreadable");

    right.hang_up();
    // A silo that listens but no longer reads answers nothing.
    let gone = || async {
        probe(Duration::from_millis(100))
            .await
            .is_err_and(|error| error.kind() == RequestErrorKind::NoResponders)
    };
    let unsubscribed = async { while !gone().await {} };
    let unsubscribed = tokio::time::timeout(Duration::from_secs(10), unsubscribed).await;
    assert!(unsubscribed.is_ok(), "the silo still listens");
    // Whatever the server delivered to `receipt` before this flush is in.
    spy.flush().await.unwrap();
    let early = receipt.next().now_or_never();
    let early = early.map(|message| message.map(|message| message.payload));
    assert_eq!(early, None, "the gate was full");

    open.send(()).unwrap();
    assert_eq!(receipt.next().await.unwrap().payload.as_ref(), b"accepted");
    right.served().await;
}
