use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use async_nats::Request;
use async_nats::RequestErrorKind;
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::future::join;
use rstest::rstest;
use teatro::runtime::Fingerprint;
use teatro::system::link::Fate;
use teatro::system::link::Frame;
use teatro::system::link::Kind;
use teatro_fixtures::Nats;
use teatro_fixtures::nats;
use teatro_silo::host::Capacity;
use teatro_silo::silo::Declined;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

use super::GROUP;
use super::GrainLinkConfig;
use super::NatsGrainLink;
use super::Subjects;
use super::Subscriptions;
use crate::golden::written;
use crate::headers::tests::frames;
use crate::headers::tests::full;
use crate::headers::write;
use crate::outbound::Landed;
use crate::wire::Peer;

/// How long a frame without a TTL may wait for its grain.
const WAIT: Duration = Duration::from_secs(5);

fn peer(name: &'static str, incarnation: u64) -> Peer {
    Peer {
        name: name.into(),
        incarnation,
    }
}

/// The link of the silo `name`, with a connection of its own.
async fn linked(
    server: &Nats,
    name: &'static str,
    settings: &GrainLinkConfig,
) -> (NatsGrainLink, Subscriptions) {
    NatsGrainLink::open(server.connect().await, &peer(name, 2), settings)
}

/// A one-way frame that waits for no room.
fn hasty() -> Frame<Bytes, Peer> {
    let mut frame = full(Kind::Send);
    frame.header.ttl = Some(Duration::ZERO);
    frame
}

/// Have `link` listen for the grain `frame` is for: what it takes, or `None`
/// when it started no subscription.
fn listen(
    link: &mut NatsGrainLink,
    frame: &Frame<Bytes, Peer>,
) -> Option<UnboundedReceiver<(Peer, Frame<Bytes, Peer>)>> {
    let mut started = None;
    link.listen(frame.header.interface, &frame.key, |listening| {
        let (told, heard) = unbounded_channel();
        tokio::spawn(listening.run(move |from, frame| {
            let taken = told.send((from, frame)).or(Err(Declined::Busy));
            async move { taken }
        }));
        started = Some(heard);
        true
    });
    started
}

/// What `future` gives, which must come long before a test is given up.
async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .unwrap()
}

/// Send `frame` over `link` again until it fares as `fate` says.
async fn until(link: &NatsGrainLink, frame: &Frame<Bytes, Peer>, fate: Fate) -> Landed {
    soon(async {
        loop {
            if let Ok(shipment) = link.pack(frame.clone(), WAIT) {
                let landed = shipment.send().await;
                if landed.fate == fate {
                    return landed;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

/// A holder listens on the subjects of its grains, and a sender names itself
/// in the subject. A silo that writes another subject than the holder listens
/// on finds nobody, and asks the directory for every grain.
#[test]
fn subjects_keep_their_layout() {
    let subjects = Subjects {
        prefix: GrainLinkConfig::default().prefix.into_owned(),
        max_key_len: 3,
    };
    let interface = Fingerprint::from(0x0123_4567_89ab_cdef);
    let left = peer("left", u64::MAX);
    let key = Bytes::from_static(&[0, 0xab, 7]);
    let token = left.token().unwrap();
    let frame = subjects.frame(interface, &key, &token).unwrap();
    assert_eq!(Peer::sender(&frame), Some(left));

    insta::assert_snapshot!(format!(
        "frame: {frame}\nfor no key: {}\nholder: {}",
        subjects.frame(interface, &Bytes::new(), &token).unwrap(),
        subjects.holder(interface, &key).unwrap(),
    ));
}

#[test]
fn grains_with_long_keys_have_no_subject() {
    let subjects = Subjects {
        prefix: "teatro.grain".to_owned(),
        max_key_len: 3,
    };
    let interface = Fingerprint::from(1);
    let long = Bytes::from_static(b"four");
    assert_eq!(subjects.frame(interface, &long, "left.1"), None);
    assert_eq!(subjects.holder(interface, &long), None);
}

/// Frames of every kind reach the silo that listens for their grain, as they
/// were sent and with their sender. The sender learns who took them.
#[rstest]
#[tokio::test]
async fn frames_reach_who_listens_for_their_grain(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::default();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut right, _right) = linked(&server, "right", &settings).await;
    for frame in frames() {
        let mut heard = listen(&mut right, &frame).unwrap();
        let landed = until(&left, &frame, Fate::Arrived).await;
        assert_eq!(landed.by, Some(peer("right", 2)));
        assert_eq!(landed.frame, frame);
        assert_eq!(heard.recv().await, Some((peer("left", 2), frame.clone())));
        right.cease(frame.header.interface, &frame.key);
    }
}

/// What the holder answers. A sender that cannot read who answered does not
/// learn where the grain lives.
#[rstest]
#[tokio::test]
async fn answers_keep_their_headers(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::default();
    let (mut right, _right) = linked(&server, "right", &settings).await;
    let frame = hasty();
    let _heard = listen(&mut right, &frame).unwrap();
    until(&right, &frame, Fate::Arrived).await;
    let subject = right
        .subjects
        .frame(
            frame.header.interface,
            &frame.key,
            &peer("left", 1).token().unwrap(),
        )
        .unwrap();
    let request = Request::new()
        .headers(write(&frame).unwrap())
        .payload(frame.payload);
    let client = server.connect().await;
    let answer = client.send_request(subject, request).await.unwrap();

    insta::assert_snapshot!(written("answer", &answer.headers.unwrap(), &answer.payload));
}

#[rstest]
#[tokio::test]
async fn frames_for_grains_nobody_listens_for_are_gone(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let (left, _left) = linked(&server, "left", &GrainLinkConfig::default()).await;
    let landed = left.pack(hasty(), WAIT).unwrap().send().await;
    assert_eq!((landed.fate, landed.by), (Fate::Gone, None));
}

/// The silo that takes a frame by name answers with its receipt at once, so a
/// call asks for no reply in that answer, not even one this silo made.
#[rstest]
#[tokio::test]
async fn calls_by_name_do_not_ask_for_their_reply(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let (left, _left) = linked(&server, "left", &GrainLinkConfig::default()).await;
    let mut call = full(Kind::Call(9));
    for origin in [None, Some(peer("left", 2))] {
        call.peer = origin;
        let shipment = left.pack(call.clone(), WAIT).unwrap();
        assert!(shipment.headers.get("Teatro-Kind").is_some());
        assert_eq!(shipment.headers.get("Teatro-Answer"), None);
    }
}

/// The client refuses such a subject before anything leaves, so the frame is
/// not in doubt.
#[rstest]
#[tokio::test]
async fn frames_under_a_prefix_with_white_space_did_not_leave(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::builder().prefix("teatro grain").build();
    let (left, _left) = linked(&server, "left", &settings).await;
    let landed = left.pack(hasty(), WAIT).unwrap().send().await;
    assert_eq!((landed.fate, landed.by), (Fate::Unreachable, None));
}

/// A holder that hangs still has its subscription, so nobody can tell whether
/// it took the frame.
#[rstest]
#[tokio::test]
async fn frames_to_a_holder_that_hangs_are_in_doubt(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::builder()
        .timeout(Duration::from_millis(50))
        .build();
    let (left, _left) = linked(&server, "left", &settings).await;
    let frame = hasty();
    let subject = left
        .subjects
        .holder(frame.header.interface, &frame.key)
        .unwrap();
    // On the connection of the sender, so the server knows of it before the
    // frame.
    let nats = &left.outbound.nats;
    let hangs = nats.queue_subscribe(subject, GROUP.to_owned()).await;
    let _hangs = hangs.unwrap();
    let landed = left.pack(frame, WAIT).unwrap().send().await;
    assert_eq!((landed.fate, landed.by), (Fate::Unknown, None));
}

/// While two silos listen for a grain, as when it moves, each frame goes to
/// one of them.
#[rstest]
#[tokio::test]
async fn one_of_two_holders_gets_each_frame(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::default();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut old, _old) = linked(&server, "old", &settings).await;
    let (mut new, _new) = linked(&server, "new", &settings).await;
    let frame = hasty();
    let by_old = listen(&mut old, &frame).unwrap();
    let by_new = listen(&mut new, &frame).unwrap();
    let mut sent = 0;
    soon(async {
        let mut both = [false, false];
        while both != [true, true] {
            let landed = until(&left, &frame, Fate::Arrived).await;
            both[usize::from(landed.by == Some(peer("new", 2)))] = true;
            sent += 1;
        }
    })
    .await;
    // Both listen by now.
    for _ in 0..20 {
        let landed = left.pack(frame.clone(), WAIT).unwrap().send().await;
        assert_eq!(landed.fate, Fate::Arrived);
        sent += 1;
    }
    assert_eq!(by_old.len() + by_new.len(), sent);
}

/// Listening again at once after ceasing leaves one subscription, which the
/// next cease ends.
#[rstest]
#[tokio::test]
async fn silos_cease_and_listen_again(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::default();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut right, _right) = linked(&server, "right", &settings).await;
    let frame = hasty();
    let (interface, key) = (frame.header.interface, &frame.key);
    right.cease(interface, key);

    let _first = listen(&mut right, &frame).unwrap();
    until(&left, &frame, Fate::Arrived).await;
    right.cease(interface, key);
    let mut second = listen(&mut right, &frame).unwrap();
    soon(async {
        while second.is_empty() {
            until(&left, &frame, Fate::Arrived).await;
        }
    })
    .await;
    assert!(second.recv().await.is_some());

    right.cease(interface, key);
    until(&left, &frame, Fate::Gone).await;
}

#[rstest]
#[tokio::test]
async fn listening_twice_is_listening_once(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::default();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut right, _right) = linked(&server, "right", &settings).await;
    let frame = hasty();
    let _heard = listen(&mut right, &frame).unwrap();
    assert!(listen(&mut right, &frame).is_none());
    until(&left, &frame, Fate::Arrived).await;
    right.cease(frame.header.interface, &frame.key);
    until(&left, &frame, Fate::Gone).await;
}

/// A grain beyond the limit is left out, and ceasing to listen for it changes
/// nothing. One that ceased makes room for another.
#[rstest]
#[tokio::test]
async fn subscriptions_keep_to_their_limit(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::builder()
        .max_subscriptions(Capacity::ONE)
        .build();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut right, _right) = linked(&server, "right", &settings).await;
    let frame = hasty();
    let interface = frame.header.interface;
    let mut beyond = frame.clone();
    beyond.key = Bytes::from_static(b"beyond");

    let _heard = listen(&mut right, &frame).unwrap();
    assert!(listen(&mut right, &beyond).is_none());
    right.cease(interface, &beyond.key);
    until(&left, &frame, Fate::Arrived).await;
    let landed = left.pack(beyond.clone(), WAIT).unwrap().send().await;
    assert_eq!(landed.fate, Fate::Gone);

    right.cease(interface, &frame.key);
    let _heard = listen(&mut right, &beyond).unwrap();
    until(&left, &beyond, Fate::Arrived).await;
}

/// An executor without room for the task keeps no place among the
/// subscriptions, so the next try is not taken for a second one.
#[rstest]
#[tokio::test]
async fn listening_without_room_for_a_task_can_be_tried_again(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let (mut right, _right) = linked(&server, "right", &GrainLinkConfig::default()).await;
    let frame = hasty();
    right.listen(frame.header.interface, &frame.key, |_| false);
    assert!(listen(&mut right, &frame).is_some());
}

#[rstest]
#[tokio::test]
async fn frames_no_request_can_carry_are_refused(#[future(awt)] nats: Option<Nats>) {
    let Some(mut server) = nats else { return };
    let settings = GrainLinkConfig::builder().max_message(4_096).build();
    let (left, _left) = linked(&server, "left", &settings).await;
    assert!(left.pack(hasty(), WAIT).is_ok());

    let mut large = hasty();
    large.payload = Bytes::from(vec![0; 4_096]);
    assert!(left.pack(large, WAIT).is_err());

    let settings = GrainLinkConfig::builder().max_key_len(3).build();
    let (short, _short) = linked(&server, "short", &settings).await;
    assert!(short.pack(hasty(), WAIT).is_err());

    let settings = GrainLinkConfig::default();
    let (nameless, _nameless) = linked(&server, "no.token", &settings).await;
    assert!(nameless.pack(hasty(), WAIT).is_err());

    server.crash().await;
    soon(async {
        while left.pack(hasty(), WAIT).is_ok() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

#[rstest]
#[tokio::test]
async fn silos_listen_again_once_nats_is_back(#[future(awt)] nats: Option<Nats>) {
    let Some(mut server) = nats else { return };
    let settings = GrainLinkConfig::builder()
        .timeout(Duration::from_millis(500))
        .build();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut right, _right) = linked(&server, "right", &settings).await;
    let frame = hasty();
    let _heard = listen(&mut right, &frame).unwrap();
    until(&left, &frame, Fate::Arrived).await;
    server.crash().await;
    server.restart().await;
    until(&left, &frame, Fate::Arrived).await;
}

/// Ending the subscriptions stops them at once, and waits for what they took
/// and its answers.
#[rstest]
#[tokio::test]
async fn ending_waits_for_the_frames_taken(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let settings = GrainLinkConfig::default();
    let (left, _left) = linked(&server, "left", &settings).await;
    let (mut right, subscriptions) = linked(&server, "right", &settings).await;
    let frame = full(Kind::Send);
    let (hold, mut held) = unbounded_channel();
    right.listen(frame.header.interface, &frame.key, |listening| {
        tokio::spawn(listening.run(move |_, _| {
            let (release, released) = oneshot::channel::<()>();
            let _test_over = hold.send(release);
            async move { released.await.or(Err(Declined::Busy)) }
        }));
        true
    });

    let end = async {
        let release = held.recv().await.unwrap();
        let mut ending = pin!(subscriptions.end());
        assert!(ending.as_mut().now_or_never().is_none());
        // A request without headers is answered without being held.
        let probe = left
            .subjects
            .frame(
                frame.header.interface,
                &frame.key,
                left.me.as_deref().unwrap(),
            )
            .unwrap();
        let gone = || async {
            let answer = left
                .outbound
                .nats
                .request(probe.clone(), Bytes::new())
                .await;
            answer.is_err_and(|error| error.kind() == RequestErrorKind::NoResponders)
        };
        while !gone().await {}
        assert!(
            ending.as_mut().now_or_never().is_none(),
            "it ended while a frame was held"
        );
        release.send(()).unwrap();
        ending.await;
    };
    let (landed, ()) = soon(join(until(&left, &frame, Fate::Arrived), end)).await;
    assert_eq!(landed.by, Some(peer("right", 2)));
    assert!(listen(&mut right, &frame).is_none());
}
