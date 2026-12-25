use core::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use rstest::rstest;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface as _;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Loss;
use teatro::system::Transmit;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::NatsListener;
use teatro_nats::link::Peer;
use teatro_silo::ClusterConfig;
use teatro_silo::Domain;
use tokio::sync::mpsc::unbounded_channel;

use crate::directory::RegistryApi;
use crate::server::Server;
use crate::server::nats;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::encoded;
use crate::silo::eventually;
use crate::silo::forget;
use crate::silo::start;
use crate::tally::Ballast;
use crate::tally::Bump;
use crate::tally::Nap;
use crate::tally::Read;
use crate::tally::TallyApi;

const fn bump(by: u32) -> Bump {
    Bump { by, failures: 0 }
}

/// Two silos of one cluster; the right one hosts tallies, and the left one
/// if `left_hosts`.
pub(crate) async fn pair(server: &Server, left_hosts: bool) -> (Started, Started) {
    let left = Box::pin(start(
        server,
        Plan {
            hosts: left_hosts,
            ..Plan::default()
        },
    ))
    .await;
    let right = Box::pin(start(
        server,
        Plan {
            hosts: true,
            shared: Some(left.silo.clone()),
            ..Plan::default()
        },
    ))
    .await;
    (left, right)
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_grains_on_other_silos(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, false).await;
    assert_eq!(ask(&left.client, 7, bump(2)).await, Ok(2));
    assert_eq!(ask(&left.client, 7, bump(3)).await, Ok(5));
    assert_eq!(ask(&right.client, 7, Read {}).await, Ok((5, 0)));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_reach_other_silos(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, false).await;
    let sent = left
        .client
        .post(&GrainId::<TallyApi>::new(8), bump(3))
        .await;
    assert!(sent.is_ok(), "the message was not delivered");
    assert!(eventually(|| async { ask(&right.client, 8, Read {}).await == Ok((3, 0)) }).await);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, true).await;
    for key in 0..16 {
        let (from_left, from_right) = tokio::join!(
            ask(&left.client, key, bump(1)),
            ask(&right.client, key, bump(1))
        );
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(&left.client, key, Read {}).await, Ok((2, 0)));
        assert_eq!(ask(&right.client, key, Read {}).await, Ok((2, 0)));
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_follow_grains_whose_silo_went_away(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, true).await;
    assert_eq!(ask(&right.client, 4, bump(1)).await, Ok(1));
    assert_eq!(ask(&left.client, 4, Read {}).await, Ok((1, 0)));
    let gone = right.me.clone();
    right.vanish().await;
    forget(&left.client, gone, 4).await;
    let sent = left
        .client
        .post(&GrainId::<TallyApi>::new(4), bump(3))
        .await;
    assert!(sent.is_ok(), "the message was refused");
    assert!(eventually(|| async { ask(&left.client, 4, Read {}).await == Ok((4, 0)) }).await);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_to_a_silo_that_crashed_wait_until_their_time_ran_out(
    #[future(awt)] nats: Option<Server>,
    #[values(false, true)] left_hosts: bool,
) {
    let Some(server) = nats else { return };
    let (tx, mut rx) = unbounded_channel();
    let left = Box::pin(start(
        &server,
        Plan {
            hosts: left_hosts,
            lost: Some(tx),
            ..Plan::default()
        },
    ))
    .await;
    let right = Box::pin(start(
        &server,
        Plan {
            hosts: true,
            shared: Some(left.silo.clone()),
            ..Plan::default()
        },
    ))
    .await;
    assert_eq!(ask(&right.client, 4, bump(1)).await, Ok(1));
    let gone = right.me.clone();
    right.vanish().await;
    let claim = Claim::<Bytes, Peer>::new(
        Fingerprint::interface::<TallyApi>(),
        encoded(4),
        ClaimNumber(1),
    );
    let claimed = left
        .client
        .request(&GrainId::<RegistryApi>::new(gone), claim)
        .await
        .unwrap()
        .reply()
        .await;
    assert_eq!(claimed, Ok(Ok(())));
    let sent = left
        .client
        .post(&GrainId::<TallyApi>::new(4), bump(3))
        .await;
    assert!(sent.is_ok(), "the message was refused");
    let sent_at = Instant::now();
    let lost = tokio::time::timeout(RESPONSE_TIMEOUT * 2, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        sent_at.elapsed() >= RESPONSE_TIMEOUT / 2,
        "{:?}",
        sent_at.elapsed()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Unreachable);
    assert_eq!(lost.origin, Some(left.me));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(rx.try_recv().is_err(), "the message was reported twice");
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_silos_that_went_away_are_refused_early(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, false).await;
    right.vanish().await;
    let asked = Instant::now();
    assert_eq!(
        ask(&left.client, 3, bump(1)).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
}

/// A silo that remembers a grain on a silo that went away for good, whose
/// link only then finds it gone, fails its callers once it learnt that the
/// directory names no other.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_remembered_silos_that_went_away_fail_early(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, false).await;
    assert_eq!(ask(&left.client, 5, bump(1)).await, Ok(1));
    right.vanish().await;
    let asked = Instant::now();
    assert_eq!(
        ask(&left.client, 5, bump(1)).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_links_could_not_carry_are_reported(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (tx, mut rx) = unbounded_channel();
    let only = start(
        &server,
        Plan {
            lost: Some(tx),
            ..Plan::default()
        },
    )
    .await;
    let header = Header {
        interface: Fingerprint::interface::<TallyApi>(),
        version: TallyApi::VERSION,
        message: Fingerprint::message::<Bump>(),
        kind: Kind::Reply(7),
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: None,
    };
    let frame = Frame {
        header,
        key: Bytes::new(),
        payload: Bytes::new(),
        continuation: None,
        peer: None,
        id: None,
    };
    let nobody = Peer {
        incarnation: only.me.incarnation.wrapping_add(1),
        ..only.me.clone()
    };
    let taken = only
        .client
        .request(
            &GrainId::<LinkApi<Bytes, Peer>>::new(nobody),
            Transmit(frame),
        )
        .await
        .unwrap()
        .reply()
        .await;
    assert_eq!(taken, Ok(Ok(())));
    let lost = tokio::time::timeout(RESPONSE_TIMEOUT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lost.header, header);
    assert_eq!(lost.loss, Loss::Lost);
    assert_eq!(lost.origin, Some(only.me));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_too_large_for_the_link_are_handed_back(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let left = start(
        &server,
        Plan {
            link: LinkConfig::builder().max_message(1_024).build(),
            ..Plan::default()
        },
    )
    .await;
    let _right = start(
        &server,
        Plan {
            hosts: true,
            shared: Some(left.silo.clone()),
            ..Plan::default()
        },
    )
    .await;
    let to = GrainId::<TallyApi>::new(1);
    let ballast = |len| Ballast {
        bytes: vec![0; len],
    };
    assert!(left.client.post(&to, ballast(512)).await.is_ok());
    assert!(left.client.post(&to, ballast(2_048)).await.is_err());
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn links_recover_from_losing_nats(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else {
        return;
    };
    let (left, right) = pair(&server, false).await;
    assert_eq!(ask(&left.client, 5, bump(1)).await, Ok(1));
    server.crash().await;
    let to = GrainId::<TallyApi>::new(5);
    assert!(
        eventually(|| async { left.client.post(&to, bump(0)).await.is_err() }).await,
        "messages are taken without a connection"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    server.restart().await;
    assert!(
        eventually(|| async { ask(&left.client, 5, bump(0)).await == Ok(1) }).await,
        "{:?}",
        ask(&right.client, 5, Read {}).await
    );
}

/// A fenced silo's refusal crosses NATS with how long until its claims
/// lapse: a call sent to it meanwhile waits, asking again, and reaches the
/// grain's next activation once the silo renewed its lease and claimed the
/// grain again, rather than getting no reply.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_a_fenced_silo_wait_for_the_next_activation(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let cluster = || {
        Some(
            ClusterConfig::builder()
                .renew_every(Duration::from_millis(500))
                .fence_margin(Duration::ZERO)
                .fenced_retry(Duration::from_millis(20))
                .build(),
        )
    };
    let left = Box::pin(start(
        &server,
        Plan {
            cluster: cluster(),
            ..Plan::default()
        },
    ))
    .await;
    let right = Box::pin(start(
        &server,
        Plan {
            hosts: true,
            shared: Some(left.silo.clone()),
            cluster: cluster(),
            ..Plan::default()
        },
    ))
    .await;
    assert!(eventually(|| async { ask(&left.client, 3, bump(1)).await == Ok(1) }).await);
    right.fencer().fence();
    let asked = Instant::now();
    assert_eq!(ask(&left.client, 3, bump(1)).await, Ok(2));
    assert!(
        asked.elapsed() >= Duration::from_millis(20),
        "the call was not refused: {:?}",
        asked.elapsed()
    );
    assert_eq!(ask(&left.client, 3, Read {}).await, Ok((2, 0)));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listeners_take_their_incarnation_from_their_seed(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let link = LinkConfig::default();
    let seed = teatro_tokio::seed().unwrap();
    let one = NatsListener::bind(server.connect().await, &link, seed)
        .await
        .unwrap();
    assert_eq!(one.me().incarnation, seed.mix(Domain::Incarnation, &[]));
    let other = teatro_tokio::seed().unwrap();
    let other = NatsListener::bind(server.connect().await, &link, other)
        .await
        .unwrap();
    assert_ne!(one.me().incarnation, other.me().incarnation);
}

/// Replies sent to an earlier incarnation of a silo, under every
/// correlation id its present incarnation may be awaiting, go to a subject
/// nobody listens on: the call it awaits gets its own reply, once its
/// grain answers, and no stale one before.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_for_an_earlier_incarnation_never_answer_a_call(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, false).await;
    let earlier = Peer {
        incarnation: left.me.incarnation.wrapping_add(1),
        ..left.me.clone()
    };
    let stale = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let link = GrainId::<LinkApi<Bytes, Peer>>::new(earlier);
        for id in 0..64 {
            let frame = Frame {
                header: Header {
                    interface: Fingerprint::interface::<TallyApi>(),
                    version: TallyApi::VERSION,
                    message: Fingerprint::message::<Nap>(),
                    kind: Kind::Reply(id),
                    ttl: None,
                    waits: None,
                    leave: None,
                    hops: 0,
                    trace: None,
                },
                key: Bytes::new(),
                payload: Bytes::new(),
                continuation: None,
                peer: None,
                id: None,
            };
            let taken = right
                .client
                .request(&link, Transmit(frame))
                .await
                .unwrap()
                .reply()
                .await;
            assert_eq!(taken, Ok(Ok(())), "the link refused stale reply {id}");
        }
    };
    let asked = Instant::now();
    let (napped, ()) = tokio::join!(ask(&left.client, 3, Nap { millis: 500 }), stale);
    assert_eq!(napped, Ok(()));
    assert!(
        asked.elapsed() >= Duration::from_millis(400),
        "a stale reply answered the call after {:?}",
        asked.elapsed()
    );
}
