//! What topics on a stream need from nats-server, asked without them: were
//! one of these to change, a topic would lose or repeat items.

use core::error::Error as _;
use core::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::AckKind;
use async_nats::jetstream::Context;
use async_nats::jetstream::Error;
use async_nats::jetstream::ErrorCode;
use async_nats::jetstream::Message;
use async_nats::jetstream::consumer;
use async_nats::jetstream::consumer::PullConsumer;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::publish::PublishAck;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::ConsumerCreateStrictErrorKind;
use async_nats::jetstream::stream::ConsumerUpdateErrorKind;
use async_nats::jetstream::stream::Stream;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsCluster;
use teatro_fixtures::Patience;
use teatro_fixtures::eventually;
use teatro_fixtures::nats;
use teatro_fixtures::nats_cluster;
use tokio::time::Instant;

const STREAM: &str = "probed";
/// The ack wait of consumers, unless a test needs another.
const WAIT: Duration = Duration::from_secs(1);
/// How long something that is due may take before the test fails.
const DUE: Duration = Duration::from_secs(10);
/// How long nothing has to come for it to be taken as never coming: several
/// ack waits.
const QUIET: Duration = Duration::from_secs(3);

fn config(replicas: usize) -> stream::Config {
    stream::Config {
        name: STREAM.into(),
        subjects: vec!["p.>".into()],
        retention: stream::RetentionPolicy::Interest,
        discard: stream::DiscardPolicy::New,
        storage: stream::StorageType::File,
        num_replicas: replicas,
        ..Default::default()
    }
}

async fn created(jetstream: &Context, replicas: usize) -> Stream {
    jetstream.create_stream(config(replicas)).await.unwrap()
}

fn pulled(name: &str, filter: &str, ack_wait: Duration) -> pull::Config {
    pull::Config {
        durable_name: Some(name.into()),
        filter_subject: filter.into(),
        ack_policy: consumer::AckPolicy::Explicit,
        ack_wait,
        max_deliver: -1,
        ..Default::default()
    }
}

async fn consumer(stream: &Stream, name: &str, filter: &str) -> PullConsumer {
    let config = pulled(name, filter, WAIT);
    stream.create_consumer(config).await.unwrap()
}

/// Publish `body` on `subject`, and wait for the stream to confirm it.
async fn publish(jetstream: &Context, subject: &str, body: &str) -> PublishAck {
    let message = PublishMessage::build().payload(Bytes::copy_from_slice(body.as_bytes()));
    let sent = jetstream.send_publish(subject.to_owned(), message);
    sent.await.unwrap().await.unwrap()
}

/// As [`publish`], with a `Nats-Msg-Id`.
async fn publish_as(jetstream: &Context, id: &str) -> PublishAck {
    let message = PublishMessage::build().message_id(id);
    let sent = jetstream.send_publish("p.a", message);
    sent.await.unwrap().await.unwrap()
}

/// The items one pull request for `count` of them brings within `expires`.
async fn pull(consumer: &PullConsumer, count: usize, expires: Duration) -> Vec<Message> {
    let request = consumer.batch().max_messages(count).expires(expires);
    let batch = request.messages().await.unwrap();
    batch.map(Result::unwrap).collect().await
}

/// The next item, which is due.
async fn take(consumer: &PullConsumer) -> Message {
    pull(consumer, 1, DUE).await.pop().unwrap()
}

/// That no item comes for `within`.
async fn nothing(consumer: &PullConsumer, within: Duration) {
    let came = pull(consumer, 1, within).await;
    let came: Vec<_> = came.iter().map(seen).collect();
    assert_eq!(came, [], "no item is due");
}

/// The sequence of an item and how often it was delivered.
fn seen(message: &Message) -> (u64, i64) {
    let info = message.info().unwrap();
    (info.stream_sequence, info.delivered)
}

async fn held(stream: &Stream) -> u64 {
    stream.get_info().await.unwrap().state.messages
}

/// Wait until the stream holds `count` items: it removes them after it
/// confirmed the acknowledgement that lets them go.
async fn holds(stream: &Stream, count: u64) {
    let settled = eventually(|| async { held(stream).await == count }).await;
    assert!(
        settled,
        "{} items are held, not {count}",
        held(stream).await
    );
}

/// How many items `name` was given and has not settled, and how many it was
/// never given.
async fn owed(stream: &Stream, name: &str) -> (usize, u64) {
    let info = stream.consumer_info(name).await.unwrap();
    (info.num_ack_pending, info.num_pending)
}

fn code(error: &(dyn core::error::Error + 'static)) -> Option<ErrorCode> {
    let mut error = Some(error);
    while let Some(it) = error {
        if let Some(api) = it.downcast_ref::<Error>() {
            return Some(api.error_code());
        }
        error = it.source();
    }
    None
}

// 1

#[rstest]
#[tokio::test]
async fn an_item_stays_until_every_consumer_of_its_subject_acknowledged_it(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let first = consumer(&stream, "first", "p.a.*").await;
    let second = consumer(&stream, "second", "p.a.*").await;
    let other = consumer(&stream, "other", "p.b.*").await;
    publish(&jetstream, "p.a.k", "1").await;
    publish(&jetstream, "p.a.k", "2").await;

    let items = pull(&first, 2, DUE).await;
    // The second item first: items go one by one, not up to a floor.
    items[1].double_ack().await.unwrap();
    assert_eq!(held(&stream).await, 2, "the other consumer has not");
    let theirs = pull(&second, 2, DUE).await;
    theirs[1].double_ack().await.unwrap();
    holds(&stream, 1).await;
    assert!(stream.get_raw_message(1).await.is_ok());
    items[0].double_ack().await.unwrap();
    theirs[0].double_ack().await.unwrap();
    holds(&stream, 0).await;
    assert_eq!(owed(&stream, "other").await, (0, 0));
    nothing(&other, Duration::from_millis(500)).await;
}

// 2

#[rstest]
#[case::left_running(false)]
#[case::killed(true)]
#[tokio::test]
async fn an_id_is_stored_once_while_the_server_remembers_it(
    #[future(awt)] nats: Option<Nats>,
    #[case] killed: bool,
) {
    let Some(mut server) = nats else { return };
    let mut jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let consumer = consumer(&stream, "c", "p.>").await;
    let window = stream.cached_info().config.duplicate_window;
    assert_eq!(window, Duration::from_secs(120), "the default window");

    assert!(!publish_as(&jetstream, "gone").await.duplicate);
    take(&consumer).await.double_ack().await.unwrap();
    holds(&stream, 0).await;
    assert!(!publish_as(&jetstream, "kept").await.duplicate);
    let again = publish_as(&jetstream, "gone").await;
    assert_eq!((again.duplicate, again.sequence), (true, 1));
    let again = publish_as(&jetstream, "kept").await;
    assert_eq!((again.duplicate, again.sequence), (true, 2));
    if !killed {
        return;
    }

    server.crash().await;
    server.restart().await;
    jetstream = jetstream::new(server.connect().await);
    let again = publish_as(&jetstream, "kept").await;
    assert_eq!((again.duplicate, again.sequence), (true, 2));
    // The server rebuilds the ids from the items it holds: that of an item
    // already removed is forgotten, and it is stored a second time.
    let again = publish_as(&jetstream, "gone").await;
    assert_eq!((again.duplicate, again.sequence), (false, 3));
}

/// The server leading the stream.
async fn leader(stream: &Stream) -> String {
    let info = stream.get_info().await.unwrap();
    info.cluster.unwrap().leader.unwrap()
}

/// A follower that takes over has the ids, also of items removed, unlike a
/// server that restarted, as above.
#[rstest]
#[tokio::test]
async fn another_leader_still_knows_the_ids(#[future(awt)] nats_cluster: Option<NatsCluster>) {
    let Some(cluster) = nats_cluster else {
        return;
    };
    let jetstream = jetstream::new(cluster.connect().await);
    let stream = created(&jetstream, 3).await;
    let consumer = consumer(&stream, "c", "p.>").await;
    assert!(!publish_as(&jetstream, "gone").await.duplicate);
    take(&consumer).await.double_ack().await.unwrap();
    holds(&stream, 0).await;

    let first = leader(&stream).await;
    let subject = format!("STREAM.LEADER.STEPDOWN.{STREAM}");
    let request = serde_json::json!({});
    let answer: serde_json::Value = jetstream.request(subject, &request).await.unwrap();
    assert_eq!(answer["success"], true, "{answer}");
    let moved = eventually(|| async {
        let info = stream.get_info().await.ok();
        let leader = info.and_then(|info| info.cluster?.leader);
        leader.is_some_and(|leader| leader != first)
    });
    assert!(moved.await, "the stream did not move from {first}");
    cluster.recovered(STREAM).await;
    let again = publish_as(&jetstream, "gone").await;
    assert_eq!((again.duplicate, again.sequence), (true, 1));
}

// 3

#[rstest]
#[case::no_consumer(None)]
#[case::a_consumer_of_another_subject(Some("p.b"))]
#[tokio::test]
async fn an_item_nobody_wants_is_confirmed_and_not_kept(
    #[future(awt)] nats: Option<Nats>,
    #[case] other: Option<&str>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    if let Some(filter) = other {
        consumer(&stream, "other", filter).await;
    }
    let confirmed = publish_as(&jetstream, "early").await;
    assert_eq!((confirmed.sequence, confirmed.duplicate), (1, false));
    assert_eq!(held(&stream).await, 0, "gone at once");

    let later = consumer(&stream, "later", "p.a").await;
    assert_eq!(owed(&stream, "later").await, (0, 0));
    nothing(&later, Duration::from_millis(500)).await;
    // Its id is remembered all the same: publishing it again, now that
    // somebody would hear it, stores nothing.
    let again = publish_as(&jetstream, "early").await;
    assert!(again.duplicate);
    assert_eq!(held(&stream).await, 0);
}

// 4

/// An item delivered twice to the same consumer: both deliveries.
async fn delivered_twice(consumer: &PullConsumer) -> (Message, Message) {
    let first = take(consumer).await;
    let second = take(consumer).await;
    assert_eq!((seen(&first).1, seen(&second).1), (1, 2));
    (first, second)
}

#[rstest]
#[tokio::test]
async fn a_late_acknowledgement_settles_the_item(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let consumer = consumer(&stream, "c", "p.>").await;
    // It acknowledges only at the end, so that the items stay in the stream.
    let holder = self::consumer(&stream, "holder", "p.>").await;
    publish(&jetstream, "p.a", "1").await;

    let (first, second) = delivered_twice(&consumer).await;
    first.double_ack().await.unwrap();
    assert_eq!(held(&stream).await, 1);
    assert_eq!(owed(&stream, "c").await, (0, 0));

    // Whatever comes after it was settled does nothing.
    second.ack_with(AckKind::Progress).await.unwrap();
    second.ack_with(AckKind::Nak(None)).await.unwrap();
    first.ack_with(AckKind::Nak(None)).await.unwrap();
    second.double_ack().await.unwrap();
    publish(&jetstream, "p.a", "2").await;
    let next = take(&consumer).await;
    assert_eq!(seen(&next), (2, 1));
    next.double_ack().await.unwrap();
    nothing(&consumer, QUIET).await;

    let theirs = pull(&holder, 2, DUE).await;
    assert_eq!(theirs.len(), 2);
    for item in theirs {
        item.double_ack().await.unwrap();
    }
    holds(&stream, 0).await;
}

#[rstest]
#[tokio::test]
async fn a_late_negative_acknowledgement_gives_the_item_out_again(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let wait = Duration::from_secs(5);
    let consumer = stream
        .create_consumer(pulled("c", "p.>", wait))
        .await
        .unwrap();
    publish(&jetstream, "p.a", "1").await;

    let (first, _second) = delivered_twice(&consumer).await;
    let since = Instant::now();
    first.ack_with(AckKind::Nak(None)).await.unwrap();
    let third = take(&consumer).await;
    assert_eq!(seen(&third), (1, 3));
    assert!(
        since.elapsed() < wait / 2,
        "given out again while the second delivery was being worked on"
    );
}

#[rstest]
#[tokio::test]
async fn a_late_progress_message_holds_the_item_back(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let wait = Duration::from_secs(4);
    let consumer = stream
        .create_consumer(pulled("c", "p.>", wait))
        .await
        .unwrap();
    publish(&jetstream, "p.a", "1").await;

    let (first, _second) = delivered_twice(&consumer).await;
    nothing(&consumer, wait / 2).await;
    let since = Instant::now();
    first.ack_with(AckKind::Progress).await.unwrap();
    let third = take(&consumer).await;
    assert_eq!(seen(&third), (1, 3));
    // Were it ignored, the third would come after half the ack wait.
    assert!(
        since.elapsed() > wait.mul_f32(0.75),
        "the second delivery got a whole ack wait from it"
    );
}

// 5

#[rstest]
#[tokio::test]
async fn progress_messages_keep_an_item_from_being_given_out_again(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let wait = Duration::from_millis(1500);
    let consumer = stream
        .create_consumer(pulled("c", "p.>", wait))
        .await
        .unwrap();
    publish(&jetstream, "p.a", "1").await;
    let item = take(&consumer).await;

    let mut every = tokio::time::interval(wait / 3);
    let past = nothing(&consumer, wait * 4);
    tokio::pin!(past);
    loop {
        tokio::select! {
            () = &mut past => break,
            _ = every.tick() => item.ack_with(AckKind::Progress).await.unwrap(),
        }
    }
    item.double_ack().await.unwrap();
    holds(&stream, 0).await;
}

// 6

#[rstest]
#[tokio::test]
async fn a_delayed_item_comes_after_its_delay_and_keeps_its_place(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let mut config = pulled("c", "p.>", WAIT);
    config.max_ack_pending = 1;
    let consumer = stream.create_consumer(config).await.unwrap();
    publish(&jetstream, "p.a", "1").await;
    publish(&jetstream, "p.a", "2").await;

    let item = take(&consumer).await;
    let delay = Duration::from_secs(4);
    let since = Instant::now();
    item.ack_with(AckKind::Nak(Some(delay))).await.unwrap();
    // Neither the delayed item, though past its ack wait, nor the next one.
    nothing(&consumer, delay.mul_f32(0.75)).await;
    assert_eq!(owed(&stream, "c").await, (1, 1));
    let again = take(&consumer).await;
    assert_eq!(seen(&again), (1, 2));
    assert!(since.elapsed() >= delay.mul_f32(0.95));
}

/// The server writes the delay down as it does a delivery, so it is kept, but
/// for a server killed before it wrote, as an acknowledgement is.
#[rstest]
#[case::killed(true)]
#[case::stopped(false)]
#[tokio::test]
async fn the_delay_of_an_item_outlives_a_restart(
    #[future(awt)] nats: Option<Nats>,
    #[case] killed: bool,
) {
    let Some(mut server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let consumer = consumer(&stream, "c", "p.>").await;
    publish(&jetstream, "p.a", "1").await;

    let item = take(&consumer).await;
    let delay = Duration::from_secs(8);
    let since = Instant::now();
    item.ack_with(AckKind::Nak(Some(delay))).await.unwrap();
    // Longer than the ack wait, and than the server takes to write.
    nothing(&consumer, WAIT * 2).await;
    if killed {
        server.crash().await;
    } else {
        server.stop().await;
    }
    server.restart().await;
    let jetstream = jetstream::new(server.connect().await);
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    let consumer: PullConsumer = stream.get_consumer("c").await.unwrap();
    let again = take(&consumer).await;
    assert_eq!(seen(&again), (1, 2));
    // Kept to a second: the server stores when each item is due in whole
    // seconds (`encodeConsumerState`), so it may come that much early.
    assert!(since.elapsed() + Duration::from_secs(1) >= delay);
}

// 7

#[rstest]
#[tokio::test]
async fn a_full_consumer_still_gives_out_again_and_holds_no_other_up(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let mut config = pulled("full", "p.>", WAIT);
    config.max_ack_pending = 2;
    let full = stream.create_consumer(config).await.unwrap();
    let other = consumer(&stream, "other", "p.>").await;
    for body in ["1", "2", "3"] {
        publish(&jetstream, "p.a", body).await;
    }

    let first: Vec<_> = pull(&full, 3, Duration::from_millis(500)).await;
    assert_eq!(first.iter().map(seen).collect::<Vec<_>>(), [(1, 1), (2, 1)]);
    let theirs = pull(&other, 3, DUE).await;
    assert_eq!(theirs.len(), 3);
    for item in &theirs {
        item.double_ack().await.unwrap();
    }
    let mut again = [seen(&take(&full).await), seen(&take(&full).await)];
    again.sort_unstable();
    assert_eq!(again, [(1, 2), (2, 2)], "and the third stays behind");
    assert_eq!(owed(&stream, "full").await, (2, 1));
}

// 8

/// Publish `count` items, and acknowledge them for `consumer`, each confirmed.
async fn settle(jetstream: &Context, consumer: &PullConsumer, count: usize) {
    for _ in 0..count {
        publish(jetstream, "p.a", "x").await;
    }
    let items = pull(consumer, count, DUE).await;
    assert_eq!(items.len(), count, "a short pull");
    for item in items {
        item.double_ack().await.unwrap();
    }
}

/// How long a single server takes, at most, to write what a consumer of it
/// settled: it confirms first, and writes every 100 ms (`consumerFileStore`,
/// `flushLoop`). Nothing tells when it did.
const WRITTEN: Duration = Duration::from_millis(500);

#[rstest]
#[case::the_item_is_removed(false)]
#[case::another_consumer_holds_it(true)]
#[tokio::test]
async fn an_acknowledgement_outlives_a_killed_server_once_written(
    #[future(awt)] nats: Option<Nats>,
    #[case] also_held: bool,
) {
    let Some(mut server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let consumer = consumer(&stream, "c", "p.>").await;
    if also_held {
        self::consumer(&stream, "holder", "p.>").await;
    }
    settle(&jetstream, &consumer, 100).await;
    if also_held {
        tokio::time::sleep(WRITTEN).await;
    } else {
        // The items are removed: nothing else has to be written for them.
        holds(&stream, 0).await;
    }
    server.crash().await;
    server.restart().await;
    let jetstream = jetstream::new(server.connect().await);
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    assert_eq!(held(&stream).await, if also_held { 100 } else { 0 });
    let consumer: PullConsumer = stream.get_consumer("c").await.unwrap();
    nothing(&consumer, QUIET).await;
    assert_eq!(owed(&stream, "c").await, (0, 0));
}

/// Confirmed is not written: a single server killed at once forgets some of
/// what it confirmed, and gives those items out again. A kill can come just
/// after a write, so this tries a few times.
#[rstest]
#[tokio::test]
async fn a_confirmed_acknowledgement_is_lost_with_a_server_killed_at_once(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(mut server) = nats else { return };
    let mut jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    consumer(&stream, "holder", "p.>").await;
    consumer(&stream, "c", "p.>").await;
    for _ in 0..5 {
        let stream = jetstream.get_stream(STREAM).await.unwrap();
        let consumer: PullConsumer = stream.get_consumer("c").await.unwrap();
        settle(&jetstream, &consumer, 100).await;
        server.crash().await;
        server.restart().await;
        jetstream = jetstream::new(server.connect().await);
        let stream = jetstream.get_stream(STREAM).await.unwrap();
        let (unsettled, never_given) = owed(&stream, "c").await;
        if unsettled > 0 || never_given > 0 {
            return;
        }
    }
    panic!("every confirmed acknowledgement was kept, five times over");
}

/// The name of the server leading a consumer.
async fn consumer_leader(stream: &Stream, name: &str) -> Option<String> {
    let info = stream.consumer_info(name).await.ok()?;
    info.cluster?.leader
}

/// Move the leader of consumer `name` to the server leading the stream, so
/// that killing that server takes both.
async fn lead_together(jetstream: &Context, stream: &Stream, name: &str) {
    let info = stream.get_info().await.unwrap();
    let leader = info.cluster.unwrap().leader.unwrap();
    if consumer_leader(stream, name).await.as_deref() != Some(&leader) {
        let subject = format!("CONSUMER.LEADER.STEPDOWN.{STREAM}.{name}");
        let placed = serde_json::json!({ "placement": { "preferred": leader } });
        let answer: serde_json::Value = jetstream.request(subject, &placed).await.unwrap();
        assert_eq!(answer["success"], true, "{answer}");
    }
    let moved =
        eventually(|| async { consumer_leader(stream, name).await.as_deref() == Some(&leader) });
    assert!(moved.await, "the consumer did not move to {leader}");
}

#[rstest]
#[tokio::test]
async fn a_confirmed_acknowledgement_outlives_the_leader(
    #[future(awt)] nats_cluster: Option<NatsCluster>,
) {
    let Some(mut cluster) = nats_cluster else {
        return;
    };
    let jetstream = jetstream::new(cluster.connect().await);
    let stream = created(&jetstream, 3).await;
    let consumer = consumer(&stream, "c", "p.>").await;
    self::consumer(&stream, "holder", "p.>").await;
    lead_together(&jetstream, &stream, "c").await;
    settle(&jetstream, &consumer, 100).await;
    // The killed server stays down until others lead both the stream and the
    // consumer: back earlier, it could lead the consumer and answer from its
    // own disk.
    let (killed, index) = cluster.kill_leader(STREAM).await;
    let jetstream = jetstream::new(cluster.connect().await);
    let patience = Patience::builder()
        .within(Duration::from_secs(30))
        .every(Duration::from_millis(50))
        .build();
    let replaced = patience.eventually(|| async {
        let Ok(stream) = jetstream.get_stream(STREAM).await else {
            return false;
        };
        let info = stream.cached_info().cluster.as_ref();
        let of_stream = info.and_then(|info| info.leader.clone());
        let of_consumer = consumer_leader(&stream, "c").await;
        [of_stream, of_consumer]
            .into_iter()
            .all(|leader| leader.is_some_and(|leader| leader != killed))
    });
    assert!(replaced.await, "no other server took over from {killed}");
    cluster.start_again(index).await;
    cluster.recovered(STREAM).await;
    let jetstream = jetstream::new(cluster.connect().await);
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    let led = eventually(|| async { consumer_leader(&stream, "c").await.is_some() });
    assert!(led.await, "no server leads the consumer");
    assert_eq!(owed(&stream, "c").await, (0, 0));
    assert_eq!(held(&stream).await, 100);
    let consumer: PullConsumer = stream.get_consumer("c").await.unwrap();
    nothing(&consumer, QUIET).await;
}

// 9

/// A pull request still waiting when its client stops listening takes no item.
#[rstest]
#[tokio::test]
async fn a_request_nobody_listens_for_takes_nothing(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let wait = Duration::from_secs(30);
    let consumer = stream
        .create_consumer(pulled("c", "p.>", wait))
        .await
        .unwrap();

    let gone = jetstream::new(server.connect().await);
    let theirs: PullConsumer = gone
        .get_stream(STREAM)
        .await
        .unwrap()
        .get_consumer("c")
        .await
        .unwrap();
    let request = theirs.batch().max_messages(3).expires(DUE * 3);
    let unread = request.messages().await.unwrap();
    let waits = eventually(|| async { stream.consumer_info("c").await.unwrap().num_waiting == 1 });
    assert!(waits.await, "the request does not wait");
    drop((unread, theirs));
    // Answered after the server has read that nobody listens.
    gone.query_account().await.unwrap();
    drop(gone);

    publish(&jetstream, "p.a", "1").await;
    let item = take(&consumer).await;
    assert_eq!(seen(&item), (1, 1), "at once, never given to the other");
}

// 10

#[rstest]
#[tokio::test]
async fn a_full_stream_refuses_and_keeps_what_it_has(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let mut limited = config(1);
    limited.max_bytes = 1_000;
    let stream = jetstream.create_stream(limited).await.unwrap();
    let consumer = consumer(&stream, "c", "p.>").await;
    let body = Bytes::from(vec![0; 400]);
    let send = async |id: &str| {
        let message = PublishMessage::build().message_id(id).payload(body.clone());
        let sent = jetstream.send_publish("p.a", message);
        sent.await.unwrap().await
    };
    send("1").await.unwrap();
    send("2").await.unwrap();

    let refused = send("3").await.unwrap_err();
    assert_eq!(code(&refused), Some(ErrorCode::STREAM_STORE_FAILED));
    assert!(
        refused
            .source()
            .unwrap()
            .to_string()
            .contains("maximum bytes")
    );
    let state = stream.get_info().await.unwrap().state;
    assert_eq!((state.first_sequence, state.messages), (1, 2));

    // The id of a refused item is not taken for stored.
    let item = take(&consumer).await;
    item.double_ack().await.unwrap();
    holds(&stream, 1).await;
    assert!(!send("3").await.unwrap().duplicate);
    assert_eq!(held(&stream).await, 2);
}

// 11

#[rstest]
#[tokio::test]
async fn only_some_calls_change_a_consumer_that_exists(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let long = Duration::from_secs(30);
    let config = pulled("c", "p.>", long);
    let consumer = stream.create_consumer_strict(config.clone()).await.unwrap();
    for body in ["1", "2", "3"] {
        publish(&jetstream, "p.a", body).await;
    }
    assert_eq!(pull(&consumer, 2, DUE).await.len(), 2);

    let settings = async || {
        let info = stream.consumer_info("c").await.unwrap();
        let config = info.config;
        (config.ack_wait, config.max_ack_pending)
    };
    // The same configuration again changes and loses nothing.
    stream.create_consumer_strict(config.clone()).await.unwrap();
    stream.create_consumer(config.clone()).await.unwrap();
    assert_eq!(settings().await, (long, 1_000));
    assert_eq!(owed(&stream, "c").await, (2, 1));

    let mut other = pulled("c", "p.>", WAIT);
    other.max_ack_pending = 1;
    let refused = stream.create_consumer_strict(other.clone()).await;
    let refused = refused.unwrap_err();
    assert_eq!(refused.kind(), ConsumerCreateStrictErrorKind::AlreadyExists);
    let kept: PullConsumer = stream
        .get_or_create_consumer("c", other.clone())
        .await
        .unwrap();
    assert_eq!(kept.cached_info().config.ack_wait, long);
    assert_eq!(settings().await, (long, 1_000));

    // `create_consumer` creates or updates. What is pending stays so, above
    // the new limit too, and waits the new ack wait.
    let since = Instant::now();
    stream.create_consumer(other).await.unwrap();
    assert_eq!(settings().await, (WAIT, 1));
    assert_eq!(owed(&stream, "c").await, (2, 1));
    let again = pull(&consumer, 2, WAIT * 3).await;
    let mut again: Vec<_> = again.iter().map(seen).collect();
    again.sort_unstable();
    assert_eq!(again, [(1, 2), (2, 2)]);
    assert!(since.elapsed() > WAIT / 2);

    // `update_consumer` changes one that exists, and creates none.
    let mut wider = pulled("c", "p.>", long);
    wider.max_ack_pending = 5;
    stream.update_consumer(wider).await.unwrap();
    assert_eq!(settings().await, (long, 5));
    let absent = stream.update_consumer(pulled("absent", "p.>", WAIT)).await;
    let absent = absent.unwrap_err();
    assert_eq!(absent.kind(), ConsumerUpdateErrorKind::DoesNotExist);
}

#[rstest]
#[case::alike(WAIT, 2)]
#[case::unlike(WAIT * 2, 1)]
#[tokio::test]
async fn two_clients_create_one_consumer_at_once(
    #[future(awt)] nats: Option<Nats>,
    #[case] other: Duration,
    #[case] succeed: usize,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let second = jetstream::new(server.connect().await);
    let theirs = second.get_stream(STREAM).await.unwrap();
    let (one, two) = tokio::join!(
        stream.create_consumer_strict(pulled("c", "p.>", WAIT)),
        theirs.create_consumer_strict(pulled("c", "p.>", other)),
    );
    let created = [one, two];
    let refused: Vec<_> = created.iter().filter_map(|it| it.as_ref().err()).collect();
    assert_eq!(created.len() - refused.len(), succeed);
    for error in refused {
        assert_eq!(error.kind(), ConsumerCreateStrictErrorKind::AlreadyExists);
    }
    assert_eq!(stream.get_info().await.unwrap().state.consumer_count, 1);
}

// 12

#[rstest]
#[tokio::test]
async fn deleting_a_consumer_releases_its_items_and_answers_for_it_no_more(
    #[future(awt)] nats: Option<Nats>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let gone = consumer(&stream, "gone", "p.>").await;
    let other = consumer(&stream, "other", "p.>").await;
    publish(&jetstream, "p.a", "1").await;
    publish(&jetstream, "p.a", "2").await;
    let item = take(&gone).await;
    take(&other).await.double_ack().await.unwrap();

    // A request that waits is told.
    let request = gone.batch().max_messages(5).expires(DUE);
    let mut waiting = request.messages().await.unwrap();
    assert_eq!(seen(&waiting.next().await.unwrap().unwrap()), (2, 1));
    let delete = stream.delete_consumer("gone");
    assert!(delete.await.unwrap().success);
    let told = waiting.next().await.unwrap().unwrap_err().to_string();
    assert!(
        told.contains("409") && told.contains("Consumer Deleted"),
        "{told}"
    );

    holds(&stream, 1).await;
    assert!(
        stream.get_raw_message(2).await.is_ok(),
        "the other holds it"
    );

    // A pull request made afterwards has no one to answer it.
    let request = gone.batch().max_messages(1).expires(DUE);
    let mut late = request.messages().await.unwrap();
    let told = late.next().await.unwrap().unwrap_err().to_string();
    assert!(told.contains("503"), "{told}");

    // Nor has an acknowledgement, which `ack` does not notice and
    // `double_ack` takes for its confirmation.
    item.ack().await.unwrap();
    item.double_ack().await.unwrap();
    let subject = item.reply.clone().unwrap();
    let answer = jetstream.client().request(subject, "+ACK".into()).await;
    let answer = answer.unwrap_err();
    assert_eq!(
        answer.kind(),
        async_nats::RequestErrorKind::NoResponders,
        "{answer}"
    );
}

// 13

#[rstest]
#[tokio::test]
async fn a_later_consumer_of_everything_also_holds_what_is_held(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let first = consumer(&stream, "first", "p.>").await;
    publish(&jetstream, "p.a", "1").await;
    let item = take(&first).await;

    let later = consumer(&stream, "later", "p.>").await;
    assert_eq!(
        later.cached_info().config.deliver_policy,
        consumer::DeliverPolicy::All
    );
    let mut new = pulled("new", "p.>", WAIT);
    new.deliver_policy = consumer::DeliverPolicy::New;
    let new = stream.create_consumer(new).await.unwrap();
    assert_eq!(owed(&stream, "new").await, (0, 0));

    let theirs = take(&later).await;
    assert_eq!(seen(&theirs), (1, 1));
    item.double_ack().await.unwrap();
    // The removal would follow the confirmation, so only a redelivery shows
    // that the item is still there.
    let theirs = take(&later).await;
    assert_eq!(seen(&theirs), (1, 2), "held for the later consumer");
    theirs.double_ack().await.unwrap();
    // The consumer of new items neither got nor holds it.
    holds(&stream, 0).await;
    assert_eq!(owed(&stream, "new").await, (0, 0));
    nothing(&new, Duration::from_millis(500)).await;
}
