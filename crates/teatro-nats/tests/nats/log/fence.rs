//! What the message log needs from nats-server, asked without the log: were
//! one of these to change, the log would lose or repeat messages.

use core::error::Error as _;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::header::NATS_BATCH_COMMIT;
use async_nats::header::NATS_BATCH_COMMIT_FINAL;
use async_nats::header::NATS_BATCH_ID;
use async_nats::header::NATS_BATCH_SEQUENCE;
use async_nats::header::NATS_EXPECTED_LAST_SEQUENCE;
use async_nats::header::NATS_EXPECTED_LAST_SUBJECT_SEQUENCE;
use async_nats::jetstream;
use async_nats::jetstream::Context;
use async_nats::jetstream::Error;
use async_nats::jetstream::ErrorCode;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::Stream;
use bytes::Bytes;
use rstest::rstest;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsCluster;
use teatro_fixtures::nats;
use teatro_fixtures::nats_cluster;

const STREAM: &str = "probed";
const ENTRY: &str = "probed.entry";
const MARK: &str = "probed.mark";

async fn created(jetstream: &Context, replicas: usize) -> Stream {
    let config = stream::Config {
        name: STREAM.into(),
        subjects: vec!["probed.>".into()],
        num_replicas: replicas,
        allow_atomic_publish: true,
        allow_rollup: true,
        ..Default::default()
    };
    jetstream.create_stream(config).await.unwrap()
}

/// What became of a write: the sequence it was given, or why it was refused.
type Outcome = Result<u64, ErrorCode>;

/// Send `count` messages as the batch `id`, but its last, that is the commit.
async fn stage(jetstream: &Context, id: &str, count: u64, expected: u64) {
    for at in 1..count {
        let headers = headers(id, at, expected);
        let client = jetstream.client();
        let sent = client.publish_with_headers(ENTRY, headers, Bytes::from(at.to_string()));
        sent.await.unwrap();
    }
}

fn headers(id: &str, at: u64, expected: u64) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(NATS_BATCH_ID, id);
    headers.insert(NATS_BATCH_SEQUENCE, at.to_string());
    if at == 1 {
        headers.insert(NATS_EXPECTED_LAST_SEQUENCE, expected.to_string());
    }
    headers
}

/// Send the last of `count` messages of the batch `id`.
async fn commit(jetstream: &Context, id: &str, count: u64, expected: u64) -> Outcome {
    let mut headers = headers(id, count, expected);
    headers.insert(NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL);
    sent(jetstream, ENTRY, headers).await
}

async fn append(jetstream: &Context, id: &str, count: u64, expected: u64) -> Outcome {
    stage(jetstream, id, count, expected).await;
    commit(jetstream, id, count, expected).await
}

async fn mark(jetstream: &Context, last: u64, last_mark: u64) -> Outcome {
    let mut headers = HeaderMap::new();
    headers.insert("Nats-Rollup", "sub");
    headers.insert(NATS_EXPECTED_LAST_SEQUENCE, last.to_string());
    headers.insert(NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, last_mark.to_string());
    sent(jetstream, MARK, headers).await
}

async fn sent(jetstream: &Context, subject: &'static str, headers: HeaderMap) -> Outcome {
    let body = Bytes::from_static(b"last");
    let answer = jetstream.publish_with_headers(subject, headers, body);
    let answer = answer.await.unwrap().await;
    answer.map(|ack| ack.sequence).map_err(|error| {
        let refusal = error.source().and_then(|it| it.downcast_ref::<Error>());
        refusal.unwrap_or_else(|| panic!("{error}")).error_code()
    })
}

/// The last sequence of the stream and how many messages it holds.
async fn state(stream: &Stream) -> (u64, u64) {
    let state = stream.get_info().await.unwrap().state;
    (state.last_sequence, state.messages)
}

/// The mark settles a doubt: what was sent before it and expects an older last
/// sequence is refused, however late it arrives, and whichever part of it.
#[rstest]
#[tokio::test]
async fn an_append_that_arrives_after_the_mark_is_refused(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    assert_eq!(append(&jetstream, "a", 3, 0).await, Ok(3));

    stage(&jetstream, "half", 3, 3).await;
    assert_eq!(mark(&jetstream, 3, 0).await, Ok(4));
    let refused = Err(ErrorCode::STREAM_WRONG_LAST_SEQUENCE);
    assert_eq!(commit(&jetstream, "half", 3, 3).await, refused);
    assert_eq!(append(&jetstream, "whole", 1, 3).await, refused);
    assert_eq!(append(&jetstream, "above", 2, 5).await, refused);
    assert_eq!(state(&stream).await, (4, 4));

    assert_eq!(mark(&jetstream, 3, 4).await, refused);
    assert_eq!(mark(&jetstream, 4, 0).await, refused);
    assert_eq!(mark(&jetstream, 4, 4).await, Ok(5));
    assert_eq!(state(&stream).await, (5, 4), "a mark replaces the last one");
    assert_eq!(append(&jetstream, "b", 2, 5).await, Ok(7));
}

/// An append names the mark it expects, on a single server and on several.
async fn expects_the_mark(jetstream: &Context, replicas: usize) {
    let stream = created(jetstream, replicas).await;
    assert_eq!(mark(jetstream, 0, 0).await, Ok(1));
    let append = async |id: &'static str, last: u64, last_mark: u64| {
        for at in 1..=2 {
            let mut headers = headers(id, at, last);
            if at == 1 {
                headers.insert(NATS_EXPECTED_LAST_SUBJECT_SEQUENCE, last_mark.to_string());
                headers.insert("Nats-Expected-Last-Subject-Sequence-Subject", MARK);
                let client = jetstream.client();
                let staged = client.publish_with_headers(ENTRY, headers, Bytes::new());
                staged.await.unwrap();
            } else {
                headers.insert(NATS_BATCH_COMMIT, NATS_BATCH_COMMIT_FINAL);
                return sent(jetstream, ENTRY, headers).await;
            }
        }
        unreachable!()
    };
    let decided = async |id: &'static str, last: u64, last_mark: u64| loop {
        let outcome = append(id, last, last_mark).await;
        if outcome != Err(ErrorCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT) {
            return outcome;
        }
    };
    let refused = Err(ErrorCode::STREAM_WRONG_LAST_SEQUENCE);
    assert_eq!(decided("none", 1, 0).await, refused);
    assert_eq!(decided("newer", 1, 2).await, refused);
    assert_eq!(state(&stream).await, (1, 1));
    // The id of a batch that was refused is free again.
    assert_eq!(decided("none", 1, 1).await, Ok(3));
    assert_eq!(decided("next", 3, 1).await, Ok(5));
}

#[rstest]
#[tokio::test]
async fn an_append_that_expects_another_mark_is_refused(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    expects_the_mark(&jetstream::new(server.connect().await), 1).await;
}

#[rstest]
#[tokio::test]
async fn a_cluster_refuses_an_append_that_expects_another_mark(
    #[future(awt)] nats_cluster: Option<NatsCluster>,
) {
    let Some(cluster) = nats_cluster else {
        return;
    };
    expects_the_mark(&jetstream::new(cluster.connect().await), 3).await;
}

/// As above, where the leader that took the mark is not the one that gets the
/// append.
#[rstest]
#[tokio::test]
async fn a_new_leader_refuses_an_append_older_than_the_mark(
    #[future(awt)] nats_cluster: Option<NatsCluster>,
) {
    let Some(mut cluster) = nats_cluster else {
        return;
    };
    let jetstream = jetstream::new(cluster.connect().await);
    created(&jetstream, 3).await;
    assert_eq!(append(&jetstream, "a", 3, 0).await, Ok(3));
    let refused = append(&jetstream, "early", 2, 1).await;
    assert_eq!(refused, Err(ErrorCode::STREAM_WRONG_LAST_SEQUENCE));
    assert_eq!(mark(&jetstream, 3, 0).await, Ok(4));

    cluster.crash_leader(STREAM, Duration::ZERO).await;
    cluster.recovered(STREAM).await;
    let jetstream = jetstream::new(cluster.connect().await);
    let refused = append(&jetstream, "late", 3, 3).await;
    assert_eq!(refused, Err(ErrorCode::STREAM_WRONG_LAST_SEQUENCE));
    assert_eq!(append(&jetstream, "b", 2, 4).await, Ok(6));
}

/// Part of a batch is nothing, and does not keep others out.
#[rstest]
#[tokio::test]
async fn a_batch_cut_short_stores_nothing(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let other = jetstream::new(server.connect().await);
    stage(&other, "cut", 3, 0).await;
    other.client().flush().await.unwrap();
    drop(other);
    assert_eq!(state(&stream).await, (0, 0));
    assert_eq!(append(&jetstream, "next", 2, 0).await, Ok(2));
    let gap = commit(&jetstream, "unknown", 3, 2).await;
    assert_eq!(gap, Err(ErrorCode::ATOMIC_PUBLISH_INCOMPLETE_BATCH));
    assert_eq!(state(&stream).await, (2, 2));
}

/// Positions must not turn back once the entries that had them are gone.
#[rstest]
#[case::the_newest_deleted(false, false)]
#[case::the_newest_purged(true, false)]
#[case::everything_purged(true, true)]
#[tokio::test]
async fn the_last_sequence_outlives_its_message_and_a_crash(
    #[future(awt)] nats: Option<Nats>,
    #[case] purges: bool,
    #[case] everything: bool,
) {
    let Some(mut server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    assert_eq!(append(&jetstream, "a", 3, 0).await, Ok(3));
    if everything {
        stream.purge().await.unwrap();
    } else if purges {
        stream.purge().filter(ENTRY).sequence(4).await.unwrap();
    } else {
        assert!(stream.delete_message(3).await.unwrap());
    }
    assert_eq!(state(&stream).await.0, 3);
    server.crash().await;
    server.restart().await;
    let jetstream = jetstream::new(server.connect().await);
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    assert_eq!(state(&stream).await.0, 3);
    assert_eq!(append(&jetstream, "b", 1, 3).await, Ok(4));
}

/// A batch above the limit of the server is refused as a whole.
#[rstest]
#[case::by_one(1_001)]
#[case::by_more(1_500)]
#[tokio::test]
async fn a_batch_above_the_limit_stores_nothing(
    #[future(awt)] nats: Option<Nats>,
    #[case] count: u64,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    let refused = append(&jetstream, "large", count, 0).await;
    assert_eq!(refused, Err(ErrorCode::ATOMIC_PUBLISH_TOO_LARGE_BATCH));
    assert_eq!(state(&stream).await, (0, 0));
    assert_eq!(append(&jetstream, "full", 1_000, 0).await, Ok(1_000));
}

/// Forgetting the oldest entries of a line must leave the next one.
#[rstest]
#[tokio::test]
async fn a_purge_keeps_the_message_at_its_sequence(#[future(awt)] nats: Option<Nats>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let stream = created(&jetstream, 1).await;
    assert_eq!(append(&jetstream, "a", 3, 0).await, Ok(3));
    let purged = stream.purge().filter(ENTRY).sequence(3).await.unwrap();
    assert_eq!(purged.purged, 2);
    assert!(stream.get_raw_message(2).await.is_err());
    assert!(stream.get_raw_message(3).await.is_ok());
}
