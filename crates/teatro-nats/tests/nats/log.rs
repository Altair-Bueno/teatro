//! The message log on a `JetStream` stream, driven turn by turn as a silo's
//! runtime would, and once by a silo that dies.

mod fence;
mod replay;

use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;
use std::path::Path;
use std::process::Command;

use async_nats::HeaderMap;
use async_nats::jetstream;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::StorageType;
use rstest::rstest;
use teatro::grain::GrainInterface;
use teatro::grain::Message;
use teatro::persistence::ChannelId;
use teatro::runtime::LocalDispatch;
use teatro::system::log::Append;
use teatro::system::log::ForgetEntries;
use teatro::system::log::Identify;
use teatro::system::log::Line;
use teatro::system::log::Lines;
use teatro::system::log::LogApi;
use teatro::system::log::Read;
use teatro::system::log::Unsettled;
use teatro::wire::Fingerprint;
use teatro_nats::log::LogConfig;
use teatro_nats::log::LogError;
use teatro_nats::log::NatsLog;
use teatro_test::Slot;
use teatro_tokio::Tokio;
use tokio::select;

use crate::server::Fate;
use crate::server::Server;
use crate::server::Trio;
use crate::server::UNDECIDED;
use crate::server::connect;
use crate::server::meddling;
use crate::server::nats;
use crate::server::nats_cluster;
use crate::server::posing;
use crate::server::withholding;

const STREAM: &str = "log";

type Request = <LogApi as GrainInterface>::Request;

/// One turn of the log.
async fn ask<M>(log: &mut NatsLog, msg: M) -> Result<M::Reply, LogError>
where
    M: Message<Reply: Send>,
    Request: From<M>,
{
    let mut slot = Slot::default();
    LocalDispatch::<(), Slot>::dispatch(log, msg.into(), &mut (), &mut slot).await?;
    Ok(slot.take().unwrap())
}

fn config() -> LogConfig {
    LogConfig::builder().stream(STREAM).build()
}

async fn open_as(client: async_nats::Client, config: &LogConfig) -> Result<NatsLog, LogError> {
    let binding = Tokio::current().unwrap();
    let seed = teatro_tokio::seed().unwrap();
    NatsLog::open(&jetstream::new(client), &binding, config, seed).await
}

async fn open(client: async_nats::Client) -> NatsLog {
    open_as(client, &config()).await.unwrap()
}

#[teatro::interface(name = "nats.log.target", version = 1, key = u32, placement = teatro::Anywhere)]
trait TargetApi {}

fn line(key: &[u8]) -> Line {
    Line {
        interface: Fingerprint::interface::<TargetApi>(),
        key: key.to_vec(),
    }
}

fn message(line: &Line, payload: &[u8]) -> Unsettled {
    Unsettled {
        line: line.clone(),
        message: Fingerprint::message::<Identify>(),
        payload: payload.to_vec(),
        expires: None,
    }
}

/// An append of one message for each of `payloads`.
fn append(line: &Line, payloads: &[&str]) -> Append {
    let messages = payloads.iter().map(|it| message(line, it.as_bytes()));
    Append {
        messages: messages.collect(),
    }
}

async fn stored(log: &mut NatsLog, line: &Line, payloads: &[&str]) -> u64 {
    let first = ask(log, append(line, payloads)).await.unwrap();
    first.unwrap()
}

async fn read(log: &mut NatsLog, line: &Line) -> Result<Vec<(u64, String)>, LogError> {
    let read = Read {
        line: line.clone(),
        from: 0,
        entries: NonZeroUsize::MAX,
        bytes: usize::MAX,
    };
    let entries = ask(log, read).await?.into_iter();
    Ok(entries
        .map(|entry| (entry.position, String::from_utf8(entry.payload).unwrap()))
        .collect())
}

/// What the entries of `line` carry, in order.
async fn payloads(log: &mut NatsLog, line: &Line) -> Vec<String> {
    let entries = read(log, line).await.unwrap().into_iter();
    entries.map(|(_, payload)| payload).collect()
}

async fn forget(log: &mut NatsLog, line: &Line, positions: RangeInclusive<u64>) {
    let line = line.clone();
    let forgotten = ask(log, ForgetEntries { line, positions }).await;
    forgotten.unwrap();
}

async fn identity(log: &mut NatsLog) -> (ChannelId, Option<u64>) {
    let identity = ask(log, Identify).await.unwrap();
    (identity.channel, identity.newest)
}

/// How many entries each line has.
async fn waiting(log: &mut NatsLog) -> Vec<usize> {
    let lines = Lines {
        after: None,
        limit: NonZeroUsize::MAX,
    };
    let page = ask(log, lines).await.unwrap();
    page.lines.iter().map(|waiting| waiting.entries).collect()
}

/// What every log promises, each scenario on a server of its own.
mod of_every_log {
    teatro_conformance::log_tests!(
        tokio::test,
        {
            let Some(server) = super::nats().await else {
                return;
            };
            async move || super::open(server.connect().await).await
        },
        super::renew
    );
}

async fn renew(log: &mut NatsLog) {
    log.renew_identity().await.unwrap();
}

fn commits(sent: &str) -> bool {
    sent.contains("Nats-Batch-Commit")
}

fn marks(sent: &str) -> bool {
    sent.contains("Teatro-Owner")
}

/// An append that fails for its sender was stored or was not: the identity
/// tells which, also where the answer to a mark is lost as well.
#[rstest]
#[case::never_arrived(Fate::Unsent, None)]
#[case::arrived(Fate::Unanswered, None)]
#[case::never_arrived_and_no_mark_either(Fate::Unsent, Some(Fate::Unsent))]
#[case::arrived_and_a_mark_unanswered(Fate::Unanswered, Some(Fate::Unanswered))]
#[tokio::test]
async fn the_identity_tells_what_became_of_an_unanswered_append(
    #[future(awt)] nats: Option<Server>,
    #[case] fate: Fate,
    #[case] of_mark: Option<Fate>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut log = open(connect(address).await).await;
    let line = line(b"a");
    let before = stored(&mut log, &line, &["one"]).await;
    let (channel, newest) = identity(&mut log).await;
    assert_eq!(newest, Some(before));

    meddler.fail(fate, commits);
    let failed = ask(&mut log, append(&line, &["two", "three"])).await;
    assert!(matches!(failed, Err(LogError::Request(_))), "{failed:?}");
    if let Some(fate) = of_mark {
        meddler.fail(fate, marks);
    }
    let arrived = fate == Fate::Unanswered;
    let newest = if arrived { before + 2 } else { before };
    assert_eq!(identity(&mut log).await, (channel, Some(newest)));

    let next = stored(&mut log, &line, &["four"]).await;
    assert!(next > newest);
    let mut expected = vec![(before, "one".to_owned())];
    if arrived {
        expected.push((before + 1, "two".to_owned()));
        expected.push((before + 2, "three".to_owned()));
    }
    expected.push((next, "four".to_owned()));
    assert_eq!(read(&mut log, &line).await.unwrap(), expected);
    // The stream holds what the log knew without listing it.
    let mut again = open(server.connect().await).await;
    assert_eq!(read(&mut again, &line).await.unwrap(), expected);
    assert_eq!(identity(&mut again).await, (channel, Some(next)));
}

/// The commit of an append that the channel gave up arrives after all.
#[rstest]
#[tokio::test]
async fn an_append_told_as_not_stored_is_refused_when_it_arrives(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, withheld) = withholding(&server, commits).await;
    let mut log = open(connect(address).await).await;
    let line = line(b"a");
    let (channel, newest) = identity(&mut log).await;
    assert_eq!(newest, None);
    select! {
        biased;
        answer = ask(&mut log, append(&line, &["late"])) => panic!("{answer:?}"),
        kept = withheld.kept => kept.unwrap(),
    }
    // Its turn was dropped.
    assert_eq!(identity(&mut log).await, (channel, None));
    withheld.pass.send(()).unwrap();
    let first = stored(&mut log, &line, &["next"]).await;
    let last = stored(&mut log, &line, &["last"]).await;
    assert_eq!(last, first + 1, "the late one got a position");
    let mut again = open(server.connect().await).await;
    assert_eq!(payloads(&mut again, &line).await, ["next", "last"]);
}

/// nats-server is killed with an append on its way.
#[rstest]
#[tokio::test]
async fn the_log_goes_on_after_nats_was_killed_during_an_append(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(mut server) = nats else { return };
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    let mut expected = Vec::new();
    for round in 0..3 {
        let sure = format!("{round} sure");
        stored(&mut log, &line, &[&sure]).await;
        expected.push(sure);
        let (channel, before) = identity(&mut log).await;
        let doubtful = format!("{round} doubtful");
        let (answer, ()) = tokio::join!(ask(&mut log, append(&line, &[&doubtful])), async {
            server.crash().await;
            server.restart().await;
        });
        let (after, newest) = identity(&mut log).await;
        assert_eq!(after, channel);
        if newest > before {
            expected.push(doubtful);
        } else {
            assert!(answer.is_err(), "{answer:?} is gone");
        }
        assert_eq!(payloads(&mut log, &line).await, expected);
    }
    let mut again = open(server.connect().await).await;
    assert_eq!(payloads(&mut again, &line).await, expected);
}

/// As above, on a replicated stream that loses its leader.
#[rstest]
#[tokio::test]
async fn the_log_settles_what_a_lost_leader_left_open(#[future(awt)] nats_cluster: Option<Trio>) {
    let Some(mut cluster) = nats_cluster else {
        return;
    };
    let config = LogConfig::builder().stream(STREAM).replicas(3).build();
    let mut log = open_as(cluster.connect().await, &config).await.unwrap();
    let line = line(b"a");
    let mut expected = Vec::new();
    for round in 0..3 {
        let sure = format!("{round} sure");
        stored(&mut log, &line, &[&sure]).await;
        expected.push(sure);
        let (channel, before) = identity(&mut log).await;
        let doubtful = format!("{round} doubtful");
        let (answer, ()) = tokio::join!(
            ask(&mut log, append(&line, &[&doubtful])),
            cluster.crash_leader(STREAM, Duration::ZERO)
        );
        cluster.recovered(STREAM).await;
        let (after, newest) = identity(&mut log).await;
        assert_eq!(after, channel);
        if newest > before {
            expected.push(doubtful);
        } else {
            assert!(answer.is_err(), "{answer:?} is gone");
        }
        assert_eq!(payloads(&mut log, &line).await, expected);
    }
    let mut again = open_as(cluster.connect().await, &config).await.unwrap();
    assert_eq!(payloads(&mut again, &line).await, expected);
}

#[rstest]
#[tokio::test]
async fn a_second_silo_takes_the_stream_over(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let line = line(b"a");
    let mut ousted = open(server.connect().await).await;
    stored(&mut ousted, &line, &["first"]).await;
    let (channel, newest) = identity(&mut ousted).await;
    let mut owner = open(server.connect().await).await;
    assert_eq!(identity(&mut owner).await, (channel, newest));

    let refused = ask(&mut ousted, append(&line, &["lost"])).await;
    assert!(matches!(refused, Err(LogError::Request(_))), "{refused:?}");
    for _ in 0..2 {
        let refused = ask(&mut ousted, Identify).await;
        assert!(matches!(refused, Err(LogError::TakenOver)), "{refused:?}");
    }
    let refused = ousted.renew_identity().await;
    assert!(matches!(refused, Err(LogError::TakenOver)), "{refused:?}");
    let refused = ask(&mut ousted, append(&line, &["lost"])).await;
    assert!(matches!(refused, Err(LogError::TakenOver)), "{refused:?}");

    stored(&mut owner, &line, &["second"]).await;
    assert_eq!(payloads(&mut owner, &line).await, ["first", "second"]);
}

/// The positions of the new stream are those of the old one, for other
/// messages, so the channel must hear of another identity before it uses one.
#[rstest]
#[tokio::test]
async fn a_stream_created_anew_gets_another_identity(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    stored(&mut log, &line, &["gone"]).await;
    let (channel, _) = identity(&mut log).await;
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    let settings = stream.cached_info().config.clone();
    jetstream.delete_stream(STREAM).await.unwrap();
    jetstream.create_stream(settings).await.unwrap();

    let refused = ask(&mut log, append(&line, &["refused"])).await;
    assert!(matches!(refused, Err(LogError::Request(_))), "{refused:?}");
    let refused = ask(&mut log, append(&line, &["refused"])).await;
    assert!(matches!(refused, Err(LogError::Replaced)), "{refused:?}");
    let (other, newest) = identity(&mut log).await;
    assert_ne!(other, channel);
    assert_eq!(newest, None);
    stored(&mut log, &line, &["next"]).await;
    assert_eq!(payloads(&mut log, &line).await, ["next"]);
    assert_eq!(identity(&mut log).await.0, other);
}

/// The stream lost the mark of the log and grew back to the length it had,
/// with other messages: its length alone says that nothing happened.
#[rstest]
#[case::with_an_older_mark_of_the_log(true)]
#[case::without_a_mark(false)]
#[tokio::test]
async fn a_stream_that_grew_back_gets_another_identity(
    #[future(awt)] nats: Option<Server>,
    #[case] marked: bool,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let mut log = open(server.connect().await).await;
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    let first = stream.get_raw_message(1).await.unwrap();
    let line = line(b"a");
    // Refused by the server, so that the log stores another mark.
    let refused = ask(&mut log, append(&line, &["x"; 1_001])).await;
    assert!(matches!(refused, Err(LogError::Request(_))), "{refused:?}");
    let (channel, _) = identity(&mut log).await;
    assert_eq!(stored(&mut log, &line, &["mine"]).await, 3);

    let settings = stream.cached_info().config.clone();
    jetstream.delete_stream(STREAM).await.unwrap();
    jetstream.create_stream(settings).await.unwrap();
    let mut headers = HeaderMap::new();
    headers.insert("Teatro-Message", "0000000000000007");
    let subject = format!("teatro.log.log.entry.{:016x}.k61", line.interface.get());
    let other = (subject, headers);
    let start = if marked {
        (first.subject.to_string(), first.headers)
    } else {
        other.clone()
    };
    for (subject, headers) in [start, other.clone(), other] {
        let sent = jetstream.publish_with_headers(subject, headers, "other".into());
        sent.await.unwrap().await.unwrap();
    }

    let refused = ask(&mut log, append(&line, &["refused"])).await;
    assert!(matches!(refused, Err(LogError::Request(_))), "{refused:?}");
    let (renewed, newest) = identity(&mut log).await;
    assert_ne!(renewed, channel);
    assert_eq!(newest, Some(3));
    let others = if marked { 2 } else { 3 };
    assert_eq!(payloads(&mut log, &line).await, vec!["other"; others]);
}

/// The stream was made anew before another log was opened on it, whose mark is
/// older than that of the first log for good.
#[rstest]
#[tokio::test]
async fn a_log_with_a_newer_mark_than_the_owner_learns_that_it_was_ousted(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let config = LogConfig::builder()
        .stream(STREAM)
        .settle_for(Duration::from_secs(1))
        .build();
    let mut ousted = open_as(server.connect().await, &config).await.unwrap();
    ousted.renew_identity().await.unwrap();
    identity(&mut ousted).await;
    jetstream.delete_stream(STREAM).await.unwrap();
    let mut owner = open(server.connect().await).await;
    let line = line(b"a");
    stored(&mut owner, &line, &["one", "two"]).await;

    let refused = ask(&mut ousted, append(&line, &["lost"])).await;
    assert!(matches!(refused, Err(LogError::Request(_))), "{refused:?}");
    let refused = ask(&mut ousted, Identify).await;
    assert!(matches!(refused, Err(LogError::TakenOver)), "{refused:?}");
    stored(&mut owner, &line, &["three"]).await;
    assert_eq!(payloads(&mut owner, &line).await, ["one", "two", "three"]);
}

/// The leader answers a write before it is done with the mark it expected.
#[rstest]
#[tokio::test]
async fn an_append_refused_as_the_last_write_is_undecided_is_sent_again(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut log = open(connect(address).await).await;
    let line = line(b"a");
    for _ in 0..3 {
        meddler.refuse(UNDECIDED, Fate::Unsent, commits);
    }
    let first = stored(&mut log, &line, &["one"]).await;
    assert_eq!(stored(&mut log, &line, &["two", "three"]).await, first + 1);
    assert_eq!(payloads(&mut log, &line).await, ["one", "two", "three"]);
}

/// Neither the mark just stored nor the append before may keep one out.
#[rstest]
#[tokio::test]
async fn a_cluster_takes_appends_one_straight_after_the_other(
    #[future(awt)] nats_cluster: Option<Trio>,
) {
    let Some(cluster) = nats_cluster else {
        return;
    };
    let config = LogConfig::builder().stream(STREAM).replicas(3).build();
    let line = line(b"a");
    let mut expected = Vec::new();
    for _ in 0..5 {
        let mut log = open_as(cluster.connect().await, &config).await.unwrap();
        for _ in 0..40 {
            let payload = expected.len().to_string();
            stored(&mut log, &line, &[&payload]).await;
            expected.push(payload);
        }
        assert_eq!(payloads(&mut log, &line).await, expected);
    }
}

/// As the stream counts from the start again, an append sent to the old one
/// may match the new one, where the next one of the same size was to go.
#[rstest]
#[tokio::test]
async fn another_append_at_the_awaited_position_is_not_taken_for_the_own(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut log = open(connect(address).await).await;
    let line = line(b"a");
    let (channel, _) = identity(&mut log).await;
    meddler.fail(Fate::Unsent, commits);
    let failed = ask(&mut log, append(&line, &["mine"])).await;
    assert!(matches!(failed, Err(LogError::Request(_))), "{failed:?}");
    let jetstream = jetstream::new(server.connect().await);
    let mut headers = HeaderMap::new();
    headers.insert("Teatro-Message", "0000000000000007");
    let subject = format!("teatro.log.log.entry.{:016x}.k61", line.interface.get());
    let other = jetstream.publish_with_headers(subject, headers, "other".into());
    other.await.unwrap().await.unwrap();

    let (renewed, _) = identity(&mut log).await;
    assert_ne!(
        renewed, channel,
        "the channel would take its message as stored"
    );
    assert_eq!(payloads(&mut log, &line).await, ["other"]);
}

fn copy(from: &Path, to: &Path) {
    let copied = Command::new("cp").arg("-R").arg(from).arg(to).status();
    assert!(copied.unwrap().success());
}

/// The server comes back with older files, as after a loss of power, and has
/// room for other messages at positions already given out.
#[rstest]
#[tokio::test]
async fn a_stream_that_lost_confirmed_entries_gets_another_identity(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(mut server) = nats else { return };
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    stored(&mut log, &line, &["kept"]).await;
    server.stop().await;
    let files = server.dir().join("data");
    let older = server.dir().join("older");
    copy(&files, &older);
    server.restart().await;
    let (channel, _) = identity(&mut log).await;
    // The first may fail, as the connection is new.
    while ask(&mut log, append(&line, &["lost"])).await.is_err() {
        identity(&mut log).await;
    }
    server.stop().await;
    std::fs::remove_dir_all(&files).unwrap();
    copy(&older, &files);
    server.restart().await;

    let refused = ask(&mut log, append(&line, &["refused"])).await;
    assert!(refused.is_err(), "{refused:?}");
    let (other, _) = identity(&mut log).await;
    assert_ne!(other, channel);
    stored(&mut log, &line, &["next"]).await;
    assert_eq!(payloads(&mut log, &line).await, ["kept", "next"]);
}

/// Somebody else deleted an entry: the log may leave it out only once it
/// knows that the stream does not have it.
#[rstest]
#[tokio::test]
async fn a_read_of_an_entry_that_is_gone_lists_the_stream_again(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    let first = stored(&mut log, &line, &["one", "two", "three"]).await;
    let jetstream = jetstream::new(server.connect().await);
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    stream.delete_message(first + 1).await.unwrap();
    assert_eq!(waiting(&mut log).await, [3]);
    assert_eq!(payloads(&mut log, &line).await, ["one", "three"]);
    assert_eq!(waiting(&mut log).await, [2]);
}

/// Forgetting an entry in the middle must not take older ones with it, and
/// one that is gone already is forgotten.
#[rstest]
#[tokio::test]
async fn forgetting_leaves_older_entries_and_repeats(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    let first = stored(&mut log, &line, &["1", "2", "3", "4", "5"]).await;
    let jetstream = jetstream::new(server.connect().await);
    let stream = jetstream.get_stream(STREAM).await.unwrap();
    stream.delete_message(first + 2).await.unwrap();
    forget(&mut log, &line, first + 1..=first + 2).await;
    assert_eq!(payloads(&mut log, &line).await, ["1", "4", "5"]);
    forget(&mut log, &line, first..=first + 3).await;
    assert_eq!(payloads(&mut log, &line).await, ["5"]);
    let mut again = open(server.connect().await).await;
    assert_eq!(payloads(&mut again, &line).await, ["5"]);
}

/// The limits of the server and of the settings refuse an append as a whole.
#[rstest]
#[tokio::test]
async fn an_append_over_a_limit_stores_nothing(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    let before = identity(&mut log).await;
    let many = ask(&mut log, append(&line, &["x"; 1_001])).await;
    assert!(matches!(many, Err(LogError::Request(_))), "{many:?}");
    assert_eq!(identity(&mut log).await, before);

    let large = Append {
        messages: vec![message(&line, b"x"), message(&line, &vec![0; 1 << 20])],
    };
    let large = ask(&mut log, large).await;
    assert!(matches!(large, Err(LogError::TooLarge)), "{large:?}");
    let long = ask(&mut log, append(&self::line(&[0; 257]), &["x"])).await;
    assert!(matches!(long, Err(LogError::TooLarge)), "{long:?}");
    assert_eq!(identity(&mut log).await, before);
    assert_eq!(waiting(&mut log).await, [0_usize; 0]);

    stored(&mut log, &line, &["x"; 1_000]).await;
    assert_eq!(waiting(&mut log).await, [1_000]);
}

#[rstest]
#[tokio::test]
async fn a_renewed_identity_stays(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut log = open(server.connect().await).await;
    let line = line(b"a");
    let first = stored(&mut log, &line, &["one"]).await;
    let (old, _) = identity(&mut log).await;
    let renewed = log.renew_identity().await.unwrap();
    assert_ne!(renewed, old);
    assert_eq!(identity(&mut log).await, (renewed, Some(first)));
    let mut again = open(server.connect().await).await;
    assert_eq!(identity(&mut again).await, (renewed, Some(first)));
    assert_eq!(payloads(&mut again, &line).await, ["one"]);
}

/// The servers stored the new identity, but the log does not know.
#[rstest]
#[tokio::test]
async fn a_log_whose_renewal_was_dropped_serves_nothing_until_it_is_asked_which_it_is(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut log = open(connect(address).await).await;
    let line = line(b"a");
    let first = stored(&mut log, &line, &["one"]).await;
    let (old, _) = identity(&mut log).await;
    let withheld = meddler.hold(marks);
    select! {
        biased;
        renewed = log.renew_identity() => panic!("{renewed:?}"),
        kept = withheld.kept => kept.unwrap(),
    }

    let late = ForgetEntries {
        line: line.clone(),
        positions: 0..=u64::MAX,
    };
    let refused = ask(&mut log, late).await;
    assert!(matches!(refused, Err(LogError::Replaced)), "{refused:?}");
    let (renewed, newest) = identity(&mut log).await;
    assert_ne!(renewed, old);
    assert_eq!(newest, Some(first));
    assert_eq!(payloads(&mut log, &line).await, ["one"]);
}

#[rstest]
#[case::in_memory("storage", |it: &mut stream::Config| it.storage = StorageType::Memory)]
#[case::other_subjects("subjects", |it: &mut stream::Config| it.subjects = vec!["other".into()])]
#[case::entries_expire("max_age", |it: &mut stream::Config| it.max_age = Duration::from_secs(60))]
#[case::no_batches("allow_atomic", |it: &mut stream::Config| it.allow_atomic_publish = false)]
#[tokio::test]
async fn an_unsuitable_stream_is_refused(
    #[future(awt)] nats: Option<Server>,
    #[case] setting: &str,
    #[case] change: fn(&mut stream::Config),
) {
    let Some(server) = nats else { return };
    let mut settings = stream::Config {
        name: STREAM.into(),
        subjects: vec!["teatro.log.log.>".into()],
        allow_rollup: true,
        allow_atomic_publish: true,
        ..Default::default()
    };
    change(&mut settings);
    let jetstream = jetstream::new(server.connect().await);
    let mut stream = jetstream.create_stream(settings).await.unwrap();
    let refused = open_as(server.connect().await, &config()).await;
    let Err(LogError::Unsuitable(of)) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(of, setting);
    assert_eq!(stream.info().await.unwrap().state.last_sequence, 0);
}

#[rstest]
#[tokio::test]
async fn an_older_server_is_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (address, _task) = posing(&server, "2.12.9").await;
    let refused = open_as(connect(address).await, &config()).await;
    assert!(matches!(refused, Err(LogError::OldServer)), "{refused:?}");
}
