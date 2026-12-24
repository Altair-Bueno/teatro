//! Silos leaving a directory kept in NATS, and telling each other who joins
//! and leaves.

use core::future::Future;
use core::time::Duration;
use std::time::Instant;

use async_nats::jetstream;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use duplicate::duplicate;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Silos;
use teatro::system::TopicApi;
use teatro_nats::link::Peer;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

use crate::server::Server;
use crate::server::Trio;
use crate::server::connect;
use crate::server::nats;
use crate::server::nats_cluster;
use crate::silo::LEASE;
use crate::silo::Plan;
use crate::silo::Shares;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::eventually;
use crate::silo::nats_directory;
use crate::silo::session;
use crate::silo::start;
use crate::silo::start_on;
use crate::tally::Bump;

/// A silo's stream of silo presence: hands every item to the test, and
/// refuses the first few.
///
/// Told of the silo in `holding` joining, it answers only once the test
/// says so, or drops the sender it was handed.
#[derive(Default, teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(writes)]
pub(crate) struct Watcher {
    pub(crate) seen: Option<UnboundedSender<Presence<Peer>>>,
    pub(crate) refusals: usize,
    pub(crate) holding: Option<(Peer, UnboundedSender<oneshot::Sender<()>>)>,
}

impl Watcher {
    pub(crate) const fn telling(seen: UnboundedSender<Presence<Peer>>) -> Self {
        Self {
            seen: Some(seen),
            refusals: 0,
            holding: None,
        }
    }
}

impl Grain for Watcher {
    type Interface = TopicApi<Silos<Peer>>;
    type Error = NoReply;
}

impl Pinned for Watcher {}

duplicate! {
[
    handle_trait maybe_send;
    [LocalHandle] [];
    [Handle] [+ Send];
]
impl<C> handle_trait<Publish<Silos<Peer>>, C> for Watcher {
    fn handle(
        &mut self,
        Publish(presence): Publish<Silos<Peer>>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        let held = match &self.holding {
            Some((silo, holds)) if joins(&presence) && presence.silo() == silo => {
                let (go, gone) = oneshot::channel();
                let _test_gone = holds.send(go);
                Some(gone)
            }
            _ => None,
        };
        if let Some(seen) = &self.seen {
            let _test_gone = seen.send(presence);
        }
        let answer = if let Some(left) = self.refusals.checked_sub(1) {
            self.refusals = left;
            Err(NoReply)
        } else {
            Ok(())
        };
        async move {
            if let Some(gone) = held {
                let _test_gone = gone.await;
            }
            answer
        }
    }
}}

/// What the silos of a cluster published, in the order it arrived.
pub(crate) struct Feed {
    told: UnboundedReceiver<Presence<Peer>>,
    heard: Vec<Presence<Peer>>,
}

impl Feed {
    pub(crate) fn new() -> (UnboundedSender<Presence<Peer>>, Self) {
        let (seen, told) = unbounded_channel();
        let heard = Vec::new();
        (seen, Self { told, heard })
    }

    /// The first event `wanted`, heard already or within `limit`.
    async fn within(
        &mut self,
        limit: Duration,
        wanted: impl Fn(&Presence<Peer>) -> bool,
    ) -> Option<Presence<Peer>> {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            if let Some(found) = self.heard.iter().find(|event| wanted(event)) {
                return Some(found.clone());
            }
            let event = tokio::time::timeout_at(deadline, self.told.recv()).await;
            self.heard.push(event.ok()??);
        }
    }

    /// The revision `silo` joined at.
    pub(crate) async fn joined(&mut self, silo: &Peer) -> u64 {
        let found = self
            .within(PATIENCE, |event| joins(event) && event.silo() == silo)
            .await;
        assert!(
            found.is_some(),
            "{silo:?} never joined, heard {:?}",
            self.heard
        );
        found.unwrap().revision()
    }

    /// The revision `silo` left at.
    pub(crate) async fn left(&mut self, silo: &Peer) -> u64 {
        let found = self
            .within(PATIENCE, |event| !joins(event) && event.silo() == silo)
            .await;
        assert!(
            found.is_some(),
            "{silo:?} never left, heard {:?}",
            self.heard
        );
        found.unwrap().revision()
    }

    /// Everything heard of `silo`, also what arrives within `limit`.
    async fn all(&mut self, limit: Duration, silo: &Peer) -> Vec<Presence<Peer>> {
        let _never = self.within(limit, |_| false).await;
        self.heard
            .iter()
            .filter(|event| event.silo() == silo)
            .cloned()
            .collect()
    }
}

const PATIENCE: Duration = Duration::from_secs(15);

const fn joins(event: &Presence<Peer>) -> bool {
    matches!(event, Presence::Joined { .. })
}

/// A silo of a cluster on `replicas` servers, publishing to `seen` if given.
fn plan(replicas: usize, seen: Option<&UnboundedSender<Presence<Peer>>>) -> Plan {
    Plan {
        hosts: true,
        shares: Shares::Nats(replicas),
        watcher: seen.map(|seen| Watcher::telling(seen.clone())),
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

/// The subject of what the directory remembers of `silo`.
fn member(silo: &Peer) -> String {
    let peer = hex::encode(postcard::to_allocvec(silo).unwrap());
    format!("teatro.directory.member.m{peer}")
}

/// The sequence of what the directory remembers of `silo`, if anything.
async fn remembered(server: &Server, silo: &Peer) -> Option<u64> {
    let stream = jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap();
    let found = stream.get_last_raw_message_by_subject(&member(silo)).await;
    match found {
        Ok(found) => (!found.payload.is_empty()).then_some(found.sequence),
        Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => None,
        Err(error) => panic!("{silo:?} could not be looked up: {error}"),
    }
}

/// Note that `silo`, about to be announced as joined, is leaving, as another
/// publisher would. Answers the sequence it was noted at.
async fn mark_leaving(server: &Server, silo: &Peer) -> u64 {
    const LEAVING: u8 = 2;
    const ANNOUNCING: u8 = 3;
    let jetstream = jetstream::new(server.connect().await);
    let stream = jetstream.get_stream("teatro-directory").await.unwrap();
    let found = stream
        .get_last_raw_message_by_subject(&member(silo))
        .await
        .unwrap();
    let mut record = found.payload.to_vec();
    assert_eq!(record[0], ANNOUNCING);
    record[0] = LEAVING;
    let written = jetstream.publish(member(silo), record.into()).await;
    written.unwrap().await.unwrap().sequence
}

/// End every session, as if they had all lapsed.
async fn lapse(server: &Server) {
    jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap()
        .purge()
        .filter("teatro.directory.session.>")
        .await
        .unwrap();
}

/// Publishes to `seen`, whose every item is refused.
fn refusing(seen: UnboundedSender<Presence<Peer>>) -> Plan {
    Plan {
        watcher: Some(Watcher {
            seen: Some(seen),
            refusals: usize::MAX,
            holding: None,
        }),
        ..plan(1, None)
    }
}

/// On one thread, so that the test hears everything the silo tells.
#[cfg(feature = "tracing")]
#[rstest]
#[tokio::test]
async fn silos_that_left_tell_no_failure(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (_recording, events) = crate::told::record();
    let leaving = Box::pin(start(&server, plan(1, None))).await;
    let _staying = Box::pin(start(&server, plan(1, None))).await;
    let bump = || Bump { by: 1, failures: 0 };
    assert!(eventually(|| async { ask(leaving.client, 3, bump()).await.is_ok() }).await);
    leaving.leave().await;
    let _before: Vec<String> = events.try_iter().collect();
    tokio::time::sleep(LEASE).await;
    let failed: Vec<String> = events
        .try_iter()
        .filter(|event| event.contains(crate::told::FAILED))
        .collect();
    assert!(failed.is_empty(), "{failed:#?}");
}

/// The silo keeps running, upkeep included, and must not come back.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_leave_end_their_session_at_once(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let leaving = Box::pin(start(&server, plan(1, None))).await;
    let _staying = Box::pin(start(&server, plan(1, None))).await;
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_are_announced_once_as_they_join_and_leave(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let first = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    feed.joined(&first.me).await;
    let second = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    let joined = feed.joined(&second.me).await;
    second.leave().await;
    let leaving = Instant::now();
    let left = feed.left(&second.me).await;
    assert!(
        leaving.elapsed() < session(),
        "told after {:?}",
        leaving.elapsed()
    );
    assert!(left > joined, "left at {left}, joined at {joined}");
    let quiet = LEASE * 3;
    assert_eq!(feed.all(quiet, &second.me).await.len(), 2);
    assert_eq!(feed.all(Duration::ZERO, &first.me).await.len(), 1);
}

/// The silo publishing presence leaves, so another one has to tell.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_publishing_silo_leaving_is_announced_by_another(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let first = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    let joined = feed.joined(&first.me).await;
    let second = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    feed.joined(&second.me).await;
    first.leave().await;
    let leaving = Instant::now();
    assert!(feed.left(&first.me).await > joined);
    assert!(
        leaving.elapsed() < session(),
        "told after {:?}",
        leaving.elapsed()
    );
}

/// Run a publishing silo in a runtime of its own, and kill that on `die`.
fn doomed(nats: String, plan: Plan, ready: oneshot::Sender<Peer>, die: oneshot::Receiver<()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let silo = Box::pin(start_on(connect(nats).await, plan)).await;
        ready.send(silo.me).unwrap();
        die.await.unwrap();
    });
    runtime.shutdown_background();
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_died_are_announced_even_if_they_were_publishing(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let (ready, set_up) = oneshot::channel();
    let (kill, die) = oneshot::channel();
    let (address, theirs) = (server.address(), plan(1, Some(&seen)));
    let dying = std::thread::spawn(move || doomed(address, theirs, ready, die));
    let dead = set_up.await.unwrap();
    let joined = feed.joined(&dead).await;
    let survivor = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    feed.joined(&survivor.me).await;
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    assert!(feed.left(&dead).await > joined);
}

/// Nobody publishes while silos come and go, for longer than the traces of
/// their sessions last.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_nobody_was_publishing_are_made_up_for(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let first = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    let leaving = Box::pin(start(&server, plan(1, None))).await;
    feed.joined(&first.me).await;
    let joined = feed.joined(&leaving.me).await;
    first.hush();
    first.leave().await;
    leaving.leave().await;
    let coming = Box::pin(start(&server, plan(1, None))).await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    let _second = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    feed.joined(&coming.me).await;
    assert!(feed.left(&leaving.me).await > joined);
    feed.left(&first.me).await;
}

/// Its session lapses, so it leaves and joins again, in that order.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_whose_session_lapsed_leave_before_they_join_again(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let silo = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    let joined = feed.joined(&silo.me).await;
    lapse(&server).await;
    let left = feed.left(&silo.me).await;
    assert!(left > joined, "left at {left}, joined at {joined}");
    let again = feed
        .within(PATIENCE, |event| joins(event) && event.revision() > left)
        .await;
    assert_eq!(
        again.map(|event| event.silo().clone()),
        Some(silo.me.clone())
    );
    let mut heard = feed.all(LEASE, &silo.me).await;
    heard.sort_by_key(Presence::revision);
    assert!(joins(heard.last().unwrap()), "{heard:?}");
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_the_topic_refused_come_again_under_their_revision(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let refusing = Plan {
        watcher: Some(Watcher {
            holding: None,
            seen: Some(seen),
            refusals: 2,
        }),
        ..plan(1, None)
    };
    let silo = Box::pin(start(&server, refusing)).await;
    feed.joined(&silo.me).await;
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while feed.all(Duration::ZERO, &silo.me).await.len() < 3
        && tokio::time::Instant::now() < deadline
    {
        feed.all(Duration::from_millis(100), &silo.me).await;
    }
    let heard = feed.all(LEASE, &silo.me).await;
    assert_eq!(heard.len(), 3, "{heard:?}");
    assert!(heard.iter().all(|event| *event == heard[0]), "{heard:?}");
}

/// The directory remembers no silo for good when nobody publishes.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_nobody_announced_are_forgotten(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let _staying = Box::pin(start(&server, plan(1, None))).await;
    let leaving = Box::pin(start(&server, plan(1, None))).await;
    assert_eq!(standing(&server, "member").await, 2);
    leaving.leave().await;
    assert!(
        eventually(|| async { standing(&server, "member").await == 1 }).await,
        "{} members remembered",
        standing(&server, "member").await
    );
}

/// The publishing silo told of itself, but went before it knew that it was
/// heard. A sweep then comes by while nobody publishes.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_may_have_been_heard_of_are_not_forgotten(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let first = Box::pin(start(&server, refusing(seen.clone()))).await;
    let joined = feed.joined(&first.me).await;
    first.hush();
    first.leave().await;
    let _staying = Box::pin(start(&server, plan(1, None))).await;
    let unheard = Box::pin(start(&server, plan(1, None))).await;
    unheard.leave().await;
    assert!(
        eventually(|| async { remembered(&server, &unheard.me).await.is_none() }).await,
        "no sweep came by"
    );
    let _second = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    let left = feed.left(&first.me).await;
    assert!(left > joined, "left at {left}, joined at {joined}");
}

/// Another publisher noted that the silo is leaving, and went before it told
/// the topic: nothing else would wake this one before its next recheck.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_changed_while_the_topic_was_told_are_looked_at_again(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (seen, mut before) = Feed::new();
    let first = Box::pin(start(&server, refusing(seen))).await;
    before.joined(&first.me).await;
    first.hush();
    first.leave().await;
    let (seen, mut feed) = Feed::new();
    let (holds, mut held) = unbounded_channel();
    let mut settings = nats_directory(1);
    settings.recheck_every = PATIENCE * 100;
    let watcher = Watcher {
        holding: Some((first.me.clone(), holds)),
        ..Watcher::telling(seen)
    };
    let second = Plan {
        watcher: Some(watcher),
        directory: Some((settings, LEASE / 2)),
        ..plan(1, None)
    };
    let _second = Box::pin(start(&server, second)).await;
    let go = tokio::time::timeout(PATIENCE, held.recv()).await;
    let go = go.unwrap().unwrap();
    let noted = mark_leaving(&server, &first.me).await;
    go.send(()).unwrap();
    assert_eq!(feed.left(&first.me).await, noted);
}

/// As above the last, but the silo joins again under another session, and
/// nobody publishes in between.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_may_have_been_heard_of_leave_before_they_join_again(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (seen, mut feed) = Feed::new();
    let first = Box::pin(start(&server, refusing(seen.clone()))).await;
    let joined = feed.joined(&first.me).await;
    first.hush();
    let before = remembered(&server, &first.me).await;
    lapse(&server).await;
    assert!(
        eventually(|| async { remembered(&server, &first.me).await > before }).await,
        "never joined again"
    );
    let _second = Box::pin(start(&server, plan(1, Some(&seen)))).await;
    let left = feed.left(&first.me).await;
    assert!(left > joined, "left at {left}, joined at {joined}");
    let again = feed
        .within(PATIENCE, |event| {
            joins(event) && *event.silo() == first.me && event.revision() > left
        })
        .await;
    assert!(again.is_some(), "never came back, heard {:?}", feed.heard);
}

/// Every silo publishes, and the server leading the stream dies over and
/// over: whoever hears it all must end up knowing who is there. A session may
/// lapse on the way, so the silo staying may leave and join again. Nothing
/// can be told while NATS has no leader, so the wait for a silo that left
/// starts once it has one.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn presence_survives_nats_losing_its_leaders(#[future(awt)] nats_cluster: Option<Trio>) {
    let Some(mut trio) = nats_cluster else { return };
    let (seen, mut feed) = Feed::new();
    let mut silos: Vec<Started> = Vec::new();
    for _ in 0..3 {
        silos.push(Box::pin(start_on(trio.connect().await, plan(3, Some(&seen)))).await);
    }
    for silo in &silos {
        feed.joined(&silo.me).await;
    }
    for _ in 0..2 {
        trio.crash_leader("teatro-directory", Duration::from_millis(700))
            .await;
        let leaving = silos.remove(0);
        leaving.leave().await;
        trio.recovered("teatro-directory").await;
        let joined = feed.joined(&leaving.me).await;
        assert!(feed.left(&leaving.me).await > joined);
    }
    let staying = silos[0].me.clone();
    let latest = |feed: &Feed| {
        let events = feed.heard.iter().filter(|event| *event.silo() == staying);
        events.max_by_key(|event| event.revision()).cloned()
    };
    let deadline = Instant::now() + PATIENCE;
    while !latest(&feed).is_some_and(|event| joins(&event)) {
        assert!(Instant::now() < deadline, "gone: {:?}", feed.heard);
        feed.all(LEASE / 10, &staying).await;
    }
}
