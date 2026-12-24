//! What a silo does with its session in the directory at each age, and when
//! starting one fails, by a clock the test steps. Every record outlives the
//! test by far, so nothing rests on when the server expires them.

use alloc::borrow::Cow;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream;
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::DirectoryError;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::link::Peer;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_silo::Seed;
use teatro_test::Shared;
use teatro_test::Stage;
use tokio::sync::oneshot;

use crate::clock::PAUSE;
use crate::clock::PAUSES;
use crate::clock::RESEND_FOR;
use crate::clock::Stepped;
use crate::clock::answered;
use crate::server::Fate;
use crate::server::Meddler;
use crate::server::Server;
use crate::server::UNDECIDED;
use crate::server::connect;
use crate::server::meddling;
use crate::server::nats;

const LEFT: Peer = Peer {
    name: Cow::Borrowed("left"),
    incarnation: 1,
};
const RIGHT: Peer = Peer {
    name: Cow::Borrowed("right"),
    incarnation: 2,
};

const LEASE: Duration = Duration::from_secs(100);
const RENEW_EVERY: Duration = Duration::from_secs(20);
const COALESCE: Duration = Duration::from_secs(10);
const ALLOWANCE: Duration = Duration::from_secs(50);
/// The age from which a session is not renewed any more: the lease, the
/// renewal period and [`COALESCE`].
const LATE: Duration = Duration::from_secs(130);
/// From [`COALESCE`] to [`LATE`].
const RENEWABLE: Duration = Duration::from_secs(120);
/// How long a claim, a release or a lookup may take.
const REQUEST: Duration = Duration::from_secs(5);
/// From [`LATE`] to [`OVER`].
const MARGIN: Duration = Duration::from_secs(200);
/// The age at which a session is over.
const OVER: Duration = Duration::from_secs(330);

/// One silo's directory, asked without a silo around it, on a clock of its
/// own.
struct Member {
    clock: Stepped,
    directory: Stage<NatsDirectory<Peer, Postcard>>,
}

type Renewed = Result<Result<Term, Superseded>, NoReply>;

/// Another session was started for the silo.
fn restarted(renewed: Renewed) -> bool {
    matches!(renewed, Ok(Ok(term)) if term != Term::OPENING)
}

impl Member {
    async fn try_open(
        nats: async_nats::Client,
        me: Peer,
        name: Option<&str>,
        seed: Seed,
    ) -> Result<Self, DirectoryError> {
        Self::try_open_resending(nats, me, name, seed, RESEND_FOR).await
    }

    async fn try_open_resending(
        nats: async_nats::Client,
        me: Peer,
        name: Option<&str>,
        seed: Seed,
        resend_for: Duration,
    ) -> Result<Self, DirectoryError> {
        let mut jetstream = jetstream::new(nats);
        jetstream.set_timeout(Duration::from_secs(60));
        let cluster = ClusterConfig::builder()
            .lease(LEASE)
            .renew_every(RENEW_EVERY)
            .maybe_name(name.map(ToOwned::to_owned))
            .build();
        let settings = DirectoryConfig::builder()
            .coalesce(COALESCE)
            .ttl_margin(MARGIN)
            .start_allowance(ALLOWANCE)
            .request_timeout(REQUEST)
            .resend_every(PAUSE)
            .resend_for(resend_for)
            .marker_ttl(Duration::from_secs(600))
            .build();
        let clock = Stepped::new();
        let directory =
            NatsDirectory::open(jetstream, &me, &clock, Postcard, seed, &cluster, &settings);
        let directory = Stage::with(directory.await?, ());
        Ok(Self { clock, directory })
    }

    /// Open the directory as a silo that has not renewed yet, and is known
    /// under the name in its address.
    async fn open(nats: async_nats::Client, me: Peer) -> Self {
        let name = me.name.clone();
        let opened = Self::try_open(nats, me, Some(&name), teatro_tokio::seed().unwrap());
        opened.await.unwrap()
    }

    /// [`open`](Self::open), and renew at once, on the record just written.
    async fn join(nats: async_nats::Client, me: Peer) -> Self {
        let mut member = Self::open(nats, me).await;
        assert_eq!(member.renew().await, Ok(Ok(Term::OPENING)));
        member
    }

    async fn ask<M>(&mut self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message,
        <DirectoryApi<Bytes, Peer> as GrainInterface>::Request: From<M>,
    {
        self.directory.on(msg).run_async::<Shared>().await.result
    }

    async fn renew(&mut self) -> Renewed {
        self.ask(Renew { lease: LEASE }).await
    }

    async fn leave(&mut self) -> Result<(), NoReply> {
        self.ask(Leave).await
    }

    async fn advertise(&mut self) -> Result<(), NoReply> {
        self.ask(Advertise {
            interface: Fingerprint::from(7),
            version: 1,
            eligible: Eligible::AnyKey,
            hosting: Hosting::Open,
            sharing: Sharing::One,
        })
        .await
    }

    async fn claim(&mut self, key: &'static str) -> Result<Result<(), Claimed<Peer>>, NoReply> {
        let key = Bytes::from_static(key.as_bytes());
        self.ask(Claim::new(Fingerprint::from(7), key, ClaimNumber(1)))
            .await
    }

    async fn release(&mut self, key: &'static str) -> Result<(), NoReply> {
        self.ask(Release {
            interface: Fingerprint::from(7),
            key: Bytes::from_static(key.as_bytes()),
            number: ClaimNumber(1),
        })
        .await
    }

    async fn locate(&mut self, key: &'static str) -> Result<Located<Peer>, NoReply> {
        self.ask(Locate::<Bytes, Peer>::new(
            Fingerprint::from(7),
            1,
            Bytes::from_static(key.as_bytes()),
        ))
        .await
    }
}

/// The directory's stream, as an operator reaches it.
struct Ledger {
    jetstream: jetstream::Context,
    stream: stream::Stream,
}

impl Ledger {
    async fn of(server: &Server) -> Self {
        let jetstream = jetstream::new(server.connect().await);
        let stream = jetstream.get_stream("teatro-directory").await.unwrap();
        Self { jetstream, stream }
    }

    /// The sessions there were, as those that stand and those marked ended.
    async fn sessions(&self) -> (Vec<String>, Vec<String>) {
        let filter = "teatro.directory.session.>";
        let subjects = self.stream.info_with_subjects(filter).await.unwrap();
        let subjects: Vec<_> = subjects.map(|found| found.unwrap().0).collect().await;
        let (mut standing, mut ended) = (Vec::new(), Vec::new());
        for subject in subjects {
            let last = self.last(&subject).await;
            if last.headers.get("KV-Operation").is_some() {
                ended.push(subject);
            } else {
                standing.push(subject);
            }
        }
        (standing, ended)
    }

    /// How many sessions stand, and how many are marked ended.
    async fn counted(&self) -> (usize, usize) {
        let (standing, ended) = self.sessions().await;
        (standing.len(), ended.len())
    }

    /// The only session that stands.
    async fn session(&self) -> String {
        let (standing, _) = self.sessions().await;
        let [session] = standing.as_slice() else {
            panic!("sessions {standing:?} stand");
        };
        session.clone()
    }

    async fn last(&self, subject: &str) -> StreamMessage {
        let last = self.stream.get_last_raw_message_by_subject(subject).await;
        last.unwrap()
    }

    /// Whether nobody ever claimed `key`.
    async fn unclaimed(&self, key: &str) -> bool {
        let claim = format!(
            "teatro.directory.claim.0000000000000007.k{}",
            hex::encode(key)
        );
        let last = self.stream.get_last_raw_message_by_subject(&claim).await;
        last.is_err_and(|error| error.kind() == LastRawMessageErrorKind::NoMessageFound)
    }

    /// Mark `session` as ended from outside, as another silo does.
    async fn mark(&self, session: &str) {
        let mut headers = HeaderMap::new();
        headers.insert("KV-Operation", "PURGE");
        let marked = self
            .jetstream
            .publish_with_headers(session.to_owned(), headers, Bytes::new());
        marked.await.unwrap().await.unwrap();
    }

    /// Renew `session` from outside, as a renewal does that lands after its
    /// silo gave up on it. Tells its sequence.
    async fn land(&self, session: &str) -> u64 {
        let last = self.last(session).await;
        let mut headers = HeaderMap::new();
        headers.insert("Nats-TTL", "330");
        let landed = self
            .jetstream
            .publish_with_headers(session.to_owned(), headers, last.payload);
        landed.await.unwrap().await.unwrap().sequence
    }
}

/// Wait until a message was held back, which a broken directory may never send.
async fn kept(kept: oneshot::Receiver<()>) {
    let kept = tokio::time::timeout(Duration::from_secs(60), kept).await;
    assert!(matches!(kept, Ok(Ok(()))), "it was never sent");
}

/// How long the last message of a subject lasts, in seconds.
fn lasts(message: &StreamMessage) -> u64 {
    let ttl = message.headers.get("Nats-TTL").unwrap();
    ttl.as_str().parse().unwrap()
}

/// The server may erase a renewal it confirms just as the session expires, so
/// none is sent any more; claims hold, as turns may still be running.
#[rstest]
#[tokio::test]
async fn late_sessions_are_left_as_they_are(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = Member::join(server.connect().await, LEFT).await;
    assert_eq!(left.claim("k").await, Ok(Ok(())));
    let ledger = Ledger::of(&server).await;
    let session = ledger.session().await;
    let before = ledger.last(&session).await.sequence;
    left.clock.step(LATE);
    assert_eq!(left.renew().await, Err(NoReply));
    assert_eq!(left.advertise().await, Err(NoReply));
    assert_eq!(ledger.last(&session).await.sequence, before);
    let mut right = Member::join(server.connect().await, RIGHT).await;
    assert_eq!(right.claim("k").await, Ok(Err(Claimed(LEFT))));
}

/// The session may have expired while the acknowledgement was on its way.
#[rstest]
#[tokio::test]
async fn renewals_acknowledged_once_the_session_is_over_do_not_count(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    left.clock.step(COALESCE);
    let clock = left.clock.clone();
    let withheld = meddler.hold(|sent| sent.contains(".session."));
    let (renewed, ()) = tokio::join!(left.renew(), async {
        kept(withheld.kept).await;
        clock.step(OVER);
        withheld.pass.send(()).unwrap();
    });
    assert_eq!(renewed, Err(NoReply));
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
}

/// By the clock of the silo, though the server still keeps the record.
#[rstest]
#[tokio::test]
async fn sessions_end_at_their_full_length(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = Member::join(server.connect().await, LEFT).await;
    assert_eq!(left.claim("k").await, Ok(Ok(())));
    let ledger = Ledger::of(&server).await;
    let session = ledger.session().await;
    left.clock.step(OVER);
    assert_eq!(left.advertise().await, Err(NoReply));
    assert_eq!(ledger.session().await, session);
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
    assert_eq!(ledger.sessions().await.1, [session]);
    let mut right = Member::join(server.connect().await, RIGHT).await;
    assert_eq!(right.claim("k").await, Ok(Ok(())));
}

/// The NATS client sends what it queued during an outage once it is back,
/// also a renewal its silo has given up on.
#[rstest]
#[tokio::test]
async fn renewals_that_landed_unconfirmed_are_adopted_until_it_is_late(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut left = Member::join(server.connect().await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    let session = ledger.session().await;
    left.clock.step(COALESCE);
    let landed = ledger.land(&session).await;
    assert_eq!(left.renew().await, Ok(Ok(Term::OPENING)));
    assert!(ledger.last(&session).await.sequence > landed);
    left.clock.step(LATE);
    let landed = ledger.land(&session).await;
    assert_eq!(left.renew().await, Err(NoReply));
    assert_eq!(ledger.last(&session).await.sequence, landed);
    left.clock.step(MARGIN);
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
}

/// Adopting a renewal takes a while, in which the session may become too old
/// for another.
#[rstest]
#[tokio::test]
async fn adopted_renewals_are_not_written_over_once_it_is_late(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    let session = ledger.session().await;
    left.clock.step(COALESCE);
    let landed = ledger.land(&session).await;
    let clock = left.clock.clone();
    let withheld = meddler.hold(|sent| sent.contains(".session."));
    let (renewed, ()) = tokio::join!(left.renew(), async {
        kept(withheld.kept).await;
        clock.step(RENEWABLE);
        withheld.pass.send(()).unwrap();
    });
    assert_eq!(renewed, Err(NoReply));
    assert_eq!(ledger.last(&session).await.sequence, landed);
}

/// Only the session of a silo that may not have started yet bounds claims.
#[rstest]
#[tokio::test]
async fn sessions_started_after_a_lapse_do_not_bound_claims(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = Member::open(server.connect().await, LEFT).await;
    left.clock.step(OVER + ALLOWANCE);
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
    left.clock.step(COALESCE + ALLOWANCE);
    assert_eq!(left.claim("k").await, Ok(Ok(())));
}

/// A silo counts its own lease from when it starts, however long after it
/// opened the directory, so what it claims late could outlast its session.
#[rstest]
#[tokio::test]
async fn silos_that_start_late_claim_nothing_before_they_renew(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut left = Member::open(server.connect().await, LEFT).await;
    left.clock.step(Duration::from_millis(59_999));
    assert_eq!(left.claim("a").await, Ok(Ok(())));
    left.clock.step(Duration::from_millis(1));
    assert_eq!(left.claim("b").await, Err(NoReply));
    assert!(Ledger::of(&server).await.unclaimed("b").await);
    assert_eq!(left.renew().await, Ok(Ok(Term::OPENING)));
    assert_eq!(left.claim("b").await, Ok(Ok(())));
}

/// Every record lasts as long as the silo counts on it, so those written
/// before a renewal counted cover the allowance.
#[rstest]
#[tokio::test]
async fn opening_sessions_last_an_allowance_longer(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = Member::open(server.connect().await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    let session = ledger.session().await;
    let opening = (OVER + ALLOWANCE).as_secs();
    assert_eq!(lasts(&ledger.last(&session).await), opening);
    left.clock.step(LATE);
    assert_eq!(left.advertise().await, Ok(()));
    assert_eq!(lasts(&ledger.last(&session).await), opening);
    left.clock.step(LATE + ALLOWANCE);
    assert_eq!(left.renew().await, Err(NoReply));
    left.clock.step(MARGIN);
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
    let session = ledger.session().await;
    assert_eq!(lasts(&ledger.last(&session).await), OVER.as_secs());
    assert_eq!(left.leave().await, Ok(()));

    let mut right = Member::open(server.connect().await, RIGHT).await;
    let session = ledger.session().await;
    for expected in [opening, OVER.as_secs()] {
        right.clock.step(COALESCE);
        assert_eq!(right.renew().await, Ok(Ok(Term::OPENING)));
        assert_eq!(lasts(&ledger.last(&session).await), expected);
    }
}

/// The records a starting session writes, one after the other.
#[derive(Debug, Clone, Copy)]
enum Write {
    Session,
    Name,
    Member,
}

impl Write {
    /// Have the next one fail.
    fn fails(self, meddler: &Meddler, fate: Fate) {
        meddler.fail(
            fate,
            match self {
                Self::Session => begins,
                Self::Name => |sent| sent.contains(".name."),
                Self::Member => |sent| sent.contains(".member."),
            },
        );
    }
}

/// Whether what was sent is the first record of a session.
fn begins(sent: &str) -> bool {
    let first = "Nats-Expected-Last-Subject-Sequence: 0\r\n";
    sent.contains(".session.") && sent.contains(first) && !ends(sent)
}

/// Whether what was sent marks a record as gone.
fn ends(sent: &str) -> bool {
    sent.contains("KV-Operation")
}

/// What a silo asks for after its session could not be started.
#[derive(Debug, Clone, Copy)]
enum Then {
    Renew,
    Leave,
}

/// A session whose start failed is ended by the next request that can, and
/// until then the silo claims and advertises nothing under it.
#[rstest]
#[tokio::test]
async fn sessions_whose_start_failed_are_ended(
    #[future(awt)] nats: Option<Server>,
    #[values(Write::Session, Write::Name, Write::Member)] write: Write,
    #[values(Fate::Unsent, Fate::Unanswered)] fate: Fate,
    #[values(Then::Renew, Then::Leave)] then: Then,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    left.clock.step(OVER);
    write.fails(&meddler, fate);
    assert_eq!(left.renew().await, Err(NoReply));
    assert_eq!(left.claim("k").await, Err(NoReply));
    assert!(ledger.unclaimed("k").await);
    assert_eq!(left.advertise().await, Err(NoReply));
    match then {
        Then::Renew => {
            let renewed = left.renew().await;
            assert!(restarted(renewed), "{renewed:?}");
            assert_eq!(ledger.counted().await, (1, 2));
            assert_eq!(left.renew().await, renewed);
            assert_eq!(left.claim("k").await, Ok(Ok(())));
        }
        Then::Leave => {
            assert_eq!(left.leave().await, Ok(()));
            assert_eq!(ledger.counted().await, (0, 2));
            assert_eq!(left.renew().await, Err(NoReply));
        }
    }
}

/// The age of a session already given up keeps nobody from starting another.
#[rstest]
#[tokio::test]
async fn sessions_lost_early_are_never_late(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    let sessions = ledger.stream.purge().filter("teatro.directory.session.>");
    sessions.await.unwrap();
    left.clock.step(RENEWABLE);
    Write::Session.fails(&meddler, Fate::Unsent);
    assert_eq!(left.renew().await, Err(NoReply));
    left.clock.step(COALESCE);
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
}

/// An advertisement may be the first to find the session lost.
#[rstest]
#[tokio::test]
async fn sessions_an_advertisement_finds_lost_are_never_late(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = Member::join(server.connect().await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    let sessions = ledger.stream.purge().filter("teatro.directory.session.>");
    sessions.await.unwrap();
    left.clock.step(COALESCE);
    assert_eq!(left.advertise().await, Err(NoReply));
    left.clock.step(RENEWABLE);
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
}

/// Asked to leave again, a silo ends what it could not end before.
#[rstest]
#[tokio::test]
async fn silos_leave_once_all_their_sessions_ended(
    #[future(awt)] nats: Option<Server>,
    #[values(Write::Session, Write::Name)] write: Write,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    left.clock.step(OVER);
    write.fails(&meddler, Fate::Unanswered);
    assert_eq!(left.renew().await, Err(NoReply));
    meddler.fail(Fate::Unsent, |sent| {
        sent.contains(".session.") && ends(sent)
    });
    assert_eq!(left.leave().await, Err(NoReply));
    assert_eq!(ledger.counted().await, (1, 1));
    assert_eq!(left.leave().await, Ok(()));
    assert_eq!(ledger.counted().await, (0, 2));
    assert_eq!(left.leave().await, Ok(()));
}

/// Silos started from one seed draw the same session, and often the same
/// address. It belongs to the first, also when the second was not told that it
/// exists.
#[rstest]
#[tokio::test]
async fn sessions_of_another_silo_from_the_same_seed_are_left_alone(
    #[future(awt)] nats: Option<Server>,
    #[values(None, Some(Fate::Unsent), Some(Fate::Unanswered))] fate: Option<Fate>,
    #[values(LEFT, RIGHT)] address: Peer,
) {
    let Some(server) = nats else { return };
    let seed = teatro_tokio::seed().unwrap();
    let first = Member::try_open(server.connect().await, LEFT, Some("left"), seed);
    let mut first = first.await.unwrap();
    assert_eq!(first.claim("k").await, Ok(Ok(())));
    let (way, meddler) = meddling(&server).await;
    if let Some(fate) = fate {
        Write::Session.fails(&meddler, fate);
    }
    let second = Member::try_open(connect(way).await, address, Some("second"), seed).await;
    assert!(matches!(second, Err(DirectoryError::Session(_))));
    let ledger = Ledger::of(&server).await;
    assert_eq!(ledger.counted().await, (1, 0));
    let mut other = Member::join(server.connect().await, RIGHT).await;
    assert_eq!(other.claim("k").await, Ok(Err(Claimed(LEFT))));
    assert_eq!(first.renew().await, Ok(Ok(Term::OPENING)));
}

/// A silo that could not open the directory is no member of the cluster.
#[rstest]
#[tokio::test]
async fn directories_that_fail_to_open_end_their_session(
    #[future(awt)] nats: Option<Server>,
    #[values(Write::Session, Write::Name, Write::Member)] write: Write,
    #[values(Fate::Unsent, Fate::Unanswered)] fate: Fate,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    write.fails(&meddler, fate);
    let seed = teatro_tokio::seed().unwrap();
    let opened = Member::try_open(connect(address).await, LEFT, Some("left"), seed).await;
    assert!(matches!(opened, Err(DirectoryError::Session(_))));
    let ledger = Ledger::of(&server).await;
    assert_eq!(ledger.counted().await, (0, 1));
}

/// A later run that opens while a former one starts another session wins.
#[rstest]
#[tokio::test]
async fn later_runs_keep_the_name_they_took_from_a_starting_session(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut former = Member::join(connect(address).await, LEFT).await;
    former.clock.step(OVER);
    let withheld = meddler.hold(begins);
    let run = Peer {
        incarnation: 3,
        ..LEFT
    };
    let (renewed, mut later) = tokio::join!(former.renew(), async {
        kept(withheld.kept).await;
        let mut later = Member::open(server.connect().await, run.clone()).await;
        assert_eq!(later.claim("k").await, Ok(Ok(())));
        withheld.pass.send(()).unwrap();
        later
    });
    assert_eq!(renewed, Ok(Err(Superseded)));
    let ledger = Ledger::of(&server).await;
    assert_eq!(ledger.counted().await, (1, 2));
    let written = ledger.stream.get_info().await.unwrap().state.last_sequence;
    assert_eq!(former.renew().await, Ok(Err(Superseded)));
    assert_eq!(former.claim("j").await, Err(NoReply));
    let after = ledger.stream.get_info().await.unwrap().state.last_sequence;
    assert_eq!(after, written, "a superseded run wrote something");
    let mut other = Member::join(server.connect().await, RIGHT).await;
    assert_eq!(other.claim("k").await, Ok(Err(Claimed(run))));
    assert_eq!(later.leave().await, Ok(()));
    let renewed = former.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
    assert_eq!(former.claim("k").await, Ok(Ok(())));
}

/// A renewal waits for the requests being served, so none of those may take
/// longer than its bound, whatever the server keeps to itself.
#[rstest]
#[tokio::test]
async fn claims_and_releases_are_cut_at_their_bound(
    #[future(awt)] nats: Option<Server>,
    #[values(false, true)] releases: bool,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    if releases {
        assert_eq!(left.claim("k").await, Ok(Ok(())));
    }
    left.clock.step(COALESCE * 2);
    let clock = left.clock.clone();
    let withheld = meddler.hold(|sent| sent.starts_with("HPUB ") && sent.contains(".claim."));
    let request = async {
        if releases {
            left.release("k").await
        } else {
            left.claim("k").await.map(|_claimed| ())
        }
    };
    let (replied, ()) = tokio::join!(answered(request), async {
        kept(withheld.kept).await;
        clock.step(REQUEST);
    });
    assert_eq!(replied, Err(NoReply));
    assert_eq!(answered(left.renew()).await, Ok(Ok(Term::OPENING)));
}

/// The bound is on a lookup as a whole, though each of its two reads is
/// quick enough.
#[rstest]
#[tokio::test]
async fn lookups_are_cut_at_their_bound_as_a_whole(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    assert_eq!(left.claim("k").await, Ok(Ok(())));
    left.clock.step(COALESCE * 2);
    let clock = left.clock.clone();
    let reads = |sent: &str| sent.contains(".DIRECT.GET.");
    let first = meddler.hold(reads);
    let second = meddler.hold(reads);
    let most = REQUEST * 3 / 5;
    let (replied, ()) = tokio::join!(answered(left.locate("k")), async {
        kept(first.kept).await;
        clock.step(most);
        first.pass.send(()).unwrap();
        kept(second.kept).await;
        clock.step(most);
    });
    assert_eq!(replied, Err(NoReply));
    assert_eq!(answered(left.renew()).await, Ok(Ok(Term::OPENING)));
}

/// A request that writes to the directory.
#[derive(Debug, Clone, Copy)]
enum Writes {
    Claim,
    Release,
    Renew,
}

impl Writes {
    /// Whether what was sent is the write of this request.
    fn chosen(self) -> fn(&str) -> bool {
        match self {
            Self::Claim | Self::Release => |sent| sent.contains(".claim."),
            Self::Renew => |sent| sent.contains(".session."),
        }
    }

    /// Join as `left`, ready to make the request.
    async fn prepare(self, nats: async_nats::Client) -> Member {
        let mut left = Member::join(nats, LEFT).await;
        if matches!(self, Self::Release) {
            assert_eq!(left.claim("k").await, Ok(Ok(())));
        }
        left.clock.step(COALESCE * 2);
        left
    }

    async fn make(self, left: &mut Member) -> Result<(), NoReply> {
        match self {
            Self::Claim => left.claim("k").await.map(|claimed| claimed.unwrap()),
            Self::Release => left.release("k").await,
            Self::Renew => left.renew().await.map(|term| {
                assert_eq!(term, Ok(Term::OPENING));
            }),
        }
    }
}

/// A server refuses a write while another one to its subject is undecided,
/// and does not store it, so it is sent again.
#[rstest]
#[tokio::test]
async fn refused_writes_are_sent_again_until_they_are_decided(
    #[future(awt)] nats: Option<Server>,
    #[values(Writes::Claim, Writes::Release, Writes::Renew)] writes: Writes,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Box::pin(writes.prepare(connect(address).await)).await;
    let mut pauses = left.clock.pauses();
    for _ in 0..3 {
        meddler.refuse(UNDECIDED, Fate::Unsent, writes.chosen());
    }
    let replied = pauses.through(3, Box::pin(writes.make(&mut left))).await;
    assert_eq!(replied, Ok(()));
}

/// The request fails once the while passed, and the session, whose renewal
/// that may have been, is not taken for lost.
#[rstest]
#[tokio::test]
async fn refused_writes_are_given_up_after_a_while(
    #[future(awt)] nats: Option<Server>,
    #[values(Writes::Claim, Writes::Release, Writes::Renew)] writes: Writes,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Box::pin(writes.prepare(connect(address).await)).await;
    let mut pauses = left.clock.pauses();
    for _ in 0..=PAUSES {
        meddler.refuse(UNDECIDED, Fate::Unsent, writes.chosen());
    }
    let replied = pauses
        .through(PAUSES, Box::pin(writes.make(&mut left)))
        .await;
    assert_eq!(replied, Err(NoReply));
    assert_eq!(left.renew().await, Ok(Ok(Term::OPENING)));
}

/// The write was stored although its writer was told it was not, so sending
/// it again finds its own.
#[rstest]
#[tokio::test]
async fn refused_writes_that_were_stored_succeed(
    #[future(awt)] nats: Option<Server>,
    #[values(Writes::Claim, Writes::Release, Writes::Renew)] writes: Writes,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Box::pin(writes.prepare(connect(address).await)).await;
    let mut pauses = left.clock.pauses();
    meddler.refuse(UNDECIDED, Fate::Unanswered, writes.chosen());
    let replied = pauses.through(1, Box::pin(writes.make(&mut left))).await;
    assert_eq!(replied, Ok(()));
}

#[rstest]
#[tokio::test]
async fn claims_that_lost_to_an_undecided_write_name_the_holder(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Box::pin(Writes::Claim.prepare(connect(address).await)).await;
    let mut other = Member::join(server.connect().await, RIGHT).await;
    let mut pauses = left.clock.pauses();
    meddler.refuse(UNDECIDED, Fate::Unsent, Writes::Claim.chosen());
    let (claimed, ()) = answered(async {
        tokio::join!(Box::pin(left.claim("k")), async {
            pauses.next().await;
            assert_eq!(other.claim("k").await, Ok(Ok(())));
            pauses.end();
        })
    })
    .await;
    assert_eq!(claimed, Ok(Err(Claimed(RIGHT))));
}

/// Two claims made after a crash both mark the dead session as ended. The one
/// whose mark lost must not take the other's for a living session.
#[rstest]
#[tokio::test]
async fn claims_are_granted_when_another_marked_the_dead_session(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut dead = Member::join(server.connect().await, LEFT).await;
    assert_eq!(dead.claim("k").await, Ok(Ok(())));
    let ledger = Ledger::of(&server).await;
    let session = ledger.session().await;
    let (address, meddler) = meddling(&server).await;
    let mut right = Member::join(connect(address).await, RIGHT).await;
    // Nothing is left of the session, as where its mark expired.
    ledger.stream.purge().filter(&session).await.unwrap();
    let mut pauses = right.clock.pauses();
    meddler.refuse(UNDECIDED, Fate::Unsent, Writes::Renew.chosen());
    let (claimed, ()) = answered(async {
        tokio::join!(right.claim("k"), async {
            pauses.next().await;
            ledger.mark(&session).await;
            pauses.end();
        })
    })
    .await;
    assert_eq!(claimed, Ok(Ok(())));
}

/// A first write that was stored and is sent again finds itself there, and
/// its session is still the silo's to end.
#[rstest]
#[tokio::test]
async fn sessions_whose_stored_start_was_refused_are_ended(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (address, meddler) = meddling(&server).await;
    let mut left = Member::join(connect(address).await, LEFT).await;
    let ledger = Ledger::of(&server).await;
    left.clock.step(OVER);
    let mut pauses = left.clock.pauses();
    meddler.refuse(UNDECIDED, Fate::Unanswered, begins);
    let renewed = pauses.through(1, Box::pin(left.renew())).await;
    assert_eq!(renewed, Err(NoReply));
    let renewed = left.renew().await;
    assert!(restarted(renewed), "{renewed:?}");
    assert_eq!(ledger.counted().await, (1, 2));
}

/// However long writes may be sent again.
#[rstest]
#[tokio::test]
async fn directories_that_resend_forever_write(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let seed = teatro_tokio::seed().unwrap();
    let nats = server.connect().await;
    let opened = Member::try_open_resending(nats, LEFT, None, seed, Duration::MAX);
    let mut left = opened.await.unwrap();
    left.clock.step(COALESCE);
    assert_eq!(left.claim("k").await, Ok(Ok(())));
}
