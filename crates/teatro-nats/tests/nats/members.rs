//! The directory kept in NATS, asked directly as several silos.

use alloc::borrow::Cow;
use core::time::Duration;
use std::collections::HashMap;
use std::time::Instant;

use async_nats::jetstream;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Encode as _;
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
use teatro_fixtures::Patience;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::DirectoryError;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::link::Peer;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_test::Shared;
use teatro_test::Stage;
use tokio::sync::mpsc;

use crate::server::Server;
use crate::server::Trio;
use crate::server::connect;
use crate::server::nats;
use crate::server::nats_cluster;
use crate::server::posing;
use crate::server::withholding;
use crate::silo::Plan;
use crate::silo::Shares;
use crate::silo::start_on;

const LEFT: Peer = Peer {
    name: Cow::Borrowed("left"),
    incarnation: 1,
};
const RIGHT: Peer = Peer {
    name: Cow::Borrowed("right"),
    incarnation: 2,
};

const LEASE: Duration = Duration::from_secs(1);

fn interface() -> Fingerprint {
    Fingerprint::from(7)
}

/// One silo's directory, asked without a silo around it.
struct Member {
    directory: Stage<NatsDirectory<Peer, Postcard>>,
    /// The number of the last claim asked for.
    asked: u64,
}

impl Member {
    async fn ask<M>(&mut self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message,
        <DirectoryApi<Bytes, Peer> as GrainInterface>::Request: From<M>,
    {
        self.directory.on(msg).run_async::<Shared>().await.result
    }

    async fn claim(&mut self, key: &[u8]) -> Result<Result<(), Claimed<Peer>>, NoReply> {
        self.asked += 1;
        let key = Bytes::copy_from_slice(key);
        self.ask(Claim::new(interface(), key, ClaimNumber(self.asked)))
            .await
    }

    async fn release(&mut self, key: &[u8]) -> Result<(), NoReply> {
        self.ask(Release {
            interface: interface(),
            key: Bytes::copy_from_slice(key),
            number: ClaimNumber(self.asked),
        })
        .await
    }

    async fn locate(&mut self, version: u16, key: &[u8]) -> Result<Located<Peer>, NoReply> {
        self.ask(Locate::new(
            interface(),
            version,
            Bytes::copy_from_slice(key),
        ))
        .await
    }

    async fn advertise(
        &mut self,
        version: u16,
        eligible: Eligible<Bytes>,
        hosting: Hosting,
    ) -> Result<(), NoReply> {
        self.ask(Advertise {
            interface: interface(),
            version,
            eligible,
            hosting,
            sharing: Sharing::One,
        })
        .await
    }

    /// Renew, past the time renewals are shared.
    async fn renew(&mut self) -> Result<Result<Term, Superseded>, NoReply> {
        tokio::time::sleep(Duration::from_millis(60)).await;
        self.ask(Renew { lease: LEASE }).await
    }
}

/// Sessions of three seconds.
fn hasty(replicas: usize) -> DirectoryConfig {
    DirectoryConfig::builder()
        .replicas(replicas)
        .ttl_margin(Duration::from_millis(1_700))
        .coalesce(Duration::from_millis(50))
        .marker_ttl(Duration::from_secs(2))
        .request_timeout(Duration::from_secs(2))
        .build()
}

/// Sessions that outlast a test without being renewed.
fn lasting() -> DirectoryConfig {
    DirectoryConfig {
        ttl_margin: Duration::from_secs(120),
        coalesce: Duration::from_secs(60),
        ..hasty(1)
    }
}

fn cluster() -> ClusterConfig {
    ClusterConfig::builder()
        .lease(LEASE)
        .renew_every(Duration::from_millis(250))
        .build()
}

async fn open(
    nats: &async_nats::Client,
    me: Peer,
    settings: &DirectoryConfig,
) -> Result<Member, DirectoryError> {
    let mut jetstream = jetstream::new(nats.clone());
    jetstream.set_timeout(Duration::from_secs(2));
    NatsDirectory::open(
        jetstream,
        &me,
        &teatro_tokio::Tokio::current().unwrap(),
        Postcard,
        teatro_tokio::seed().unwrap(),
        &cluster(),
        settings,
    )
    .await
    .map(|directory| Member {
        directory: Stage::with(directory, ()),
        asked: 0,
    })
}

/// [`open`], again while a cluster has no leader yet, or lost it.
async fn join(nats: async_nats::Client, me: Peer, settings: &DirectoryConfig) -> Member {
    for _ in 0..100 {
        match open(&nats, me.clone(), settings).await {
            Ok(member) => return member,
            Err(error) => eprintln!("{me:?} tries again: {error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{me:?} never opened the directory");
}

async fn pair(server: &Server) -> (Member, Member) {
    (
        join(server.connect().await, LEFT, &hasty(1)).await,
        join(server.connect().await, RIGHT, &hasty(1)).await,
    )
}

async fn ledger(server: &Server) -> stream::Stream {
    jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap()
}

/// End every session, as an operator purging them would.
async fn end_sessions(server: &Server) {
    ledger(server)
        .await
        .purge()
        .filter("teatro.directory.session.>")
        .await
        .unwrap();
}

/// How long a session of [`hasty`] lasts at least past the renewal that
/// wrote it.
fn session() -> Duration {
    let (cluster, directory) = (cluster(), hasty(1));
    cluster.lease + cluster.renew_every + directory.ttl_margin + directory.coalesce
}

/// A renewal as [`Member::renew`] makes it: when it was sent, what it
/// answered, and when.
async fn renewal(
    member: &mut Member,
) -> (Instant, Result<Result<Term, Superseded>, NoReply>, Instant) {
    tokio::time::sleep(Duration::from_millis(60)).await;
    let sent = Instant::now();
    let renewed = member.ask(Renew { lease: LEASE }).await;
    (sent, renewed, Instant::now())
}

/// Claim `key` as `member`, again while the directory does not answer.
async fn claimed(member: &mut Member, key: u8) {
    let asked = Instant::now();
    loop {
        match member.claim(&[key]).await {
            Ok(claimed) => return assert_eq!(claimed, Ok(())),
            Err(NoReply) => assert!(asked.elapsed() < Duration::from_secs(60), "never claimed"),
        }
    }
}

/// A session stands from its last renewal for at least [`session`], so
/// anything answered before then finds the claims of that session standing;
/// anything sent after, may not. Requests to NATS may take up to their
/// timeout under load and fail: the test reasons only from the renewals it
/// saw confirmed, and from when it sent and heard back.
#[rstest]
#[tokio::test]
async fn claims_outlive_their_silo_by_its_session_only(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (mut left, mut right) = pair(&server).await;
    let session = session();
    let mut key = 0;
    claimed(&mut left, key).await;
    let mut since = Instant::now();
    let mut renewed = None::<Instant>;
    let mut term = Term::OPENING;
    let mut refused_late = false;
    while !refused_late {
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the claim was never checked a session after it was made"
        );
        let (sent, renewed_now, answered) = renewal(&mut left).await;
        match renewed_now {
            Ok(Ok(held)) if held == term => renewed = Some(sent),
            Ok(Ok(held)) => {
                term = held;
                assert!(
                    renewed.is_none_or(|renewed| answered >= renewed + session),
                    "the session lapsed {:?} after it was renewed",
                    renewed.map(|renewed| answered - renewed)
                );
                key += 1;
                claimed(&mut left, key).await;
                (since, renewed) = (Instant::now(), None);
                continue;
            }
            Ok(Err(Superseded)) => panic!("nobody took its name"),
            Err(NoReply) => {}
        }
        let _either_way = renewal(&mut right).await;
        let asked = Instant::now();
        if let Ok(claim) = right.claim(&[key]).await
            && let Some(renewed) = renewed
            && Instant::now() < renewed + session
        {
            assert_eq!(claim, Err(Claimed(LEFT)));
            refused_late = asked > since + session * 2;
        }
    }
    let renewed = renewed.unwrap();
    let ledger = ledger(&server).await;
    let claim = format!("teatro.directory.claim.0000000000000007.k{key:02x}");
    let claim = ledger
        .get_last_raw_message_by_subject(&claim)
        .await
        .unwrap();
    let (holder, _) = claim.payload.split_first_chunk::<8>().unwrap();
    let holder = format!(
        "teatro.directory.session.{:016x}",
        u64::from_be_bytes(*holder)
    );
    loop {
        let _either_way = renewal(&mut right).await;
        let ended = ended(&ledger, &holder).await;
        match right.claim(&[key]).await {
            Ok(Ok(())) => break,
            Ok(Err(Claimed(peer))) => {
                assert_eq!(peer, LEFT);
                assert!(!ended, "refused after the session holding the claim ended");
            }
            Err(NoReply) => {}
        }
        assert!(renewed.elapsed() < Duration::from_secs(60), "never free");
    }
    assert!(
        renewed.elapsed() >= session,
        "taken over {:?} after the last renewal",
        renewed.elapsed()
    );
    loop {
        let (sent, renewed_now, _) = renewal(&mut right).await;
        let advertised = right.advertise(1, Eligible::AnyKey, Hosting::Open).await;
        let (here, other) = (left.locate(1, &[key]).await, left.locate(1, b"other").await);
        if renewed_now.is_ok()
            && advertised.is_ok()
            && let (Ok(here), Ok(other)) = (here, other)
            && Instant::now() < sent + session
        {
            assert_eq!((here, other), (Located::At(RIGHT), Located::At(RIGHT)));
            break;
        }
        assert!(renewed.elapsed() < Duration::from_secs(120), "never found");
    }
}

/// Whether the session at `subject` surely ended: it expired, was ended,
/// or left nothing.
async fn ended(ledger: &stream::Stream, subject: &str) -> bool {
    match ledger.get_last_raw_message_by_subject(subject).await {
        Ok(last) => ["KV-Operation", "Nats-Marker-Reason"]
            .iter()
            .any(|header| last.headers.get(*header).is_some()),
        Err(error) => error.kind() == LastRawMessageErrorKind::NoMessageFound,
    }
}

/// Claims made before a lapse belong to nobody, the silo that made them
/// included: it has to win them again.
#[rstest]
#[tokio::test]
async fn claims_of_an_earlier_session_are_taken_over_by_writing(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (mut left, _right) = pair(&server).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    let claim = "teatro.directory.claim.0000000000000007.k6b";
    let ledger = ledger(&server).await;
    let before = ledger.get_last_raw_message_by_subject(claim).await.unwrap();
    end_sessions(&server).await;
    let renewed = left.renew().await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    let after = ledger.get_last_raw_message_by_subject(claim).await.unwrap();
    assert!(after.sequence > before.sequence);
    assert_ne!(after.payload, before.payload);
}

/// The subjects under `kind`, each with what its last message says it does.
async fn operations(ledger: &stream::Stream, kind: &str) -> Vec<Option<String>> {
    let subjects: Vec<String> = ledger
        .info_with_subjects(format!("teatro.directory.{kind}.>"))
        .await
        .unwrap()
        .map(|found| found.unwrap().0)
        .collect()
        .await;
    let mut operations = Vec::new();
    for subject in subjects {
        let last = ledger.get_last_raw_message_by_subject(&subject).await;
        let headers = last.unwrap().headers;
        operations.push(headers.get("KV-Operation").map(ToString::to_string));
    }
    operations
}

/// Where a mark of any other kind expires, the server writes one of its own,
/// which may erase what was written there meanwhile.
#[rstest]
#[tokio::test]
async fn ended_records_are_marked_with_purges(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let settings = DirectoryConfig {
        marker_ttl: Duration::from_secs(120),
        ..lasting()
    };
    let mut left = join(server.connect().await, LEFT, &settings).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    assert_eq!(left.release(b"k").await, Ok(()));
    for hosting in [Hosting::Open, Hosting::Withdrawn] {
        let advertised = left.advertise(1, Eligible::AnyKey, hosting).await;
        assert_eq!(advertised, Ok(()));
    }
    assert_eq!(left.ask(Leave).await, Ok(()));
    let ledger = ledger(&server).await;
    for kind in ["claim", "advert", "session"] {
        let found = operations(&ledger, kind).await;
        assert_eq!(found, [Some("PURGE".to_owned())], "{kind}");
    }
}

/// How long the server may take to expire what lasts a second.
const PATIENCE: Patience = Patience {
    within: Duration::from_secs(30),
    every: Duration::from_millis(50),
};

/// A marker of the server's own would erase a claim made as the mark of the
/// released one expires. Nothing else writes to the stream meanwhile: the
/// only silo neither renews its session nor sweeps.
#[rstest]
#[tokio::test]
async fn released_claims_expire_without_the_server_writing(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let settings = DirectoryConfig {
        marker_ttl: Duration::from_secs(1),
        ..lasting()
    };
    let mut left = join(server.connect().await, LEFT, &settings).await;
    let ledger = ledger(&server).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    let claimed = ledger.get_info().await.unwrap().state.last_sequence;
    assert_eq!(left.release(b"k").await, Ok(()));
    let claim = "teatro.directory.claim.0000000000000007.k6b";
    let empty = || async {
        let last = ledger.get_last_raw_message_by_subject(claim).await;
        last.is_err_and(|error| error.kind() == LastRawMessageErrorKind::NoMessageFound)
    };
    assert!(PATIENCE.eventually(empty).await, "the mark never expired");
    let last = ledger.get_info().await.unwrap().state.last_sequence;
    assert_eq!(last, claimed + 1, "something was written after the release");
}

/// A silo that releases a grain and is asked for it again at once claims it
/// before the release arrived, which must not free what it now holds.
///
/// A renewal waits for the release kept back, and holds up the claim, so the
/// silo renews once before: the first record of the stream is the session it
/// opened, and a later one its renewal.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn releases_overtaken_by_a_claim_leave_it_alone(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let releases = |sent: &str| sent.contains(".claim.") && sent.contains("KV-Operation");
    let (address, withheld) = withholding(&server, releases).await;
    let plan = Plan {
        shares: Shares::Nats(1),
        cluster: Some(
            ClusterConfig::builder()
                .lease(Duration::from_secs(240))
                .renew_every(Duration::from_secs(120))
                .build(),
        ),
        directory: Some((
            DirectoryConfig {
                coalesce: Duration::ZERO,
                ..lasting()
            },
            Duration::from_secs(60),
        )),
        ..Plan::default()
    };
    let silo = Box::pin(start_on(connect(address).await, plan)).await;
    let ledger = ledger(&server).await;
    let renewed = || async {
        let sessions = "teatro.directory.session.>";
        let last = ledger.get_last_raw_message_by_subject(sessions).await;
        last.unwrap().sequence > 1
    };
    assert!(PATIENCE.eventually(renewed).await, "the silo never renewed");
    let directory = GrainId::<DirectoryApi<Bytes, Peer>>::new(());
    let key = Bytes::from_static(b"k");
    let claim = |number| Claim::new(interface(), key.clone(), ClaimNumber(number));
    let claimed = silo.client.request(&directory, claim(1)).await.unwrap();
    assert_eq!(claimed.reply().await, Ok(Ok(())));
    let release = Release {
        interface: interface(),
        key: key.clone(),
        number: ClaimNumber(1),
    };
    let released = silo.client.request(&directory, release).await.unwrap();
    withheld.kept.await.unwrap();
    let claimed = silo.client.request(&directory, claim(2)).await.unwrap();
    assert_eq!(claimed.reply().await, Ok(Ok(())));
    withheld.pass.send(()).unwrap();
    assert_eq!(released.reply().await, Ok(()));

    let mut right = join(server.connect().await, RIGHT, &lasting()).await;
    assert_eq!(right.claim(b"k").await, Ok(Err(Claimed(silo.me.clone()))));
}

/// As when NATS lost what it had confirmed.
#[rstest]
#[tokio::test]
async fn sessions_nats_lost_lapse(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (mut left, _right) = pair(&server).await;
    assert_eq!(left.renew().await, Ok(Ok(Term::OPENING)));
    let ledger = ledger(&server).await;
    let mut sessions = ledger
        .create_consumer(jetstream::consumer::pull::OrderedConfig {
            filter_subject: "teatro.directory.session.>".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .messages()
        .await
        .unwrap();
    let mut buf = [0; 16];
    let written = Postcard.encode(&LEFT, &mut buf).unwrap();
    while let Some(Ok(session)) = sessions.next().await {
        if session.payload.starts_with(&buf[..written]) {
            let sequence = session.info().unwrap().stream_sequence;
            ledger.delete_message(sequence).await.unwrap();
            break;
        }
    }
    assert_eq!(left.claim(b"k").await, Err(NoReply));
    let renewed = left.renew().await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
}

/// Rather than looking among some of them only.
///
/// The silo is not renewed while a thousand advertisements are written, which
/// takes longer than [`hasty`]'s three-second session on a loaded machine,
/// and a silo whose session lapsed is rightly found nowhere: its session
/// outlasts the test instead.
#[rstest]
#[tokio::test]
async fn lookups_fail_among_more_silos_than_nats_hands_out(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = join(server.connect().await, LEFT, &lasting()).await;
    let any = Eligible::AnyKey;
    assert_eq!(left.advertise(1, any, Hosting::Open).await, Ok(()));
    let jetstream = jetstream::new(server.connect().await);
    for (silos, found) in [(1_023, Ok(Located::At(LEFT))), (1_100, Err(NoReply))] {
        for silo in 0..silos {
            let subject = format!("teatro.directory.advert.0000000000000007.{silo:016x}.any");
            let stored = jetstream.publish(subject, vec![0; 11].into()).await;
            stored.unwrap().await.unwrap();
        }
        assert_eq!(left.locate(1, b"k").await, found, "{silos} others");
    }
}

#[rstest]
#[tokio::test]
async fn keys_too_long_for_subjects_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (mut left, _right) = pair(&server).await;
    assert_eq!(left.claim(&[7; 256]).await, Ok(Ok(())));
    assert_eq!(left.claim(&[7; 257]).await, Err(NoReply));
}

#[rstest]
#[tokio::test]
async fn streams_that_could_lose_claims_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    for (at, flaw) in [
        stream::Config {
            max_age: Duration::from_secs(60),
            ..Default::default()
        },
        stream::Config {
            max_messages: 10,
            ..Default::default()
        },
        stream::Config {
            allow_direct: false,
            ..Default::default()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("flawed-{at}");
        jetstream
            .create_stream(stream::Config {
                name: name.clone(),
                subjects: vec![format!("flawed.{at}.>")],
                max_messages_per_subject: 1,
                allow_message_ttl: true,
                allow_rollup: true,
                allow_direct: flaw.allow_direct || at != 2,
                subject_delete_marker_ttl: Some(Duration::from_secs(2)),
                ..flaw
            })
            .await
            .unwrap();
        let opened = NatsDirectory::open(
            jetstream.clone(),
            &LEFT,
            &teatro_tokio::Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &cluster(),
            &DirectoryConfig::builder().stream(name).build(),
        )
        .await;
        assert!(
            matches!(opened, Err(DirectoryError::Unsuitable)),
            "{opened:?}"
        );
    }
}

/// Older servers may lose claims made as the mark of a released one expires,
/// whether the stream is there already or not.
#[rstest]
#[case::a_new_stream(false)]
#[case::a_stream_there(true)]
#[tokio::test]
async fn servers_that_lose_claims_are_refused(
    #[future(awt)] nats: Option<Server>,
    #[case] created: bool,
) {
    let Some(server) = nats else { return };
    let direct = jetstream::new(server.connect().await);
    if created {
        join(server.connect().await, RIGHT, &lasting()).await;
    }
    let written = || async {
        let mut stream = direct.get_stream("teatro-directory").await.ok()?;
        Some(stream.info().await.unwrap().state.last_sequence)
    };
    let before = written().await;
    assert_eq!(before.is_some(), created);
    for version in ["2.11.6", "2.13.99"] {
        let (address, _proxy) = posing(&server, version).await;
        let opened = open(&connect(address).await, LEFT, &lasting()).await;
        let error = opened.err();
        assert!(
            matches!(error, Some(DirectoryError::OldServer)),
            "{version}: {error:?}"
        );
        assert_eq!(written().await, before, "{version} left something behind");
    }
    let (address, _proxy) = posing(&server, "2.14.0").await;
    join(connect(address).await, LEFT, &lasting()).await;
}

/// Who holds a grain, as the silos themselves believe.
enum Belief {
    Holds(u8, Peer),
    Lets(u8, Peer),
}

/// Six silos claim three grains over and over, while the server leading the
/// stream is killed and started again. Now and then a silo dies with its
/// claims. No grain may ever have two holders.
///
/// To soak it, have nextest repeat it for as long as wanted, say an hour:
///
/// ```sh
/// cargo nextest run --workspace --profile failover --stress-duration 1h \
///     -E 'test(=members::grains_have_one_holder_while_nats_loses_its_leaders)'
/// ```
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_holder_while_nats_loses_its_leaders(
    #[future(awt)] nats_cluster: Option<Trio>,
) {
    let Some(mut trio) = nats_cluster else { return };
    let (tell, mut told) = mpsc::unbounded_channel();
    let until = Instant::now() + Duration::from_secs(15);
    let mut silos = Vec::new();
    for number in 0..6_u64 {
        let nats = trio.connect().await;
        let tell = tell.clone();
        let mut me = Peer {
            name: Cow::Borrowed("member"),
            incarnation: number + 1,
        };
        let mut silo = join(nats.clone(), me.clone(), &hasty(3)).await;
        silos.push(tokio::spawn(async move {
            let mut confirmed = Instant::now();
            let mut turn = number;
            while Instant::now() < until {
                turn = turn.wrapping_mul(31).wrapping_add(17);
                let key = u8::try_from(turn % 3).unwrap();
                let asked = Instant::now();
                if silo.renew().await.is_ok() {
                    confirmed = asked;
                }
                if silo.claim(&[key]).await != Ok(Ok(())) || confirmed.elapsed() >= LEASE {
                    continue;
                }
                tell.send(Belief::Holds(key, me.clone())).unwrap();
                tokio::time::sleep(Duration::from_millis(turn % 40)).await;
                tell.send(Belief::Lets(key, me.clone())).unwrap();
                if turn % 23 == 0 {
                    me.incarnation += 100;
                    silo = join(nats.clone(), me.clone(), &hasty(3)).await;
                    confirmed = Instant::now();
                } else {
                    let _left_to_the_next_claim = silo.release(&[key]).await;
                }
            }
        }));
    }
    drop(tell);
    let checking = tokio::spawn(async move {
        let mut holders: HashMap<u8, Peer> = HashMap::new();
        let mut held = 0;
        while let Some(belief) = told.recv().await {
            match belief {
                Belief::Holds(key, silo) => {
                    let before = holders.insert(key, silo.clone());
                    assert_eq!(before, None, "{silo:?} took {key} from its holder");
                    held += 1;
                }
                Belief::Lets(key, silo) => assert_eq!(holders.remove(&key), Some(silo)),
            }
        }
        held
    });
    while Instant::now() + Duration::from_secs(3) < until {
        tokio::time::sleep(Duration::from_secs(1)).await;
        trio.crash_leader("teatro-directory", Duration::from_millis(700))
            .await;
        tokio::time::sleep(Duration::from_millis(1_500)).await;
    }
    for silo in silos {
        silo.await.unwrap();
    }
    let held = checking.await.unwrap();
    eprintln!("grains were held {held} times");
    assert!(held > 20, "only {held} claims succeeded");
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clusters_remember_claims_after_losing_a_server(#[future(awt)] nats_cluster: Option<Trio>) {
    let Some(mut trio) = nats_cluster else { return };
    let settings = DirectoryConfig::builder().replicas(3).build();
    let mut left = join(trio.connect().await, LEFT, &settings).await;
    let mut right = join(trio.connect().await, RIGHT, &settings).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    trio.crash_leader("teatro-directory", Duration::ZERO).await;
    let mut seen = Err(NoReply);
    for _ in 0..200 {
        seen = right.claim(b"k").await;
        if seen.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(seen, Ok(Err(Claimed(LEFT))));
}

/// Advertise any key, or `eligible`, served by this silo as `sharing` says.
async fn share(
    member: &mut Member,
    eligible: Eligible<Bytes>,
    hosting: Hosting,
    sharing: Sharing,
) -> Result<(), NoReply> {
    member
        .ask(Advertise {
            interface: interface(),
            version: 1,
            eligible,
            hosting,
            sharing,
        })
        .await
}

/// The silos a lookup of `key` names all together, by incarnation.
async fn among(member: &mut Member, key: &[u8]) -> Vec<Peer> {
    match member.locate(1, key).await {
        Ok(Located::Among(mut silos)) => {
            silos.sort_by_key(|silo| silo.incarnation);
            silos
        }
        found => panic!("expected a set: {found:?}"),
    }
}

/// Two silos whose sessions outlast a test.
async fn lasting_pair(server: &Server) -> (Member, Member) {
    (
        join(server.connect().await, LEFT, &lasting()).await,
        join(server.connect().await, RIGHT, &lasting()).await,
    )
}

#[rstest]
#[tokio::test]
async fn silos_that_share_a_grain_are_all_named_until_they_stop(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (mut left, mut right) = lasting_pair(&server).await;
    for member in [&mut left, &mut right] {
        let shared = share(member, Eligible::AnyKey, Hosting::Open, Sharing::Each);
        assert_eq!(shared.await, Ok(()));
    }
    assert_eq!(among(&mut left, b"k").await, [LEFT, RIGHT]);
    for hosting in [Hosting::Draining, Hosting::Withdrawn] {
        let shared = share(&mut right, Eligible::AnyKey, hosting, Sharing::Each);
        assert_eq!(shared.await, Ok(()));
        assert_eq!(among(&mut left, b"k").await, [LEFT], "{hosting:?}");
        let shared = share(&mut right, Eligible::AnyKey, Hosting::Open, Sharing::Each);
        assert_eq!(shared.await, Ok(()));
        assert_eq!(among(&mut left, b"k").await, [LEFT, RIGHT]);
    }
    assert_eq!(right.ask(Leave).await, Ok(()));
    assert_eq!(among(&mut left, b"k").await, [LEFT]);
}

#[rstest]
#[tokio::test]
async fn silos_that_advertise_again_change_how_they_share(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = join(server.connect().await, LEFT, &lasting()).await;
    for (sharing, found) in [
        (Sharing::One, Located::At(LEFT)),
        (Sharing::Each, Located::Among(vec![LEFT])),
        (Sharing::One, Located::At(LEFT)),
    ] {
        let shared = share(&mut left, Eligible::AnyKey, Hosting::Open, sharing);
        assert_eq!(shared.await, Ok(()));
        assert_eq!(left.locate(1, b"k").await, Ok(found), "{sharing:?}");
    }
}

/// A silo that advertises a key both by itself and as any other is named once.
#[rstest]
#[tokio::test]
async fn silos_that_share_a_key_twice_are_named_once(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut left = join(server.connect().await, LEFT, &lasting()).await;
    let key = Eligible::Key(Bytes::from_static(b"k"));
    for eligible in [Eligible::AnyKey, key] {
        let shared = share(&mut left, eligible, Hosting::Open, Sharing::Each);
        assert_eq!(shared.await, Ok(()));
    }
    assert_eq!(among(&mut left, b"k").await, [LEFT]);
}

#[rstest]
#[tokio::test]
async fn silos_that_disagree_on_sharing_are_drawn_from(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (mut left, mut right) = lasting_pair(&server).await;
    for (member, sharing) in [(&mut left, Sharing::Each), (&mut right, Sharing::One)] {
        let shared = share(member, Eligible::AnyKey, Hosting::Open, sharing);
        assert_eq!(shared.await, Ok(()));
    }
    let found = left.locate(1, b"k").await;
    assert!(
        matches!(&found, Ok(Located::At(silo)) if [LEFT, RIGHT].contains(silo)),
        "{found:?}"
    );
}

#[rstest]
#[tokio::test]
async fn holders_are_named_over_silos_that_share(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (mut left, mut right) = lasting_pair(&server).await;
    for member in [&mut left, &mut right] {
        let shared = share(member, Eligible::AnyKey, Hosting::Open, Sharing::Each);
        assert_eq!(shared.await, Ok(()));
    }
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    assert_eq!(right.locate(1, b"k").await, Ok(Located::At(LEFT)));
    assert_eq!(among(&mut right, b"other").await, [LEFT, RIGHT]);
}

/// A silo whose address cannot be read, as after a change of its encoding, is
/// left out of the set rather than failing the lookup for the others.
#[rstest]
#[tokio::test]
async fn silos_with_unreadable_addresses_are_left_out_of_the_set(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut left = join(server.connect().await, LEFT, &lasting()).await;
    let shared = share(&mut left, Eligible::AnyKey, Hosting::Open, Sharing::Each);
    assert_eq!(shared.await, Ok(()));
    let ledger = ledger(&server).await;
    let advert = "teatro.directory.advert.0000000000000007.*.any";
    let own = ledger
        .get_last_raw_message_by_subject(advert)
        .await
        .unwrap();
    // The same version, session and state, with an address nothing decodes.
    let mut unreadable = own.payload.get(..11).unwrap().to_vec();
    unreadable.extend_from_slice(&[0xff; 12]);
    let other = "teatro.directory.advert.0000000000000007.0000000000000000.any";
    let stored = jetstream::new(server.connect().await)
        .publish(other, unreadable.into())
        .await;
    stored.unwrap().await.unwrap();
    assert_eq!(among(&mut left, b"k").await, [LEFT]);
    let withdrawn = share(
        &mut left,
        Eligible::AnyKey,
        Hosting::Withdrawn,
        Sharing::Each,
    );
    assert_eq!(withdrawn.await, Ok(()));
    assert_eq!(left.locate(1, b"k").await, Err(NoReply));
}
