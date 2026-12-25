//! Silos with nothing in common but NATS, for links, state and reminders,
//! and either NATS or etcd for their directory.

use core::time::Duration;
use std::time::Instant;

use async_nats::jetstream;
use async_nats::jetstream::message::StreamMessage;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Encode as _;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Schedule;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::link::Peer;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_silo::RemindersConfig;
use teatro_silo::ScanConfig;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::etcd::Etcd;
use crate::etcd::etcd;
use crate::server::Server;
use crate::server::Trio;
use crate::server::connect;
use crate::server::nats;
use crate::server::nats_cluster;
use crate::server::proxy;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::Shares;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::cluster;
use crate::silo::encoded;
use crate::silo::eventually;
use crate::silo::session;
use crate::silo::start;
use crate::silo::start_on;
use crate::tally::Arm;
use crate::tally::Bump;
use crate::tally::Nap;
use crate::tally::Read;
use crate::tally::TallyApi;

/// How long after a doomed silo arms its reminder that one falls due: long
/// enough for the silo to be dead by then.
const DUE: Duration = Duration::from_secs(8);

const fn bump(by: u32) -> Bump {
    Bump { by, failures: 0 }
}

fn plan(shares: Shares) -> Plan {
    let scan = ScanConfig::builder()
        .every(Some(Duration::from_millis(500)))
        .build();
    Plan {
        hosts: true,
        shares,
        reminders: Some(RemindersConfig::builder().scan(scan).build()),
        ..Plan::default()
    }
}

async fn silos_share_grains(server: &Server, shares: impl Fn() -> Shares) {
    let left = Box::pin(start(server, plan(shares()))).await;
    let right = Box::pin(start(server, plan(shares()))).await;
    assert!(eventually(|| async { ask(&left.client, 99, Read {}).await.is_ok() }).await);
    assert!(eventually(|| async { ask(&right.client, 99, Read {}).await.is_ok() }).await);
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
async fn silos_share_grains_through_etcd_and_nats(
    #[future(awt)] nats: Option<Server>,
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = nats else { return };
    let Some(etcd) = etcd else { return };
    silos_share_grains(&server, || Shares::Etcd(etcd.endpoint().to_owned())).await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_share_grains_through_nats_alone(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    silos_share_grains(&server, || Shares::Nats(1)).await;
}

/// A caller of a grain nobody holds, asking while the only silo that may
/// host it drains, waits for a host until its deadline, also once that silo
/// left; a later caller is refused at once.
async fn callers_wait_while_the_only_host_drains(server: &Server, shares: impl Fn() -> Shares) {
    let caller = Plan {
        hosts: false,
        ..plan(shares())
    };
    let left = Box::pin(start(server, caller)).await;
    let right = Box::pin(start(server, plan(shares()))).await;
    assert!(eventually(|| async { ask(&left.client, 99, Read {}).await.is_ok() }).await);
    let hosted = || async {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, encoded(2));
        let view = GrainId::<DirectoryApi<Bytes, Peer>>::new(());
        let asked = left.client.request(&view, locate).await.unwrap();
        matches!(asked.reply().await.unwrap(), Located::At(_))
    };
    let nap = Nap { millis: 2_000 };
    let napping = right.client.request(&GrainId::<TallyApi>::new(1), nap);
    let napping = napping.await.unwrap();
    let ((), waited) = tokio::join!(right.leave(), async {
        assert!(eventually(|| async { !hosted().await }).await);
        let asked = Instant::now();
        assert_eq!(
            ask(&left.client, 2, bump(1)).await,
            Err(CallError::Refused(Refusal::Other))
        );
        asked.elapsed()
    });
    assert_eq!(napping.reply().await, Ok(()));
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(100)),
        "{waited:?}"
    );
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

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_wait_while_the_only_host_drains_with_etcd(
    #[future(awt)] nats: Option<Server>,
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = nats else { return };
    let Some(etcd) = etcd else { return };
    let shares = || Shares::Etcd(etcd.endpoint().to_owned());
    callers_wait_while_the_only_host_drains(&server, shares).await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_wait_while_the_only_host_drains_with_nats_alone(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    callers_wait_while_the_only_host_drains(&server, || Shares::Nats(1)).await;
}

/// Run a silo that hosts tally `key`, counted to 2 and to be reminded of 10
/// more, in a runtime of its own. Tell `ready` where it is once set up, and
/// kill the runtime on `die`: the silo drains nothing and withdraws
/// nothing. Returns once no task of it runs any more, and it answers
/// nobody.
fn doomed(
    nats: String,
    shares: Shares,
    key: u32,
    ready: oneshot::Sender<Peer>,
    die: oneshot::Receiver<()>,
) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let nats = connect(nats).await;
        let silo = Box::pin(start_on(nats, plan(shares))).await;
        assert!(eventually(|| async { ask(&silo.client, key, Read {}).await == Ok((0, 0)) }).await);
        let counted = eventually(|| async {
            ask(&silo.client, key, Read {}).await == Ok((2, 0))
                || ask(&silo.client, key, bump(2)).await == Ok(2)
        });
        assert!(counted.await);
        let arm = || Arm {
            schedule: Schedule::once(DUE),
            bump: bump(10),
        };
        assert!(eventually(|| async { ask(&silo.client, key, arm()).await == Ok(true) }).await);
        ready.send(silo.me).unwrap();
        die.await.unwrap();
    });
    drop(runtime);
}

/// What makes a silo the holder of a grain in the directory.
enum Hold {
    /// In NATS: the session at this subject, which the claim names.
    Session(String),
    /// In etcd, asked through this client: the lease the claim is under.
    Lease(Box<etcd_client::Client>, i64),
}

async fn ledger(server: &Server) -> jetstream::stream::Stream {
    jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap()
}

/// The last record at `subject` of the directory in NATS, if there is one.
/// Fails the test when NATS does not tell.
async fn last(ledger: &jetstream::stream::Stream, subject: &str) -> Option<StreamMessage> {
    match ledger.get_last_raw_message_by_subject(subject).await {
        Ok(last) => Some(last),
        Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => None,
        Err(error) => panic!("NATS did not tell what is at {subject}: {error}"),
    }
}

/// Whether the record at `subject` of the directory in NATS stands: it was
/// neither erased nor did it expire.
async fn standing(server: &Server, subject: &str) -> bool {
    let ledger = ledger(server).await;
    last(&ledger, subject).await.is_some_and(|last| {
        ["KV-Operation", "Nats-Marker-Reason"]
            .iter()
            .all(|header| last.headers.get(*header).is_none())
    })
}

/// What makes the silo at `dead` the holder of tally `key`, if it is. Asks
/// what keeps the directory, not a silo's view of it.
async fn hold(server: &Server, shares: &Shares, key: u32, dead: &Peer) -> Option<Hold> {
    let interface = Fingerprint::interface::<TallyApi>().get();
    let key = hex::encode(encoded(key));
    let mut buf = [0; 16];
    let written = Postcard.encode(dead, &mut buf).unwrap();
    let dead = &buf[..written];
    match shares {
        Shares::Memory => panic!("a directory in memory dies with its silo"),
        Shares::Etcd(endpoint) => {
            let connecting = Box::pin(etcd_client::Client::connect([endpoint], None));
            let mut etcd = Box::new(connecting.await.unwrap());
            let claim = format!("/teatro/default/claims/{interface:016x}/{key}");
            let found = etcd.get(claim, None).await.unwrap();
            let claim = found.kvs().first()?;
            let (_lease, rest) = claim.value().split_first_chunk::<8>()?;
            let (peer, _number) = rest.split_last_chunk::<8>()?;
            (peer == dead).then(|| Hold::Lease(etcd, claim.lease()))
        }
        Shares::Nats(_) => {
            let claim = format!("teatro.directory.claim.{interface:016x}.k{key}");
            let claim = last(&ledger(server).await, &claim).await?;
            let (session, peer) = claim.payload.split_first_chunk::<8>()?;
            let session = format!(
                "teatro.directory.session.{:016x}",
                u64::from_be_bytes(*session)
            );
            let (_number, peer) = peer.split_first_chunk::<8>()?;
            let held = peer == dead && standing(server, &session).await;
            held.then_some(Hold::Session(session))
        }
    }
}

/// Whether what made a silo the holder of a grain still stands. Fails the
/// test when that cannot be told.
async fn stands(server: &Server, hold: Hold) -> bool {
    match hold {
        Hold::Session(session) => standing(server, &session).await,
        Hold::Lease(mut etcd, lease) => {
            let living = etcd.leases().await.unwrap();
            living.leases().iter().any(|living| living.id() == lease)
        }
    }
}

/// A silo holding tally `key` dies, and `survivor` takes the grain over,
/// though not before the directory let go of the silo that died. Tells
/// whether the silo held the grain until it died: it lets go while alive
/// when NATS answers too late for it to renew its lease, and then nothing
/// was tested but that the survivor holds the grain. That takes a lease at
/// least, since the silo started.
async fn dies(server: &Server, shares: impl Fn() -> Shares, survivor: &Started, key: u32) -> bool {
    let born = Instant::now();
    let (ready, set_up) = oneshot::channel();
    let (kill, die) = oneshot::channel();
    let (address, theirs) = (server.address(), shares());
    let dying = std::thread::spawn(move || doomed(address, theirs, key, ready, die));
    let dead = set_up.await.unwrap();
    let armed = Instant::now();
    assert!(eventually(|| async { ask(&survivor.client, key, Read {}).await == Ok((2, 0)) }).await);
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    assert!(
        armed.elapsed() < DUE,
        "the reminder may have fired before its silo died"
    );
    let Some(hold) = hold(server, &shares(), key, &dead).await else {
        assert!(
            born.elapsed() >= cluster().lease,
            "the silo let go of tally {key} {:?} after it started",
            born.elapsed()
        );
        assert!(eventually(|| async { ask(&survivor.client, key, Read {}).await.is_ok() }).await);
        return false;
    };
    let asked = Instant::now();
    loop {
        if let Ok(read) = ask(&survivor.client, key, Read {}).await {
            assert!(
                !stands(server, hold).await,
                "tally {key} was served while the silo that died still held it"
            );
            let (count, failed) = read;
            assert!(count % 10 == 2 && failed == 0, "{read:?}");
            return true;
        }
        assert!(
            asked.elapsed() < Duration::from_secs(60),
            "the grain never moved"
        );
    }
}

/// [`dies`], until a silo died holding its grain. The survivor delivers
/// the reminder the grain armed there, once or more: a firing goes out
/// again when its turn was not confirmed in time. Tells the last grain the
/// survivor took over, and how many it took.
async fn survives(server: &Server, shares: impl Fn() -> Shares) -> (Started, u32, u32) {
    let survivor = Box::pin(start(server, plan(shares()))).await;
    let mut key = 4;
    while !dies(server, &shares, &survivor, key).await {
        eprintln!("the silo let go of tally {key} before it died: trying again");
        assert!(key < 14, "no silo held its grain until it died");
        key += 1;
    }
    let reminded = |read| matches!(read, Ok((count, 0)) if count >= 12 && count % 10 == 2);
    assert!(
        eventually(|| async { reminded(ask(&survivor.client, key, Read {}).await) }).await,
        "{:?}",
        ask(&survivor.client, key, Read {}).await
    );
    let counted = |count| matches!(count, Ok(count) if count > 12 && count % 10 == 3);
    let bumped = eventually(|| async {
        counted(
            ask(&survivor.client, key, Read {})
                .await
                .map(|(count, _)| count),
        ) || counted(ask(&survivor.client, key, bump(1)).await)
    });
    assert!(
        bumped.await,
        "{:?}",
        ask(&survivor.client, key, Read {}).await
    );
    (survivor, key, key - 3)
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_of_a_silo_that_died_go_on_elsewhere_with_etcd(
    #[future(awt)] nats: Option<Server>,
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = nats else { return };
    let Some(etcd) = etcd else { return };
    survives(&server, || Shares::Etcd(etcd.endpoint().to_owned())).await;
}

/// How many claims on tallies are in the directory, standing or not.
async fn claims(server: &Server) -> usize {
    let tallies = Fingerprint::interface::<TallyApi>().get();
    ledger(server)
        .await
        .info_with_subjects(format!("teatro.directory.claim.{tallies:016x}.>"))
        .await
        .unwrap()
        .count()
        .await
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_of_a_silo_that_died_go_on_elsewhere_with_nats_alone(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (_survivor, _, taken) = survives(&server, || Shares::Nats(1)).await;
    let taken = usize::try_from(taken).unwrap();
    assert!(
        eventually(|| async { claims(&server).await == taken }).await,
        "{} claims are left besides the survivor's",
        claims(&server).await - taken
    );
}

/// A silo that cannot reach NATS any more lets go of its grains before
/// another one may take them.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_cut_off_from_nats_fence_before_their_claims_lapse(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (way, wire) = proxy(&server.address()).await;
    let cut_off = Box::pin(start_on(connect(way).await, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(&cut_off.client, 9, bump(1)).await.is_ok() }).await);
    let other = Box::pin(start(&server, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(&other.client, 9, Read {}).await == Ok((1, 0)) }).await);
    wire.abort();
    let started = Instant::now();
    let (answers, mut answered) = mpsc::unbounded_channel();
    let mut taken = None;
    let mut after = 0;
    while after < 25 {
        let (client, answers) = (cut_off.client.clone(), answers.clone());
        let at = started.elapsed();
        tokio::spawn(async move {
            let served = ask(&client, 9, Read {}).await.is_ok();
            let _test_gone = answers.send((at, started.elapsed(), served));
        });
        if taken.is_none() {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "nobody took the grain"
            );
            if ask(&other.client, 9, Read {}).await.is_ok() {
                taken = Some(started.elapsed());
            }
        } else {
            after += 1;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(answers);
    let taken = taken.unwrap();
    let mut first_refused = None::<Duration>;
    while let Some((asked, at, served)) = answered.recv().await {
        assert!(
            !served || asked < taken,
            "asked at {asked:?}, after the grain was taken at {taken:?}, and served"
        );
        if !served {
            first_refused = Some(first_refused.map_or(at, |first| first.min(at)));
        }
    }
    eprintln!("refused from {first_refused:?}, taken after {taken:?}");
    assert!(first_refused.is_some(), "the cut-off silo never refused");
    assert!(eventually(|| async { ask(&other.client, 9, bump(1)).await == Ok(2) }).await);
}

/// Whether the record at `session` of the directory in NATS expired. Fails
/// the test when NATS does not tell.
async fn session_ended(ledger: &jetstream::stream::Stream, session: &str) -> bool {
    last(ledger, session)
        .await
        .is_none_or(|last| last.headers.get("Nats-Marker-Reason").is_some())
}

/// A silo whose NATS hangs, rather than being gone, stops serving its grains
/// before its session ends, from when another silo may take them, even
/// though its requests to NATS give up later than that. Refusing what it
/// is asked next waits for those requests, and for the renewal they queue
/// behind, so unlike etcd's silos it may refuse after its session ended.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_whose_nats_hangs_stop_serving_before_their_session_ends(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let lease = Duration::from_millis(3_000);
    let hasty = || Plan {
        cluster: Some(
            ClusterConfig::builder()
                .lease(lease)
                .renew_every(Duration::from_millis(100))
                .build(),
        ),
        directory: Some((
            DirectoryConfig::builder()
                .ttl_margin(Duration::from_millis(2_000))
                .coalesce(Duration::from_millis(50))
                .marker_ttl(Duration::from_secs(1))
                .sweep_every(Duration::from_secs(1))
                .build(),
            Duration::from_millis(2_000),
        )),
        ..plan(Shares::Nats(1))
    };
    let way = server.detour().await;
    let hung = Box::pin(start_on(connect(way.address()).await, hasty())).await;
    assert!(eventually(|| async { ask(&hung.client, 9, bump(1)).await.is_ok() }).await);
    let ledger = ledger(&server).await;
    let sessions: Vec<String> = ledger
        .info_with_subjects("teatro.directory.session.>")
        .await
        .unwrap()
        .map(|found| found.unwrap().0)
        .collect()
        .await;
    let [session] = sessions.as_slice() else {
        panic!("the directory holds sessions {sessions:?}");
    };
    let other = Box::pin(start(&server, hasty())).await;
    way.stall();
    let started = Instant::now();
    let (answers, mut answered) = mpsc::unbounded_channel();
    let mut lapsed = None;
    let mut after = 0;
    while after < 25 {
        let (client, answers) = (hung.client.clone(), answers.clone());
        let at = started.elapsed();
        tokio::spawn(async move {
            let served = ask(&client, 9, Read {}).await == Ok((1, 0));
            let _test_gone = answers.send((at, started.elapsed(), served));
        });
        if lapsed.is_none() {
            assert!(started.elapsed() < lease * 10, "the session never ended");
            if session_ended(&ledger, session).await {
                lapsed = Some(started.elapsed());
            }
        } else {
            after += 1;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(answers);
    let lapsed = lapsed.unwrap();
    let mut last_served = Duration::ZERO;
    while let Some((asked, at, served)) = answered.recv().await {
        assert!(
            !served || asked < lapsed,
            "asked at {asked:?}, after the session ended at {lapsed:?}, and served"
        );
        if served {
            last_served = last_served.max(at);
        }
    }
    eprintln!("served until {last_served:?}, session ended after {lapsed:?}");
    assert!(eventually(|| async { ask(&other.client, 9, bump(1)).await == Ok(2) }).await);
}

/// A drained silo hands its grains over at once, not when its session ends.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_hand_their_grains_over(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let leaving = Box::pin(start(&server, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(&leaving.client, 3, bump(4)).await.is_ok() }).await);
    let staying = Box::pin(start(&server, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(&staying.client, 3, Read {}).await == Ok((4, 0)) }).await);
    let started = Instant::now();
    leaving.vanish().await;
    assert!(eventually(|| async { ask(&staying.client, 3, bump(1)).await == Ok(5) }).await);
    assert!(
        started.elapsed() < session(),
        "handed over after {:?}",
        started.elapsed()
    );
}

/// Two silos count while the servers leading their streams are killed. What
/// was confirmed must be there in the end, whoever held the grain.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn confirmed_turns_survive_nats_losing_its_leaders(
    #[future(awt)] nats_cluster: Option<Trio>,
) {
    let Some(mut trio) = nats_cluster else { return };
    let left = Box::pin(start_on(trio.connect().await, plan(Shares::Nats(3)))).await;
    let right = Box::pin(start_on(trio.connect().await, plan(Shares::Nats(3)))).await;
    let until = Instant::now() + Duration::from_secs(14);
    let counting = [left.client.clone(), right.client].map(|client| {
        tokio::spawn(async move {
            let (mut asked, mut confirmed) = ([0_u32; 4], [0_u32; 4]);
            while Instant::now() < until {
                for key in 0..4_u8 {
                    let at = usize::from(key);
                    asked[at] += 1;
                    if ask(&client, key.into(), bump(1)).await.is_ok() {
                        confirmed[at] += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            (asked, confirmed)
        })
    });
    for stream in ["teatro-directory", "KV_teatro-grains", "teatro-directory"] {
        tokio::time::sleep(Duration::from_secs(1)).await;
        trio.crash_leader(stream, Duration::from_millis(700)).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let [one, other] = counting;
    let ((asked_one, one), (asked_other, other)) = (one.await.unwrap(), other.await.unwrap());
    for key in 0..4_u8 {
        let at = usize::from(key);
        // Counting by nothing is saved, so it fails on state that is not the
        // latest.
        let asked = Instant::now();
        let count = loop {
            if let Ok(count) = ask(&left.client, key.into(), bump(0)).await {
                break count;
            }
            assert!(
                asked.elapsed() < Duration::from_secs(20),
                "tally {key} never came back"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let confirmed = one[at] + other[at];
        eprintln!("tally {key}: {count} counted, {confirmed} confirmed");
        assert!(count >= confirmed, "{count} counted, {confirmed} confirmed");
        assert!(count <= asked_one[at] + asked_other[at]);
        assert!(confirmed > 50, "only {confirmed} turns succeeded");
    }
}
