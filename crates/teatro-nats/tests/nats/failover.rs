//! Silos with nothing in common but NATS, for links, state and reminders,
//! and either NATS or etcd for their directory.

use core::time::Duration;
use std::time::Instant;

use async_nats::jetstream;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::system::Schedule;
use teatro_nats::DirectoryConfig;
use teatro_nats::ReminderConfig;
use teatro_silo::ClusterConfig;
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
use crate::silo::LEASE;
use crate::silo::Plan;
use crate::silo::Shares;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::eventually;
use crate::silo::session;
use crate::silo::start;
use crate::silo::start_on;
use crate::tally::Arm;
use crate::tally::Bump;
use crate::tally::Read;

const fn bump(by: u32) -> Bump {
    Bump { by, failures: 0 }
}

fn plan(shares: Shares) -> Plan {
    let replicas = if let Shares::Nats(replicas) = shares {
        replicas
    } else {
        1
    };
    Plan {
        hosts: true,
        shares,
        reminders: ReminderConfig::builder()
            .replicas(replicas)
            .ack_wait(Duration::from_secs(1))
            .retry_every(Duration::from_millis(100))
            .build(),
        ..Plan::default()
    }
}

async fn silos_share_grains(server: &Server, shares: impl Fn() -> Shares) {
    let left = Box::pin(start(server, plan(shares()))).await;
    let right = Box::pin(start(server, plan(shares()))).await;
    assert!(eventually(|| async { ask(left.client, 99, Read {}).await.is_ok() }).await);
    assert!(eventually(|| async { ask(right.client, 99, Read {}).await.is_ok() }).await);
    for key in 0..16 {
        let (from_left, from_right) = tokio::join!(
            ask(left.client, key, bump(1)),
            ask(right.client, key, bump(1))
        );
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(left.client, key, Read {}).await, Ok((2, 0)));
        assert_eq!(ask(right.client, key, Read {}).await, Ok((2, 0)));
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

/// Run a silo that hosts tally 4, counted to 2 and to be reminded of 10
/// more, in a runtime of its own. Tell `ready` once it is set up, and kill
/// the runtime on `die`: the silo drains nothing, withdraws nothing, and no
/// task of it runs again.
fn doomed(nats: String, shares: Shares, ready: oneshot::Sender<()>, die: oneshot::Receiver<()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let nats = connect(nats).await;
        let silo = Box::pin(start_on(nats, plan(shares))).await;
        assert!(eventually(|| async { ask(silo.client, 4, Read {}).await.is_ok() }).await);
        assert_eq!(ask(silo.client, 4, bump(2)).await, Ok(2));
        let arm = Arm {
            schedule: Schedule::Once(Duration::from_secs(1)),
            bump: bump(10),
        };
        assert_eq!(ask(silo.client, 4, arm).await, Ok(true));
        ready.send(()).unwrap();
        die.await.unwrap();
    });
    runtime.shutdown_background();
}

async fn survives(server: &Server, shares: impl Fn() -> Shares) -> Started {
    let (ready, set_up) = oneshot::channel();
    let (kill, die) = oneshot::channel();
    let (address, theirs) = (server.address(), shares());
    let dying = std::thread::spawn(move || doomed(address, theirs, ready, die));
    set_up.await.unwrap();
    let mut survivor = Box::pin(start(server, plan(shares()))).await;
    assert_eq!(ask(survivor.client, 4, Read {}).await, Ok((2, 0)));
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    assert!(
        ask(survivor.client, 4, Read {}).await.is_err(),
        "the grain was not on the silo that died"
    );
    let _reminding = survivor.remind();
    assert!(
        eventually(|| async { ask(survivor.client, 4, Read {}).await == Ok((12, 0)) }).await,
        "{:?}",
        ask(survivor.client, 4, Read {}).await
    );
    assert_eq!(ask(survivor.client, 4, bump(1)).await, Ok(13));
    survivor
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

/// How many claims are in the directory, standing or not.
async fn claims(server: &Server) -> usize {
    jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap()
        .info_with_subjects("teatro.directory.claim.>")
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
    let _survivor = survives(&server, || Shares::Nats(1)).await;
    assert!(
        eventually(|| async { claims(&server).await == 1 }).await,
        "{} claims are left besides the survivor's",
        claims(&server).await - 1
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
    assert!(eventually(|| async { ask(cut_off.client, 9, bump(1)).await.is_ok() }).await);
    let other = Box::pin(start(&server, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(other.client, 9, Read {}).await == Ok((1, 0)) }).await);
    wire.abort();
    let started = Instant::now();
    let holding = async {
        let mut last = Duration::ZERO;
        while ask(cut_off.client, 9, Read {}).await.is_ok() {
            last = started.elapsed();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        last
    };
    let waiting = async {
        while ask(other.client, 9, Read {}).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        started.elapsed()
    };
    let (let_go, taken) = tokio::join!(holding, waiting);
    eprintln!("let go after {let_go:?}, taken after {taken:?}");
    assert!(let_go >= LEASE / 2, "let go after {let_go:?}");
    assert!(
        let_go < taken,
        "let go after {let_go:?}, taken after {taken:?}"
    );
    assert_eq!(ask(other.client, 9, bump(1)).await, Ok(2));
}

/// Whether the only session in the directory ended.
async fn session_ended(ledger: &jetstream::stream::Stream, session: &str) -> bool {
    match ledger.get_last_raw_message_by_subject(session).await {
        Ok(last) => last.headers.get("Nats-Marker-Reason").is_some(),
        Err(_) => true,
    }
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
                .frame_limit(4 << 20)
                .lease(lease)
                .renew_every(Duration::from_millis(100))
                .build(),
        ),
        directory: Some((
            DirectoryConfig::builder()
                .ttl_margin(Duration::from_millis(600))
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
    assert!(eventually(|| async { ask(hung.client, 9, bump(1)).await.is_ok() }).await);
    let ledger = jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap();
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
    let fencing = async {
        let mut served = Duration::ZERO;
        while ask(hung.client, 9, Read {}).await == Ok((1, 0)) {
            served = started.elapsed();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (served, started.elapsed())
    };
    let lapsing = async {
        while !session_ended(&ledger, session).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        started.elapsed()
    };
    let (answers, mut answered) = mpsc::unbounded_channel();
    let probing = async {
        while started.elapsed() < lease * 2 {
            let (client, answers) = (hung.client, answers.clone());
            tokio::spawn(async move {
                let answer = ask(client, 9, Read {}).await;
                let _test_gone = answers.send((answer.is_ok(), started.elapsed()));
            });
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        drop(answers);
        let mut served = Duration::ZERO;
        while let Some((answered, at)) = answered.recv().await {
            if answered {
                served = served.max(at);
            }
        }
        served
    };
    let ((served, refused), lapsed, probed) = tokio::join!(fencing, lapsing, probing);
    let served = served.max(probed);
    eprintln!("served until {served:?}, refused by {refused:?}, session ended after {lapsed:?}");
    assert!(served >= lease / 2, "served until {served:?} only");
    assert!(
        served < lapsed,
        "served until {served:?}, session ended after {lapsed:?}"
    );
    assert_eq!(ask(other.client, 9, bump(1)).await, Ok(2));
}

/// A drained silo hands its grains over at once, not when its session ends.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_hand_their_grains_over(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let leaving = Box::pin(start(&server, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(leaving.client, 3, bump(4)).await.is_ok() }).await);
    let staying = Box::pin(start(&server, plan(Shares::Nats(1)))).await;
    assert!(eventually(|| async { ask(staying.client, 3, Read {}).await == Ok((4, 0)) }).await);
    let started = Instant::now();
    leaving.vanish().await;
    assert!(eventually(|| async { ask(staying.client, 3, bump(1)).await == Ok(5) }).await);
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
    let counting = [left.client, right.client].map(|client| {
        tokio::spawn(async move {
            let (mut asked, mut confirmed) = ([0_u32; 4], [0_u32; 4]);
            while Instant::now() < until {
                for key in 0..4_u8 {
                    let at = usize::from(key);
                    asked[at] += 1;
                    if ask(client, key.into(), bump(1)).await.is_ok() {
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
            if let Ok(count) = ask(left.client, key.into(), bump(0)).await {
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
