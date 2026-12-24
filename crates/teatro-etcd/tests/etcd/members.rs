//! The directory with two etcd endpoints of which one, or the way to it, is
//! out of order. Both lead to the same etcd, so the other always answers.

#![expect(
    clippy::unwrap_used,
    reason = "a test whose etcd cannot be reached or steered fails"
)]

use core::time::Duration;

use rstest::rstest;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Presence;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::Term;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::etcd;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_test::Shared;
use teatro_test::Stage;
use teatro_tokio::Tokio;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::gate::Gate;
use crate::gate::Held;
use crate::hang::PATIENCE;
use crate::hang::gated;
use crate::security::Etcd;
use crate::security::connect;

/// PINGs find a hang after a second or two, before a request gives up.
fn config(endpoints: Vec<String>) -> EtcdConfig {
    EtcdConfig::builder()
        .endpoints(endpoints)
        .request_timeout(Duration::from_secs(9))
        .keep_alive_interval(Duration::from_secs(1))
        .keep_alive_timeout(Duration::from_secs(1))
        .build()
}

/// An endpoint nobody listens on.
async fn refusing() -> String {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

/// Renews the silo's lease, which asks etcd on the connections of requests,
/// not on those of watches.
pub(crate) async fn renew(stage: &mut Stage<Etcd>) -> Result<Term, NoReply> {
    let lease = Duration::from_secs(30);
    let renewed = Box::pin(stage.on(Renew { lease }).run_async::<Shared>()).await;
    renewed.result.map(Result::unwrap)
}

/// Has `directory` ask etcd, over and over, until `holds` said `times` that
/// the gate's client dropped a connection. Every request must be answered.
async fn assert_answered_until_dropped(
    stage: &mut Stage<Etcd>,
    holds: &mut mpsc::UnboundedReceiver<Held>,
    times: usize,
) {
    let met = timeout(PATIENCE, async {
        let mut dropped = 0;
        while dropped < times {
            assert_eq!(renew(stage).await, Ok(Term::OPENING));
            while let Ok(held) = holds.try_recv() {
                dropped += usize::from(held == Held::Dropped);
            }
        }
    });
    assert!(met.await.is_ok(), "no request met the faulty member");
}

/// One of two endpoints refuses every connection. Half the requests or so
/// would go to it, those that write as well as those that read, and many run
/// at once, so that one meets it again after it was refused.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_refuses_connections_fails_no_request(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else { return };
    let settings = config(vec![refusing().await, server.endpoint().to_owned()]);
    let directory = connect(1, &settings).await.unwrap();
    for _ in 0..50 {
        let (a, b, c, d) = tokio::join!(
            directory.presence(),
            directory.presence(),
            directory.presence(),
            directory.presence(),
        );
        for answer in [a, b, c, d] {
            let answer = answer.map(drop);
            assert!(answer.is_ok(), "{answer:?}");
        }
    }
    let mut stage = Stage::with(directory, ());
    for key in 0..100_u8 {
        assert_eq!(advertise(&mut stage, key).await, Ok(()));
    }
}

/// Connecting reaches the member that answers, though it has to
/// authenticate first and the other endpoint refuses.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silos_authenticate_with_the_member_that_answers(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else { return };
    let mut admin = server.client().await.unwrap();
    admin.user_add("root", "secret", None).await.unwrap();
    admin.user_grant_role("root", "root").await.unwrap();
    admin.auth_enable().await.unwrap();
    let root = Credentials::builder()
        .user("root")
        .password("secret")
        .build();
    let settings = EtcdConfig {
        credentials: Some(root),
        ..config(vec![refusing().await, server.endpoint().to_owned()])
    };
    for me in 1..=10 {
        let directory = connect(me, &settings).await.unwrap();
        directory.revoke().await.unwrap();
    }
}

/// One of two members stops answering on its open connection, or takes
/// connections and never answers, as a frozen etcd does. Requests that may
/// be repeated get their answer from the other.
#[rstest]
#[case::on_an_open_connection(Gate::Hung)]
#[case::on_every_connection(Gate::Silent)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_hangs_fails_no_request_that_may_be_repeated(
    #[future(awt)] etcd: Option<EtcdServer>,
    #[case] stuck: Gate,
) {
    let Some(server) = etcd else { return };
    let (tell, mut holds, address) = gated(server.endpoint()).await;
    let settings = config(vec![
        format!("http://{address}"),
        server.endpoint().to_owned(),
    ]);
    let directory = connect(1, &settings).await.unwrap();
    let mut stage = Stage::with(directory, ());
    warm_up(&mut stage).await;
    tell.send(stuck).unwrap();
    assert_answered_until_dropped(&mut stage, &mut holds, 1).await;
}

/// Connecting asks for the presence key first, then revokes what it found
/// under another silo. The one way to etcd loses what comes of one of the
/// two: an earlier incarnation stays in the way only if the revoke never
/// arrived, and the error then tells of that request, not of another silo.
#[rstest]
#[case::the_revoke_unanswered(true, Gate::MuteAt(2), true)]
#[case::the_revoke_lost(true, Gate::HangAt(2), false)]
#[case::the_read_unanswered_and_the_name_free(false, Gate::MuteAt(1), true)]
#[case::the_read_unanswered_and_the_name_taken(true, Gate::MuteAt(1), false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silo_connects_unless_its_name_stays_taken(
    #[future(awt)] etcd: Option<EtcdServer>,
    #[case] taken: bool,
    #[case] losing: Gate,
    #[case] joins: bool,
) {
    let Some(server) = etcd else { return };
    let (tell, mut holds, address) = gated(server.endpoint()).await;
    let named = ClusterConfig::builder().name("silo").build();
    let connect = async |me: u8, settings: &EtcdConfig| {
        Box::pin(Etcd::connect(
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &named,
            settings,
        ))
        .await
    };
    if taken {
        let healthy = config(vec![server.endpoint().to_owned()]);
        connect(0, &healthy).await.unwrap();
    }
    tell.send(losing).unwrap();
    let settings = config(vec![format!("http://{address}")]);
    let (connected, lost) = tokio::join!(connect(1, &settings), async {
        let lost = holds.recv().await;
        tell.send(Gate::Open).unwrap();
        lost
    });
    assert_eq!(lost, Some(Held::Taken));
    if joins {
        assert!(connected.is_ok(), "{connected:?}");
    } else {
        assert!(
            matches!(
                connected,
                Err(teatro_etcd::Error::Etcd(_) | teatro_etcd::Error::Timeout)
            ),
            "{connected:?}"
        );
    }
}

/// A silo that starts again under its name ends the lease of its earlier
/// incarnation first. When the member that hangs swallows that request, the
/// other one is asked, so the earlier incarnation is not taken for another
/// silo. About half the requests go to the member that hangs.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_silo_connects_past_a_member_that_hangs(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else { return };
    let (tell, _holds, address) = gated(server.endpoint()).await;
    let named = ClusterConfig::builder().name("silo").build();
    let connect = async |me: u8, settings: &EtcdConfig| {
        Box::pin(Etcd::connect(
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &named,
            settings,
        ))
        .await
    };
    let healthy = server.endpoint().to_owned();
    connect(0, &config(vec![healthy.clone()])).await.unwrap();
    tell.send(Gate::Silent).unwrap();
    let settings = config(vec![healthy, format!("http://{address}")]);
    for me in 1..=8 {
        let connected = connect(me, &settings).await;
        assert!(connected.is_ok(), "incarnation {me}: {connected:?}");
    }
}

/// A member whose TLS handshake never ends fails a connection each time
/// `connect_timeout` runs out, and none of the requests.
#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_hangs_in_the_handshake_fails_no_request() {
    use crate::security::tls::guarded;
    use crate::security::tls::pki;

    let Some((server, trusted)) = Box::pin(guarded(&pki())).await else {
        return;
    };
    let (tell, mut holds, address) = gated(server.endpoint()).await;
    let settings = EtcdConfig {
        tls: Some(trusted),
        connect_timeout: Duration::from_millis(500),
        ..config(vec![
            format!("https://{address}"),
            server.endpoint().to_owned(),
        ])
    };
    tell.send(Gate::Silent).unwrap();
    let directory = connect(1, &settings).await.unwrap();
    // The client connects anew only once a request took the error of the
    // connection it dropped before.
    let mut stage = Stage::with(directory, ());
    assert_answered_until_dropped(&mut stage, &mut holds, 4).await;
}

/// The two gates that are the only way of a silo to etcd.
struct Ways {
    tell: [mpsc::UnboundedSender<Gate>; 2],
    holds: [mpsc::UnboundedReceiver<Held>; 2],
}

impl Ways {
    /// Has every connection the silo made hang. etcd answers new ones.
    async fn hang(&mut self) {
        for tell in &self.tell {
            tell.send(Gate::Hung).unwrap();
        }
        let [one, other] = &mut self.holds;
        let hung = timeout(PATIENCE, async {
            tokio::select! {
                held = one.recv() => held,
                held = other.recv() => held,
            }
        });
        assert_eq!(hung.await, Ok(Some(Held::Taken)));
    }
}

/// Gives `directory` time to connect to every member.
async fn warm_up(stage: &mut Stage<Etcd>) {
    for _ in 0..20 {
        assert_eq!(renew(stage).await, Ok(Term::OPENING));
    }
}

/// A silo with `settings` that reaches `server` over two gates only, and
/// had time to connect to both.
async fn gated_twice(server: &EtcdServer, settings: EtcdConfig) -> (Stage<Etcd>, Ways) {
    let (tell_one, one, first) = gated(server.endpoint()).await;
    let (tell_other, other, second) = gated(server.endpoint()).await;
    let settings = EtcdConfig {
        endpoints: vec![format!("http://{first}"), format!("http://{second}")],
        ..settings
    };
    let directory = connect(1, &settings).await.unwrap();
    let mut stage = Stage::with(directory, ());
    warm_up(&mut stage).await;
    let ways = Ways {
        tell: [tell_one, tell_other],
        holds: [one, other],
    };
    (stage, ways)
}

/// All connections of a silo hang at once, as when a firewall forgets them:
/// its next round of renewals still goes through, of its lease and of what
/// it advertises, with the settings a silo has by default. There a request
/// may give up before a PING finds the hang.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silo_renews_though_all_its_connections_hang(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else { return };
    let defaults = EtcdConfig::builder().endpoints(Vec::new()).build();
    let (mut stage, mut ways) = gated_twice(&server, defaults).await;
    for key in 0..3 {
        assert_eq!(advertise(&mut stage, key).await, Ok(()));
    }
    ways.hang().await;
    assert_eq!(renew(&mut stage).await, Ok(Term::OPENING));
    for key in 0..3 {
        assert_eq!(advertise(&mut stage, key).await, Ok(()));
    }
}

/// A watch opened while all connections of a silo hang goes on hearing.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watch_opens_though_all_connections_hang(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else { return };
    let (stage, mut ways) = gated_twice(&server, config(Vec::new())).await;
    ways.hang().await;
    let mut watch = stage.grain().presence().await.unwrap();
    let other = connect(2, &config(vec![server.endpoint().to_owned()]))
        .await
        .unwrap();
    let heard = timeout(PATIENCE, watch.next()).await;
    assert!(
        matches!(heard, Ok(Some(Presence::Joined { silo: 2, .. }))),
        "{heard:?}"
    );
    other.revoke().await.unwrap();
}

const INTERFACE: u64 = 7;

pub(crate) async fn advertise(stage: &mut Stage<Etcd>, key: u8) -> Result<(), NoReply> {
    let advert = Advertise {
        interface: Fingerprint::from(INTERFACE),
        eligible: Eligible::Key(vec![key]),
        version: 1,
        hosting: Hosting::Open,
        sharing: Sharing::One,
    };
    Box::pin(stage.on(advert).run_async::<Shared>())
        .await
        .result
}

/// etcd carries an advertisement out, but its answer is lost: the directory
/// says it does not know, and does not write it again, since the first one
/// could also arrive after a withdrawal.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_whose_answer_is_lost_is_not_repeated(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else { return };
    let (mut stage, ways) = gated_twice(&server, config(Vec::new())).await;
    let mut admin = server.client().await.unwrap();
    let all = etcd_client::GetOptions::new().with_prefix();
    let mut lost = 0;
    for key in 0..20 {
        for tell in &ways.tell {
            tell.send(Gate::Mute).unwrap();
        }
        let advertised = advertise(&mut stage, key).await;
        let found = admin
            .get("/teatro/default/advertise/", Some(all.clone()))
            .await
            .unwrap();
        for kv in found.kvs() {
            assert_eq!(kv.version(), 1, "{:?} was written again", kv.key_str());
        }
        if advertised == Err(NoReply) && found.kvs().len() > usize::from(key) {
            lost += 1;
            if lost == 2 {
                return;
            }
        }
    }
    panic!("no answer was lost");
}
