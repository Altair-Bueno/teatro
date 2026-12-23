//! A silo whose etcd login ran out: its token expired, or the member that
//! issued it restarted.

#![expect(
    clippy::unwrap_used,
    reason = "a test whose etcd cannot be reached or steered fails"
)]

use core::time::Duration;

use etcd_client::Client;
use etcd_client::ConnectOptions;
use rstest::rstest;
use teatro::system::Presence;
use teatro::system::Renew;
use teatro::system::Term;
use teatro::testing::Shared;
use teatro::testing::Stage;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::EtcdSetup;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::hang::PATIENCE;
use crate::members::advertise;
use crate::security::Etcd;
use crate::security::connect;

/// A private etcd that requires a login, whose tokens expire once unused for
/// `token_ttl` seconds, and the settings of a silo that may do everything
/// there.
async fn guarded(token_ttl: u32) -> Option<(EtcdServer, EtcdConfig)> {
    let setup = EtcdSetup::builder()
        .flags(vec![format!("--auth-token-ttl={token_ttl}")])
        .build();
    let server = EtcdServer::start(setup).await?;
    let mut admin = server.client().await.unwrap();
    admin.user_add("root", "secret", None).await.unwrap();
    admin.user_grant_role("root", "root").await.unwrap();
    admin.auth_enable().await.unwrap();
    let root = Credentials::builder()
        .user("root")
        .password("secret")
        .build();
    let settings = EtcdConfig::builder()
        .endpoints(vec![server.endpoint().to_owned()])
        .credentials(root)
        .build();
    Some((server, settings))
}

/// A client that keeps the token it logged in with.
async fn probe(server: &EtcdServer) -> Client {
    let options = ConnectOptions::new().with_user("root", "secret");
    Client::connect([server.endpoint()], Some(options))
        .await
        .unwrap()
}

/// Waits until a token that nobody used since this began has expired, and so
/// has every token unused for longer.
async fn left_alone(server: &EtcdServer) {
    let mut probe = probe(server).await;
    sleep(Duration::from_secs(6)).await;
    let answer = probe.get("/", None).await.map(drop);
    let said = format!("{answer:?}");
    assert!(said.contains("invalid auth token"), "{said}");
}

/// The first request a directory makes with its expired token.
#[derive(Debug, Clone, Copy)]
enum First {
    /// A write that is not sent twice.
    Advertise,
    /// Keeping the lease alive beside reading the presence key.
    Renew,
    Revoke,
}

#[rstest]
#[case::a_write_not_sent_twice(First::Advertise)]
#[case::a_renewal(First::Renew)]
#[case::revoking_the_lease(First::Revoke)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_log_in_again_once_the_token_expired(#[case] first: First) {
    let Some((server, settings)) = guarded(2).await else {
        return;
    };
    let directory = connect(1, &settings).await.unwrap();
    let revoker = directory.revoker();
    let mut stage = Stage::with(directory, ());
    left_alone(&server).await;
    match first {
        First::Advertise => assert_eq!(advertise(&mut stage, 1).await, Ok(())),
        First::Renew => {
            let lease = Duration::from_secs(30);
            let renewed = Box::pin(stage.on(Renew { lease }).run_async::<Shared>()).await;
            assert_eq!(renewed.result, Ok(Ok(Term::OPENING)));
        }
        First::Revoke => {}
    }
    revoker.revoke().await.unwrap();
}

/// Asserts that `watch` hears a silo with `settings` join.
async fn assert_hears_a_join(
    watch: &mut teatro_etcd::Presences<u8, teatro::runtime::Postcard>,
    settings: &EtcdConfig,
) {
    let other = connect(2, settings).await.unwrap();
    let heard = timeout(PATIENCE, watch.next()).await;
    assert!(
        matches!(heard, Ok(Some(Presence::Joined { silo: 2, .. }))),
        "{heard:?}"
    );
    other.revoke().await.unwrap();
}

/// etcd opens a watch asked for with an expired token, and cancels it at
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watch_opened_once_the_token_expired_hears() {
    let Some((server, settings)) = guarded(2).await else {
        return;
    };
    let directory = connect(1, &settings).await.unwrap();
    left_alone(&server).await;
    let mut watch = directory.presence().await.unwrap();
    assert_hears_a_join(&mut watch, &settings).await;
}

/// Has `directory` watch its own lease, saying when it is lost.
fn watched(directory: &mut Etcd) -> mpsc::UnboundedReceiver<()> {
    let (tell, told) = mpsc::unbounded_channel();
    let watch = directory.lease_watch();
    tokio::spawn(watch.run(move || {
        let _test_gone = tell.send(());
    }));
    told
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_watches_outlive_their_token() {
    let Some((server, settings)) = guarded(2).await else {
        return;
    };
    let mut directory = connect(1, &settings).await.unwrap();
    let mut lost = watched(&mut directory);
    let mut watch = directory.presence().await.unwrap();
    left_alone(&server).await;
    assert_hears_a_join(&mut watch, &settings).await;
    directory.revoke().await.unwrap();
    assert_eq!(timeout(PATIENCE, lost.recv()).await, Ok(Some(())));
}

/// Restarts `server`, and waits until it refuses the token issued before.
///
/// etcd keeps tokens in memory, and issues them again as it replays its log,
/// from the last entry its database holds on. So something is written after
/// the login, and given the fraction of a second it takes to be committed.
async fn restart(server: &mut EtcdServer) {
    let mut probe = probe(server).await;
    probe.put("since", "login", None).await.unwrap();
    sleep(Duration::from_secs(1)).await;
    server.restart().await;
    let said = timeout(PATIENCE, async {
        loop {
            let answer = timeout(Duration::from_secs(1), probe.get("/", None)).await;
            let said = format!("{answer:?}");
            if said.contains("invalid auth token") || said.starts_with("Ok(Ok(") {
                break said;
            }
        }
    });
    let said = said.await.unwrap();
    assert!(said.contains("invalid auth token"), "{said}");
}

/// A member refuses the tokens it issued before it restarted, however long
/// they last.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn silos_log_in_again_once_their_member_restarted() {
    let Some((mut server, settings)) = guarded(300).await else {
        return;
    };
    let mut directory = connect(1, &settings).await.unwrap();
    let mut lost = watched(&mut directory);
    restart(&mut server).await;
    let mut watch = timeout(PATIENCE, async {
        loop {
            if let Ok(watch) = directory.presence().await {
                break watch;
            }
        }
    })
    .await
    .expect("requests reach the restarted member");
    assert_hears_a_join(&mut watch, &settings).await;
    directory.revoke().await.unwrap();
    assert_eq!(timeout(PATIENCE, lost.recv()).await, Ok(Some(())));
}
