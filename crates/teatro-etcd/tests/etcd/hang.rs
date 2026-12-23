//! The directory while etcd, or the way to it, hangs on a connection that
//! stays open.

#![expect(
    clippy::unwrap_used,
    reason = "a test whose etcd cannot be reached or steered fails"
)]

use core::net::SocketAddr;
use core::time::Duration;

use rstest::rstest;
use teatro::system::Presence;
use teatro::testing::Stage;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::etcd;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::gate::Gate;
use crate::gate::Held;
use crate::gate::gate;
use crate::members::renew;
use crate::security::Etcd;
use crate::security::connect;

/// Longer than anything here may take, however busy the machine is.
pub(crate) const PATIENCE: Duration = Duration::from_secs(30);

fn config(endpoint: String) -> EtcdConfig {
    EtcdConfig::builder()
        .endpoints(vec![endpoint])
        .request_timeout(Duration::from_secs(1))
        .keep_alive_interval(Duration::from_secs(1))
        .keep_alive_timeout(Duration::from_secs(1))
        .build()
}

/// A gate before the etcd at `endpoint`: how to tell it what to do, what it
/// says of the connections it holds, and where it listens.
pub(crate) async fn gated(
    endpoint: &str,
) -> (
    mpsc::UnboundedSender<Gate>,
    mpsc::UnboundedReceiver<Held>,
    SocketAddr,
) {
    let (_, etcd) = endpoint.split_once("://").unwrap();
    let (tell, told) = mpsc::unbounded_channel();
    let (held, holds) = mpsc::unbounded_channel();
    let address = gate(etcd.parse().unwrap(), told, held).await;
    (tell, holds, address)
}

/// Asks etcd until it answers.
async fn answered(directory: &Etcd) {
    let mut said = None;
    let answered = timeout(PATIENCE, async {
        while let Err(error) = directory.presence().await {
            said = Some(error);
        }
    });
    let answered = answered.await;
    assert!(
        answered.is_ok(),
        "etcd answers new connections, but requests still fail: {said:?}"
    );
}

/// Asserts that a directory with `settings`, which keeps no watch, reaches
/// etcd again by itself after its connection became `stuck`.
async fn assert_requests_recover(
    stuck: Gate,
    settings: &EtcdConfig,
    tell: &mpsc::UnboundedSender<Gate>,
    holds: &mut mpsc::UnboundedReceiver<Held>,
) {
    let mut stage = Stage::with(connect(1, settings).await.unwrap(), ());
    tell.send(stuck).unwrap();
    let taken = timeout(PATIENCE, async {
        loop {
            let _answered_or_not = renew(&mut stage).await;
            if let Ok(taken) = holds.try_recv() {
                break taken;
            }
        }
    });
    assert_eq!(taken.await, Ok(Held::Taken));
    tell.send(Gate::Open).unwrap();
    let renewed = timeout(PATIENCE, async {
        while renew(&mut stage).await.is_err() {}
    });
    assert!(
        renewed.await.is_ok(),
        "etcd answers new connections, but requests still fail"
    );
    let dropped = timeout(PATIENCE, holds.recv()).await;
    assert_eq!(dropped, Ok(Some(Held::Dropped)));
    stage.grain().revoke().await.unwrap();
}

/// Requests reach etcd again although the connection they went out on
/// stays open, whether it hangs after it was used or never was answered.
#[rstest]
#[case::after_it_was_used(Gate::Hung)]
#[case::before_its_first_answer(Gate::Silent)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_leave_a_connection_that_hangs(
    #[future(awt)] etcd: Option<EtcdServer>,
    #[case] stuck: Gate,
) {
    let Some(server) = etcd else { return };
    let (tell, mut holds, address) = gated(server.endpoint()).await;
    let settings = config(format!("http://{address}"));
    Box::pin(assert_requests_recover(stuck, &settings, &tell, &mut holds)).await;
}

#[cfg(feature = "tls")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_leave_a_tls_connection_that_hangs() {
    use crate::security::tls::guarded;
    use crate::security::tls::pki;

    let Some((server, trusted)) = Box::pin(guarded(&pki())).await else {
        return;
    };
    let (tell, mut holds, address) = gated(server.endpoint()).await;
    let settings = EtcdConfig {
        tls: Some(trusted),
        ..config(format!("https://{address}"))
    };
    let recovering = assert_requests_recover(Gate::Hung, &settings, &tell, &mut holds);
    Box::pin(recovering).await;
}

/// A watch ends when its connection hangs, without a request that finds
/// out, so whoever keeps it can watch anew.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watches_end_when_their_connection_hangs(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else { return };
    let (tell, mut holds, address) = gated(server.endpoint()).await;
    let directory = connect(1, &config(format!("http://{address}")))
        .await
        .unwrap();
    let mut watch = directory.presence().await.unwrap();
    tell.send(Gate::Hung).unwrap();
    let taken = timeout(PATIENCE, holds.recv()).await;
    assert_eq!(taken, Ok(Some(Held::Taken)));
    let heard = timeout(PATIENCE, watch.next()).await;
    assert_eq!(heard, Ok(None), "the watch outlives its connection");
    // The connection of requests hangs too, and is given up only once one
    // is made.
    let dropped = timeout(PATIENCE, async {
        while holds.recv().await == Some(Held::Taken) {}
    });
    assert!(dropped.await.is_ok(), "the watch's connection is kept");
    answered(&directory).await;
    let revoked = timeout(PATIENCE, async {
        while directory.revoke().await.is_err() {}
    });
    assert!(revoked.await.is_ok(), "no request leaves its connection");
}

/// A watch that hears nothing for longer than a hang takes to notice still
/// delivers what comes next: etcd answers its PINGs, and does not find them
/// too many when they are as frequent as it allows. It closes a
/// quiet connection after a few that come sooner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_watches_are_not_cut() {
    let setup = EtcdSetup::builder()
        .flags(vec![String::from("--grpc-keepalive-min-time=1s")])
        .build();
    let Some(server) = EtcdServer::start(setup).await else {
        return;
    };
    let settings = EtcdConfig::builder()
        .endpoints(vec![server.endpoint().to_owned()])
        .keep_alive_interval(Duration::from_secs(1))
        .keep_alive_timeout(Duration::from_secs(4))
        .build();
    let directory = connect(1, &settings).await.unwrap();
    let mut watch = directory.presence().await.unwrap();
    sleep(Duration::from_secs(10)).await;
    let other = connect(2, &settings).await.unwrap();
    let heard = timeout(PATIENCE, watch.next()).await;
    assert!(
        matches!(heard, Ok(Some(Presence::Joined { silo: 2, .. }))),
        "{heard:?}"
    );
    other.revoke().await.unwrap();
    directory.revoke().await.unwrap();
}
