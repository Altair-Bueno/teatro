//! Lapses that a renewal must tell although the one before it failed, or
//! although etcd looks as it did when the silo connected.

#![expect(
    clippy::unwrap_used,
    reason = "a test whose etcd cannot be reached or steered fails"
)]

use core::time::Duration;

use etcd_client::Client;
use etcd_client::GetOptions;
use etcd_client::KeyValue;
use etcd_client::LeaseStatus;
use etcd_client::Permission;
use rstest::rstest;
use teatro::NoReply;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::testing::Shared;
use teatro::testing::Stage;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd as EtcdServer;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::etcd;
use tokio::time::timeout;

use crate::gate::Gate;
use crate::hang::PATIENCE;
use crate::hang::gated;
use crate::security::Etcd;
use crate::security::connect;

const LEASE: Duration = Duration::from_secs(30);
const SILOS: &str = "/teatro/default/silos/";

async fn renew(stage: &mut Stage<Etcd>) -> Result<Result<Term, Superseded>, NoReply> {
    Box::pin(stage.on(Renew { lease: LEASE }).run_async::<Shared>())
        .await
        .result
}

/// The lease ids `admin` sees.
async fn leases(admin: &mut Client) -> Vec<i64> {
    let held = admin.leases().await.unwrap();
    held.leases().iter().map(LeaseStatus::id).collect()
}

/// The revisions that created the silos' presence keys.
async fn created(admin: &mut Client) -> Vec<i64> {
    let all = GetOptions::new().with_prefix();
    let found = admin.get(SILOS, Some(all)).await.unwrap();
    found.kvs().iter().map(KeyValue::create_revision).collect()
}

/// Gives the silos' user `permission` for the keys it starts with, in place
/// of the one it had for them.
async fn allow(admin: &mut Client, permission: Permission) {
    let permission = permission.with_prefix();
    admin
        .role_grant_permission("silos", permission)
        .await
        .unwrap();
}

/// A renewal is granted the lease again but may not write the presence key:
/// it gets no reply, and the next one still tells of the lapse, as does every
/// one after it.
#[rstest]
#[tokio::test]
async fn lapses_are_told_after_a_renewal_that_failed_halfway(
    #[future(awt)] etcd: Option<EtcdServer>,
) {
    let Some(server) = etcd else { return };
    let mut open = server.client().await.unwrap();
    for (user, role) in [("root", "root"), ("silo", "silos")] {
        open.user_add(user, "secret", None).await.unwrap();
        open.role_add(role).await.unwrap();
        open.user_grant_role(user, role).await.unwrap();
    }
    allow(&mut open, Permission::read_write(SILOS)).await;
    open.auth_enable().await.unwrap();
    let options = etcd_client::ConnectOptions::new().with_user("root", "secret");
    let mut admin = Client::connect([server.endpoint()], Some(options))
        .await
        .unwrap();
    let settings = EtcdConfig::builder()
        .endpoints(vec![server.endpoint().to_owned()])
        .credentials(
            Credentials::builder()
                .user("silo")
                .password("secret")
                .build(),
        )
        .build();
    let mut stage = Stage::with(connect(1, &settings).await.unwrap(), ());
    assert_eq!(renew(&mut stage).await, Ok(Ok(Term::OPENING)));

    let held = leases(&mut admin).await;
    admin.lease_revoke(held[0]).await.unwrap();
    allow(&mut admin, Permission::read(SILOS)).await;
    assert_eq!(renew(&mut stage).await, Err(NoReply));
    assert_eq!(leases(&mut admin).await, held, "the lease was not granted");
    assert!(created(&mut admin).await.is_empty(), "the key was written");

    allow(&mut admin, Permission::read_write(SILOS)).await;
    let renewed = renew(&mut stage).await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
    assert_eq!(renew(&mut stage).await, renewed);
}

/// An etcd that lost its data counts its revisions from the start again, so
/// it creates the silo's presence key at the revision it did before. Another
/// etcd, as empty as the first one was, stands in for it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_etcd_that_lost_its_data_is_a_lapse(#[future(awt)] etcd: Option<EtcdServer>) {
    let Some(server) = etcd else { return };
    let Some(empty) = EtcdServer::start(EtcdSetup::builder().build()).await else {
        return;
    };
    let (tell, _holds, address) = gated(server.endpoint()).await;
    let settings = EtcdConfig::builder()
        .endpoints(vec![format!("http://{address}")])
        .build();
    let mut stage = Stage::with(connect(1, &settings).await.unwrap(), ());
    assert_eq!(renew(&mut stage).await, Ok(Ok(Term::OPENING)));

    let (_, other) = empty.endpoint().split_once("://").unwrap();
    tell.send(Gate::To(other.parse().unwrap())).unwrap();
    let mut admin = empty.client().await.unwrap();
    let renewed = timeout(PATIENCE, async {
        loop {
            // The gate may not have cut the connection yet, and a renewal
            // fails when it does.
            if let Ok(Ok(term)) = renew(&mut stage).await
                && !created(&mut admin).await.is_empty()
            {
                break term;
            }
        }
    });
    let renewed = renewed.await.unwrap();
    let mut before = server.client().await.unwrap();
    assert_eq!(created(&mut admin).await, created(&mut before).await);
    assert_ne!(renewed, Term::OPENING);
    assert_eq!(renew(&mut stage).await, Ok(Ok(renewed)));
}
