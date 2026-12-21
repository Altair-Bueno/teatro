//! An etcd that requires logins, shared by a cloud silo and an edge silo
//! that each hold the login of their own kind.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::time::Duration;

use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::Follow;
use cloud_to_things_api::GetPower;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::InstallationId;
use cloud_to_things_api::SensorApi;
use cloud_to_things_cloud_silo::CloudSilo;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge_silo::EdgeSilo;
use cloud_to_things_edge_silo::unit::SimulatedUnit;
use cloud_to_things_runtime::Deployment;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::access::Access;
use cloud_to_things_runtime::ask;
use etcd_client::Client;
use etcd_client::Compare;
use etcd_client::CompareOp;
use etcd_client::ConnectOptions;
use etcd_client::GetOptions;
use etcd_client::PutOptions;
use etcd_client::Txn;
use etcd_client::TxnOp;
use rstest::rstest;
use teatro::runtime::Fingerprint;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd;
use teatro_fixtures::etcd;
use teatro_silo::ClusterConfig;
use teatro_tokio::TokioLocal;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::Instant;
use tokio::time::sleep;

const BASE: &str = "/teatro/hvac";

fn login(user: &str) -> Credentials {
    Credentials::builder()
        .user(user)
        .password(format!("{user}-placeholder-password"))
        .build()
}

fn access(endpoint: &str) -> Access {
    Access::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![endpoint.to_owned()])
                .cluster("hvac")
                .build(),
        )
        .root(login("root"))
        .cloud(login("test-cloud"))
        .edge(login("test-edge"))
        .build()
}

fn deployment(endpoint: &str, name: &str, user: &str) -> Deployment {
    Deployment::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![endpoint.to_owned()])
                .cluster("hvac")
                .credentials(login(user))
                .ttl_margin(Duration::from_secs(1))
                .build(),
        )
        .cluster(
            ClusterConfig::builder()
                .name(name)
                .lease(Duration::from_secs(2))
                .renew_every(Duration::from_millis(200))
                .build(),
        )
        .build()
}

async fn client(endpoint: &str, user: &str) -> Client {
    let credentials = login(user);
    let options = ConnectOptions::new().with_user(credentials.user(), credentials.password());
    Client::connect([endpoint], Some(options)).await.unwrap()
}

fn grain_row() -> String {
    let installation = Fingerprint::interface::<InstallationApi>().get();
    format!("{BASE}/grains/{installation:016x}/01")
}

fn advert(interface: Fingerprint) -> String {
    format!("{BASE}/advertise/{:016x}/someone/any", interface.get())
}

fn claim(interface: Fingerprint) -> String {
    format!("{BASE}/claims/{:016x}/01", interface.get())
}

async fn claims(client: &mut Client, key: String) -> Result<bool, etcd_client::Error> {
    let txn = Txn::new()
        .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
        .and_then([TxnOp::put(key, "someone", None)]);
    client.txn(txn).await.map(|done| done.succeeded())
}

#[rstest]
#[tokio::test(flavor = "current_thread")]
async fn an_edge_silo_serves_a_device_with_the_login_of_an_edge(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else {
        return;
    };
    let endpoint = server.endpoint();
    let mut admin = Client::connect([endpoint], None).await.unwrap();
    access(endpoint).provision(&mut admin).await.unwrap();

    let mut edge = client(endpoint, "test-edge").await;
    let devices = Fingerprint::interface::<DeviceApi>();
    let sensors = Fingerprint::interface::<SensorApi>();
    let installations = Fingerprint::interface::<InstallationApi>();
    assert!(edge.put(grain_row(), "forged", None).await.is_err());
    assert!(edge.get(grain_row(), None).await.is_err());
    let rows = GetOptions::new().with_prefix();
    assert!(
        edge.get(format!("{BASE}/grains/"), Some(rows))
            .await
            .is_err()
    );
    assert!(claims(&mut edge, claim(installations)).await.is_err());
    assert!(
        edge.put(advert(installations), "hijack", None)
            .await
            .is_err()
    );
    assert!(
        edge.put(format!("{BASE}/presence/leader"), "me", None)
            .await
            .is_err()
    );
    assert!(
        edge.put(format!("{BASE}/silos/636c6f75642d61"), "cloud-a", None)
            .await
            .is_err()
    );
    assert!(
        edge.get(
            format!("{BASE}/silos/"),
            Some(GetOptions::new().with_prefix())
        )
        .await
        .is_ok()
    );
    assert!(edge.get(advert(installations), None).await.is_ok());
    assert!(edge.get(claim(installations), None).await.is_ok());
    assert!(edge.put(advert(devices), "ours", None).await.is_ok());
    assert!(edge.put(advert(sensors), "ours", None).await.is_ok());
    assert!(claims(&mut edge, claim(devices)).await.is_ok());
    for key in [advert(devices), advert(sensors), claim(devices)] {
        edge.delete(key, None).await.unwrap();
    }

    let mut cloud = client(endpoint, "test-cloud").await;
    assert!(
        cloud
            .put(grain_row(), "stored", Some(PutOptions::new()))
            .await
            .is_ok()
    );
    assert!(cloud.get(grain_row(), None).await.is_ok());

    let cloud = CloudSilo::start(&deployment(endpoint, "cloud-a", "test-cloud"))
        .await
        .unwrap();
    let binding = TokioLocal::current().unwrap();
    let served = binding
        .run_until(Box::pin(async {
            let (switch, _switched) = unbounded_channel();
            let unit = SimulatedUnit::new(18, 24, switch);
            let edge = EdgeSilo::start(
                &binding,
                &deployment(endpoint, "edge-1", "test-edge"),
                DeviceConfig::default(),
                ":memory:",
                ":memory:",
                vec![(DeviceId(1), unit)],
            )
            .await
            .unwrap();
            let started = Instant::now();
            let mut power = ask::<DeviceApi, _, _>(cloud.client(), DeviceId(1), GetPower).await;
            while power.is_err() && started.elapsed() < Duration::from_secs(10) {
                sleep(Duration::from_millis(100)).await;
                power = ask::<DeviceApi, _, _>(cloud.client(), DeviceId(1), GetPower).await;
            }
            let follow = Follow {
                device: DeviceId(1),
            };
            let followed = ask::<ClimateApi, _, _>(edge.client(), InstallationId(1), follow).await;

            let hostile = EdgeSilo::start(
                &binding,
                &deployment(endpoint, "cloud-a", "test-edge"),
                DeviceConfig::default(),
                ":memory:",
                ":memory:",
                Vec::new(),
            )
            .await;
            let still = ask::<DeviceApi, _, _>(cloud.client(), DeviceId(1), GetPower).await;
            assert!(edge.end(Exit::ShutDown).await.is_clean());
            (
                power.is_ok(),
                followed.is_ok(),
                hostile.is_err(),
                still.is_ok(),
            )
        }))
        .await;
    assert!(cloud.shut_down().await.is_clean());
    assert_eq!(served, (true, true, true, true));
}
