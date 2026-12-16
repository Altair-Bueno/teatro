//! The example as one cluster: cloud silos on a work-stealing runtime and
//! edge silos on a thread each, over gRPC, etcd and `SQLite`.

#![cfg(feature = "silos")]
#![expect(
    clippy::unwrap_used,
    clippy::print_stderr,
    reason = "test fixtures fail loudly and say why they skip"
)]

use core::future::Future;
use core::time::Duration;
use std::path::PathBuf;

use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::GatewayApi;
use example_cloud_to_things::api::GetDevicePower;
use example_cloud_to_things::api::GetPower;
use example_cloud_to_things::api::InstallationApi;
use example_cloud_to_things::api::InstallationId;
use example_cloud_to_things::api::PostPower;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::api::RefreshPower;
use example_cloud_to_things::api::SetPower;
use example_cloud_to_things::climate::ClimateApi;
use example_cloud_to_things::climate::Follow;
use example_cloud_to_things::climate::GetClimate;
use example_cloud_to_things::climate::Unfollow;
use example_cloud_to_things::edge::DeviceConfig;
use example_cloud_to_things::sensor::GetReading;
use example_cloud_to_things::sensor::SensorApi;
use example_cloud_to_things::sensor::StopSampling;
use example_cloud_to_things::silos::Deployment;
use example_cloud_to_things::silos::ask;
use example_cloud_to_things::silos::cloud::Cloud;
use example_cloud_to_things::silos::cloud::CloudSilo;
use example_cloud_to_things::silos::cloud::Storage;
use example_cloud_to_things::silos::edge::EdgeSilo;
use example_cloud_to_things::silos::edge::Exit;
use example_cloud_to_things::silos::etcd::PrivateEtcd;
use example_cloud_to_things::silos::fleet::FleetApi;
use example_cloud_to_things::silos::fleet::GetSilos;
use example_cloud_to_things::silos::fleet::Watch;
use example_cloud_to_things::silos::unit::SimulatedUnit;
use example_cloud_to_things::support::Attend;
use example_cloud_to_things::support::GetLostCommands;
use example_cloud_to_things::support::SupportApi;
use teatro::runtime::Fingerprint;
use teatro_etcd::EtcdConfig;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::sleep;
use tokio::time::timeout;

const HOME: InstallationId = InstallationId(1);
const HEATER: DeviceId = DeviceId(7);
const NOWHERE: DeviceId = DeviceId(8);
const PATIENCE: Duration = Duration::from_secs(15);

/// How a silo runs in these tests. One with a `name` takes the place of its
/// earlier run at once when it starts again.
fn deployment(etcd: &str, name: Option<&str>) -> Deployment {
    Deployment::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![etcd.to_owned()])
                .maybe_name(name)
                .build(),
        )
        .cluster(
            ClusterConfig::builder()
                .lease(Duration::from_secs(2))
                .renew_every(Duration::from_millis(200))
                .build(),
        )
        .silo(
            SiloConfig::builder()
                .response_timeout(Duration::from_secs(2))
                .build(),
        )
        .grains(
            HostConfig::builder()
                .defer_for(Some(Duration::from_millis(200)))
                .location_ttl(Some(Duration::from_millis(100)))
                .build(),
        )
        .devices(
            DeviceConfig::builder()
                .sample_every(Duration::from_millis(20))
                .build(),
        )
        .build()
}

/// Two cloud silos sharing a database, and the etcd they meet in.
struct Fixture {
    deployment: Deployment,
    left: CloudSilo,
    right: CloudSilo,
    files: PathBuf,
    etcd: PrivateEtcd,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _already_gone = std::fs::remove_dir_all(&self.files);
    }
}

impl Fixture {
    async fn start() -> Option<Self> {
        let Some(binary) = PrivateEtcd::binary() else {
            eprintln!("skipped: no etcd binary; install etcd or set TEATRO_ETCD");
            return None;
        };
        let etcd = PrivateEtcd::start(binary, PATIENCE).await.unwrap();
        let deployment = deployment(etcd.endpoint(), None);
        let files = std::env::temp_dir().join(format!("hvac-{:x}", teatro_tokio::entropy()));
        std::fs::create_dir_all(&files).unwrap();
        let left = CloudSilo::start(&deployment, Storage::Open(":memory:"))
            .await
            .unwrap();
        let right = CloudSilo::start(&deployment, Storage::SharedWith(left.silo))
            .await
            .unwrap();
        Some(Self {
            deployment,
            left,
            right,
            files,
            etcd,
        })
    }

    /// An edge silo wired to [`HEATER`], and what its unit is switched to.
    async fn edge(&self) -> (EdgeSilo, UnboundedReceiver<Power>) {
        let (report, switches) = unbounded_channel();
        let edge = EdgeSilo::start(
            deployment(self.etcd.endpoint(), Some("heater")),
            self.files.join("edge.db").to_str().unwrap().to_owned(),
            vec![(HEATER, SimulatedUnit::new(10, 30, report))],
        )
        .await
        .unwrap();
        (edge, switches)
    }
}

async fn eventually<F: Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    let holds = async {
        while !check().await {
            sleep(Duration::from_millis(20)).await;
        }
    };
    assert!(timeout(PATIENCE, holds).await.is_ok(), "never: {what}");
}

async fn post(client: Client<Cloud>, device: DeviceId, power: Power) -> bool {
    ask::<GatewayApi, _, _>(client, HOME, PostPower { device, power })
        .await
        .is_ok()
}

async fn next(switches: &mut UnboundedReceiver<Power>) -> Option<Power> {
    timeout(PATIENCE, switches.recv()).await.unwrap()
}

async fn commanded(client: Client<Cloud>, device: DeviceId) -> Option<Power> {
    ask::<InstallationApi, _, _>(client, HOME, GetDevicePower { device })
        .await
        .ok()
        .flatten()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_in_the_cloud_switches_a_unit_at_the_edge() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let (_edge, mut switches) = fixture.edge().await;
    let (left, right) = (fixture.left.client(), fixture.right.client());
    eventually("the edge took the command", || {
        post(left, HEATER, Power::On)
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::On));
    assert_eq!(commanded(right, HEATER).await, Some(Power::On));
    assert_eq!(
        ask::<DeviceApi, _, _>(right, HEATER, GetPower).await,
        Ok(Some(Power::On))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_outcome_comes_back_from_the_edge() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let (_edge, mut switches) = fixture.edge().await;
    let client = fixture.left.client();
    eventually("the edge took the command", || {
        post(client, HEATER, Power::On)
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::On));
    let other = InstallationId(2);
    let refresh = RefreshPower { device: HEATER };
    assert_eq!(
        ask::<InstallationApi, _, _>(client, other, refresh).await,
        Ok(())
    );
    eventually("the device reported its power", || async move {
        let get = GetDevicePower { device: HEATER };
        ask::<InstallationApi, _, _>(client, other, get).await == Ok(Some(Power::On))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn readings_published_at_the_edge_reach_their_subscriber_in_the_cloud() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let client = fixture.right.client();
    let follow = Follow { device: HEATER };
    assert_eq!(ask::<ClimateApi, _, _>(client, HOME, follow).await, Ok(()));
    let (_edge, _switches) = fixture.edge().await;
    eventually("the edge took the command", || {
        post(client, HEATER, Power::On)
    })
    .await;
    eventually("the room got warm", || async move {
        ask::<ClimateApi, _, _>(client, HOME, GetClimate)
            .await
            .is_ok_and(|climate| {
                matches!(climate.as_slice(), [(HEATER, reading)] if reading.celsius == 30)
            })
    })
    .await;
    let unfollow = Unfollow { device: HEATER };
    assert_eq!(
        ask::<ClimateApi, _, _>(client, HOME, unfollow).await,
        Ok(())
    );
    assert_eq!(
        ask::<ClimateApi, _, _>(client, HOME, GetClimate).await,
        Ok(Vec::new())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_for_devices_no_silo_hosts_become_dead_letters() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let client = fixture.left.client();
    let attend = Attend { device: NOWHERE };
    assert_eq!(ask::<SupportApi, _, _>(client, (), attend).await, Ok(()));
    assert!(!post(client, NOWHERE, Power::On).await);
    eventually("support learnt of the lost command", || async move {
        ask::<SupportApi, _, _>(client, (), GetLostCommands)
            .await
            .is_ok_and(|lost| {
                matches!(lost.as_slice(), [letter] if letter.device == NOWHERE
                    && letter.installation == HOME)
            })
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cloud_silo_that_shuts_down_hands_its_grains_over() {
    let Some(mut fixture) = Fixture::start().await else {
        return;
    };
    let (_edge, mut switches) = fixture.edge().await;
    let client = fixture.left.client();
    eventually("the edge took the command", || {
        post(client, HEATER, Power::On)
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::On));
    let spare = CloudSilo::start(&fixture.deployment, Storage::SharedWith(fixture.left.silo))
        .await
        .unwrap();
    let survivor = spare.client();
    core::mem::replace(&mut fixture.left, spare)
        .shut_down()
        .await
        .unwrap();
    eventually("a peer took the installation over", || async move {
        commanded(survivor, HEATER).await == Some(Power::On)
    })
    .await;
    eventually("commands still arrive", || {
        post(survivor, HEATER, Power::Off)
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::Off));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_device_restores_its_unit_after_its_silo_crashed() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let client = fixture.left.client();
    let (edge, mut switches) = fixture.edge().await;
    eventually("the edge took the command", || {
        post(client, HEATER, Power::On)
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::On));
    eventually("the device saved its power", || async move {
        ask::<DeviceApi, _, _>(client, HEATER, GetPower).await == Ok(Some(Power::On))
    })
    .await;
    edge.end(Exit::Crash).await;
    let (_edge, mut switches) = fixture.edge().await;
    eventually("the device is back", || async move {
        ask::<DeviceApi, _, _>(client, HEATER, GetPower).await == Ok(Some(Power::On))
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::On));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_lost_on_its_way_to_a_crashed_silo_is_reported() {
    let Some(mut fixture) = Fixture::start().await else {
        return;
    };
    let client = fixture.left.client();
    let (edge, mut switches) = fixture.edge().await;
    eventually("the edge took the command", || {
        post(client, HEATER, Power::On)
    })
    .await;
    assert_eq!(next(&mut switches).await, Some(Power::On));
    edge.end(Exit::Crash).await;
    eventually("a link took a command", || post(client, HEATER, Power::Off)).await;
    let (left, right) = (&mut fixture.left, &mut fixture.right);
    let lost = timeout(PATIENCE, async {
        tokio::select! {
            lost = left.undelivered.recv() => lost,
            lost = right.undelivered.recv() => lost,
        }
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(lost.header.message, Fingerprint::message::<SetPower>());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sensor_told_to_stop_publishes_nothing_more() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let client = fixture.left.client();
    let (_edge, _switches) = fixture.edge().await;
    let reading = || async move {
        ask::<SensorApi, _, _>(client, HEATER, GetReading)
            .await
            .ok()
            .flatten()
    };
    eventually("the sensor measured the cold room", || async move {
        reading().await.is_some()
    })
    .await;
    assert_eq!(
        ask::<SensorApi, _, _>(client, HEATER, StopSampling).await,
        Ok(())
    );
    let last = reading().await;
    eventually("the edge took the command", || {
        post(client, HEATER, Power::On)
    })
    .await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(reading().await, last);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fleet_knows_which_silos_are_up() {
    let Some(fixture) = Fixture::start().await else {
        return;
    };
    let client = fixture.left.client();
    assert_eq!(ask::<FleetApi, _, _>(client, (), Watch).await, Ok(()));
    let (edge, _switches) = fixture.edge().await;
    let me = edge.me.clone();
    let up = || {
        let me = me.clone();
        async move {
            ask::<FleetApi, _, _>(client, (), GetSilos)
                .await
                .is_ok_and(|silos| silos.contains(&me))
        }
    };
    eventually("the edge joined", up).await;
    edge.end(Exit::ShutDown).await;
    eventually("the edge left", || async { !up().await }).await;
}
