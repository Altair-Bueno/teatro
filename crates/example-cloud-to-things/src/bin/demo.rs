//! The whole example on one computer: two cloud silos and two edge silos,
//! meeting in a private etcd, living through a day of an HVAC fleet.
//!
//! ```sh
//! cargo run -p example-cloud-to-things --features silos --bin demo
//! ```

use core::error::Error;
use core::future::Future;
use core::time::Duration;
use std::env;
use std::fs;
use std::io::Write as _;
use std::io::stdout;
use std::path::Path;

use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::GatewayApi;
use example_cloud_to_things::api::GetDevicePower;
use example_cloud_to_things::api::GetPower;
use example_cloud_to_things::api::InstallationApi;
use example_cloud_to_things::api::InstallationId;
use example_cloud_to_things::api::PostPower;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::climate::ClimateApi;
use example_cloud_to_things::climate::Follow;
use example_cloud_to_things::climate::GetClimate;
use example_cloud_to_things::edge::DeviceConfig;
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
use teatro::NoReply;
use teatro_etcd::EtcdConfig;
use teatro_silo::Client;
use teatro_silo::ClusterConfigWith;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use teatro_tonic::Peer;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::error::Elapsed;
use tokio::time::sleep;
use tokio::time::timeout;

const HOME: InstallationId = InstallationId(1);
const LIVING_ROOM: DeviceId = DeviceId(1);
const BEDROOM: DeviceId = DeviceId(2);
const ATTIC: DeviceId = DeviceId(3);

/// How long the demo waits for anything to happen.
const PATIENCE: Duration = Duration::from_secs(20);

fn say(line: &str) -> std::io::Result<()> {
    writeln!(stdout(), "{line}")
}

/// A cluster that notices silos leaving within seconds: leases last two
/// seconds and are renewed five times a second.
type BriskCluster = ClusterConfigWith<2_000, 200>;

/// How the silo called `name` runs.
fn deployment(etcd: &PrivateEtcd, name: &str) -> Deployment<BriskCluster> {
    Deployment::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![etcd.endpoint().to_owned()])
                .name(name)
                .build(),
        )
        .cluster(BriskCluster::default())
        .silo(
            SiloConfig::builder()
                .response_timeout(Duration::from_secs(2))
                .build(),
        )
        .grains(
            HostConfig::builder()
                .defer_for(Some(Duration::from_millis(500)))
                .location_ttl(Some(Duration::from_millis(200)))
                .build(),
        )
        .devices(
            DeviceConfig::builder()
                .sample_every(Duration::from_millis(100))
                .build(),
        )
        .build()
}

/// An edge silo called `name`, wired to a simulated unit for `device`.
async fn edge(
    etcd: &PrivateEtcd,
    files: &Path,
    name: &'static str,
    device: DeviceId,
) -> Result<EdgeSilo, Box<dyn Error>> {
    let (switch, mut switched) = unbounded_channel();
    tokio::spawn(async move {
        while let Some(power) = switched.recv().await {
            let _closed = say(&format!("   [{name}] the unit is switched {power:?}"));
        }
    });
    let database = files.join(name).to_string_lossy().into_owned();
    let units = vec![(device, SimulatedUnit::new(18, 24, switch))];
    Ok(EdgeSilo::start(deployment(etcd, name), database, units).await?)
}

/// Try `attempt` until it gives something.
async fn eventually<T, F: Future<Output = Option<T>>>(
    mut attempt: impl FnMut() -> F,
) -> Result<T, Elapsed> {
    timeout(PATIENCE, async {
        loop {
            if let Some(found) = attempt().await {
                return found;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
}

async fn switch(client: Client<Cloud>, device: DeviceId, power: Power) -> Result<(), NoReply> {
    ask::<GatewayApi, _, _>(client, HOME, PostPower { device, power }).await
}

/// Wait until the fleet saw every one of `expected` join.
async fn joined(client: Client<Cloud>, expected: &[&Peer]) -> Result<(), Elapsed> {
    eventually(|| async move {
        let up = ask::<FleetApi, _, _>(client, (), GetSilos).await.ok()?;
        expected.iter().all(|silo| up.contains(silo)).then_some(())
    })
    .await
}

/// Wait until `device` answers that its unit is on.
async fn running(client: Client<Cloud>, device: DeviceId) -> Result<(), Elapsed> {
    eventually(|| async move {
        let power = ask::<DeviceApi, _, _>(client, device, GetPower).await;
        (power == Ok(Some(Power::On))).then_some(())
    })
    .await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let binary = PrivateEtcd::binary().ok_or("install etcd, or name its binary in TEATRO_ETCD")?;
    let etcd = PrivateEtcd::start(binary, PATIENCE).await?;
    let files = env::temp_dir().join(format!("hvac-demo-{:x}", teatro_tokio::entropy()));
    fs::create_dir_all(&files)?;
    let told = Box::pin(tell(&etcd, &files)).await;
    fs::remove_dir_all(&files)?;
    told
}

async fn tell(etcd: &PrivateEtcd, files: &Path) -> Result<(), Box<dyn Error>> {
    say("1. Two cloud silos start on a work-stealing runtime, sharing a database")?;
    let database = files.join("cloud");
    let first = CloudSilo::start(
        &deployment(etcd, "cloud-1"),
        Storage::Open(&database.to_string_lossy()),
    )
    .await?;
    let second = CloudSilo::start(
        &deployment(etcd, "cloud-2"),
        Storage::SharedWith(first.silo),
    )
    .await?;
    let cloud = second.client();
    eventually(|| async move { ask::<FleetApi, _, _>(cloud, (), Watch).await.ok() }).await?;

    say("2. Two edge silos start, each on one thread next to its unit")?;
    let living_room = edge(etcd, files, "living-room", LIVING_ROOM).await?;
    let bedroom = edge(etcd, files, "bedroom", BEDROOM).await?;
    joined(cloud, &[&living_room.me, &bedroom.me]).await?;
    say("   the fleet grain saw both join")?;

    say("3. A request in the cloud switches a unit at the edge")?;
    for device in [LIVING_ROOM, BEDROOM] {
        ask::<ClimateApi, _, _>(cloud, HOME, Follow { device }).await?;
    }
    eventually(|| async { switch(first.client(), LIVING_ROOM, Power::On).await.ok() }).await?;
    running(cloud, LIVING_ROOM).await?;

    say("4. Readings published at the edge reach a subscriber in the cloud")?;
    let warm = eventually(|| async move {
        let climate = ask::<ClimateApi, _, _>(cloud, HOME, GetClimate)
            .await
            .ok()?;
        climate
            .into_iter()
            .find(|(device, reading)| *device == LIVING_ROOM && reading.celsius == 24)
    })
    .await?;
    say(&format!("   the living room is at {} C", warm.1.celsius))?;

    say("5. A command for a device nobody hosts becomes a dead letter")?;
    ask::<SupportApi, _, _>(cloud, (), Attend { device: ATTIC }).await?;
    if switch(cloud, ATTIC, Power::On).await.is_ok() {
        return Err("the attic has no device".into());
    }
    let letter = eventually(|| async move {
        let lost = ask::<SupportApi, _, _>(cloud, (), GetLostCommands).await;
        lost.ok()?.pop()
    })
    .await?;
    say(&format!(
        "   support keeps {:?} for {:?}",
        letter.message, letter.device
    ))?;

    say("6. The power of the living room is cut, and comes back")?;
    living_room.end(Exit::Crash).await;
    let living_room = edge(etcd, files, "living-room", LIVING_ROOM).await?;
    running(cloud, LIVING_ROOM).await?;
    say("   the device restored its unit from its own database")?;

    say("7. The first cloud silo shuts down and hands its grains over")?;
    first.shut_down().await?;
    let get = GetDevicePower {
        device: LIVING_ROOM,
    };
    let known =
        eventually(|| async move { ask::<InstallationApi, _, _>(cloud, HOME, get).await.ok()? })
            .await?;
    say(&format!(
        "   the second one still knows the living room is {known:?}"
    ))?;
    living_room.end(Exit::ShutDown).await;
    bedroom.end(Exit::ShutDown).await;
    second.shut_down().await?;
    Ok(())
}
