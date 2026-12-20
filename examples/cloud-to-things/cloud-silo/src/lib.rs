//! The cloud silo: `Send` grains on a work-stealing tokio runtime.

extern crate alloc;

pub mod fleet;
pub mod store;

use alloc::boxed::Box;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::CommandLost;
use cloud_to_things_api::DeadLetters;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::SupportApi;
use cloud_to_things_api::Telemetry;
use cloud_to_things_api::TemperatureRead;
use cloud_to_things_api::Timestamp;
use cloud_to_things_cloud::climate::Climate;
use cloud_to_things_cloud::installation::Gateway;
use cloud_to_things_cloud::installation::Installation;
use cloud_to_things_cloud::support::Support;
use cloud_to_things_runtime::Deployment;
use cloud_to_things_runtime::StartError;
use cloud_to_things_runtime::fleet::FleetApi;
use cloud_to_things_runtime::fleet::SiloSeen;
use cloud_to_things_runtime::fleet::Watch;
use cloud_to_things_runtime::silo;
use cloud_to_things_runtime::wire::Postcard;
use teatro::Clock;
use teatro::GrainId;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro_etcd::EtcdDirectory;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Exposed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::StoredConfig;
use teatro_silo::Subscribers;
use teatro_silo::TopicConfig;
use teatro_silo::Undeliverable;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::entropy;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicLink;
use teatro_turso::DatabaseApi;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::runtime::Handle;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::fleet::Fleet;
use crate::store::EtcdRows;

type ClimateSubscribers = SubscribersApi<Telemetry, ClimateApi, TemperatureRead>;
type SupportSubscribers = SubscribersApi<DeadLetters, SupportApi, CommandLost>;
type FleetSubscribers = SubscribersApi<Silos<Peer>, FleetApi, SiloSeen>;

silo! {
    /// A silo of the cloud. It hosts every cloud grain and the streams of
    /// every topic, and reaches [`DeviceApi`] and [`SensorApi`] grains on
    /// the edge silos hosting them.
    Cloud on Tokio {
        spawner: SpawnApi<SendTask>,
        database: DatabaseApi,
        gateways: GatewayApi,
        installations: stored InstallationApi = Installation,
        climates: stored ClimateApi = Climate,
        support: stored SupportApi = Support,
        fleet: stored FleetApi = Fleet,
        devices: DeviceApi,
        sensors: SensorApi,
        telemetry: topic Telemetry,
        climate_subscribers: stored ClimateSubscribers = Subscribers<Telemetry, ClimateApi, TemperatureRead>,
        letters: topic DeadLetters,
        support_subscribers: stored SupportSubscribers = Subscribers<DeadLetters, SupportApi, CommandLost>,
        silos: topic Silos<Peer>,
        fleet_subscribers: stored FleetSubscribers = Subscribers<Silos<Peer>, FleetApi, SiloSeen>,
    }
}

impl Clock for Cloud {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        Timestamp(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
}

/// A cloud silo that started.
#[derive(Debug)]
pub struct CloudSilo {
    /// The silo.
    pub silo: &'static Cloud,
    /// Its address among its peers.
    pub me: Peer,
    /// The frames that reached no grain through this silo, until taken.
    pub undelivered: Option<UnboundedReceiver<Undeliverable<Peer>>>,
    running: Running<Cloud>,
    tasks: JoinSet<()>,
}

impl CloudSilo {
    /// Start a silo on the current runtime and join the cluster of
    /// `deployment`. Its grains are stored in the cluster's etcd, so any
    /// other cloud silo can take them over.
    ///
    /// # Errors
    ///
    /// When the silo cannot listen, reach etcd or join.
    pub async fn start(deployment: &Deployment) -> Result<Self, StartError> {
        let listener = Listener::bind(&deployment.tonic, entropy)?;
        let me = listener.me().clone();
        let mut boot = Boot::new();
        boot.on_undelivered(Cloud::report);
        listener.report_drains(&mut boot);
        let config = HostConfig::default;
        let rows = EtcdRows::connect(&deployment.etcd)
            .await
            .map_err(teatro_etcd::Error::Etcd)?;
        let database = shared::pin_all(&mut boot, config(), rows);
        let mut etcd = EtcdDirectory::<Bytes, _, _>::connect(
            &me,
            &Tokio::new(Handle::current()),
            Postcard,
            entropy,
            &deployment.cluster,
            &deployment.etcd,
        )
        .await?;
        let lease_watch = etcd.lease_watch();
        let publisher = etcd.publisher();
        let mut tasks = JoinSet::new();

        let links = TonicLink::new(me.clone(), &deployment.tonic);
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            entropy,
            config: deployment.cluster.clone(),
            links: shared::pin_all(&mut boot, config(), links),
            directory: shared::pin_all(&mut boot, config(), etcd),
        };
        let network = shared::network(&mut boot, joining, exposed());
        let (undelivered, reports) = unbounded_channel();
        let silo = assemble(&mut boot, deployment, network, database, undelivered);
        let running = boot.start(silo)?;

        tasks.spawn(async move {
            let _stopped = listener.serve(silo, core::future::pending()).await;
        });
        let fencer = running.fencer();
        tasks.spawn(lease_watch.run(move || fencer.fence()));
        let retry = deployment.cluster.renew_every;
        tasks.spawn(async move {
            let client = Client::new(silo);
            while !watched(client).await {
                sleep(retry).await;
            }
            Box::pin(publisher.publish(client)).await;
        });
        Ok(Self {
            silo,
            me,
            undelivered: Some(reports),
            running,
            tasks,
        })
    }

    /// A client of the silo, reaching every grain of the cluster.
    #[must_use]
    pub const fn client(&self) -> Client<Cloud> {
        Client::new(self.silo)
    }

    /// Hand the silo's grains over to its peers and leave the cluster. If
    /// etcd cannot be told, the silo leaves once its lease ends.
    pub async fn shut_down(mut self) {
        self.running.drain().await;
        self.tasks.shutdown().await;
    }
}

/// The interfaces the silo serves to others.
fn exposed() -> Exposed<Cloud, SendTask> {
    let mut exposed = Exposed::new();
    shared::expose::<GatewayApi, Cloud>(&mut exposed);
    shared::expose::<InstallationApi, Cloud>(&mut exposed);
    shared::expose::<ClimateApi, Cloud>(&mut exposed);
    shared::expose::<SupportApi, Cloud>(&mut exposed);
    shared::expose::<FleetApi, Cloud>(&mut exposed);
    shared::expose::<StreamApi<Telemetry>, Cloud>(&mut exposed);
    shared::expose::<ClimateSubscribers, Cloud>(&mut exposed);
    shared::expose::<StreamApi<DeadLetters>, Cloud>(&mut exposed);
    shared::expose::<SupportSubscribers, Cloud>(&mut exposed);
    shared::expose::<StreamApi<Silos<Peer>>, Cloud>(&mut exposed);
    shared::expose::<FleetSubscribers, Cloud>(&mut exposed);
    exposed
}

/// Host every grain of the silo.
fn assemble(
    boot: &mut Boot<Cloud>,
    deployment: &Deployment,
    network: Network<Cloud>,
    database: Host<DatabaseApi, Cloud>,
    undelivered: UnboundedSender<Undeliverable<Peer>>,
) -> &'static Cloud {
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let stored = || StoredConfig::builder().grains(grains()).build();
    let topics = || TopicConfig::builder().streams(stored()).build();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let (telemetry, climate_subscribers) =
        shared::topic_for::<_, ClimateApi, TemperatureRead, _, _, _>(
            boot,
            topics(),
            stored(),
            store.grain(),
            store.grain(),
        );
    let (letters, support_subscribers) = shared::topic_for::<_, SupportApi, CommandLost, _, _, _>(
        boot,
        topics(),
        stored(),
        store.grain(),
        store.grain(),
    );
    let (silos, fleet_subscribers) = shared::topic_for::<_, FleetApi, SiloSeen, _, _, _>(
        boot,
        topics(),
        stored(),
        store.grain(),
        store.grain(),
    );
    Box::leak(Box::new(Cloud {
        binding: Tokio::new(Handle::current()),
        config: deployment.silo,
        network,
        undelivered,
        spawner: shared::spawner(boot, config()),
        database,
        gateways: shared::host_stateless::<Gateway, _>(boot, grains()),
        installations: shared::host_stored(boot, stored(), store.grain()),
        climates: shared::host_stored(boot, stored(), store.grain()),
        support: shared::host_stored(boot, stored(), store.grain()),
        fleet: shared::host_stored(boot, stored(), store.grain()),
        devices: shared::host_remote(boot, grains()),
        sensors: shared::host_remote(boot, grains()),
        telemetry,
        climate_subscribers,
        letters,
        support_subscribers,
        silos,
        fleet_subscribers,
    }))
}

/// Whether the fleet took note to follow the silos. Presence is published
/// only after that, or nobody would hear of the first silos of a cluster.
async fn watched(client: Client<Cloud>) -> bool {
    match client.request(&GrainId::<FleetApi>::new(()), Watch).await {
        Ok(awaiting) => awaiting.reply().await.is_ok(),
        Err(_undelivered) => false,
    }
}
