//! The cloud silo: `Send` grains on a work-stealing tokio runtime.

use alloc::boxed::Box;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use teatro::Clock;
use teatro::GrainId;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::TopicApi;
use teatro_etcd::EtcdDirectory;
use teatro_etcd::Revoker;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Exposed;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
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
use tokio::task::AbortHandle;
use tokio::task::JoinSet;
use tokio::time::sleep;

use super::Deployment;
use super::StartError;
use super::fleet::Fleet;
use super::fleet::FleetApi;
use super::fleet::SiloSeen;
use super::fleet::Watch;
use super::silo;
use super::store::EtcdRows;
use super::wire::Postcard;
use crate::api::DeadLetters;
use crate::api::DeviceApi;
use crate::api::GatewayApi;
use crate::api::InstallationApi;
use crate::api::Timestamp;
use crate::climate::Climate;
use crate::climate::ClimateApi;
use crate::climate::TemperatureRead;
use crate::cloud::Gateway;
use crate::cloud::Installation;
use crate::sensor::SensorApi;
use crate::support::CommandLost;
use crate::support::Support;
use crate::support::SupportApi;
use crate::telemetry::Telemetry;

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
        installations: InstallationApi,
        installation_store: StoreApi<Installation>,
        climates: ClimateApi,
        climate_store: StoreApi<Climate>,
        support: SupportApi,
        support_store: StoreApi<Support>,
        fleet: FleetApi,
        fleet_store: StoreApi<Fleet>,
        devices: DeviceApi,
        sensors: SensorApi,
        telemetry: TopicApi<Telemetry>,
        telemetry_streams: StreamApi<Telemetry>,
        telemetry_stream_store: StoreApi<Stream<Telemetry>>,
        telemetry_fanout: FanoutApi<Telemetry>,
        telemetry_subscribers: ClimateSubscribers,
        telemetry_subscriber_store: StoreApi<Subscribers<Telemetry, ClimateApi, TemperatureRead>>,
        letters: TopicApi<DeadLetters>,
        letter_streams: StreamApi<DeadLetters>,
        letter_stream_store: StoreApi<Stream<DeadLetters>>,
        letter_fanout: FanoutApi<DeadLetters>,
        letter_subscribers: SupportSubscribers,
        letter_subscriber_store: StoreApi<Subscribers<DeadLetters, SupportApi, CommandLost>>,
        silos: TopicApi<Silos<Peer>>,
        silo_streams: StreamApi<Silos<Peer>>,
        silo_stream_store: StoreApi<Stream<Silos<Peer>>>,
        silo_fanout: FanoutApi<Silos<Peer>>,
        silo_subscribers: FleetSubscribers,
        silo_subscriber_store: StoreApi<Subscribers<Silos<Peer>, FleetApi, SiloSeen>>,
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
    revoker: Revoker,
    lease_watch: AbortHandle,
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
        let etcd = EtcdDirectory::<Bytes, _, _>::connect(
            &me,
            Postcard,
            entropy,
            &deployment.cluster,
            &deployment.etcd,
        )
        .await?;
        let revoker = etcd.revoker();
        let lease_watch = etcd.lease_watch();
        let publisher = etcd.publisher();
        let mut tasks = JoinSet::new();
        tasks.spawn(etcd.keepalive());

        let links = TonicLink::new(me.clone(), &deployment.tonic);
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            entropy,
            config: deployment.cluster,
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
        let lease_watch = tasks.spawn(lease_watch.run(move || fencer.fence()));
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
            revoker,
            lease_watch,
            tasks,
        })
    }

    /// A client of the silo, reaching every grain of the cluster.
    #[must_use]
    pub const fn client(&self) -> Client<Cloud> {
        Client::new(self.silo)
    }

    /// Hand the silo's grains over to its peers and leave the cluster.
    ///
    /// # Errors
    ///
    /// When etcd cannot be told; the silo then leaves once its lease ends.
    pub async fn shut_down(mut self) -> Result<(), teatro_etcd::Error> {
        self.running.drain().await;
        self.lease_watch.abort();
        let left = self.revoker.revoke().await;
        self.tasks.shutdown().await;
        left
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
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    Box::leak(Box::new(Cloud {
        binding: Tokio::new(Handle::current()),
        config: deployment.silo,
        network,
        undelivered,
        spawner: shared::spawner(boot, config()),
        database,
        gateways: shared::host_stateless::<Gateway, _>(boot, grains()),
        installations: shared::host_virtual::<Installation, _>(boot, grains()),
        installation_store: shared::pin_all(boot, config(), store.grain()),
        climates: shared::host_virtual::<Climate, _>(boot, grains()),
        climate_store: shared::pin_all(boot, config(), store.grain()),
        support: shared::host_virtual::<Support, _>(boot, grains()),
        support_store: shared::pin_all(boot, config(), store.grain()),
        fleet: shared::host_virtual::<Fleet, _>(boot, grains()),
        fleet_store: shared::pin_all(boot, config(), store.grain()),
        devices: shared::host_remote(boot, grains()),
        sensors: shared::host_remote(boot, grains()),
        telemetry: shared::pin_all(boot, config(), Publisher::default()),
        telemetry_streams: shared::host_virtual::<Stream<Telemetry>, _>(boot, grains()),
        telemetry_stream_store: shared::pin_all(boot, config(), store.grain()),
        telemetry_fanout: shared::pin_all(
            boot,
            config(),
            Fanout::<Telemetry, Cloud, SendTask>::default()
                .knowing::<ClimateApi, TemperatureRead>(),
        ),
        telemetry_subscribers: shared::host_virtual::<Subscribers<_, _, _>, _>(boot, grains()),
        telemetry_subscriber_store: shared::pin_all(boot, config(), store.grain()),
        letters: shared::pin_all(boot, config(), Publisher::default()),
        letter_streams: shared::host_virtual::<Stream<DeadLetters>, _>(boot, grains()),
        letter_stream_store: shared::pin_all(boot, config(), store.grain()),
        letter_fanout: shared::pin_all(
            boot,
            config(),
            Fanout::<DeadLetters, Cloud, SendTask>::default().knowing::<SupportApi, CommandLost>(),
        ),
        letter_subscribers: shared::host_virtual::<Subscribers<_, _, _>, _>(boot, grains()),
        letter_subscriber_store: shared::pin_all(boot, config(), store.grain()),
        silos: shared::pin_all(boot, config(), Publisher::default()),
        silo_streams: shared::host_virtual::<Stream<Silos<Peer>>, _>(boot, grains()),
        silo_stream_store: shared::pin_all(boot, config(), store.grain()),
        silo_fanout: shared::pin_all(
            boot,
            config(),
            Fanout::<Silos<Peer>, Cloud, SendTask>::default().knowing::<FleetApi, SiloSeen>(),
        ),
        silo_subscribers: shared::host_virtual::<Subscribers<_, _, _>, _>(boot, grains()),
        silo_subscriber_store: shared::pin_all(boot, config(), store.grain()),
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
