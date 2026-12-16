//! The edge silo: grains kept on one thread, next to the units wired to it.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use std::thread;

use bytes::Bytes;
use teatro::GrainId;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::TimerApi;
use teatro::system::TopicApi;
use teatro_etcd::EtcdDirectory;
use teatro_etcd::Revoker;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterSettings;
use teatro_silo::Exposed;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::Undeliverable;
use teatro_silo::local;
use teatro_tokio::Timers;
use teatro_tokio::TokioLocal;
use teatro_tokio::entropy;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicLink;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::runtime::Builder;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::Deployment;
use super::Exit;
use super::StartError;
use super::fleet::FleetApi;
use super::silo;
use super::unit::ADDRESS;
use super::unit::SimulatedUnit;
use super::wire::Postcard;
use crate::api::DeviceApi;
use crate::api::DeviceId;
use crate::api::DeviceSettingsApi;
use crate::api::GatewayApi;
use crate::api::HvacBusApi;
use crate::api::InstallationApi;
use crate::climate::ClimateApi;
use crate::edge::ConfiguredDevices;
use crate::edge::Device;
use crate::edge::DeviceSettings as _;
use crate::edge::HvacBus;
use crate::sensor::Sensor;
use crate::sensor::SensorApi;
use crate::sensor::StartSampling;
use crate::support::SupportApi;
use crate::telemetry::Telemetry;

silo! {
    /// A silo at the edge. It hosts the grains of the devices wired to it
    /// and reaches every other grain in the cloud or on other edge silos.
    Edge on TokioLocal {
        spawner: SpawnApi<LocalTask>,
        database: DatabaseApi,
        buses: HvacBusApi,
        devices: DeviceApi,
        device_settings: DeviceSettingsApi,
        device_store: StoreApi<Device>,
        device_timers: TimerApi<DeviceApi>,
        sensors: SensorApi,
        sensor_store: StoreApi<Sensor>,
        sensor_timers: TimerApi<SensorApi>,
        telemetry: TopicApi<Telemetry>,
        telemetry_streams: StreamApi<Telemetry>,
        gateways: GatewayApi,
        installations: InstallationApi,
        climates: ClimateApi,
        support: SupportApi,
        fleet: FleetApi,
    }
}

/// An edge silo that started, on the thread of its binding.
#[derive(Debug)]
pub struct EdgeSilo {
    /// The silo.
    pub silo: &'static Edge,
    /// Its address among its peers.
    pub me: Peer,
    /// The frames that reached no grain through this silo, until taken.
    pub undelivered: Option<UnboundedReceiver<Undeliverable<Peer>>>,
    running: Running<Edge>,
    revoker: Revoker,
    beside: Vec<JoinHandle<()>>,
}

impl EdgeSilo {
    /// Start a silo wired to `units`, storing its grains in the database
    /// file at `database`, and join the cluster of `deployment`. Its grains
    /// run while `binding` is driven.
    ///
    /// # Errors
    ///
    /// When the silo cannot listen, store its grains or join.
    pub async fn start(
        binding: &TokioLocal,
        deployment: &Deployment<impl ClusterSettings + Copy>,
        database: &str,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let listener = Listener::bind(&deployment.tonic, entropy)?;
        let me = listener.me().clone();
        let mut boot = Boot::new();
        boot.on_undelivered(Edge::report);
        listener.report_drains(&mut boot);
        let database = Database::open(database, &DatabaseConfig::default()).await?;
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
        let keepalive = etcd.keepalive();
        let devices: Vec<_> = units.iter().map(|(device, _)| *device).collect();
        let (undelivered, reports) = unbounded_channel();

        let mut exposed = Exposed::new();
        local::expose::<DeviceApi, Edge>(&mut exposed);
        local::expose::<SensorApi, Edge>(&mut exposed);
        let links = TonicLink::new(me.clone(), &deployment.tonic);
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            entropy,
            config: deployment.cluster,
            links: local::pin_all(&mut boot, HostConfig::default(), links),
            directory: local::pin_all(&mut boot, HostConfig::default(), etcd),
        };
        let network = local::network(&mut boot, joining, exposed);
        let silo = assemble(
            &mut boot,
            binding.clone(),
            deployment,
            network,
            database,
            units,
            undelivered,
        );
        let running = boot.start(silo)?;

        let fencer = running.fencer();
        let beside = vec![
            binding.spawn_local(keepalive),
            binding.spawn_local(async move {
                let _stopped = listener.serve_local(silo, core::future::pending()).await;
            }),
            binding.spawn_local(lease_watch.run(move || fencer.fence())),
        ];
        let every = deployment.devices.sample_every();
        for device in devices {
            let sensor = GrainId::<SensorApi>::new(device);
            let start = StartSampling { every };
            let _the_sensor_is_wired_here = Client::new(silo).post_local(&sensor, start).await;
        }
        Ok(Self {
            silo,
            me,
            undelivered: Some(reports),
            running,
            revoker,
            beside,
        })
    }

    /// A client of the silo, reaching every grain of the cluster.
    #[must_use]
    pub const fn client(&self) -> Client<Edge> {
        Client::new(self.silo)
    }

    /// End the silo as `exit` says.
    pub async fn end(self, exit: Exit) {
        if exit == Exit::ShutDown {
            self.running.drain().await;
            let _left_to_the_lease = self.revoker.revoke().await;
        }
        for task in self.beside {
            task.abort();
            let _aborted = task.await;
        }
    }
}

/// Host every grain of the silo.
fn assemble(
    boot: &mut Boot<Edge>,
    binding: TokioLocal,
    deployment: &Deployment<impl ClusterSettings>,
    network: Network<Edge>,
    database: Database,
    units: Vec<(DeviceId, SimulatedUnit)>,
    undelivered: UnboundedSender<Undeliverable<Peer>>,
) -> &'static Edge {
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let buses = units
        .into_iter()
        .map(|(device, unit)| (device, HvacBus::new(unit, ADDRESS)));
    Box::leak(Box::new(Edge {
        binding,
        config: deployment.silo,
        network,
        undelivered,
        spawner: local::spawner(boot, config()),
        database: local::pin_all(boot, config(), database),
        buses: local::pin(boot, config(), buses),
        devices: local::host_virtual::<Device, _>(boot, grains()),
        device_settings: local::pin_all(boot, config(), ConfiguredDevices(deployment.devices)),
        device_store: local::pin_all(boot, config(), store.grain()),
        device_timers: local::pin_all(boot, config(), Timers::default()),
        sensors: local::host_virtual::<Sensor, _>(boot, grains()),
        sensor_store: local::pin_all(boot, config(), store.grain()),
        sensor_timers: local::pin_all(boot, config(), Timers::default()),
        telemetry: local::pin_all(boot, config(), Publisher::default()),
        telemetry_streams: local::host_remote(boot, grains()),
        gateways: local::host_remote(boot, grains()),
        installations: local::host_remote(boot, grains()),
        climates: local::host_remote(boot, grains()),
        support: local::host_remote(boot, grains()),
        fleet: local::host_remote(boot, grains()),
    }))
}

/// An [`EdgeSilo`] on a thread of its own, for programs running it next to
/// other silos.
#[derive(Debug)]
pub struct EdgeThread {
    /// Its address among its peers.
    pub me: Peer,
    exit: oneshot::Sender<Exit>,
    ended: oneshot::Receiver<()>,
}

impl EdgeThread {
    /// [`EdgeSilo::start`] on a new thread.
    ///
    /// # Errors
    ///
    /// When the thread or the silo does not start.
    pub async fn start(
        deployment: Deployment<impl ClusterSettings + Copy + Send + 'static>,
        database: String,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let (ready, started) = oneshot::channel();
        let (exit, exits) = oneshot::channel();
        let (ending, ended) = oneshot::channel();
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let _detached = thread::Builder::new().name("edge".into()).spawn(move || {
            let binding = TokioLocal::new(runtime.handle().clone());
            let life = Box::pin(async {
                match EdgeSilo::start(&binding, &deployment, &database, units).await {
                    Ok(silo) => {
                        let _nobody_waits = ready.send(Ok(silo.me.clone()));
                        silo.end(exits.await.unwrap_or(Exit::ShutDown)).await;
                    }
                    Err(error) => {
                        let _nobody_waits = ready.send(Err(error));
                    }
                }
            });
            runtime.block_on(binding.run_until(life));
            let _nobody_waits = ending.send(());
        })?;
        let me = started.await.map_err(|_ended| StartError::Ended)??;
        Ok(Self { me, exit, ended })
    }

    /// End the silo as `exit` says, and wait until it did.
    pub async fn end(self, exit: Exit) {
        let _already_ended = self.exit.send(exit);
        let _ended = self.ended.await;
    }
}
