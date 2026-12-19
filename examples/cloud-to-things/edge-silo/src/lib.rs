//! The edge silo: grains kept on one thread, next to the units wired to it.

extern crate alloc;

pub mod unit;

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;

use bytes::Bytes;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::DeviceSettingsApi;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::HvacBusApi;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::StartSampling;
use cloud_to_things_api::SupportApi;
use cloud_to_things_api::Telemetry;
use cloud_to_things_edge::device::ConfiguredDevices;
use cloud_to_things_edge::device::Device;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge::device::DeviceMail;
use cloud_to_things_edge::device::HvacBus;
use cloud_to_things_edge::sensor::Sensor;
use cloud_to_things_runtime::Deployment;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::StartError;
use cloud_to_things_runtime::fleet::FleetApi;
use cloud_to_things_runtime::silo;
use cloud_to_things_runtime::wire::Postcard;
use teatro::GrainId;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::TimerApi;
use teatro::system::TopicApi;
use teatro_etcd::EtcdDirectory;
use teatro_silo::Boot;
use teatro_silo::Client;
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
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinHandle;

use crate::unit::ADDRESS;
use crate::unit::SimulatedUnit;

silo! {
    /// A silo at the edge. It hosts the grains of the devices wired to it
    /// and reaches every other grain in the cloud or on other edge silos.
    Edge on TokioLocal {
        spawner: SpawnApi<LocalTask>,
        database: DatabaseApi,
        buses: HvacBusApi,
        devices: DeviceApi as Device,
        device_settings: DeviceSettingsApi,
        device_store: StoreApi<Device>,
        device_timers: TimerApi<DeviceApi, DeviceMail>,
        sensors: SensorApi as Sensor,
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
    beside: Vec<JoinHandle<()>>,
}

impl EdgeSilo {
    /// Start a silo wired to `units`, driving them as `devices` say and
    /// storing its grains in the database file at `database`, and join the
    /// cluster of `deployment`. Its grains run while `binding` is driven.
    ///
    /// # Errors
    ///
    /// When the silo cannot listen, store its grains or join.
    pub async fn start(
        binding: &TokioLocal,
        deployment: &Deployment,
        devices: DeviceConfig,
        database: &str,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let listener = Listener::bind(&deployment.tonic, entropy)?;
        let me = listener.me().clone();
        let mut boot = Boot::new();
        boot.on_undelivered(Edge::report);
        listener.report_drains(&mut boot);
        let database = Database::open(database, &DatabaseConfig::default()).await?;
        let mut etcd = EtcdDirectory::<Bytes, _, _>::connect(
            &me,
            Postcard,
            entropy,
            &deployment.cluster,
            &deployment.etcd,
        )
        .await?;
        let lease_watch = etcd.lease_watch();
        let wired: Vec<_> = units.iter().map(|(device, _)| *device).collect();

        let mut exposed = Exposed::new();
        local::expose::<DeviceApi, Edge>(&mut exposed);
        local::expose::<SensorApi, Edge>(&mut exposed);
        let links = TonicLink::new(me.clone(), &deployment.tonic);
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            entropy,
            config: deployment.cluster.clone(),
            links: local::pin_all(&mut boot, HostConfig::default(), links),
            directory: local::pin_all(&mut boot, HostConfig::default(), etcd),
        };
        let network = local::network(&mut boot, joining, exposed);
        let (silo, reports) = assemble(
            &mut boot,
            binding.clone(),
            deployment,
            devices,
            network,
            database,
            units,
        );
        let running = boot.start(silo)?;

        let fencer = running.fencer();
        let beside = vec![
            binding.spawn_local(async move {
                let _stopped = listener.serve_local(silo, core::future::pending()).await;
            }),
            binding.spawn_local(lease_watch.run(move || fencer.fence())),
        ];
        let every = devices.sample_every;
        for device in wired {
            let sensor = GrainId::<SensorApi>::new(device);
            let start = StartSampling { every };
            let _the_sensor_is_wired_here = Client::new(silo).post_local(&sensor, start).await;
        }
        Ok(Self {
            silo,
            me,
            undelivered: Some(reports),
            running,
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
        }
        for task in self.beside {
            task.abort();
            let _aborted = task.await;
        }
    }
}

/// Host every grain of the silo, which reports the frames that reached no
/// grain on the receiver returned with it.
fn assemble(
    boot: &mut Boot<Edge>,
    binding: TokioLocal,
    deployment: &Deployment,
    devices: DeviceConfig,
    network: Network<Edge>,
    database: Database,
    units: Vec<(DeviceId, SimulatedUnit)>,
) -> (&'static Edge, UnboundedReceiver<Undeliverable<Peer>>) {
    let (undelivered, reports) = unbounded_channel();
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let buses = units
        .into_iter()
        .map(|(device, unit)| (device, HvacBus::new(unit, ADDRESS)));
    let silo = Box::leak(Box::new(Edge {
        binding,
        config: deployment.silo,
        network,
        undelivered,
        spawner: local::spawner(boot, config()),
        database: local::pin_all(boot, config(), database),
        buses: local::pin(boot, config(), buses),
        devices: local::host_virtual::<Device, _>(boot, grains()),
        device_settings: local::pin_all(boot, config(), ConfiguredDevices(devices)),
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
    }));
    (silo, reports)
}
