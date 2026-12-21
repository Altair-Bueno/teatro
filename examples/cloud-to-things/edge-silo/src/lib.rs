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
use cloud_to_things_edge::device::HvacBus;
use cloud_to_things_edge::device::VerifyPower;
use cloud_to_things_edge::sensor::Sensor;
use cloud_to_things_runtime::Deployment;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::StartError;
use cloud_to_things_runtime::fleet::FleetApi;
use cloud_to_things_runtime::silo;
use teatro::GrainId;
use teatro::runtime::Postcard;
use teatro::system::ReminderApi;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::TopicApi;
use teatro_etcd::EtcdDirectory;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStores;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::StoredConfig;
use teatro_silo::TimersConfig;
use teatro_silo::Undeliverable;
use teatro_silo::local;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use teatro_tokio::entropy;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicLink;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::Firings;
use teatro_turso::Known;
use teatro_turso::LocalDelivery;
use teatro_turso::ReminderConfig;
use teatro_turso::ReminderTable;
use teatro_turso::ReminderTableApi;
use teatro_turso::ReminderTableConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use teatro_turso::WallClock;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::unit::ADDRESS;
use crate::unit::SimulatedUnit;

silo! {
    /// A silo at the edge. It hosts the grains of the devices wired to it
    /// and reaches every other grain in the cloud or on other edge silos.
    Edge on TokioLocal {
        spawner: SpawnApi<LocalTask>,
        database: DatabaseApi,
        reminder_table: ReminderTableApi,
        buses: HvacBusApi,
        devices: stored DeviceApi as Device,
        device_settings: DeviceSettingsApi,
        device_reminders: ReminderApi<DeviceApi, Bytes>,
        sensors: stored SensorApi as Sensor,
        sensor_timers: TimerApi<SensorApi>,
        clock: ClockApi<Local>,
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
    reminding: JoinHandle<()>,
    stop_reminding: oneshot::Sender<()>,
    beside: Vec<JoinHandle<()>>,
}

impl EdgeSilo {
    /// Start a silo wired to `units`, driving them as `devices` say and
    /// storing its grains in the database file at `database` and its reminders
    /// in the one at `reminders`, and join the cluster of `deployment`. Its
    /// grains run while `binding` is driven.
    ///
    /// # Errors
    ///
    /// When the silo cannot listen, store its grains or join.
    pub async fn start(
        binding: &TokioLocal,
        deployment: &Deployment,
        devices: DeviceConfig,
        database: &str,
        reminders: &str,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let seed = teatro_tokio::seed()?;
        let listener = Listener::bind(&deployment.tonic, entropy)?;
        let me = listener.me().clone();
        let mut boot = Boot::new();
        boot.on_undelivered(Edge::report);
        listener.report_drains(&mut boot);
        let stores = Stores {
            grains: Database::open(database, &DatabaseConfig::default()).await?,
            reminders: ReminderTable::open(reminders, &ReminderTableConfig::default()).await?,
        };
        let mut etcd = EtcdDirectory::<Bytes, _, _>::connect(
            &me,
            &Tokio::new(binding.handle().clone()),
            Postcard,
            entropy,
            &deployment.cluster,
            &deployment.etcd,
        )
        .await?;
        let lease_watch = etcd.lease_watch();
        let wired: Vec<_> = units.iter().map(|(device, _)| *device).collect();
        let links = TonicLink::new(me.clone(), &deployment.tonic);
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            seed,
            config: deployment.cluster.clone(),
            links: local::pin_all(&mut boot, HostConfig::default(), links),
            directory: local::pin_all(&mut boot, HostConfig::default(), etcd),
        };
        let network = local::network(&mut boot, joining);
        let (silo, reports, firings) = assemble(
            &mut boot,
            binding.clone(),
            deployment,
            devices,
            network,
            stores,
            units,
        );
        let running = boot.start(silo)?;
        let (stop_reminding, stopped) = oneshot::channel();
        let reminding = binding.spawn_local(firings.run(silo, async {
            let _stopped = stopped.await;
        }));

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
            reminding,
            stop_reminding,
            beside,
        })
    }

    /// A client of the silo, reaching every grain of the cluster.
    #[must_use]
    pub const fn client(&self) -> Client<Edge> {
        Client::new(self.silo)
    }

    /// End the silo as `exit` says, telling how its drain went when it
    /// drained.
    pub async fn end(self, exit: Exit) -> Drained {
        let drained = if exit == Exit::ShutDown {
            let _reminding_ended = self.stop_reminding.send(());
            let _reminded = self.reminding.await;
            self.running.drain(DrainConfig::default()).await
        } else {
            self.reminding.abort();
            let _aborted = self.reminding.await;
            Drained::default()
        };
        for task in self.beside {
            task.abort();
            let _aborted = task.await;
        }
        drained
    }
}

/// Where a silo keeps its grains and its reminders.
struct Stores {
    grains: Database,
    reminders: ReminderTable,
}

/// Host every grain of the silo, which reports the frames that reached no
/// grain on the receiver returned with it and delivers the reminders of its
/// devices through the firings returned too.
fn assemble(
    boot: &mut Boot<Edge>,
    binding: TokioLocal,
    deployment: &Deployment,
    devices: DeviceConfig,
    network: Network<Edge>,
    stores: Stores,
    units: Vec<(DeviceId, SimulatedUnit)>,
) -> (
    &'static Edge,
    UnboundedReceiver<Undeliverable<Peer>>,
    Firings<DeviceApi, Edge, LocalDelivery>,
) {
    let (undelivered, reports) = unbounded_channel();
    let known = Known::<DeviceApi, Edge, LocalDelivery>::default().knowing::<VerifyPower, _>();
    let clock = WallClock::system(&binding);
    let (reminders, firings) =
        teatro_turso::reminders(Postcard, clock, known, &ReminderConfig::default());
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let bundle = || StoredConfig::builder().grains(grains()).build();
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
        database: local::pin_all(boot, config(), stores.grains),
        reminder_table: local::pin_all(boot, config(), stores.reminders),
        buses: local::pin(boot, config(), buses),
        devices: local::host_stored(boot, bundle(), &store),
        device_settings: local::pin_all(boot, config(), ConfiguredDevices(devices)),
        device_reminders: local::pin_all(boot, config(), reminders),
        sensors: local::host_stored(boot, bundle(), &store),
        sensor_timers: local::host_timers(boot, TimersConfig::default(), MemoryStores),
        clock: local::clock(boot, ClockConfig::default()),
        telemetry: local::pin_all(boot, config(), Publisher::default()),
        telemetry_streams: local::host_remote(boot, grains()),
        gateways: local::host_remote(boot, grains()),
        installations: local::host_remote(boot, grains()),
        climates: local::host_remote(boot, grains()),
        support: local::host_remote(boot, grains()),
        fleet: local::host_remote(boot, grains()),
    }));
    (silo, reports, firings)
}
