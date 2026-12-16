//! The edge silo: grains kept on one thread, next to the units wired to it.

use alloc::boxed::Box;
use alloc::string::String;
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
use teatro_etcd::LeaseWatch;
use teatro_etcd::Revoker;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterSettings;
use teatro_silo::Exposed;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Publisher;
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
use tokio::runtime::Handle;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;

use super::Deployment;
use super::StartError;
use super::silo;
use super::unit::ADDRESS;
use super::unit::SimulatedUnit;
use super::wire::Postcard;
use crate::api::DeviceApi;
use crate::api::DeviceId;
use crate::api::DeviceSettingsApi;
use crate::api::HvacBusApi;
use crate::edge::ConfiguredDevices;
use crate::edge::Device;
use crate::edge::DeviceSettings as _;
use crate::edge::HvacBus;
use crate::sensor::Sensor;
use crate::sensor::SensorApi;
use crate::sensor::StartSampling;
use crate::telemetry::Telemetry;

silo! {
    /// A silo at the edge. It hosts the grains of the devices wired to it
    /// and publishes their readings on streams that live in the cloud.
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
    }
}

/// How an edge silo ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// Its grains are saved and it leaves the cluster.
    ShutDown,
    /// It stops at once and closes its socket, as when its process is
    /// killed: the cluster finds out when its lease ends. Its database
    /// stays open, unused, until this process ends.
    Crash,
}

/// An edge silo that started, on a thread of its own.
#[derive(Debug)]
pub struct EdgeSilo {
    /// Its address among its peers.
    pub me: Peer,
    /// The frames that reached no grain through this silo.
    pub undelivered: UnboundedReceiver<Undeliverable<Peer>>,
    exit: oneshot::Sender<Exit>,
    ended: oneshot::Receiver<()>,
}

impl EdgeSilo {
    /// Start a silo wired to `units`, storing its grains in the database
    /// file at `database`, and join the cluster of `deployment`.
    ///
    /// # Errors
    ///
    /// When the silo cannot run, listen, store its grains or join.
    pub async fn start(
        deployment: Deployment<impl ClusterSettings + Copy + Send + 'static>,
        database: String,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let (undelivered, reports) = unbounded_channel();
        let (ready, started) = oneshot::channel();
        let (exit, exits) = oneshot::channel();
        let (ending, ended) = oneshot::channel();
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let _detached = thread::Builder::new().name("edge".into()).spawn(move || {
            runtime.block_on(async {
                let binding = TokioLocal::new(Handle::current());
                let silo = Box::pin(run(
                    binding.clone(),
                    deployment,
                    database,
                    units,
                    undelivered,
                    ready,
                    exits,
                ));
                binding.run_until(silo).await;
            });
            drop(runtime);
            let _nobody_waits = ending.send(());
        })?;
        let me = started.await.map_err(|_ended| StartError::Ended)??;
        Ok(Self {
            me,
            undelivered: reports,
            exit,
            ended,
        })
    }

    /// End the silo as `exit` says, and wait until it did.
    pub async fn end(self, exit: Exit) {
        let _already_ended = self.exit.send(exit);
        let _ended = self.ended.await;
    }
}

/// Run a silo until told to exit, reporting on `ready` how it started.
async fn run(
    binding: TokioLocal,
    deployment: Deployment<impl ClusterSettings + Copy>,
    database: String,
    units: Vec<(DeviceId, SimulatedUnit)>,
    undelivered: UnboundedSender<Undeliverable<Peer>>,
    ready: oneshot::Sender<Result<Peer, StartError>>,
    exits: oneshot::Receiver<Exit>,
) {
    let built = match build(binding.clone(), &deployment, &database, units, undelivered).await {
        Ok(built) => built,
        Err(error) => {
            let _nobody_waits = ready.send(Err(error));
            return;
        }
    };
    let Built {
        silo,
        boot,
        listener,
        keepalive,
        lease_watch,
        revoker,
        devices,
    } = built;
    let running = match boot.start(silo) {
        Ok(running) => running,
        Err(refused) => {
            let _nobody_waits = ready.send(Err(refused.into()));
            return;
        }
    };
    let fencer = running.fencer();
    let beside = [
        binding.spawn_local(keepalive),
        binding.spawn_local(async move {
            let _stopped = listener.serve_local(silo, core::future::pending()).await;
        }),
        binding.spawn_local(lease_watch.run(move || fencer.fence())),
    ];
    let client = Client::new(silo);
    for device in devices {
        let sensor = GrainId::<SensorApi>::new(device);
        let every = deployment.devices.sample_every();
        let _the_sensor_is_wired_here = client.post_local(&sensor, StartSampling { every }).await;
    }
    let _nobody_waits = ready.send(Ok(silo.network.me().clone()));
    if exits.await != Ok(Exit::Crash) {
        running.drain().await;
        let _left_to_the_lease = revoker.revoke().await;
    }
    for task in beside {
        task.abort();
        let _aborted = task.await;
    }
}

/// A silo ready to start, and what must run beside it.
struct Built {
    silo: &'static Edge,
    boot: Boot<Edge>,
    listener: Listener,
    keepalive: LocalTask,
    lease_watch: LeaseWatch,
    revoker: Revoker,
    devices: Vec<DeviceId>,
}

async fn build(
    binding: TokioLocal,
    deployment: &Deployment<impl ClusterSettings + Copy>,
    database: &str,
    units: Vec<(DeviceId, SimulatedUnit)>,
    undelivered: UnboundedSender<Undeliverable<Peer>>,
) -> Result<Built, StartError> {
    let listener = Listener::bind(&deployment.tonic, entropy)?;
    let me = listener.me().clone();
    let mut boot = Boot::new();
    boot.on_undelivered(Edge::report);
    listener.report_drains(&mut boot);
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let database = Database::open(database, &DatabaseConfig::default()).await?;
    let etcd = EtcdDirectory::<Bytes, _, _>::connect(
        &me,
        Postcard,
        entropy,
        &deployment.cluster,
        &deployment.etcd,
    )
    .await?;
    let keepalive: LocalTask = Box::pin(etcd.keepalive());
    let lease_watch = etcd.lease_watch();
    let revoker = etcd.revoker();

    let mut exposed = Exposed::new();
    local::expose::<DeviceApi, Edge>(&mut exposed);
    local::expose::<SensorApi, Edge>(&mut exposed);
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        entropy,
        config: deployment.cluster,
        links: local::pin_all(&mut boot, config(), TonicLink::new(me, &deployment.tonic)),
        directory: local::pin_all(&mut boot, config(), etcd),
    };
    let network = local::network(&mut boot, joining, exposed);

    let devices = units.iter().map(|(device, _)| *device).collect();
    let buses = units
        .into_iter()
        .map(|(device, unit)| (device, HvacBus::new(unit, ADDRESS)));
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding,
        config: deployment.silo,
        network,
        undelivered,
        spawner: local::spawner(&mut boot, config()),
        database: local::pin_all(&mut boot, config(), database),
        buses: local::pin(&mut boot, config(), buses),
        devices: local::host_virtual::<Device, _>(&mut boot, grains()),
        device_settings: local::pin_all(&mut boot, config(), ConfiguredDevices(deployment.devices)),
        device_store: local::pin_all(&mut boot, config(), store.grain()),
        device_timers: local::pin_all(&mut boot, config(), Timers::default()),
        sensors: local::host_virtual::<Sensor, _>(&mut boot, grains()),
        sensor_store: local::pin_all(&mut boot, config(), store.grain()),
        sensor_timers: local::pin_all(&mut boot, config(), Timers::default()),
        telemetry: local::pin_all(&mut boot, config(), Publisher::default()),
        telemetry_streams: local::host_remote(&mut boot, grains()),
    }));
    Ok(Built {
        silo,
        boot,
        listener,
        keepalive,
        lease_watch,
        revoker,
        devices,
    })
}
