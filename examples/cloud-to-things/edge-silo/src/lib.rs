//! The edge silo: grains kept on one thread, next to the units wired to it.
//!
//! It is a domain of its own, no member of its cloud's cluster and with no
//! login to its etcd. It publishes the telemetry of its devices through the
//! cloud's borders, and lets the cloud call their [`DeviceApi`] and
//! [`SensorApi`] grains through a border of its own. That border has the plugs
//! any border has: the cloud is known by its certificate, and nobody else is
//! permitted anything.

extern crate alloc;

pub mod unit;

use alloc::boxed::Box;
use alloc::vec::Vec;

use bytes::Bytes;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::DeviceSettingsApi;
use cloud_to_things_api::GetPower;
use cloud_to_things_api::GetReading;
use cloud_to_things_api::HvacBusApi;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::SetPower;
use cloud_to_things_api::StartSampling;
use cloud_to_things_api::StopSampling;
use cloud_to_things_api::Telemetry;
use cloud_to_things_edge::device::ConfiguredDevices;
use cloud_to_things_edge::device::Device;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge::device::HvacBus;
use cloud_to_things_edge::sensor::Sensor;
use cloud_to_things_runtime::EdgeDeployment;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::StartError;
use cloud_to_things_runtime::certificates::CLOUD_IDENTITY;
use cloud_to_things_runtime::silo;
use teatro::GrainId;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::TopicApi;
use teatro_postcard::Postcard;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authorize::AttributeTable;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::PermitExported;
use teatro_router::beyond::Alone;
use teatro_router::beyond::Beyond;
use teatro_router::beyond::RouteTable;
use teatro_router::beyond::Routes;
use teatro_router::beyond::RoutesApi;
use teatro_router::local::LocalBorderApi;
use teatro_router::local::LocalBorderConfig;
use teatro_router::local::LocalExports;
use teatro_router::local::pin_border;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_tonic::serve_local;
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
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::RemindersConfig;
use teatro_silo::Running;
use teatro_silo::StoredConfig;
use teatro_silo::Undeliverable;
use teatro_silo::local;
use teatro_tokio::TokioChannels;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::OutsideConfig;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::unit::ADDRESS;
use crate::unit::SimulatedUnit;

silo! {
    /// A silo at the edge. It hosts the grains of the devices wired to it,
    /// reaches nothing in the cloud but the streams of their telemetry, and
    /// is the border the cloud calls them through.
    Edge on TokioLocal {
        spawner: SpawnApi<LocalTask>,
        database: DatabaseApi,
        buses: HvacBusApi,
        devices: stored DeviceApi as Device,
        device_settings: DeviceSettingsApi,
        device_reminders: SetReminderApi<DeviceApi, _>,
        sensors: stored SensorApi as Sensor,
        sensor_reminders: SetReminderApi<SensorApi, _>,
        clock: ClockApi<Local>,
        telemetry: TopicApi<Telemetry>,
        telemetry_streams: StreamApi<Telemetry>,
        authenticate: AuthenticateApi<CloudCallers>,
        authorize: AuthorizeApi<CloudCallers>,
        attributes: AttributesApi<CloudCallers>,
        border: LocalBorderApi<TokioChannels, CloudCallers>,
        table: RoutesApi<Peer>,
    }
}

/// Names the one border of an edge silo, the one its cloud calls it through,
/// in the plugs of [`Edge`].
#[derive(Debug)]
pub struct CloudCallers;

/// The border an edge silo serves its cloud at, and the cloud's.
#[derive(Debug)]
pub struct Border {
    /// Where it listens, over TLS.
    pub listener: Listener,
    /// The settings the listener was bound with, which the silo's links to
    /// the cloud use too: the edge's certificate, and the authority of the
    /// cloud's.
    pub settings: TonicConfig,
    /// The addresses of the cloud silos' borders.
    pub clouds: Vec<String>,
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
    stop_border: oneshot::Sender<()>,
    border_served: JoinHandle<()>,
}

impl EdgeSilo {
    /// Start a silo wired to `units`, driving them as `devices` say and
    /// storing its grains, their reminders included, in the database file at
    /// `database`, and serve the cloud of `border`. Its grains run while
    /// `binding` is driven.
    ///
    /// # Errors
    ///
    /// When the silo cannot store its grains or start.
    pub async fn start(
        binding: &TokioLocal,
        deployment: &EdgeDeployment,
        border: Border,
        devices: DeviceConfig,
        database: &str,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let wired: Vec<_> = units.iter().map(|(device, _)| *device).collect();
        let every = devices.sample_every;
        let edge = Self::boot(binding, deployment, border, devices, database, units).await?;
        for device in wired {
            let sensor = GrainId::<SensorApi>::new(device);
            let start = StartSampling { every };
            let _the_sensor_is_wired_here = edge.client().post_local(&sensor, start).await;
        }
        Ok(edge)
    }

    /// Start the silo, asking nothing of its grains.
    async fn boot(
        binding: &TokioLocal,
        deployment: &EdgeDeployment,
        border: Border,
        devices: DeviceConfig,
        database: &str,
        units: Vec<(DeviceId, SimulatedUnit)>,
    ) -> Result<Self, StartError> {
        let Border {
            listener,
            settings,
            clouds,
        } = border;
        let seed = teatro_tokio::seed()?;
        let me = listener.me().clone();
        let mut boot = Boot::new();
        let grains = Database::open(database, &DatabaseConfig::default()).await?;
        let links = TonicLink::new(me.clone(), &settings);
        let directory = Beyond::new(seed, Alone::<Bytes, Peer>::new());
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            seed,
            config: deployment.cluster.clone(),
            links: local::pin_all(&mut boot, HostConfig::default(), links),
            directory: local::pin_all(&mut boot, HostConfig::default(), directory),
        };
        let network = local::network(&mut boot, joining);
        let (silo, reports) = assemble(
            &mut boot,
            binding.clone(),
            deployment,
            devices,
            network,
            grains,
            (units, &clouds),
        );
        let running = boot.start(silo)?;
        let (stop_border, stopped) = oneshot::channel::<()>();
        let border_served = binding.spawn_local(async move {
            let shutdown = async {
                let _stopped = stopped.await;
            };
            let _stopped = serve_local(listener, silo, OutsideConfig::default(), shutdown).await;
        });
        Ok(Self {
            silo,
            me,
            undelivered: Some(reports),
            running,
            stop_border,
            border_served,
        })
    }

    /// A client of the silo, reaching the grains of its devices.
    #[must_use]
    pub const fn client(&self) -> Client<Edge> {
        Client::new(self.silo)
    }

    /// End the silo as `exit` says, telling how its drain went when it
    /// drained.
    pub async fn end(self, exit: Exit) -> Drained {
        if exit == Exit::ShutDown {
            let drained = self.running.drain(DrainConfig::default()).await;
            // The border's server answers what the drain waited for.
            let _already_ended = self.stop_border.send(());
            let _ended = self.border_served.await;
            drained
        } else {
            self.border_served.abort();
            let _aborted = self.border_served.await;
            Drained::default()
        }
    }
}

/// Host every grain of the silo, which reports the frames that reached no
/// grain on the receiver returned with it.
fn assemble(
    boot: &mut Boot<Edge>,
    binding: TokioLocal,
    deployment: &EdgeDeployment,
    devices: DeviceConfig,
    network: Network<Edge>,
    grain_database: Database,
    (units, clouds): (Vec<(DeviceId, SimulatedUnit)>, &[String]),
) -> (&'static Edge, UnboundedReceiver<Undeliverable<Peer>>) {
    let (undelivered, reports) = unbounded_channel();
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let bundle = || StoredConfig::builder().grains(grains()).build();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let buses = units
        .into_iter()
        .map(|(device, unit)| (device, HvacBus::new(unit, ADDRESS)));
    let mut peers = clouds.iter().map(|endpoint| Peer {
        endpoint: endpoint.clone(),
        // A border takes whatever incarnation a frame names.
        incarnation: 0,
    });
    let routes = peers.next().map_or_else(Routes::new, |first| {
        Routes::new().every::<StreamApi<Telemetry>>(first, peers)
    });
    let border = LocalBorderConfig::builder().build();
    // Nothing is known about a peer besides its certificate.
    let known = AttributeTable::<CloudCallers>::new();
    // What the cloud's own grains and shell ask of a device, and nothing else.
    let exports = LocalExports::new()
        .call::<DeviceApi, GetPower, _>(Postcard)
        .send::<DeviceApi, SetPower, _>(Postcard)
        .call::<SensorApi, GetReading, _>(Postcard)
        .call::<SensorApi, StartSampling, _>(Postcard)
        .call::<SensorApi, StopSampling, _>(Postcard);
    let silo = Box::leak(Box::new(Edge {
        binding,
        config: deployment.silo,
        network,
        undelivered,
        spawner: local::spawner(boot, config()),
        database: local::pin_all(boot, config(), grain_database),
        buses: local::pin(boot, config(), buses),
        devices: local::host_stored(boot, bundle(), &store),
        device_settings: local::pin_all(boot, config(), ConfiguredDevices(devices)),
        device_reminders: local::host_reminders(boot, RemindersConfig::default(), &store),
        sensors: local::host_stored(boot, bundle(), &store),
        sensor_reminders: local::host_reminders(boot, RemindersConfig::default(), &store),
        clock: local::clock(boot, ClockConfig::default()),
        telemetry: local::pin_all(boot, config(), Publisher::default()),
        telemetry_streams: local::host_remote(boot, grains()),
        authenticate: local::pin_all(boot, config(), CertificateAuthenticator::default()),
        authorize: local::pin_all(boot, config(), PermitExported::to([CLOUD_IDENTITY])),
        attributes: local::pin_all(boot, config(), known),
        border: pin_border(boot, config(), border, exports),
        table: local::pin_all(boot, config(), RouteTable::new(routes)),
    }));
    (silo, reports)
}

#[cfg(test)]
mod tests {
    use core::net::Ipv4Addr;
    use core::net::SocketAddr;
    use core::time::Duration;

    use cloud_to_things_api::Power;
    use cloud_to_things_api::Reading;
    use cloud_to_things_runtime::certificates::Authority;
    use cloud_to_things_runtime::certificates::Validity;
    use cloud_to_things_runtime::certificates::edge_identity;
    use teatro_fixtures::Patience;
    use teatro_fixtures::Scratch;
    use teatro_fixtures::ScratchSetup;
    use teatro_silo::SiloConfig;
    use tokio::sync::mpsc::UnboundedReceiver;
    use tokio::time::timeout;

    use super::*;

    const DEADLINE: Duration = Duration::from_secs(20);
    const DEVICE: DeviceId = DeviceId(1);
    /// Where the room of the unit before the restart stays while it is off.
    const BEFORE: i8 = 18;

    fn border(authority: &Authority) -> Border {
        let certified = authority
            .certify(&edge_identity("edge-1"), "127.0.0.1", &Validity::default())
            .unwrap();
        let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let settings = certified.settings(TonicConfig::builder().bind(bind).build());
        let listener = Listener::bind(&settings, teatro_tokio::seed().unwrap()).unwrap();
        Border {
            listener,
            settings,
            clouds: Vec::new(),
        }
    }

    /// A unit in a room that is `coldest` to begin with.
    fn unit(coldest: i8) -> (Vec<(DeviceId, SimulatedUnit)>, UnboundedReceiver<Power>) {
        let (switch, switched) = unbounded_channel();
        let unit = SimulatedUnit::new(coldest, 24, switch);
        (Vec::from([(DEVICE, unit)]), switched)
    }

    /// Whether the sensor of `edge` comes to publish a reading that `wanted`
    /// takes.
    async fn reads(edge: &EdgeSilo, wanted: impl Fn(Reading) -> bool) -> bool {
        let patience = Patience::builder()
            .within(DEADLINE)
            .every(Duration::from_millis(20))
            .build();
        let sensor = &GrainId::<SensorApi>::new(DEVICE);
        let wanted = &wanted;
        patience
            .eventually(|| async move {
                let asked = edge.client().request_local(sensor, GetReading).await;
                match asked {
                    Ok(asked) => asked
                        .reply()
                        .await
                        .is_ok_and(|read| read.is_some_and(wanted)),
                    Err(_) => false,
                }
            })
            .await
    }

    #[tokio::test]
    async fn a_restarted_edge_keeps_its_read_back_and_its_sampling() {
        let files = Scratch::new("edge", &ScratchSetup::default()).unwrap();
        let database = files.path().join("edge.db");
        let database = database.to_str().unwrap();
        let authority = Authority::new().unwrap();
        // With no cloud, telemetry goes unanswered for as long as this, which
        // a drain waits out.
        let timeout_of = Duration::from_secs(1);
        let silo = SiloConfig::builder().response_timeout(timeout_of).build();
        let deployment = EdgeDeployment::builder().silo(silo).build();
        let devices = DeviceConfig::builder()
            .verify_after(Duration::from_secs(3))
            .sample_every(Duration::from_millis(50))
            .build();
        let binding = TokioLocal::current().unwrap();
        binding
            .run_until(async {
                let (units, mut switched) = unit(BEFORE);
                let edge = EdgeSilo::start(
                    &binding,
                    &deployment,
                    border(&authority),
                    devices,
                    database,
                    units,
                )
                .await
                .unwrap();
                assert!(reads(&edge, |read| read.celsius == BEFORE).await);
                let device = GrainId::<DeviceApi>::new(DEVICE);
                let on = SetPower { power: Power::On };
                assert!(edge.client().post_local(&device, on).await.is_ok());
                let first = timeout(DEADLINE, switched.recv()).await;
                assert_eq!(first, Ok(Some(Power::On)));
                assert!(edge.end(Exit::ShutDown).await.is_clean());

                // Nothing is asked of the second silo's grains but readings.
                let (units, mut switched) = unit(10);
                let edge = EdgeSilo::boot(
                    &binding,
                    &deployment,
                    border(&authority),
                    devices,
                    database,
                    units,
                )
                .await
                .unwrap();
                let restored = timeout(DEADLINE, switched.recv()).await;
                assert_eq!(restored, Ok(Some(Power::On)), "no read back");
                let sampled = reads(&edge, |read| read.celsius != BEFORE).await;
                assert!(sampled, "sampling stopped");
                assert!(edge.end(Exit::ShutDown).await.is_clean());
            })
            .await;
    }
}
