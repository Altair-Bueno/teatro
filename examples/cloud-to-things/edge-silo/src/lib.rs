//! The edge silo: grains kept on one thread, next to the units wired to it.
//!
//! It is a domain of its own, no member of its cloud's cluster and with no
//! login to its etcd. It publishes the telemetry of its devices through the
//! cloud's borders, and lets the cloud call their [`DeviceApi`] and
//! [`SensorApi`] grains through a border of its own. That border has the plugs
//! any border has: the cloud is known by its certificate, and nobody else is
//! permitted anything.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "teaching code: every handler is a plain `async fn`"
)]

extern crate alloc;

pub mod unit;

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
use cloud_to_things_api::Timestamp;
use cloud_to_things_edge::device::ConfiguredDevices;
use cloud_to_things_edge::device::Device;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge::device::HvacBus;
use cloud_to_things_edge::sensor::Sensor;
use cloud_to_things_runtime::EdgeDeployment;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::StartError;
use cloud_to_things_runtime::certificates::CLOUD_IDENTITY;
use cloud_to_things_runtime::wall_clock;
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
use teatro_router::local::LocalExports;
use teatro_router::part;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_tonic::serve_local;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::StoredConfig;
use teatro_silo::Undeliverable;
use teatro_silo::cluster::Membership;
use teatro_silo::part::Clock;
use teatro_silo::part::Keyed;
use teatro_silo::part::Pinned;
use teatro_silo::part::Reminders;
use teatro_silo::part::Remote;
use teatro_silo::part::SiloOf;
use teatro_silo::part::StartConfig;
use teatro_silo::part::Stored;
use teatro_silo::part::Undelivered;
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

/// What joins an edge silo to its cluster of one: links over gRPC to the cloud,
/// and no directory beyond its routes.
type EdgeCluster = Membership<Peer, Postcard, TonicLink, Beyond<Alone<Bytes, Peer>>>;

teatro_silo::silo! {
    /// A silo at the edge. It hosts the grains of the devices wired to it,
    /// reaches nothing in the cloud but the streams of their telemetry, and
    /// is the border the cloud calls them through.
    #[derive(Debug)]
    pub struct Edge on TokioLocal in EdgeCluster {
        /// The database file of the silo.
        database: pinned DatabaseApi => Database,
        /// The buses of the units wired here, one for each.
        buses: pinned HvacBusApi => HvacBus<SimulatedUnit> by Keyed<HvacBus<SimulatedUnit>>,
        /// The devices.
        devices: stored DeviceApi as Device in TursoStore<Postcard>,
        /// How the devices are driven.
        device_settings: pinned DeviceSettingsApi => ConfiguredDevices,
        /// The reminders of the devices.
        device_reminders: reminders DeviceApi in TursoStore<Postcard>,
        /// The sensors.
        sensors: stored SensorApi as Sensor in TursoStore<Postcard>,
        /// The reminders of the sensors.
        sensor_reminders: reminders SensorApi in TursoStore<Postcard>,
        /// The clock of the reminders.
        clock: clock,
        /// Publishes to the streams of the cloud. `hosted`, not `pinned`:
        /// `Publisher` is a grain of teatro's own, whose task teatro makes
        /// already, and a `pinned` field would make it a second time (E0119).
        telemetry: hosted TopicApi<Telemetry> => Publisher<Telemetry>
            by Pinned<Publisher<Telemetry>>,
        /// The streams of the cloud.
        telemetry_streams: remote StreamApi<Telemetry>,
        /// Tells who calls, by certificate.
        authenticate: pinned AuthenticateApi<CloudCallers> => CertificateAuthenticator<CloudCallers>,
        /// Tells what a caller may do.
        authorize: pinned AuthorizeApi<CloudCallers> => PermitExported<CloudCallers>,
        /// What is known of the callers.
        attributes: pinned AttributesApi<CloudCallers> => AttributeTable<CloudCallers>,
        /// The border that the cloud calls through.
        border: hosted LocalBorderApi<TokioChannels, CloudCallers>
            by part::Border<SiloOf<Edge>, CloudCallers>,
        /// Where the grains of the cloud are.
        table: pinned RoutesApi<Peer> => RouteTable<Peer>,
        /// The frames that reached no grain.
        undelivered: undelivered,
    }
}

/// The dates of the cloud's certificate are read off the wall clock.
impl teatro::Clock for SiloOf<Edge> {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        wall_clock()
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
    /// Its address among its peers.
    pub me: Peer,
    /// The frames that reached no grain through this silo, until taken.
    pub undelivered: Option<UnboundedReceiver<Undeliverable<Peer>>>,
    running: Running<SiloOf<Edge>>,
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
            let start = StartSampling { every };
            let client = edge.client();
            let _the_sensor_is_wired_here = client.grain::<SensorApi>(device).post(start).await;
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
        let grains = Database::open(database, &DatabaseConfig::default()).await?;
        let cluster = Membership {
            me: me.clone(),
            codec: Postcard,
            seed,
            config: deployment.cluster.clone(),
            host: HostConfig::default(),
            links: TonicLink::new(me.clone(), &settings),
            directory: Beyond::new(seed, Alone::new()),
            listener: (),
            upkeep: (),
        };
        let (undelivered, reports) = unbounded_channel();
        let stored = StoredConfig::builder().grains(deployment.grains).build();
        let store = TursoStore::new(Postcard, &TursoConfig::default());
        let buses = units
            .into_iter()
            .map(|(device, unit)| (device, HvacBus::new(unit, ADDRESS)));
        let edge = Edge {
            cluster,
            database: Pinned::new(grains),
            buses: Keyed::new(buses),
            devices: Stored::new(store.clone()).with(stored),
            device_settings: Pinned::new(ConfiguredDevices(devices)),
            device_reminders: Reminders::new(store.clone()),
            sensors: Stored::new(store.clone()).with(stored),
            sensor_reminders: Reminders::new(store),
            clock: Clock::default(),
            telemetry: Pinned::new(Publisher::default()),
            telemetry_streams: Remote::default().with(deployment.grains),
            authenticate: Pinned::new(CertificateAuthenticator::default()),
            authorize: Pinned::new(PermitExported::to([CLOUD_IDENTITY])),
            // Nothing is known about a peer besides its certificate.
            attributes: Pinned::new(AttributeTable::new()),
            border: part::Border::new(exports()),
            table: Pinned::new(RouteTable::new(routes(&clouds))),
            undelivered: Undelivered::new(move |lost: &Undeliverable<Peer>| {
                let _nobody_listens = undelivered.send(lost.clone());
            }),
        };
        let config = StartConfig::builder().silo(deployment.silo).build();
        let running = edge.start_with(binding.clone(), config)?;
        let silo = running.handle();
        let (stop_border, stopped) = oneshot::channel::<()>();
        let border_served = binding.spawn_local(async move {
            let shutdown = async {
                let _stopped = stopped.await;
            };
            let _stopped = serve_local(listener, silo, OutsideConfig::default(), shutdown).await;
        });
        Ok(Self {
            me,
            undelivered: Some(reports),
            running,
            stop_border,
            border_served,
        })
    }

    /// A client of the silo, reaching the grains of its devices.
    #[must_use]
    pub const fn client(&self) -> Client<SiloOf<Edge>> {
        self.running.client()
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

/// The routes to the telemetry streams, at the cloud silos at `clouds`.
fn routes(clouds: &[String]) -> Routes<Peer> {
    let mut peers = clouds.iter().map(|endpoint| Peer {
        endpoint: endpoint.clone(),
        // A border takes whatever incarnation a frame names.
        incarnation: 0,
    });
    peers.next().map_or_else(Routes::new, |first| {
        Routes::new().every::<StreamApi<Telemetry>>(first, peers)
    })
}

/// What the cloud's own grains and shell ask of a device, and nothing else.
fn exports() -> LocalExports<SiloOf<Edge>> {
    LocalExports::new()
        .call::<DeviceApi, GetPower, _>(Postcard)
        .send::<DeviceApi, SetPower, _>(Postcard)
        .call::<SensorApi, GetReading, _>(Postcard)
        .call::<SensorApi, StartSampling, _>(Postcard)
        .call::<SensorApi, StopSampling, _>(Postcard)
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
        let wanted = &wanted;
        patience
            .eventually(|| async move {
                let client = edge.client();
                let read = client.grain::<SensorApi>(DEVICE).get_reading().await;
                read.is_ok_and(|read| read.is_some_and(wanted))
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
        let run = binding.run_until(async {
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
            let on = SetPower { power: Power::On };
            let client = edge.client();
            assert!(client.grain::<DeviceApi>(DEVICE).post(on).await.is_ok());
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
        });
        Box::pin(run).await;
    }
}
