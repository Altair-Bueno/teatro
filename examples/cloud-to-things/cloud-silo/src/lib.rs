//! The cloud silo: `Send` grains on a work-stealing tokio runtime.
//!
//! # Edges
//!
//! An edge is a domain of its own and no member of the cloud's cluster. Each
//! silo of the cloud is told the edges, and for each:
//!
//! - its routes send [`DeviceApi`] and [`SensorApi`] of the edge's devices to
//!   the edge's border;
//! - its own border, apart from the listener of its cluster, lets the edge's
//!   certificate publish [`Telemetry`] on the streams of those devices, and
//!   nothing else;
//! - it has their installations follow the devices and support attend to them.
//!
//! [`CloudSilo::set_edge`](Edges::set_edge) adds or moves an edge while the
//! silo runs, and [`remove_edge`](Edges::remove_edge) takes one out: routes and
//! rights together, on that silo alone.

extern crate alloc;

pub mod fleet;
pub mod store;

use alloc::borrow::ToOwned as _;
use alloc::boxed::Box;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use cloud_to_things_api::Attend;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::CommandLost;
use cloud_to_things_api::DeadLetters;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::Follow;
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
use cloud_to_things_runtime::ask;
use cloud_to_things_runtime::certificates::edge_identity;
use cloud_to_things_runtime::edges::EdgeSpec;
use cloud_to_things_runtime::edges::Edges;
use cloud_to_things_runtime::fleet::FleetApi;
use cloud_to_things_runtime::fleet::SiloSeen;
use cloud_to_things_runtime::fleet::Watch;
use cloud_to_things_runtime::silo;
use teatro::Clock;
use teatro::GrainId;
use teatro::runtime::Postcard;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::SubscribersApi;
use teatro_etcd::EtcdDirectory;
use teatro_router::AttributeTable;
use teatro_router::Attributes;
use teatro_router::AttributesApi;
use teatro_router::AuthenticateApi;
use teatro_router::AuthorizeApi;
use teatro_router::Beyond;
use teatro_router::CertificateAuthenticator;
use teatro_router::Exports;
use teatro_router::Grant;
use teatro_router::Identity;
use teatro_router::KeyRule;
use teatro_router::Reauthenticate;
use teatro_router::ReplaceAttributes;
use teatro_router::ReplaceRoutes;
use teatro_router::RouteTable;
use teatro_router::RouterConfig;
use teatro_router::Routes;
use teatro_router::RoutesApi;
use teatro_router::Rule;
use teatro_router::RulePolicy;
use teatro_router::RulePolicyConfig;
use teatro_router::SessionsApi;
use teatro_router::encoded_key;
use teatro_router::pin_sessions;
use teatro_router::reauthenticate;
use teatro_router::tonic::serve;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::FrameSize;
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
use teatro_tokio::TokioChannels;
use teatro_tonic::Listener;
use teatro_tonic::OutsideConfig;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use teatro_turso::DatabaseApi;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::runtime::Handle;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::fleet::Fleet;
use crate::store::EtcdRows;

type ClimateSubscribers = SubscribersApi<Telemetry, ClimateApi, TemperatureRead>;
type SupportSubscribers = SubscribersApi<DeadLetters, SupportApi, CommandLost>;
type FleetSubscribers = SubscribersApi<Silos<Peer>, FleetApi, SiloSeen>;

silo! {
    /// A silo of the cloud. It hosts every cloud grain and the streams of
    /// every topic, reaches [`DeviceApi`] and [`SensorApi`] grains at their
    /// edges, and is the border edges publish through.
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
        authenticate: AuthenticateApi,
        authorize: AuthorizeApi,
        sessions: SessionsApi<TokioChannels>,
        attributes: AttributesApi,
        table: RoutesApi<Peer>,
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

/// The border a cloud silo serves its edges at.
#[derive(Debug, bon::Builder)]
pub struct Border {
    /// Where it listens, over TLS.
    pub listener: Listener,
    /// The settings the listener was bound with, which the silo's links to
    /// the edges use too: the cloud's certificate, and the authority of the
    /// edges'.
    pub settings: TonicConfig,
    /// The edges the silo starts with.
    #[builder(default)]
    pub edges: Vec<EdgeSpec>,
    /// The sessions of the edges and what bounds them.
    #[builder(default)]
    pub router: RouterConfig,
    /// What one connection of an edge may hold.
    #[builder(default)]
    pub outside: OutsideConfig,
    /// The room a device's key takes in a frame.
    #[builder(default = FrameSize { first: 16, limit: DEFAULT_FRAME_LIMIT })]
    pub key_size: FrameSize,
}

/// A cloud silo that started.
#[derive(Debug)]
pub struct CloudSilo {
    /// The silo.
    pub silo: &'static Cloud,
    /// Its address among its peers.
    pub me: Peer,
    /// The address edges reach it at.
    pub border: Peer,
    /// The frames that reached no grain through this silo, until taken.
    pub undelivered: Option<UnboundedReceiver<Undeliverable<Peer>>>,
    running: Running<Cloud>,
    tasks: JoinSet<()>,
    /// What the silo does on behalf of its edges, which ends as it drains.
    chores: JoinSet<()>,
    stop_border: oneshot::Sender<()>,
    border_served: JoinHandle<()>,
    /// The edges the silo knows.
    edges: Vec<EdgeSpec>,
    /// The names of those it removed, whose certificates it lets in no more.
    removed: Vec<String>,
    retry: Duration,
    router: RouterConfig,
    key_size: FrameSize,
}

impl CloudSilo {
    /// Start a silo on the current runtime, join the cluster of `deployment`
    /// and serve the edges of `border`. Its grains are stored in the cluster's
    /// etcd, so any other cloud silo can take them over.
    ///
    /// # Errors
    ///
    /// When the silo cannot listen, reach etcd or join.
    pub async fn start(deployment: &Deployment, border: Border) -> Result<Self, StartError> {
        let Border {
            listener: outside,
            settings,
            edges,
            router,
            outside: connections,
            key_size,
        } = border;
        let seed = teatro_tokio::seed()?;
        let listener = Listener::bind(&deployment.tonic, seed)?;
        let me = listener.me().clone();
        let border = outside.me().clone();
        let mut boot = Boot::new();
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
            seed,
            &deployment.cluster,
            &deployment.etcd,
        )
        .await?;
        let lease_watch = etcd.lease_watch();
        let publisher = etcd.publisher();
        let mut tasks = JoinSet::new();

        // One link for both: it speaks TLS to `https` addresses, the edges',
        // and none to the `http` ones of the cluster.
        let links = TonicLink::new(me.clone(), &settings);
        let directory = Beyond::new(seed, etcd);
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            seed,
            config: deployment.cluster.clone(),
            links: shared::pin_all(&mut boot, config(), links),
            directory: shared::pin_all(&mut boot, config(), directory),
        };
        let network = shared::network(&mut boot, joining);
        let (undelivered, reports) = unbounded_channel();
        let silo = assemble(
            &mut boot,
            deployment,
            network,
            database,
            undelivered,
            (router, &edges, key_size),
        );
        let running = boot.start(silo)?;

        tasks.spawn(async move {
            let _stopped = listener.serve(silo, core::future::pending()).await;
        });
        let (stop_border, stopped) = oneshot::channel();
        let serving = serve(outside, silo, router, connections, async {
            let _stopped = stopped.await;
        });
        let border_served = tokio::spawn(async move {
            let _stopped = serving.await;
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
        let mut started = Self {
            silo,
            me,
            border,
            undelivered: Some(reports),
            running,
            tasks,
            chores: JoinSet::new(),
            stop_border,
            border_served,
            edges: Vec::new(),
            removed: Vec::new(),
            retry,
            router,
            key_size,
        };
        for edge in edges {
            started.look_after(edge);
        }
        Ok(started)
    }

    /// A client of the silo, reaching every grain of the cluster and of its
    /// edges.
    #[must_use]
    pub const fn client(&self) -> Client<Cloud> {
        Client::new(self.silo)
    }

    /// Hand the silo's grains over to its peers and leave the cluster. If
    /// etcd cannot be told, the silo leaves once its lease ends. Tells how
    /// the drain went.
    pub async fn shut_down(mut self) -> Drained {
        self.chores.shutdown().await;
        let drained = self.running.drain(DrainConfig::default()).await;
        // The border's server answers what the drain waited for.
        let _already_ended = self.stop_border.send(());
        let _ended = self.border_served.await;
        self.tasks.shutdown().await;
        drained
    }

    /// Note `edge`, and have its devices followed and attended.
    fn look_after(&mut self, edge: EdgeSpec) {
        let client = self.client();
        let retry = self.retry;
        for &(device, installation) in &edge.devices {
            self.chores.spawn(async move {
                while ask::<ClimateApi, _, _>(client, installation, Follow { device })
                    .await
                    .is_err()
                    || ask::<SupportApi, _, _>(client, (), Attend { device })
                        .await
                        .is_err()
                {
                    sleep(retry).await;
                }
            });
        }
        self.edges.retain(|known| known.name != edge.name);
        self.edges.push(edge);
    }

    /// Have the certificate of every edge of `edges` publish for its devices,
    /// those of `removed` let in no more, and the sessions of `changed` learn
    /// of it.
    async fn grant(
        &self,
        edges: &[&EdgeSpec],
        removed: &[String],
        changed: &str,
    ) -> Result<(), String> {
        let table = attributes(edges.iter().copied(), self.key_size);
        let table = removed
            .iter()
            .fold(table, |table, name| table.revoke(edge_identity(name)));
        let held = GrainId::<AttributesApi>::new(());
        let replace = ReplaceAttributes { table };
        let replaced = self.client().request(&held, replace).await;
        replaced
            .map_err(|_undelivered| "the rights were not taken")?
            .reply()
            .await
            .map_err(|_unanswered| "the rights were not confirmed")?;
        // In this order, or a session could be opened by the old rights.
        let peer = Identity(edge_identity(changed).into_bytes());
        reauthenticate(self.silo, &self.router, Reauthenticate::Peer(peer))
            .await
            .map_err(|_unanswered| "not every session heard of it: try again".to_owned())
    }

    /// Have the silo look for devices where `edges` are.
    async fn route(&self, edges: &[&EdgeSpec]) -> Result<(), String> {
        let routes = routes(edges.iter().copied(), self.key_size);
        let table = GrainId::<RoutesApi<Peer>>::new(());
        let replaced = self.client().request_local(&table, ReplaceRoutes(routes));
        replaced
            .await
            .map_err(|_undelivered| "the routes were not taken")?
            .reply()
            .await
            .map_err(|_unanswered| "the routes were not confirmed".to_owned())
    }
}

impl Edges for CloudSilo {
    async fn set_edge(&mut self, edge: EdgeSpec) -> Result<String, String> {
        let others = || self.edges.iter().filter(|known| known.name != edge.name);
        let held = edge.devices.iter().find_map(|(device, _)| {
            others()
                .find(|known| known.devices.iter().any(|(held, _)| held == device))
                .map(|holder| (device, holder))
        });
        if let Some((device, holder)) = held {
            return Err(format!("device {} is {}'s", device.0, holder.name));
        }
        let edges: Vec<_> = others().chain([&edge]).collect();
        let mut removed = self.removed.clone();
        removed.retain(|name| *name != edge.name);
        // The rights first: once routed to, the edge may publish.
        self.grant(&edges, &removed, &edge.name).await?;
        self.route(&edges).await?;
        let told = format!(
            "{} is at {} as far as this silo knows; tell each cloud silo by itself",
            edge.name, edge.address
        );
        self.removed = removed;
        self.look_after(edge);
        Ok(told)
    }

    async fn remove_edge(&mut self, name: &str) -> Result<String, String> {
        if !self.edges.iter().any(|known| known.name == name) {
            return Err(format!("this silo knows no edge {name}"));
        }
        let edges: Vec<_> = self
            .edges
            .iter()
            .filter(|known| known.name != name)
            .collect();
        let mut removed = self.removed.clone();
        removed.push(name.to_owned());
        // The routes first: nothing is sent to an edge that lost its rights.
        self.route(&edges).await?;
        self.grant(&edges, &removed, name).await?;
        self.removed = removed;
        self.edges.retain(|known| known.name != name);
        Ok(format!(
            "{name} is let in no more by this silo; tell each cloud silo by itself"
        ))
    }
}

/// Where the devices of `edges` are.
fn routes<'a>(edges: impl IntoIterator<Item = &'a EdgeSpec>, size: FrameSize) -> Routes<Peer> {
    edges.into_iter().fold(Routes::new(), |routes, edge| {
        // A border takes whatever incarnation a frame names.
        let peer = Peer {
            endpoint: edge.address.clone(),
            incarnation: 0,
        };
        edge.devices.iter().fold(routes, |routes, (device, _)| {
            let key = encoded(*device, size);
            routes
                .key::<DeviceApi>(key.clone(), peer.clone(), [])
                .key::<SensorApi>(key, peer.clone(), [])
        })
    })
}

/// `device` as the cluster's codec, which is the border's too, writes it.
fn encoded(device: DeviceId, size: FrameSize) -> Vec<u8> {
    encoded_key::<DeviceApi, _>(&Postcard, &device, size).unwrap_or_default()
}

/// The attribute naming a device that an edge may publish for.
const DEVICE: &[u8] = b"device";

/// The certificates of `edges`, each with the devices it may publish for.
fn attributes<'a>(
    edges: impl IntoIterator<Item = &'a EdgeSpec>,
    size: FrameSize,
) -> AttributeTable {
    edges
        .into_iter()
        .fold(AttributeTable::new(), |table, edge| {
            edge.devices.iter().fold(table, |table, (device, _)| {
                table.attribute(edge_identity(&edge.name), DEVICE, encoded(*device, size))
            })
        })
}

/// Let an edge publish for the devices its certificate is listed with.
fn policy() -> RulePolicy {
    let own = KeyRule::EqualsAttribute(DEVICE.to_vec());
    let rules = Vec::from([Rule {
        attributes: Attributes::default(),
        grants: Vec::from([Grant::publish::<Telemetry>(own)]),
    }]);
    RulePolicy::new(RulePolicyConfig::builder().rules(rules).build())
}

/// Host every grain of the silo.
fn assemble(
    boot: &mut Boot<Cloud>,
    deployment: &Deployment,
    network: Network<Cloud>,
    database: Host<DatabaseApi, Cloud>,
    undelivered: UnboundedSender<Undeliverable<Peer>>,
    (router, edges, key_size): (RouterConfig, &[EdgeSpec], FrameSize),
) -> &'static Cloud {
    let config = HostConfig::default;
    let grains = || deployment.grains;
    let stored = || StoredConfig::builder().grains(grains()).build();
    let topics = || TopicConfig::builder().streams(stored()).build();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let (telemetry, climate_subscribers) = shared::topic(boot, topics(), &store)
        .subscriber::<ClimateApi, TemperatureRead>(stored())
        .finish();
    let (letters, support_subscribers) = shared::topic(boot, topics(), &store)
        .subscriber::<SupportApi, CommandLost>(stored())
        .finish();
    let (silos, fleet_subscribers) = shared::topic(boot, topics(), &store)
        .subscriber::<FleetApi, SiloSeen>(stored())
        .finish();
    // Nothing but publishing: an edge calls no grain of the cloud.
    let exports = Exports::new().publish::<Telemetry, _>(Postcard);
    Box::leak(Box::new(Cloud {
        binding: Tokio::new(Handle::current()),
        config: deployment.silo,
        network,
        undelivered,
        spawner: shared::spawner(boot, config()),
        database,
        gateways: shared::host_stateless::<Gateway, _>(boot, grains()),
        installations: shared::host_stored(boot, stored(), &store),
        climates: shared::host_stored(boot, stored(), &store),
        support: shared::host_stored(boot, stored(), &store),
        fleet: shared::host_stored(boot, stored(), &store),
        devices: shared::host_remote(boot, grains()),
        sensors: shared::host_remote(boot, grains()),
        telemetry,
        climate_subscribers,
        letters,
        support_subscribers,
        silos,
        fleet_subscribers,
        authenticate: shared::pin_all(boot, config(), CertificateAuthenticator),
        authorize: shared::pin_all(boot, config(), policy()),
        attributes: shared::pin_all(boot, config(), attributes(edges, key_size)),
        sessions: pin_sessions(boot, config(), router, &Arc::new(exports)),
        table: shared::pin_all(boot, config(), RouteTable::new(routes(edges, key_size))),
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
