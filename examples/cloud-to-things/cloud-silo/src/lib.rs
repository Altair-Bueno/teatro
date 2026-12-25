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
//! rights together, on that silo alone. It records the edge first
//! ([`Intended`]) and derives both tables from the whole record, so that the
//! same command again, or any other, completes a change that failed half way.

extern crate alloc;

pub mod fleet;
pub mod store;

use alloc::boxed::Box;
use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::time::Duration;

use bytes::Bytes;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::CommandLost;
use cloud_to_things_api::DeadLetters;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::SupportApi;
use cloud_to_things_api::Telemetry;
use cloud_to_things_api::TemperatureRead;
use cloud_to_things_cloud::climate::Climate;
use cloud_to_things_cloud::installation::Gateway;
use cloud_to_things_cloud::installation::Installation;
use cloud_to_things_cloud::support::Support;
use cloud_to_things_runtime::Deployment;
use cloud_to_things_runtime::StartError;
use cloud_to_things_runtime::certificates::edge_identity;
use cloud_to_things_runtime::edges::EdgeSpec;
use cloud_to_things_runtime::edges::Edges;
use cloud_to_things_runtime::edges::Intended;
use cloud_to_things_runtime::fleet::FleetApi;
use cloud_to_things_runtime::fleet::SiloSeen;
use cloud_to_things_runtime::silo;
use teatro::GrainId;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::SubscribersApi;
use teatro_etcd::EtcdDirectory;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authorize::AttributeTable;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::Grant;
use teatro_router::authorize::KeyRule;
use teatro_router::authorize::ReplaceAttributes;
use teatro_router::authorize::Rule;
use teatro_router::authorize::RulePolicy;
use teatro_router::authorize::RulePolicyConfig;
use teatro_router::beyond::Beyond;
use teatro_router::beyond::ReplaceRoutes;
use teatro_router::beyond::RouteTable;
use teatro_router::beyond::Routes;
use teatro_router::beyond::RoutesApi;
use teatro_router::border::Exports;
use teatro_router::border::Reauthenticate;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::border::encoded_key;
use teatro_router::border::pin_sessions;
use teatro_router::border::reauthenticate;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_tonic::serve;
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
use teatro_silo::Stream;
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
use teatro_turso::StoreGrain;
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
        authenticate: AuthenticateApi<Publishers>,
        authorize: AuthorizeApi<Publishers>,
        sessions: SessionsApi<TokioChannels, Publishers>,
        attributes: AttributesApi<Publishers>,
        table: RoutesApi<Peer>,
    }
}
teatro_silo::tasks!(Cloud {
    pinned EtcdRows,
    stateless Gateway,
    virtual Installation,
    virtual Climate,
    virtual Support,
    virtual Fleet,
    pinned StoreGrain<Installation, Postcard>,
    pinned StoreGrain<Climate, Postcard>,
    pinned StoreGrain<Support, Postcard>,
    pinned StoreGrain<Fleet, Postcard>,
    pinned StoreGrain<Stream<Telemetry>, Postcard>,
    pinned StoreGrain<Stream<DeadLetters>, Postcard>,
    pinned StoreGrain<Stream<Silos<Peer>>, Postcard>,
    pinned StoreGrain<Subscribers<Telemetry, ClimateApi, TemperatureRead>, Postcard>,
    pinned StoreGrain<Subscribers<DeadLetters, SupportApi, CommandLost>, Postcard>,
    pinned StoreGrain<Subscribers<Silos<Peer>, FleetApi, SiloSeen>, Postcard>,
    pinned CertificateAuthenticator<Publishers>,
    pinned RulePolicy<Publishers>,
    pinned AttributeTable<Publishers>,
    pinned RouteTable<Peer>,
    pinned TonicLink,
    pinned Beyond<EtcdDirectory<Bytes, Peer, Postcard>>,
});

/// Names the one border of a cloud silo, the one its edges publish through, in
/// the plugs and sessions of [`Cloud`].
#[derive(Debug)]
pub struct Publishers;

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
    /// The edges the silo knows, and those it removed, whose certificates it
    /// lets in no more.
    edges: Intended,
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
    /// When the edges of `border` contradict each other, or the silo cannot
    /// listen, reach etcd or join.
    pub async fn start(deployment: &Deployment, border: Border) -> Result<Self, StartError> {
        let Border {
            listener: outside,
            settings,
            edges,
            router,
            outside: connections,
            key_size,
        } = border;
        let intended = Intended::of(edges.iter().cloned()).map_err(StartError::Edges)?;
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
        let serving = serve::<Publishers, _>(outside, silo, router, connections, async {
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
            // Presence is published only once the fleet took note to follow
            // the silos, or nobody would hear of the first silos of a cluster.
            while client.grain::<FleetApi>(()).watch().await.is_err() {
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
            edges: intended,
            retry,
            router,
            key_size,
        };
        for edge in &edges {
            started.follow(edge);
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

    /// Have the devices of `edge` followed and attended.
    fn follow(&mut self, edge: &EdgeSpec) {
        let client = self.client();
        let retry = self.retry;
        for &(device, installation) in &edge.devices {
            self.chores.spawn(async move {
                while client
                    .grain::<ClimateApi>(installation)
                    .follow(device)
                    .await
                    .is_err()
                    || client.grain::<SupportApi>(()).attend(device).await.is_err()
                {
                    sleep(retry).await;
                }
            });
        }
    }

    /// Have the certificate of every edge publish for its devices, those of the
    /// removed let in no more, and every session learn of it.
    async fn grant(&self) -> Result<(), &'static str> {
        let table = attributes(self.edges.known(), self.key_size);
        let table = self
            .edges
            .removed()
            .fold(table, |table, name| table.revoke(edge_identity(name)));
        let held = GrainId::<AttributesApi<Publishers>>::new(());
        let replace = ReplaceAttributes { table };
        let replaced = self.client().request(&held, replace).await;
        replaced
            .map_err(|_undelivered| "the rights were not taken")?
            .reply()
            .await
            .map_err(|_unanswered| "the rights were not confirmed")?;
        // In this order, or a session could be opened by the old rights. All of
        // them, as an earlier change may have failed to tell its own.
        reauthenticate::<Publishers, _>(self.silo, &self.router, Reauthenticate::Everyone)
            .await
            .map_err(|_unanswered| "not every session heard of it")
    }

    /// Have the silo look for devices where the edges are.
    async fn route(&self) -> Result<(), &'static str> {
        let routes = routes(self.edges.known(), self.key_size);
        let table = GrainId::<RoutesApi<Peer>>::new(());
        let replaced = self.client().request_local(&table, ReplaceRoutes(routes));
        replaced
            .await
            .map_err(|_undelivered| "the routes were not taken")?
            .reply()
            .await
            .map_err(|_unanswered| "the routes were not confirmed")
    }
}

impl Edges for CloudSilo {
    async fn set_edge(&mut self, edge: EdgeSpec) -> Result<String, String> {
        self.edges
            .set(edge.clone())
            .map_err(|why| format!("refused: {why}"))?;
        self.follow(&edge);
        let EdgeSpec { name, address, .. } = edge;
        // The rights first: once routed to, the edge may publish.
        let applied = match self.grant().await {
            Ok(()) => self.route().await,
            failed => failed,
        };
        applied.map_err(|why| {
            format!("{name} is recorded, but {why}: type its `edge` command again")
        })?;
        Ok(format!(
            "{name} is at {address} as far as this silo knows; tell each cloud silo by itself"
        ))
    }

    async fn remove_edge(&mut self, name: &str) -> Result<String, String> {
        self.edges
            .remove(name)
            .map_err(|why| format!("refused: {why}"))?;
        // The routes first: nothing is sent to an edge that lost its rights.
        let applied = match self.route().await {
            Ok(()) => self.grant().await,
            failed => failed,
        };
        applied.map_err(|why| {
            format!("{name} is recorded as removed, but {why}: type `remove-edge {name}` again")
        })?;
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
) -> AttributeTable<Publishers> {
    edges
        .into_iter()
        .fold(AttributeTable::new(), |table, edge| {
            edge.devices.iter().fold(table, |table, (device, _)| {
                table.attribute(edge_identity(&edge.name), DEVICE, encoded(*device, size))
            })
        })
}

/// Let an edge publish for the devices its certificate is listed with.
fn policy() -> RulePolicy<Publishers> {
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
        authenticate: shared::pin_all(boot, config(), CertificateAuthenticator::default()),
        authorize: shared::pin_all(boot, config(), policy()),
        attributes: shared::pin_all(boot, config(), attributes(edges, key_size)),
        sessions: pin_sessions::<Publishers, _>(boot, config(), router, &Arc::new(exports)),
        table: shared::pin_all(boot, config(), RouteTable::new(routes(edges, key_size))),
    }))
}
