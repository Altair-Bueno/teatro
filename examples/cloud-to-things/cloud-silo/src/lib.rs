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

#![allow(
    clippy::unused_async_trait_impl,
    reason = "teaching code: every handler is a plain `async fn`"
)]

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
use cloud_to_things_api::Timestamp;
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
use cloud_to_things_runtime::wall_clock;
use teatro::GrainId;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro::system::Silos;
use teatro_etcd::EtcdDirectory;
use teatro_etcd::LeaseWatch;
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
use teatro_router::border::reauthenticate;
use teatro_router::part::Sessions;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_tonic::serve;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::FrameSize;
use teatro_silo::HostConfig;
use teatro_silo::Running;
use teatro_silo::StoredConfig;
use teatro_silo::TopicConfig;
use teatro_silo::Undeliverable;
use teatro_silo::cluster::Membership;
use teatro_silo::part::Pinned;
use teatro_silo::part::Remote;
use teatro_silo::part::SiloOf;
use teatro_silo::part::StartConfig;
use teatro_silo::part::Stateless;
use teatro_silo::part::Stored;
use teatro_silo::part::Topic;
use teatro_silo::part::Undelivered;
use teatro_silo::seed::Seed;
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
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::fleet::Fleet;
use crate::store::EtcdRows;

/// What joins a cloud silo to its cluster: links over gRPC, and a directory in
/// etcd behind the routes to the edges.
type CloudCluster = Membership<
    Peer,
    Postcard,
    TonicLink,
    Beyond<EtcdDirectory<Bytes, Peer, Postcard>>,
    Listener,
    LeaseWatch,
>;

teatro_silo::silo! {
    /// A silo of the cloud. It hosts every cloud grain and the streams of
    /// every topic, reaches [`DeviceApi`] and [`SensorApi`] grains at their
    /// edges, and is the border edges publish through.
    #[derive(Debug)]
    pub struct Cloud on Tokio in CloudCluster {
        /// The rows of the state in etcd.
        database: pinned DatabaseApi => EtcdRows,
        /// Take the API's requests about an installation.
        gateways: stateless GatewayApi => Gateway,
        /// The installations.
        installations: stored InstallationApi => Installation in TursoStore<Postcard>,
        /// The climates.
        climates: stored ClimateApi => Climate in TursoStore<Postcard>,
        /// The support cases.
        support: stored SupportApi => Support in TursoStore<Postcard>,
        /// The fleet.
        fleet: stored FleetApi => Fleet in TursoStore<Postcard>,
        /// The devices, hosted at their edges.
        devices: remote DeviceApi,
        /// The sensors, hosted at their edges.
        sensors: remote SensorApi,
        /// The streams of telemetry.
        telemetry: topic Telemetry to [ClimateApi with TemperatureRead] in TursoStore<Postcard>,
        /// The streams of dead letters.
        letters: topic DeadLetters to [SupportApi with CommandLost] in TursoStore<Postcard>,
        /// The streams that tell which silos joined and left.
        silos: topic Silos<Peer> to [FleetApi with SiloSeen] in TursoStore<Postcard>,
        /// Tells who publishes, by certificate.
        authenticate: pinned AuthenticateApi<Publishers> => CertificateAuthenticator<Publishers>,
        /// Tells what a publisher may do.
        authorize: pinned AuthorizeApi<Publishers> => RulePolicy<Publishers>,
        /// What is known of the publishers.
        attributes: pinned AttributesApi<Publishers> => AttributeTable<Publishers>,
        /// The border that edges publish through.
        sessions: hosted SessionsApi<TokioChannels, Publishers>
            by Sessions<SiloOf<Cloud>, Publishers>,
        /// Where the grains of other domains are.
        table: pinned RoutesApi<Peer> => RouteTable<Peer>,
        /// The frames that reached no grain.
        undelivered: undelivered,
    }
}

/// The dates of the edges' certificates are read off the wall clock.
impl teatro::Clock for SiloOf<Cloud> {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        wall_clock()
    }
}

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
    /// Its address among its peers.
    pub me: Peer,
    /// The address edges reach it at.
    pub border: Peer,
    /// The frames that reached no grain through this silo, until taken.
    pub undelivered: Option<UnboundedReceiver<Undeliverable<Peer>>>,
    running: Running<SiloOf<Cloud>>,
    /// Publishes the presence of the cluster's silos, while this one leads.
    presence: JoinSet<()>,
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
        let rows = EtcdRows::connect(&deployment.etcd)
            .await
            .map_err(teatro_etcd::Error::Etcd)?;
        let (cluster, publisher) = join(deployment, listener, seed, &settings).await?;
        let (undelivered, reports) = unbounded_channel();
        let stored = StoredConfig::builder().grains(deployment.grains).build();
        let topics = || TopicConfig::builder().streams(stored).build();
        let store = TursoStore::new(Postcard, &TursoConfig::default());
        // Nothing but publishing: an edge calls no grain of the cloud.
        let exports = Exports::new().publish::<Telemetry, _>(Postcard);
        let cloud = Cloud {
            cluster,
            database: Pinned::new(rows),
            gateways: Stateless::default().with(deployment.grains),
            installations: Stored::new(store.clone()).with(stored),
            climates: Stored::new(store.clone()).with(stored),
            support: Stored::new(store.clone()).with(stored),
            fleet: Stored::new(store.clone()).with(stored),
            devices: Remote::default().with(deployment.grains),
            sensors: Remote::default().with(deployment.grains),
            telemetry: Topic::new(store.clone()).with(topics()).subscribers(stored),
            letters: Topic::new(store.clone()).with(topics()).subscribers(stored),
            silos: Topic::new(store).with(topics()).subscribers(stored),
            authenticate: Pinned::new(CertificateAuthenticator::default()),
            authorize: Pinned::new(policy()),
            attributes: Pinned::new(attributes(&edges, key_size)),
            sessions: Sessions::new(router, &Arc::new(exports)),
            table: Pinned::new(RouteTable::new(routes(&edges, key_size))),
            undelivered: Undelivered::new(move |lost: &Undeliverable<Peer>| {
                let _nobody_listens = undelivered.send(lost.clone());
            }),
        };
        let config = StartConfig::builder().silo(deployment.silo).build();
        let running = cloud.start_with(Tokio::new(Handle::current()), config)?;

        let (stop_border, stopped) = oneshot::channel();
        let serving =
            serve::<Publishers, _>(outside, running.handle(), router, connections, async {
                let _stopped = stopped.await;
            });
        let border_served = tokio::spawn(async move {
            let _stopped = serving.await;
        });
        let retry = deployment.cluster.renew_every;
        let mut presence = JoinSet::new();
        presence.spawn(publish_presence(publisher, running.client(), retry));
        let mut started = Self {
            me,
            border,
            undelivered: Some(reports),
            running,
            presence,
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
    pub const fn client(&self) -> Client<SiloOf<Cloud>> {
        self.running.client()
    }

    /// Hand the silo's grains over to its peers and leave the cluster. If
    /// etcd cannot be told, the silo leaves once its lease ends. Tells how
    /// the drain went.
    pub async fn shut_down(mut self) -> Drained {
        self.chores.shutdown().await;
        // Ends the listener to the peers and the lease watch too, also when
        // the drain was cut short.
        let drained = self.running.stop(DrainConfig::default()).await;
        // The border's server answers what the drain waited for.
        let _already_ended = self.stop_border.send(());
        let _ended = self.border_served.await;
        self.presence.shutdown().await;
        drained
    }

    /// Have the devices of `edge` followed and attended.
    fn follow(&mut self, edge: &EdgeSpec) {
        let client = self.client();
        let retry = self.retry;
        for &(device, installation) in &edge.devices {
            let client = client.clone();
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
        let silo = self.running.handle();
        reauthenticate::<Publishers, _>(silo, &self.router, Reauthenticate::Everyone)
            .await
            .map_err(|_unanswered| "not every session heard of it")
    }

    /// Have the silo look for devices where the edges are.
    async fn route(&self) -> Result<(), &'static str> {
        let routes = routes(self.edges.known(), self.key_size);
        let table = GrainId::<RoutesApi<Peer>>::new(());
        let client = self.client();
        client
            .request_local(&table, ReplaceRoutes(routes))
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

/// Join the cluster of `deployment` as the silo behind `listener`, whose links
/// speak as `settings` say. Returns too the silo's turn at publishing the
/// cluster's silos.
async fn join(
    deployment: &Deployment,
    listener: Listener,
    seed: Seed,
    settings: &TonicConfig,
) -> Result<(CloudCluster, teatro_etcd::Publisher<Peer, Postcard>), StartError> {
    let me = listener.me().clone();
    let binding = Tokio::new(Handle::current());
    let mut etcd = EtcdDirectory::<Bytes, _, _>::connect(
        &me,
        &binding,
        Postcard,
        seed,
        &deployment.cluster,
        &deployment.etcd,
    )
    .await?;
    let publisher = etcd.publisher();
    let cluster = Membership {
        upkeep: etcd.lease_watch(),
        // One link for both: it speaks TLS to `https` addresses, the edges',
        // and none to the `http` ones of the cluster.
        links: TonicLink::new(me.clone(), settings),
        directory: Beyond::new(seed, etcd),
        me,
        codec: Postcard,
        seed,
        config: deployment.cluster.clone(),
        host: HostConfig::default(),
        listener,
    };
    Ok((cluster, publisher))
}

/// Publish the presence of the cluster's silos while this one leads.
async fn publish_presence(
    publisher: teatro_etcd::Publisher<Peer, Postcard>,
    client: Client<SiloOf<Cloud>>,
    retry: Duration,
) {
    // Presence is published only once the fleet took note to follow the silos,
    // or nobody would hear of the first silos of a cluster.
    while client.grain::<FleetApi>(()).watch().await.is_err() {
        sleep(retry).await;
    }
    Box::pin(publisher.publish(client)).await;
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
