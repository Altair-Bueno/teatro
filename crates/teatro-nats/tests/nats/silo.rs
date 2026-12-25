use core::future::Future;
use core::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::runtime::Decodes;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::ClaimNumber;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::GrainLinkApi;
use teatro::system::Hosting;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Sharing;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TopicApi;
use teatro::system::Undeliverable;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Patience;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::directory::Publisher;
use teatro_nats::directory::Upkeep;
use teatro_nats::grain_link::GrainLinkConfig;
use teatro_nats::grain_link::NatsGrainLink;
use teatro_nats::grain_link::Subscriptions;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::NatsLink;
use teatro_nats::link::NatsListener;
use teatro_nats::link::Peer;
use teatro_nats::store::NatsStore;
use teatro_nats::store::ScanGrain;
use teatro_nats::store::StoreConfig;
use teatro_nats::store::StoreGrain;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Fencer;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::ReminderHosts;
use teatro_silo::Reminders;
use teatro_silo::RemindersConfig;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
#[cfg(feature = "tracing")]
use tracing::Level;
#[cfg(feature = "tracing")]
use tracing_subscriber::Layer as _;
#[cfg(feature = "tracing")]
use tracing_subscriber::filter::Targets;
#[cfg(feature = "tracing")]
use tracing_subscriber::fmt;
#[cfg(feature = "tracing")]
use tracing_subscriber::fmt::TestWriter;
#[cfg(feature = "tracing")]
use tracing_subscriber::layer::SubscriberExt as _;
#[cfg(feature = "tracing")]
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::counter::Counter;
use crate::counter::CounterApi;
use crate::directory::Registry;
use crate::directory::RegistryApi;
use crate::directory::View;
use crate::frames::body;
use crate::gate::Gate;
use crate::gate::GateApi;
use crate::presence::Watcher;
use crate::server::Server;
use crate::tally::Tally;
use crate::tally::TallyApi;
use crate::tally::TallyMail;

/// How long a silo that died keeps its place in the cluster, at most
/// twice over.
pub(crate) const LEASE: Duration = Duration::from_secs(2);

pub(crate) const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

/// What the silos carry across their links.
pub(crate) enum OverNats {}

impl Cluster for OverNats {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

/// A silo reached over NATS.
pub(crate) struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self, TallyMail>,
    store: Host<StoreApi<Tally>, Self>,
    registry: Host<RegistryApi, Self>,
    clock: Host<ClockApi<Shared>, Self>,
    reminders: ReminderHosts<TallyApi, Self>,
    links: Host<LinkApi<Bytes, Peer>, Self>,
    by_name: Host<GrainLinkApi<Bytes, Peer>, Self>,
    counters: Host<CounterApi, Self>,
    counts: Host<StoreApi<Counter>, Self>,
    directory: Host<DirectoryApi<Bytes, Peer>, Self>,
    feed: Host<TopicApi<Silos<Peer>>, Self>,
    gate: Host<GateApi, Self>,
    lost: Option<UnboundedSender<Undeliverable<Peer>>>,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = Shared;
    type Cluster = OverNats;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    /// Tell the test of a frame the silo reports undelivered.
    fn undelivered(silo: &SiloHandle<Self>, undeliverable: &Undeliverable<Peer>) {
        if let Some(lost) = &silo.lost {
            let _test_gone = lost.send(undeliverable.clone());
        }
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    RegistryApi => registry,
    ClockApi<Shared> => clock,
    SetReminderApi<TallyApi, _> => reminders,
    LinkApi<Bytes, Peer> => links,
    GrainLinkApi<Bytes, Peer> => by_name,
    over by_name: CounterApi => counters,
    StoreApi<Counter> => counts,
    DirectoryApi<Bytes, Peer> => directory,
    TopicApi<Silos<Peer>> => feed,
    GateApi => gate,
});
teatro_silo::tasks!(Node {
    virtual Tally,
    virtual Counter,
    pinned StoreGrain<Tally, Postcard>,
    pinned StoreGrain<Reminders<TallyApi, TallyMail>, Postcard>,
    pinned ScanGrain<Reminders<TallyApi, TallyMail>, Postcard>,
    pinned Registry,
    pinned NatsLink,
    pinned NatsGrainLink,
    pinned View,
    pinned EtcdDirectory<Bytes, Peer, Postcard>,
    pinned NatsDirectory<Peer, Postcard>,
    pinned Watcher,
    pinned Gate,
});

/// How to start a [`Started`] silo.
#[derive(Default)]
pub(crate) struct Plan {
    /// Whether it hosts tallies or only calls them.
    pub(crate) hosts: bool,
    /// Whether it hosts counters, which it otherwise only calls. No silo
    /// remembers where one lives, so that each call goes by name.
    pub(crate) counts: bool,
    /// The silo whose store and directory it shares.
    pub(crate) shared: Option<SiloHandle<Node>>,
    pub(crate) link: LinkConfig,
    pub(crate) lost: Option<UnboundedSender<Undeliverable<Peer>>>,
    pub(crate) shares: Shares,
    /// Takes its turn at publishing the presence of silos to this.
    pub(crate) watcher: Option<Watcher>,
    /// How the silo keeps its place in the cluster, rather than for
    /// [`LEASE`].
    pub(crate) cluster: Option<ClusterConfig>,
    /// How the silo keeps a directory in NATS, rather than as
    /// [`nats_directory`] says and giving up on a request after half a
    /// [`LEASE`].
    pub(crate) directory: Option<(DirectoryConfig, Duration)>,
    /// How the silo hosts its tallies, rather than as [`HostConfig`]
    /// defaults.
    pub(crate) tallies: Option<HostConfig>,
    /// The silo's response timeout, rather than [`RESPONSE_TIMEOUT`].
    pub(crate) response_timeout: Option<Duration>,
    /// Hosts the gate, shut until sent on, with a mailbox of one message.
    pub(crate) gate: Option<oneshot::Receiver<()>>,
    /// Hosts the reminders of tallies, with their tables in a store in NATS.
    pub(crate) reminders: Option<RemindersConfig>,
}

/// What the silos of a cluster share besides NATS links.
#[derive(Default)]
pub(crate) enum Shares {
    /// The memory of [`Plan::shared`].
    #[default]
    Memory,
    /// A store in NATS, and a directory in the etcd at this endpoint.
    Etcd(String),
    /// A store and a directory in NATS, each on this many servers.
    Nats(usize),
}

impl Shares {
    /// How many servers keep the store, if it is in NATS.
    const fn replicas(&self) -> Option<usize> {
        match self {
            Self::Memory => None,
            Self::Etcd(_) => Some(1),
            Self::Nats(replicas) => Some(*replicas),
        }
    }
}

/// A running silo, serving its links.
pub(crate) struct Started {
    pub(crate) silo: SiloHandle<Node>,
    pub(crate) client: Client<Node>,
    pub(crate) me: Peer,
    running: Running<Node>,
    by_name: Option<Subscriptions>,
    hang_up: Option<oneshot::Sender<()>>,
    serving: JoinHandle<()>,
    publishing: Option<JoinHandle<()>>,
}

impl Started {
    /// What fences the silo.
    pub(crate) fn fencer(&self) -> Fencer<Node> {
        self.running.fencer()
    }

    /// Drain, which leaves the cluster, but keep running.
    pub(crate) async fn leave(&self) {
        assert!(self.running.drain(DrainConfig::default()).await.is_clean());
    }

    /// Stop publishing presence, for good.
    pub(crate) fn hush(&self) {
        self.publishing.as_ref().unwrap().abort();
    }

    /// Stop answering peers, as a silo that went away.
    pub(crate) async fn vanish(mut self) {
        assert!(self.running.drain(DrainConfig::default()).await.is_clean());
        self.by_name.take().unwrap().end().await;
        self.hang_up();
        self.served().await;
    }

    /// Stop listening to peers, without draining.
    pub(crate) fn hang_up(&mut self) {
        self.hang_up.take().unwrap().send(()).unwrap();
    }

    /// Wait until the silo served its last frame.
    pub(crate) async fn served(&mut self) {
        (&mut self.serving).await.unwrap();
    }
}

/// What a silo runs besides its directory, when that is kept in NATS.
type Chores = (Upkeep, Publisher<Peer, Postcard>);

/// The silo's view of the directory its cluster shares, and its chores.
async fn directory(
    boot: &mut Boot<Node>,
    me: &Peer,
    nats: &async_nats::Client,
    shares: Shares,
    cluster: &ClusterConfig,
    settings: Option<(DirectoryConfig, Duration)>,
) -> (Host<DirectoryApi<Bytes, Peer>, Node>, Option<Chores>) {
    let host = HostConfig::default();
    match shares {
        Shares::Memory => (shared::pin_all(boot, host, View { me: me.clone() }), None),
        Shares::Etcd(endpoint) => {
            let settings = EtcdConfig::builder()
                .endpoints(vec![endpoint])
                .ttl_margin(LEASE)
                .build();
            let directory = EtcdDirectory::connect(
                me,
                &Tokio::current().unwrap(),
                Postcard,
                teatro_tokio::seed().unwrap(),
                cluster,
                &settings,
            )
            .await
            .unwrap();
            (shared::pin_all(boot, host, directory), None)
        }
        Shares::Nats(replicas) => {
            let (settings, timeout) =
                settings.unwrap_or_else(|| (nats_directory(replicas), LEASE / 2));
            let directory = Box::pin(open_directory(
                nats,
                me.clone(),
                cluster,
                &settings,
                timeout,
            ))
            .await;
            let chores = (directory.upkeep(), directory.publisher());
            (shared::pin_all(boot, host, directory), Some(chores))
        }
    }
}

/// Open the directory in NATS, again while a cluster has no leader yet. It
/// gives up on a request after `timeout`.
async fn open_directory(
    nats: &async_nats::Client,
    me: Peer,
    cluster: &ClusterConfig,
    settings: &DirectoryConfig,
    timeout: Duration,
) -> NatsDirectory<Peer, Postcard> {
    let mut jetstream = async_nats::jetstream::new(nats.clone());
    jetstream.set_timeout(timeout);
    for _ in 0..100 {
        let opened = NatsDirectory::open(
            jetstream.clone(),
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            cluster,
            settings,
        )
        .await;
        match opened {
            Ok(directory) => return directory,
            Err(error) => eprintln!("{me:?} tries again: {error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{me:?} never opened the directory");
}

/// Settings of a directory in NATS that notices dead silos soon, and tells
/// of them soon after NATS was out of reach.
pub(crate) fn nats_directory(replicas: usize) -> DirectoryConfig {
    DirectoryConfig::builder()
        .replicas(replicas)
        .ttl_margin(LEASE)
        .coalesce(LEASE / 20)
        .start_allowance(LEASE)
        .marker_ttl(Duration::from_secs(1))
        .sweep_every(Duration::from_secs(1))
        .recheck_every(LEASE * 2)
        .retry_max(LEASE)
        .build()
}

async fn open_store(nats: &async_nats::Client, replicas: usize) -> NatsStore<Postcard> {
    NatsStore::open(
        &async_nats::jetstream::new(nats.clone()),
        &Tokio::current().unwrap(),
        Postcard,
        &StoreConfig::builder().replicas(replicas).build(),
    )
    .await
    .unwrap()
}

/// The hosts of the tallies' store and reminders: the store kept in NATS or in
/// the memory of `shared`, and the reminders in NATS.
async fn tables(
    boot: &mut Boot<Node>,
    nats: &async_nats::Client,
    among: &Shares,
    shared: Option<&SiloHandle<Node>>,
    reminders: Option<&RemindersConfig>,
) -> (Host<StoreApi<Tally>, Node>, ReminderHosts<TallyApi, Node>) {
    let replicas = among.replicas();
    let kept = if replicas.is_some() || reminders.is_some() {
        Some(open_store(nats, replicas.unwrap_or(1)).await)
    } else {
        None
    };
    let store = match (replicas, &kept) {
        (Some(_), Some(kept)) => {
            shared::pin_all(boot, HostConfig::default(), kept.grain::<Tally>())
        }
        _ => shared
            .and_then(|other| other.store.share())
            .unwrap_or_else(|| {
                shared::pin_all(boot, HostConfig::default(), MemoryStore::<Tally>::default())
            }),
    };
    let reminders = reminders
        .zip(kept)
        .map_or_else(ReminderHosts::nothing, |(reminders, kept)| {
            shared::host_reminders(boot, *reminders, &kept)
        });
    (store, reminders)
}

/// Wait until the registry learnt of what the silo `me` hosts.
async fn await_adverts(client: &Client<Node>, me: &Peer, [tallies, gate, counters]: [bool; 3]) {
    if tallies {
        let known = advertised::<TallyApi>(client, me).await;
        assert!(known, "{me:?} advertised no tallies");
    }
    if gate {
        let known = advertised::<GateApi>(client, me).await;
        assert!(known, "{me:?} advertised no gate");
    }
    if counters {
        let known = advertised::<CounterApi>(client, me).await;
        assert!(known, "{me:?} advertised no counters");
    }
}

/// The host of the gate, and whether it is here, shut: when `shut` is given.
fn gate(boot: &mut Boot<Node>, shut: Option<oneshot::Receiver<()>>) -> (Host<GateApi, Node>, bool) {
    let Some(shut) = shut else {
        let remote = shared::host_remote::<GateApi, _>(boot, HostConfig::default());
        return (remote, false);
    };
    let one = HostConfig::builder().mailbox(Capacity::ONE).build();
    (shared::pin_all(boot, one, Gate { shut: Some(shut) }), true)
}

/// The hosts of the counters, on this silo if `here`, and of their store, which
/// is the one of `shared` if there is such a silo.
fn counters(
    boot: &mut Boot<Node>,
    shared: Option<&SiloHandle<Node>>,
    here: bool,
) -> (Host<CounterApi, Node>, Host<StoreApi<Counter>, Node>) {
    let forgets = HostConfig::builder()
        .location_ttl(Some(Duration::ZERO))
        .build();
    let counters = if here {
        shared::host_virtual::<Counter, _>(boot, forgets)
    } else {
        shared::host_remote::<CounterApi, _>(boot, forgets)
    };
    let store = shared
        .and_then(|other| other.counts.share())
        .unwrap_or_else(|| {
            shared::pin_all(
                boot,
                HostConfig::default(),
                MemoryStore::<Counter>::default(),
            )
        });
    (counters, store)
}

/// Less than a silo's session in NATS outlives its last renewal, whenever
/// that was: what a silo that ended its session at once must beat.
pub(crate) fn session() -> Duration {
    let (cluster, directory) = (cluster(), nats_directory(1));
    cluster.lease + directory.ttl_margin
}

pub(crate) fn cluster() -> ClusterConfig {
    ClusterConfig::builder()
        .lease(LEASE)
        .renew_every(LEASE / 4)
        .build()
}

/// Run the chores of `silo`, publishing presence only if it `announces`.
fn work(
    silo: &SiloHandle<Node>,
    (upkeep, publisher): Chores,
    announces: bool,
) -> Option<JoinHandle<()>> {
    tokio::spawn(upkeep.run(silo.clone()));
    announces.then(|| tokio::spawn(publisher.publish(Client::new(silo))))
}

pub(crate) async fn start(server: &Server, plan: Plan) -> Started {
    Box::pin(start_on(server.connect().await, plan)).await
}

/// Write teatro's warnings and errors to stderr, which the test harness keeps
/// to show if the test fails. A subscriber already installed stays.
#[cfg(feature = "tracing")]
pub(crate) fn warn_on_stderr() {
    let teatro = Targets::new().with_target("teatro::", Level::WARN);
    let stderr = fmt::layer()
        .with_writer(TestWriter::with_stderr)
        .with_filter(teatro);
    let _already_installed = tracing_subscriber::registry().with(stderr).try_init();
}

/// Resolves once told to hang up, and never if whoever would tell is gone.
async fn hung_up(gone: oneshot::Receiver<()>) {
    if gone.await.is_err() {
        core::future::pending::<()>().await;
    }
}

/// [`start`], reaching NATS through `nats`.
pub(crate) async fn start_on(nats: async_nats::Client, plan: Plan) -> Started {
    #[cfg(feature = "tracing")]
    warn_on_stderr();
    let Plan {
        hosts,
        counts,
        shared,
        link,
        lost,
        shares,
        watcher,
        cluster: joins,
        directory: settings,
        tallies: tally_host,
        response_timeout,
        gate: shut,
        reminders,
    } = plan;
    let listener = NatsListener::bind(nats.clone(), &link, teatro_tokio::seed().unwrap())
        .await
        .unwrap();
    let me = listener.me().clone();
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let shared = shared.as_ref();
    let (store, reminders) = tables(&mut boot, &nats, &shares, shared, reminders.as_ref()).await;
    let registry = shared
        .and_then(|other| other.registry.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), Registry::default()));
    let links = shared::pin_all(
        &mut boot,
        config(),
        NatsLink::new(nats.clone(), me.clone(), &link),
    );
    let link_host = links.share().unwrap();
    let (by_name, subscriptions) =
        NatsGrainLink::open(nats.clone(), &me, &GrainLinkConfig::default());
    let by_name = shared::pin_all(&mut boot, config(), by_name);
    let in_memory = matches!(shares, Shares::Memory);
    let cluster = joins.unwrap_or_else(cluster);
    let (directory, chores) = directory(&mut boot, &me, &nats, shares, &cluster, settings).await;
    let directory_host = directory.share().unwrap();
    let publishes = watcher.is_some();
    let feed = shared::pin_all(&mut boot, config(), watcher.unwrap_or_default());
    let (gate, gated) = gate(&mut boot, shut);
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, tally_host.unwrap_or_default())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, tally_host.unwrap_or_default())
    };
    let (counters, stored_counts) = counters(&mut boot, shared, counts);
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: cluster,
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining);
    let silo = Node {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder()
            .response_timeout(response_timeout.unwrap_or(RESPONSE_TIMEOUT))
            .frame_limit(4 << 20)
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        registry,
        clock: shared::clock(&mut boot, ClockConfig::default()),
        reminders,
        links: link_host,
        by_name,
        counters,
        counts: stored_counts,
        directory: directory_host,
        feed,
        gate,
        lost,
        network: Some(network),
    };
    let running = boot.start(silo).unwrap();
    let publishing = chores.and_then(|chores| work(&running.handle(), chores, publishes));
    let (hang_up, gone) = oneshot::channel();
    let serving = tokio::spawn(listener.serve(running.handle(), hung_up(gone)));
    let client = running.client();
    let hosted = [hosts, gated, counts].map(|here| in_memory && here);
    await_adverts(&client, &me, hosted).await;
    Started {
        silo: running.handle(),
        client,
        me,
        running,
        by_name: Some(subscriptions),
        hang_up: Some(hang_up),
        serving,
        publishing,
    }
}

pub(crate) async fn ask<M>(client: &Client<Node>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|undelivered| {
            let error = undelivered.error();
            eprintln!("the request was not taken: {error:?}");
            error
        })?;
    awaiting.reply().await
}

pub(crate) async fn eventually<F: Future<Output = bool>>(check: impl FnMut() -> F) -> bool {
    Patience::builder()
        .within(Duration::from_secs(10))
        .every(Duration::from_millis(20))
        .build()
        .eventually(check)
        .await
}

pub(crate) fn encoded(key: u32) -> Bytes {
    body(&key)
}

/// Whether the registry learnt in time of a silo hosting `I`.
async fn advertised<I: GrainInterface<Key = u32>>(client: &Client<Node>, me: &Peer) -> bool {
    eventually(|| async {
        let locate = Locate::new(Fingerprint::interface::<I>(), 1, encoded(0));
        let asked = client
            .request(&GrainId::<RegistryApi>::new(me.clone()), locate)
            .await;
        match asked {
            Ok(awaiting) => matches!(
                awaiting.reply().await,
                Ok(Located::At(_) | Located::Among(_))
            ),
            Err(_) => false,
        }
    })
    .await
}

/// Make the registry forget that `silo` advertises or holds tally `key`, as
/// when its lease ends.
pub(crate) async fn forget(client: &Client<Node>, silo: Peer, key: u32) {
    let interface = Fingerprint::interface::<TallyApi>();
    let registry = GrainId::<RegistryApi>::new(silo);
    let release = Release {
        interface,
        key: encoded(key),
        number: ClaimNumber(u64::MAX),
    };
    let released = client.request(&registry, release).await.unwrap();
    released.reply().await.unwrap();
    let withdraw = Advertise {
        interface,
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Withdrawn,
        sharing: Sharing::One,
    };
    let withdrawn = client.request(&registry, withdraw).await.unwrap();
    withdrawn.reply().await.unwrap();
}
