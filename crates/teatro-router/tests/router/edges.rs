//! An edge that is a domain of its own, on one thread, and its cloud: neither
//! is a member of the other's cluster. Each reaches the other over mutual TLS,
//! at the addresses its own configuration routes grains to.

use alloc::sync::Arc;
use core::future::Future;
use core::future::ready;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use duplicate::duplicate;
use jsonwebtoken::Algorithm;
use jsonwebtoken::DecodingKey;
use jsonwebtoken::EncodingKey;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use teatro::Accepts;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallError;
use teatro::CallInto;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::runtime::Fingerprint;
use teatro::system::ATTEMPT;
use teatro::system::Delivery;
use teatro::system::Enlist;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::Undeliverable;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::FrontName;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Scheme;
use teatro_router::authenticate::Subject;
use teatro_router::authenticate::Vouched;
use teatro_router::authorize::AttributeTable;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::Context;
use teatro_router::authorize::Decide;
use teatro_router::authorize::Decision;
use teatro_router::authorize::Grant;
use teatro_router::authorize::KeyRule;
use teatro_router::authorize::PermitExported;
use teatro_router::authorize::ReplaceAttributes;
use teatro_router::authorize::Rule;
use teatro_router::authorize::RulePolicy;
use teatro_router::authorize::RulePolicyConfig;
use teatro_router::beyond::Alone;
use teatro_router::beyond::Beyond;
use teatro_router::beyond::ReplaceRoutes;
use teatro_router::beyond::RouteTable;
use teatro_router::beyond::Routes;
use teatro_router::beyond::RoutesApi;
use teatro_router::border::Exports;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::border::pin_sessions;
use teatro_router::front::Answer;
use teatro_router::front::OutsideFrame;
use teatro_router::front::Refusal;
use teatro_router::local::Arrived;
use teatro_router::local::LocalBorderApi;
use teatro_router::local::LocalBorderConfig;
use teatro_router::local::LocalExports;
use teatro_router::part;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_fixtures::peers::EIGHT;
use teatro_router_fixtures::peers::SEVEN;
use teatro_router_fixtures::peers::STRANGER;
use teatro_router_fixtures::peers::certificate;
use teatro_router_fixtures::peers::verified;
use teatro_router_jsonwebtoken::TokenAuthenticator;
use teatro_router_jsonwebtoken::TokenAuthenticatorConfig;
use teatro_router_jsonwebtoken::TokenKey;
use teatro_router_tonic::serve;
use teatro_router_tonic::serve_local;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Subscribers;
use teatro_silo::TopicConfig;
use teatro_silo::TopicHosts;
use teatro_silo::local;
use teatro_silo::part::Part;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::MemoryStores;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::OutsideConfig;
use teatro_tonic::Peer;
use teatro_tonic::ServeError;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::far::Authority;
use crate::far::DEADLINE;
use crate::far::Grpc;
use crate::far::authority;
use crate::far::certified;
use crate::far::settings;
use crate::plugs::subject;
use crate::silo::EPOCH;
use crate::silo::Plant;
use crate::silo::continuation;
use crate::silo::encoded;
use crate::silo::recv;
use crate::silo::replied;

/// The cloud, as its certificate names it.
const CLOUD: &str = "spiffe://plant.test/cloud";

/// How soon a silo asks again where a grain is.
const AGAIN: Duration = Duration::from_millis(20);

const SECRET: &[u8] = b"a key only the issuer and the edge know";
const ISSUER: &str = "https://issuer.test";
const AUDIENCE: &str = "teatro-border";

/// The plug for tokens, with no leeway.
fn authenticator() -> TokenAuthenticator<Plant> {
    TokenAuthenticator::new(
        TokenAuthenticatorConfig::builder()
            .keys(vec![TokenKey {
                id: None,
                algorithm: Algorithm::HS256,
                key: DecodingKey::from_secret(SECRET).unwrap(),
            }])
            .issuers(vec![ISSUER.to_owned()])
            .audiences(vec![AUDIENCE.to_owned()])
            .leeway(Duration::ZERO)
            .build(),
    )
}

/// A token of `alice`, good until `exp` seconds after the edge started.
fn token(exp: u64) -> String {
    let claims = json!({
        "sub": "alice",
        "iss": ISSUER,
        "aud": AUDIENCE,
        "exp": EPOCH.as_secs() + exp,
    });
    let header = jsonwebtoken::Header::new(Algorithm::HS256);
    jsonwebtoken::encode(&header, &claims, &EncodingKey::from_secret(SECRET).unwrap()).unwrap()
}

/// Devices, on edges.
#[teatro::interface(
    name = "test.device",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
trait DeviceApi {
    /// Set the target and answer who took it.
    fn set(target: u32) -> u32;
    /// Answer once the test opens the gate, with what it put through.
    fn hold() -> u32;
    /// Never exported.
    fn wipe();
    /// Set the target one way, unless that is too late.
    #[message(ttl = Duration::from_secs(1))]
    fn nudge(target: u32);
}

/// Depots, in the cloud.
#[teatro::interface(
    name = "test.depot",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
trait DepotApi {
    /// Take `n` parts, and answer how many the depot of this key gave.
    fn draw(n: u32) -> u32;
    /// Set the target of the device of this key, and hear the outcome.
    fn steer(target: u32);
    /// Wipe the device of this key, and hear the outcome.
    fn scrub();
    #[accepts]
    #[outcome(Set)]
    fn steered(_: Steered);
    #[accepts]
    #[outcome(Wipe)]
    fn scrubbed(_: Scrubbed);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "test.depot.steered", reply = ())]
struct Steered(Result<u32, CallError>);

impl Outcome<Set> for Steered {
    type Context = ();
}

impl From<((), Result<u32, CallError>)> for Steered {
    fn from(((), outcome): ((), Result<u32, CallError>)) -> Self {
        Self(outcome)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "test.depot.scrubbed", reply = ())]
struct Scrubbed(Result<(), CallError>);

impl Outcome<Wipe> for Scrubbed {
    type Context = ();
}

impl From<((), Result<(), CallError>)> for Scrubbed {
    fn from(((), outcome): ((), Result<(), CallError>)) -> Self {
        Self(outcome)
    }
}

/// What the devices report, one stream each.
#[derive(Debug, Clone, Copy)]
enum Reports {}

impl Topic for Reports {
    const NAMESPACE: &'static str = "test.reports";
    type Key = u32;
    type Item = u32;
}

/// Who listens to the reports, in the cloud.
#[teatro::interface(
    name = "test.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
trait ListenerApi {
    /// Subscribe to the reports of the device of this key.
    fn listen();
    #[callback]
    fn heard(item: u32);
}

impl From<((), u32)> for Heard {
    fn from(((), item): ((), u32)) -> Self {
        Self { item }
    }
}

impl Delivery<Reports> for Heard {
    type Context = ();
}

/// What the grains tell the test.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Told {
    Set(u32, u32),
    Holding(u32),
    Wiped(u32),
    Drew(u32, u32),
    Steered(u32, Result<u32, CallError>),
    Scrubbed(u32, Result<(), CallError>),
    Heard(u32, u32),
}

type Telling = mpsc::UnboundedSender<Told>;

/// What `told` has already.
fn already(told: &mut mpsc::UnboundedReceiver<Told>) -> Vec<Told> {
    let mut all = Vec::new();
    while let Ok(one) = told.try_recv() {
        all.push(one);
    }
    all
}

/// The next of what comes on `told`.
async fn next<T>(told: &mut mpsc::UnboundedReceiver<T>) -> T {
    let next = tokio::time::timeout(DEADLINE * 2, told.recv()).await;
    next.unwrap().unwrap()
}

/// Every device of an edge, which answers with the name the test gave it.
#[derive(Dispatch)]
struct Devices {
    name: u32,
    telling: Telling,
    gate: mpsc::UnboundedReceiver<u32>,
}

impl Grain for Devices {
    type Interface = DeviceApi;
    type Error = NoReply;
}

impl Pinned for Devices {}

impl<C: Activation<Interface = DeviceApi>> Handle<Set, C> for Devices {
    fn handle(
        &mut self,
        Set { target }: Set,
        cx: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        let _test_gone = self.telling.send(Told::Set(*cx.id().key(), target));
        ready(Ok(self.name))
    }
}

impl<C: Activation<Interface = DeviceApi>> Handle<Hold, C> for Devices {
    async fn handle(&mut self, _: Hold, cx: &mut C) -> Result<u32, NoReply> {
        let _test_gone = self.telling.send(Told::Holding(*cx.id().key()));
        self.gate.recv().await.ok_or(NoReply)
    }
}

impl<C: Activation<Interface = DeviceApi>> Handle<Nudge, C> for Devices {
    fn handle(
        &mut self,
        Nudge { target }: Nudge,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let _test_gone = self.telling.send(Told::Set(*cx.id().key(), target));
        ready(Ok(()))
    }
}

impl<C: Activation<Interface = DeviceApi>> Handle<Wipe, C> for Devices {
    fn handle(&mut self, _: Wipe, cx: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        let _test_gone = self.telling.send(Told::Wiped(*cx.id().key()));
        ready(Ok(()))
    }
}

/// An edge: a silo on one thread, and a domain of its own.
struct Edge {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    devices: Host<DeviceApi, Self>,
    twins: Host<StoreApi<Twin>, Self>,
    depots: Host<DepotApi, Self>,
    publisher: Host<TopicApi<Reports>, Self>,
    streams: Host<StreamApi<Reports>, Self>,
    border: Host<LocalBorderApi<TokioChannels, Plant>, Self>,
    authenticate: Host<AuthenticateApi<Plant>, Self>,
    authorize: Host<AuthorizeApi<Plant>, Self>,
    attributes: Host<AttributesApi<Plant>, Self>,
    started: Instant,
    table: Host<RoutesApi<Peer>, Self>,
    lost: mpsc::UnboundedSender<Undeliverable<Peer>>,
    network: Network<Self>,
}

impl Silo for Edge {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Grpc;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }

    fn undelivered(silo: &SiloHandle<Self>, lost_frame: &Undeliverable<Peer>) {
        let _test_gone = silo.lost.send(lost_frame.clone());
    }
}

teatro_silo::routes!(Edge {
    SpawnApi<LocalTask> => spawner,
    DeviceApi => devices,
    StoreApi<Twin> => twins,
    DepotApi => depots,
    TopicApi<Reports> => publisher,
    StreamApi<Reports> => streams,
    LocalBorderApi<TokioChannels, Plant> => border,
    AuthenticateApi<Plant> => authenticate,
    AuthorizeApi<Plant> => authorize,
    AttributesApi<Plant> => attributes,
    RoutesApi<Peer> => table,
});

/// The test certificates are dated from [`EPOCH`].
impl Clock for Edge {
    type Instant = Duration;

    fn now(&self) -> Duration {
        EPOCH + self.started.elapsed()
    }
}

/// The plugs of an edge's border.
type Plugs = (
    Host<AuthenticateApi<Plant>, Edge>,
    Host<AuthorizeApi<Plant>, Edge>,
);

fn by_certificate(boot: &mut Boot<Edge>) -> Host<AuthenticateApi<Plant>, Edge> {
    let plug = CertificateAuthenticator::default();
    local::pin_all(boot, HostConfig::default(), plug)
}

fn permitting_the_cloud(boot: &mut Boot<Edge>) -> Host<AuthorizeApi<Plant>, Edge> {
    local::pin_all(boot, HostConfig::default(), PermitExported::to([CLOUD]))
}

/// Lets the cloud in, by its certificate, and nobody else.
fn cloud_only(boot: &mut Boot<Edge>) -> Plugs {
    (by_certificate(boot), permitting_the_cloud(boot))
}

/// An authentication plug whose answers the test gives, if it ever does. One
/// whose sender the test drops fails.
#[derive(Dispatch)]
struct AskedWho(mpsc::UnboundedSender<oneshot::Sender<Result<Subject, Refused>>>);

impl Grain for AskedWho {
    type Interface = AuthenticateApi<Plant>;
    type Error = NoReply;
}

impl Pinned for AskedWho {}

impl<C> Query<Authenticate, C> for AskedWho {
    async fn query(&self, _: Authenticate, _: &mut C) -> Result<Result<Subject, Refused>, NoReply> {
        let (answer, answered) = oneshot::channel();
        let _test_gone = self.0.send(answer);
        answered.await.map_err(|_| NoReply)
    }
}

/// An authorisation plug, as [`AskedWho`], which also hands over what it was
/// asked.
#[derive(Dispatch)]
struct AskedWhat(mpsc::UnboundedSender<(Decide, oneshot::Sender<Decision>)>);

impl Grain for AskedWhat {
    type Interface = AuthorizeApi<Plant>;
    type Error = NoReply;
}

impl Pinned for AskedWhat {}

impl<C> Query<Decide, C> for AskedWhat {
    async fn query(&self, msg: Decide, _: &mut C) -> Result<Decision, NoReply> {
        let (answer, answered) = oneshot::channel();
        let _test_gone = self.0.send((msg, answer));
        answered.await.map_err(|_| NoReply)
    }
}

/// A silo's socket, bound before its peers have to name it.
struct Socket {
    listener: Listener,
    settings: TonicConfig,
}

impl Socket {
    fn bind(trusted: &Authority, identity: &str) -> Self {
        let settings = settings(trusted, Some(certified(trusted, identity)));
        let listener = Listener::bind(&settings, teatro_tokio::seed().unwrap()).unwrap();
        Self { listener, settings }
    }

    /// Where a peer's operator writes that this silo is.
    fn address(&self) -> Peer {
        Peer {
            endpoint: self.listener.me().endpoint.clone(),
            incarnation: 0,
        }
    }
}

/// A silo's server, until the test stops it.
struct Served {
    stop: oneshot::Sender<()>,
    ended: JoinHandle<Result<(), ServeError>>,
}

impl Served {
    async fn stop(self) {
        self.stop.send(()).unwrap();
        let ended = tokio::time::timeout(DEADLINE, self.ended).await;
        assert!(ended.unwrap().unwrap().is_ok());
    }
}

fn cluster() -> ClusterConfig {
    ClusterConfig::builder().fenced_retry(AGAIN).build()
}

fn beyond() -> Beyond<Alone<Bytes, Peer>> {
    Beyond::new(teatro_tokio::seed().unwrap(), Alone::new())
}

fn reporting(timeout: Duration) -> SiloConfig {
    SiloConfig::builder().response_timeout(timeout).build()
}

/// A started edge.
struct StartedEdge {
    silo: SiloHandle<Edge>,
    running: Running<Edge>,
    served: Served,
    told: mpsc::UnboundedReceiver<Told>,
    gate: mpsc::UnboundedSender<u32>,
    losses: mpsc::UnboundedReceiver<Undeliverable<Peer>>,
}

/// How an edge has its devices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wired {
    /// Pinned to it.
    Here,
    /// Activated where they are needed, but for a route that says the cloud
    /// has every one of them.
    InTheCloud,
    /// Activated where they are needed, which is here.
    Virtual,
}

impl StartedEdge {
    /// [`start_with`](Self::start_with), with its devices pinned to it.
    fn start(
        binding: &TokioLocal,
        socket: Socket,
        name: u32,
        open_frames: Capacity,
        cloud: &Peer,
    ) -> Self {
        Self::start_with(binding, socket, name, open_frames, (cloud, Wired::Here))
    }

    /// Start the edge listening at `socket`, whose devices answer `name`, and
    /// which finds depots and streams at `cloud`.
    fn start_with(
        binding: &TokioLocal,
        socket: Socket,
        name: u32,
        open_frames: Capacity,
        (cloud, wired): (&Peer, Wired),
    ) -> Self {
        let border = LocalBorderConfig::builder()
            .open_frames(open_frames)
            .build();
        let hosted = (cloud, wired);
        Self::start_guarded(binding, (socket, name), border, hosted, cloud_only)
    }

    /// [`start_with`](Self::start_with), whose border has `border` for its
    /// settings and asks `plugs`.
    fn start_guarded(
        binding: &TokioLocal,
        (Socket { listener, settings }, name): (Socket, u32),
        border: LocalBorderConfig,
        (cloud, wired): (&Peer, Wired),
        plugs: impl FnOnce(&mut Boot<Edge>) -> Plugs,
    ) -> Self {
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let me = listener.me().clone();
        let (telling, told) = mpsc::unbounded_channel();
        let (gate, gated) = mpsc::unbounded_channel();
        let (lost, losses) = mpsc::unbounded_channel();
        let routes = Routes::new()
            .every::<DepotApi>(cloud.clone(), [])
            .every::<StreamApi<Reports>>(cloud.clone(), []);
        let routes = match wired {
            Wired::Here | Wired::Virtual => routes,
            Wired::InTheCloud => routes.every::<DeviceApi>(cloud.clone(), []),
        };
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            seed: teatro_tokio::seed().unwrap(),
            config: cluster(),
            links: local::pin_all(&mut boot, config(), TonicLink::new(me, &settings)),
            directory: local::pin_all(&mut boot, config(), beyond()),
        };
        let exports = LocalExports::new()
            .call::<DeviceApi, Set, _>(Postcard)
            .call::<DeviceApi, Hold, _>(Postcard)
            .send::<DeviceApi, Set, _>(Postcard)
            .send::<DeviceApi, Nudge, _>(Postcard);
        let (authenticate, authorize) = plugs(&mut boot);
        let devices = Devices {
            name,
            telling,
            gate: gated,
        };
        let silo = Edge {
            binding: binding.clone(),
            config: reporting(DEADLINE),
            spawner: local::spawner(&mut boot, config()),
            devices: match wired {
                Wired::Here => local::pin_all(&mut boot, config(), devices),
                Wired::InTheCloud | Wired::Virtual => {
                    local::host_virtual::<Twin, _>(&mut boot, config())
                }
            },
            twins: local::pin_all(&mut boot, config(), MemoryStore::<Twin>::default()),
            depots: local::host_remote(&mut boot, config()),
            publisher: local::pin_all(&mut boot, config(), Publisher::<Reports>::default()),
            streams: local::host_remote(&mut boot, config()),
            border: Part::<Edge, teatro_silo::binding::Local>::open(
                part::Border::new(exports).with(border).hosted(config()),
                &mut boot,
            ),
            authenticate,
            authorize,
            attributes: local::pin_all(&mut boot, config(), AttributeTable::new()),
            started: Instant::now(),
            table: local::pin_all(&mut boot, config(), RouteTable::new(routes)),
            lost,
            network: local::network(&mut boot, joining),
        };
        let running = boot.start(silo).unwrap();
        let silo = running.handle();
        let (stop, stopped) = oneshot::channel();
        let ended = binding.spawn_local(serve_local(
            listener,
            silo.clone(),
            OutsideConfig::default(),
            async {
                let _stopped = stopped.await;
            },
        ));
        Self {
            silo,
            running,
            served: Served { stop, ended },
            told,
            gate,
            losses,
        }
    }

    /// Hand `frame` to the border, as a peer with `credentials`, and hear
    /// what became of it.
    async fn submit(&self, credentials: Credentials, frame: OutsideFrame) -> Option<Answer> {
        recv(arrive(&self.silo, credentials, frame).await).await
    }

    /// Have the border's authenticator know its peers by `table`.
    async fn knowing(&self, table: AttributeTable<Plant>) {
        let to = GrainId::<AttributesApi<Plant>>::new(());
        let client = Client::new(&self.silo);
        let replaced = client.request_local(&to, ReplaceAttributes { table });
        assert_eq!(replaced.await.ok().unwrap().reply().await, Ok(()));
    }

    /// Call a grain of `J` with `msg`, as a grain of the edge would.
    async fn call<J, M>(&self, key: u32, msg: M) -> Result<M::Reply, CallError>
    where
        J: Accepts<M> + Decodes<M> + GrainInterface<Key = u32, Placement = Anywhere>,
        M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize,
        M: teatro::runtime::Crosses<J>,
        Edge: teatro_silo::Route<J>,
    {
        let client = Client::new(&self.silo);
        let called = client.request_local(&GrainId::<J>::new(key), msg);
        match called.await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_undelivered) => Err(CallError::Refused(teatro::messaging::Refusal::Other)),
        }
    }
}

/// Hand `frame` to the border of `silo`, and hand back where its answer
/// comes.
async fn arrive(
    silo: &SiloHandle<Edge>,
    credentials: Credentials,
    frame: OutsideFrame,
) -> <TokioChannels as teatro_silo::Channels>::Receiver<Answer> {
    let (answer, answered) = TokioChannels::channel(Capacity::ONE);
    let arrived = Arrived::<TokioChannels> {
        credentials,
        frame,
        answer,
    };
    let border = GrainId::<LocalBorderApi<TokioChannels, Plant>>::new(());
    let posted = Client::new(silo).post_local(&border, arrived).await;
    assert!(posted.is_ok());
    answered
}

/// Every depot of the cloud.
#[derive(Debug, Dispatch)]
struct Depots;

impl Grain for Depots {
    type Interface = DepotApi;
    type Error = NoReply;
}

impl Pinned for Depots {}

type DepotCx = Cx<Cloud, DepotApi>;

impl Handle<Draw, DepotCx> for Depots {
    fn handle(
        &mut self,
        Draw { n }: Draw,
        cx: &mut DepotCx,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        cx.silo().tell(Told::Drew(*cx.id().key(), n));
        ready(Ok(n))
    }
}

impl Handle<Steer, DepotCx> for Depots {
    async fn handle(&mut self, Steer { target }: Steer, cx: &mut DepotCx) -> Result<(), NoReply> {
        let me = cx.id().clone();
        let device = GrainId::<DeviceApi>::new(*me.key());
        CallInto::<DeviceApi, Set, DepotApi, Steered>::call_into(
            cx,
            &device,
            Set { target },
            &me,
            (),
        )
        .await
        .map_err(|_undelivered| NoReply)
    }
}

impl Handle<Scrub, DepotCx> for Depots {
    async fn handle(&mut self, _: Scrub, cx: &mut DepotCx) -> Result<(), NoReply> {
        let me = cx.id().clone();
        let device = GrainId::<DeviceApi>::new(*me.key());
        CallInto::<DeviceApi, Wipe, DepotApi, Scrubbed>::call_into(cx, &device, Wipe, &me, ())
            .await
            .map_err(|_undelivered| NoReply)
    }
}

impl Handle<Steered, DepotCx> for Depots {
    fn handle(
        &mut self,
        Steered(outcome): Steered,
        cx: &mut DepotCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().tell(Told::Steered(*cx.id().key(), outcome));
        ready(Ok(()))
    }
}

impl Handle<Scrubbed, DepotCx> for Depots {
    fn handle(
        &mut self,
        Scrubbed(outcome): Scrubbed,
        cx: &mut DepotCx,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().tell(Told::Scrubbed(*cx.id().key(), outcome));
        ready(Ok(()))
    }
}

/// A device that its domain activates only where no route names it. It answers
/// zero.
#[derive(Debug, Default, Clone, Dispatch)]
struct Twin;

impl Grain for Twin {
    type Interface = DeviceApi;
    type Error = NoReply;
}

impl Virtual for Twin {}

duplicate! {
[
    message reply answer;
    [Set] [u32] [0];
    [Hold] [u32] [0];
    [Wipe] [()] [()];
    [Nudge] [()] [()];
]
impl<C> Handle<message, C> for Twin {
    fn handle(
        &mut self,
        _: message,
        _: &mut C,
    ) -> impl Future<Output = Result<reply, NoReply>> {
        ready(Ok(answer))
    }
}
}

#[derive(Debug, Default, Clone, Dispatch)]
struct Listening;

impl Grain for Listening {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl Virtual for Listening {}

impl Handle<Listen, Cx<Cloud, ListenerApi>> for Listening {
    async fn handle(&mut self, _: Listen, cx: &mut Cx<Cloud, ListenerApi>) -> Result<(), NoReply> {
        let me = cx.id().clone();
        Subscriptions::<Reports, ListenerApi, Heard>::subscribe(cx, me.key(), &me, ())
            .await
            .map_err(|_undelivered| NoReply)
    }
}

impl Handle<Heard, Cx<Cloud, ListenerApi>> for Listening {
    fn handle(
        &mut self,
        Heard { item }: Heard,
        cx: &mut Cx<Cloud, ListenerApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().tell(Told::Heard(*cx.id().key(), item));
        ready(Ok(()))
    }
}

type ReportListeners = Subscribers<Reports, ListenerApi, Heard>;

/// A cloud of one silo, which is its border too.
struct Cloud {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    devices: Host<DeviceApi, Self>,
    twins: Host<StoreApi<Twin>, Self>,
    depots: Host<DepotApi, Self>,
    listeners: Stored<Listening, Self>,
    reports: TopicHosts<Reports, Self>,
    listening: Stored<ReportListeners, Self>,
    authenticate: Host<AuthenticateApi<Plant>, Self>,
    authorize: Host<AuthorizeApi<Plant>, Self>,
    attributes: Host<AttributesApi<Plant>, Self>,
    sessions: Host<SessionsApi<TokioChannels, Plant>, Self>,
    telling: Telling,
    lost: mpsc::UnboundedSender<Undeliverable<Peer>>,
    network: Network<Self>,
    table: Host<RoutesApi<Peer>, Self>,
}

impl Cloud {
    fn tell(&self, told: Told) {
        let _test_gone = self.telling.send(told);
    }
}

impl Silo for Cloud {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Grpc;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }

    fn undelivered(silo: &SiloHandle<Self>, lost_frame: &Undeliverable<Peer>) {
        let _test_gone = silo.lost.send(lost_frame.clone());
    }
}

impl Clock for Cloud {
    type Instant = Duration;

    fn now(&self) -> Duration {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap()
    }
}

teatro_silo::routes!(Cloud {
    SpawnApi<SendTask> => spawner,
    DeviceApi => devices,
    StoreApi<Twin> => twins,
    DepotApi => depots,
    stored ListenerApi = Listening => listeners,
    topic Reports => reports,
    stored SubscribersApi<Reports, ListenerApi, Heard> = ReportListeners => listening,
    AuthenticateApi<Plant> => authenticate,
    AuthorizeApi<Plant> => authorize,
    AttributesApi<Plant> => attributes,
    SessionsApi<TokioChannels, Plant> => sessions,
    RoutesApi<Peer> => table,
});
teatro_silo::tasks!(Cloud {
    virtual Twin,
    virtual Listening,
    pinned TonicLink,
    pinned Beyond<Alone<Bytes, Peer>>,
    pinned Depots,
    pinned CertificateAuthenticator<Plant>,
    pinned AttributeTable<Plant>,
    pinned RulePolicy<Plant>,
    pinned RouteTable<Peer>,
});

/// Whether a cloud activates devices that no route names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Twins {
    Hosted,
    None,
}

/// A started cloud.
struct StartedCloud {
    silo: SiloHandle<Cloud>,
    served: Served,
    told: mpsc::UnboundedReceiver<Told>,
    losses: mpsc::UnboundedReceiver<Undeliverable<Peer>>,
}

/// Edges draw from the depot of their own device, and publish what that device
/// reports.
fn plugs() -> (AttributeTable<Plant>, RulePolicy<Plant>) {
    let attributes = AttributeTable::new()
        .attribute(SEVEN, "device", encoded(&7_u32))
        .attribute(EIGHT, "device", encoded(&8_u32));
    let own = || KeyRule::EqualsAttribute(b"device".to_vec());
    let rules = vec![Rule {
        attributes: Attributes::default(),
        grants: vec![
            Grant::call::<DepotApi, Draw>(own()),
            Grant::publish::<Reports>(own()),
            Grant::call::<DeviceApi, Set>(own()),
            Grant::send::<DeviceApi, Set>(own()),
        ],
    }];
    (
        attributes,
        RulePolicy::new(RulePolicyConfig::builder().rules(rules).build()),
    )
}

impl StartedCloud {
    /// Start the cloud listening at `socket`, which finds devices where
    /// `routes` say, and answers its callers within `timeout`.
    fn start(socket: Socket, routes: Routes<Peer>, twins: Twins, timeout: Duration) -> Self {
        let remote = HostConfig::default();
        Self::start_with(socket, routes, (twins, remote), timeout)
    }

    /// [`start`](Self::start), with `remote` for the devices it does not
    /// host.
    fn start_with(
        Socket { listener, settings }: Socket,
        routes: Routes<Peer>,
        (twins, remote): (Twins, HostConfig),
        timeout: Duration,
    ) -> Self {
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let me = listener.me().clone();
        let (telling, told) = mpsc::unbounded_channel();
        let (lost, losses) = mpsc::unbounded_channel();
        let joining = Joining {
            me: me.clone(),
            codec: Postcard,
            seed: teatro_tokio::seed().unwrap(),
            config: cluster(),
            links: shared::pin_all(&mut boot, config(), TonicLink::new(me, &settings)),
            directory: shared::pin_all(&mut boot, config(), beyond()),
        };
        let (reports, listening) = shared::topic(&mut boot, TopicConfig::default(), MemoryStores)
            .subscriber::<ListenerApi, Heard>(StoredConfig::default())
            .finish();
        let (attributes, policy) = plugs();
        let exports = Exports::new()
            .call::<DepotApi, Draw, _>(Postcard)
            .publish::<Reports, _>(Postcard)
            .call::<DeviceApi, Set, _>(Postcard)
            .send::<DeviceApi, Set, _>(Postcard);
        let sharding = RouterConfig::default();
        let silo = Cloud {
            binding: Tokio::current().unwrap(),
            config: reporting(timeout),
            spawner: shared::spawner(&mut boot, config()),
            devices: match twins {
                Twins::Hosted => shared::host_virtual::<Twin, _>(&mut boot, config()),
                Twins::None => shared::host_remote(&mut boot, remote),
            },
            twins: shared::pin_all(&mut boot, config(), MemoryStore::<Twin>::default()),
            depots: shared::pin_all(&mut boot, config(), Depots),
            listeners: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
            reports,
            listening,
            authenticate: shared::pin_all(&mut boot, config(), CertificateAuthenticator::default()),
            attributes: shared::pin_all(&mut boot, config(), attributes),
            authorize: shared::pin_all(&mut boot, config(), policy),
            sessions: pin_sessions::<Plant, _>(&mut boot, config(), sharding, &Arc::new(exports)),
            table: shared::pin_all(&mut boot, config(), RouteTable::new(routes)),
            telling,
            lost,
            network: shared::network(&mut boot, joining),
        };
        let running = boot.start(silo).unwrap();
        let silo = running.handle();
        let (stop, stopped) = oneshot::channel();
        let serving = serve::<Plant, _>(
            listener,
            silo.clone(),
            sharding,
            OutsideConfig::default(),
            async {
                let _stopped = stopped.await;
            },
        );
        Self {
            silo,
            served: Served {
                stop,
                ended: tokio::spawn(serving),
            },
            told,
            losses,
        }
    }

    /// Replace the routes of the cloud, as its operator's code would.
    async fn replace(&self, routes: Routes<Peer>) {
        let table = GrainId::<RoutesApi<Peer>>::new(());
        let client = Client::new(&self.silo);
        let sent = client.request(&table, ReplaceRoutes(routes));
        let replaced = sent.await.ok().unwrap();
        assert_eq!(replaced.reply().await, Ok(()));
    }

    /// Call a grain of `J` with `msg`, as a grain of the cloud would.
    fn call<J, M>(
        &self,
        key: u32,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + use<J, M>
    where
        J: Accepts<M> + Decodes<M> + GrainInterface<Key = u32, Placement = Anywhere>,
        M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize,
        M: teatro::runtime::Crosses<J>,
        Cloud: teatro_silo::Route<J>,
    {
        let client = Client::new(&self.silo);
        async move {
            let called = client.request_local(&GrainId::<J>::new(key), msg);
            match called.await {
                Ok(awaiting) => awaiting.reply().await,
                Err(_undelivered) => Err(CallError::Refused(teatro::messaging::Refusal::Other)),
            }
        }
    }
}

/// A route for the device `key` to `edge`.
fn device(key: u32, edge: &Socket) -> Routes<Peer> {
    Routes::new().key::<DeviceApi>(encoded(&key), edge.address(), [])
}

const ROOM: Capacity = Capacity::from_const(16);

/// Run `scenario` with a cloud and the edge of device 7.
fn together(
    scenario: impl AsyncFnOnce(StartedCloud, StartedEdge),
) -> Pin<Box<impl Future<Output = ()>>> {
    Box::pin(async {
        let binding = TokioLocal::current().unwrap();
        let trusted = authority();
        let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
        let (address, routes) = (cloud.address(), device(7, &edge));
        let run = Box::pin(async {
            let edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let cloud = StartedCloud::start(cloud, routes, Twins::None, DEADLINE);
            scenario(cloud, edge).await;
        });
        binding.run_until(run).await;
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cloud_calls_sends_and_hears_a_device_of_an_edge() {
    together(async |mut cloud: StartedCloud, mut edge: StartedEdge| {
        assert_eq!(
            cloud.call::<DeviceApi, _>(7, Set { target: 1 }).await,
            Ok(70)
        );
        assert_eq!(next(&mut edge.told).await, Told::Set(7, 1));

        let device = GrainId::<DeviceApi>::new(7);
        let client = Client::new(&cloud.silo);
        let sent = client.post_local(&device, Set { target: 2 });
        assert!(sent.await.is_ok());
        assert_eq!(next(&mut edge.told).await, Told::Set(7, 2));

        assert_eq!(
            cloud.call::<DepotApi, _>(7, Steer { target: 3 }).await,
            Ok(())
        );
        assert_eq!(next(&mut edge.told).await, Told::Set(7, 3));
        assert_eq!(next(&mut cloud.told).await, Told::Steered(7, Ok(70)));
        assert!(cloud.losses.try_recv().is_err());
        cloud.served.stop().await;
        edge.served.stop().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_refuses_what_it_does_not_export_and_a_grain_hears_it() {
    together(async |mut cloud: StartedCloud, mut edge: StartedEdge| {
        let refused = cloud.call::<DeviceApi, _>(7, Wipe).await;
        assert_eq!(
            refused,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        let device = GrainId::<DeviceApi>::new(7);
        assert!(
            Client::new(&cloud.silo)
                .post_local(&device, Hold)
                .await
                .is_ok()
        );
        let lost = next(&mut cloud.losses).await;
        assert_eq!(lost.loss, Loss::Refused);
        assert_eq!(cloud.call::<DepotApi, _>(7, Scrub).await, Ok(()));
        let heard = next(&mut cloud.told).await;
        assert_eq!(
            heard,
            Told::Scrubbed(
                7,
                Err(CallError::Refused(teatro::messaging::Refusal::Other))
            )
        );
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_reaches_the_grains_of_its_own_key_in_the_cloud() {
    together(async |mut cloud: StartedCloud, edge: StartedEdge| {
        assert_eq!(edge.call::<DepotApi, _>(7, Draw { n: 5 }).await, Ok(5));
        let refused = edge.call::<DepotApi, _>(8, Draw { n: 5 }).await;
        assert_eq!(
            refused,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        // Not exported, whatever the key.
        let refused = edge.call::<DepotApi, _>(7, Steer { target: 5 }).await;
        assert_eq!(
            refused,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        assert_eq!(already(&mut cloud.told), [Told::Drew(7, 5)]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_publishes_on_the_stream_of_its_own_key() {
    together(async |mut cloud: StartedCloud, mut edge: StartedEdge| {
        for key in [7, 8] {
            assert_eq!(cloud.call::<ListenerApi, _>(key, Listen).await, Ok(()));
        }
        let published = edge.call::<TopicApi<Reports>, _>(7, Publish(21)).await;
        assert_eq!(published, Ok(()));
        assert_eq!(next(&mut cloud.told).await, Told::Heard(7, 21));

        // The stream of another edge.
        let forged = edge.call::<TopicApi<Reports>, _>(8, Publish(99)).await;
        assert_eq!(forged, Ok(()));
        let lost = next(&mut edge.losses).await;
        assert_eq!(lost.loss, Loss::Refused);
        let streams = Fingerprint::interface::<StreamApi<Reports>>();
        assert_eq!(lost.header.interface, streams);

        // Nothing else of its own stream.
        let subscribers = SubscriberType::of::<Reports, ListenerApi, Heard>();
        let enlisted = edge.call::<StreamApi<Reports>, _>(7, Enlist(subscribers));
        assert_eq!(
            enlisted.await,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        let called = edge.call::<StreamApi<Reports>, _>(7, Publish(98)).await;
        assert_eq!(
            called,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );

        let published = edge.call::<TopicApi<Reports>, _>(7, Publish(22)).await;
        assert_eq!(published, Ok(()));
        assert_eq!(next(&mut cloud.told).await, Told::Heard(7, 22));
        assert_eq!(already(&mut cloud.told), []);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_nobody_routes_is_undelivered_at_once() {
    together(async |cloud: StartedCloud, mut edge: StartedEdge| {
        let soon = tokio::time::timeout(
            DEADLINE / 2,
            cloud.call::<DeviceApi, _>(8, Set { target: 1 }),
        );
        assert_eq!(
            soon.await,
            Ok(Err(CallError::Refused(teatro::messaging::Refusal::Other)))
        );
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_routed_while_the_cloud_runs_is_reached_without_a_restart() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
    let (address, routes) = (cloud.address(), device(7, &edge));
    binding
        .run_until(Box::pin(async {
            let _edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let cloud = StartedCloud::start(cloud, Routes::new(), Twins::None, DEADLINE);
            let set = || cloud.call::<DeviceApi, _>(7, Set { target: 1 });
            assert_eq!(
                set().await,
                Err(CallError::Refused(teatro::messaging::Refusal::Other))
            );
            cloud.replace(routes).await;
            assert_eq!(set().await, Ok(70));
        }))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_taken_out_is_not_used_once_the_remembered_location_ran_out() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
    let (address, routes) = (cloud.address(), device(7, &edge));
    let remembered = Duration::from_millis(20);
    let remote = HostConfig::builder().location_ttl(Some(remembered)).build();
    binding
        .run_until(Box::pin(async {
            let mut edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let hosted = (Twins::None, remote);
            let cloud = StartedCloud::start_with(cloud, routes, hosted, DEADLINE);
            let set = || cloud.call::<DeviceApi, _>(7, Set { target: 1 });
            assert_eq!(set().await, Ok(70));
            assert_eq!(next(&mut edge.told).await, Told::Set(7, 1));
            cloud.replace(Routes::new()).await;
            // The location is trusted no longer than this, however slow the
            // machine.
            tokio::time::sleep(remembered * 2).await;
            assert_eq!(
                set().await,
                Err(CallError::Refused(teatro::messaging::Refusal::Other))
            );
            assert_eq!(already(&mut edge.told), []);
        }))
        .await;
}

/// A cloud that hosts devices itself activates those without a route, and
/// never one that an edge has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cloud_activates_only_the_devices_without_a_route() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
    let (address, routes) = (cloud.address(), device(7, &edge));
    binding
        .run_until(Box::pin(async {
            let _edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let cloud = StartedCloud::start(cloud, routes, Twins::Hosted, DEADLINE);
            let set = |key| cloud.call::<DeviceApi, _>(key, Set { target: 1 });
            assert_eq!(set(8).await, Ok(0));
            assert_eq!(set(7).await, Ok(70));
        }))
        .await;
}

/// Each names the other for device 7, and each exports it to the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_does_not_go_round_between_two_domains_that_route_it_to_each_other() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
    let (address, routes) = (cloud.address(), device(7, &edge));
    binding
        .run_until(Box::pin(async {
            let wired = (&address, Wired::InTheCloud);
            let mut edge = StartedEdge::start_with(&binding, edge, 70, ROOM, wired);
            let mut cloud = StartedCloud::start(cloud, routes, Twins::None, DEADLINE);
            let called = cloud.call::<DeviceApi, _>(7, Set { target: 1 });
            let soon = tokio::time::timeout(DEADLINE / 2, called).await;
            assert_eq!(
                soon,
                Ok(Err(CallError::Refused(teatro::messaging::Refusal::Other)))
            );

            let to = GrainId::<DeviceApi>::new(7);
            let client = Client::new(&cloud.silo);
            let sent = client.post_local(&to, Set { target: 2 });
            assert!(sent.await.is_ok());
            assert_eq!(next(&mut cloud.losses).await.loss, Loss::Refused);
            assert!(cloud.losses.try_recv().is_err());
            assert!(edge.losses.try_recv().is_err());
        }))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_that_is_down_gives_its_callers_an_error() {
    let trusted = authority();
    let cloud = Socket::bind(&trusted, CLOUD);
    let edge = Socket::bind(&trusted, SEVEN);
    let routes = device(7, &edge);
    drop(edge);
    let cloud = StartedCloud::start(cloud, routes, Twins::None, Duration::from_millis(500));
    let called = cloud.call::<DeviceApi, _>(7, Set { target: 1 });
    let answered = tokio::time::timeout(DEADLINE, called).await;
    assert!(answered.unwrap().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_finds_the_border_that_answers_beside_one_that_does_not() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let cloud = Socket::bind(&trusted, CLOUD);
    let (dead, edge) = (Socket::bind(&trusted, EIGHT), Socket::bind(&trusted, SEVEN));
    // Several keys, so that some lookup names the dead one first.
    let routes = Routes::new().every::<DeviceApi>(dead.address(), [edge.address()]);
    let address = cloud.address();
    drop(dead);
    binding
        .run_until(Box::pin(async {
            let _edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let cloud = StartedCloud::start(cloud, routes, Twins::None, DEADLINE);
            for key in 0..16 {
                let set = cloud.call::<DeviceApi, _>(key, Set { target: 1 });
                assert_eq!(set.await, Ok(70), "device {key}");
            }
        }))
        .await;
}

/// Its certificate is of the same authority, but the edge permits only its
/// cloud.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_refuses_a_peer_its_authoriser_does_not_permit() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (stranger, edge) = (
        Socket::bind(&trusted, STRANGER),
        Socket::bind(&trusted, SEVEN),
    );
    let (address, routes) = (stranger.address(), device(7, &edge));
    binding
        .run_until(Box::pin(async {
            let mut edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let stranger = StartedCloud::start(stranger, routes, Twins::None, DEADLINE);
            let refused = stranger.call::<DeviceApi, _>(7, Set { target: 1 }).await;
            assert_eq!(
                refused,
                Err(CallError::Refused(teatro::messaging::Refusal::Other))
            );
            assert_eq!(already(&mut edge.told), []);
        }))
        .await;
}

/// What a hostile peer does to a frame.
type Change = fn(&mut OutsideFrame);

/// The frame by which a peer asks the device 7 for `msg`.
fn asking<M: Message + Serialize>(kind: Kind, msg: &M) -> OutsideFrame {
    Frame {
        header: Header {
            interface: Fingerprint::interface::<DeviceApi>(),
            version: DeviceApi::VERSION,
            message: Fingerprint::message::<M>(),
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: encoded(&7_u32),
        payload: encoded(msg),
        continuation: None,
        peer: None,
        id: None,
    }
}

/// Whatever a peer writes, its frame is refused, and the next one served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_certificates_and_frames_do_an_edge_no_harm() {
    together(async |_cloud: StartedCloud, mut edge: StartedEdge| {
        let set = || asking(Kind::Call(1), &Set { target: 1 });
        let known = certificate(CLOUD);
        let half = known[..known.len() / 2].to_vec();
        for unreadable in [Vec::new(), vec![0x30], vec![255; 64], half] {
            let answer = edge.submit(verified(unreadable), set()).await;
            assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
        }
        let changes: [(Change, Refusal); 12] = [
            (
                |frame| frame.header.kind = Kind::Reply(1),
                Refusal::NotAccepted,
            ),
            (
                |frame| frame.header.kind = Kind::NoReply(1, CallError::NoReply),
                Refusal::NotAccepted,
            ),
            (
                |frame| frame.header.kind = Kind::Outcome,
                Refusal::NotAccepted,
            ),
            (
                |frame| frame.header.kind = Kind::NoOutcome(CallError::NoReply),
                Refusal::NotAccepted,
            ),
            (
                |frame| frame.header.kind = Kind::Moved,
                Refusal::NotAccepted,
            ),
            (
                |frame| frame.continuation = Some(continuation(7)),
                Refusal::NotAccepted,
            ),
            (|frame| frame.header.interface = 0.into(), Refusal::Denied),
            (
                |frame| frame.header.message = u64::MAX.into(),
                Refusal::Denied,
            ),
            (|frame| frame.header.message = ATTEMPT, Refusal::Denied),
            (|frame| frame.key = Vec::new(), Refusal::Malformed),
            (|frame| frame.key = vec![255; 1 << 20], Refusal::Malformed),
            (|frame| frame.payload = vec![255; 32], Refusal::Malformed),
        ];
        for (change, refusal) in changes {
            let mut frame = set();
            change(&mut frame);
            let answer = edge.submit(verified(known.clone()), frame).await;
            assert_eq!(answer, Some(refused(refusal)));
        }
        assert_eq!(already(&mut edge.told), []);
        let answer = edge.submit(verified(known), set()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_one_way_message_an_edge_took_expires_behind_a_turn() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
    let address = cloud.address();
    binding
        .run_until(Box::pin(async {
            let mut edge = StartedEdge::start(&binding, edge, 70, ROOM, &address);
            let known = certificate(CLOUD);
            let asked = asking(Kind::Call(1), &Hold);
            let held = arrive(&edge.silo, verified(known.clone()), asked).await;
            assert_eq!(next(&mut edge.told).await, Told::Holding(7));
            let nudge = asking(Kind::Send, &Nudge { target: 1 });
            let set = asking(Kind::Send, &Set { target: 2 });
            for frame in [nudge, set] {
                let answer = edge.submit(verified(known.clone()), frame).await;
                assert_eq!(answer, Some(Answer::Taken));
            }
            tokio::time::advance(Nudge::TTL.unwrap() * 2).await;
            edge.gate.send(9).unwrap();
            assert_eq!(recv(held).await, Some(replied(&9_u32)));
            // Behind the nudge, so that one has had its turn or never will.
            assert_eq!(next(&mut edge.told).await, Told::Set(7, 2));
            assert_eq!(already(&mut edge.told), []);
        }))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_takes_no_more_frames_at_once_than_it_has_places() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let (cloud, edge) = (Socket::bind(&trusted, CLOUD), Socket::bind(&trusted, SEVEN));
    let (address, routes) = (cloud.address(), device(7, &edge));
    binding
        .run_until(Box::pin(async {
            let mut edge = StartedEdge::start(&binding, edge, 70, Capacity::ONE, &address);
            let cloud = StartedCloud::start(cloud, routes, Twins::None, DEADLINE);
            let held = binding.spawn_local(cloud.call::<DeviceApi, _>(7, Hold));
            assert_eq!(next(&mut edge.told).await, Told::Holding(7));
            let set = || cloud.call::<DeviceApi, _>(7, Set { target: 1 });
            assert_eq!(
                set().await,
                Err(CallError::Refused(teatro::messaging::Refusal::Other))
            );
            edge.gate.send(9).unwrap();
            assert_eq!(held.await.unwrap(), Ok(9));
            assert_eq!(set().await, Ok(70));
        }))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_draining_edge_answers_what_it_took_and_leaves_the_rest_to_another() {
    let binding = TokioLocal::current().unwrap();
    let trusted = authority();
    let cloud = Socket::bind(&trusted, CLOUD);
    let edges = [SEVEN, EIGHT].map(|identity| Socket::bind(&trusted, identity));
    let [one, two] = edges.each_ref().map(Socket::address);
    let address = cloud.address();
    binding
        .run_until(Box::pin(async {
            let mut names = [71, 72].into_iter();
            let [mut one_edge, mut two_edge] = edges.map(|socket| {
                let name = names.next().unwrap();
                StartedEdge::start(&binding, socket, name, ROOM, &address)
            });
            let routes = Routes::new().key::<DeviceApi>(encoded(&7_u32), one, [two]);
            let cloud = StartedCloud::start(cloud, routes, Twins::None, DEADLINE);
            let held = binding.spawn_local(cloud.call::<DeviceApi, _>(7, Hold));
            // Whichever the route named.
            let (mut drained, mut other, name) = tokio::select! {
                held = one_edge.told.recv() => {
                    assert_eq!(held, Some(Told::Holding(7)));
                    (one_edge, two_edge, 72)
                }
                held = two_edge.told.recv() => {
                    assert_eq!(held, Some(Told::Holding(7)));
                    (two_edge, one_edge, 71)
                }
            };
            let mut drain = pin!(drained.running.drain(DrainConfig::default()));
            tokio::select! {
                _drained = &mut drain => panic!("the drain left a call unanswered"),
                set = cloud.call::<DeviceApi, _>(7, Set { target: 1 }) => {
                    assert_eq!(set, Ok(name), "the other edge did not serve the call");
                }
            }
            assert_eq!(next(&mut other.told).await, Told::Set(7, 1));
            drained.gate.send(9).unwrap();
            let (report, held) = tokio::join!(drain, held);
            assert_eq!(held.unwrap(), Ok(9), "the drain lost a call it had taken");
            assert!(report.is_clean(), "{report:?}");
            assert_eq!(already(&mut drained.told), []);
            drained.served.stop().await;
        }))
        .await;
}

/// How long an edge of these tests waits for a plug.
const PLUG: Duration = Duration::from_secs(1);

fn refused(refusal: Refusal) -> Answer {
    Answer::Refused(refusal)
}

/// The call that sets device 7, which the cloud's edge exports.
fn setting() -> OutsideFrame {
    asking(Kind::Call(1), &Set { target: 1 })
}

/// The call that wipes device 7, which no edge exports.
fn wiping() -> OutsideFrame {
    asking(Kind::Call(1), &Wipe)
}

fn cloud_peer() -> Credentials {
    verified(certificate(CLOUD))
}

/// A subject by the name of the cloud, which a plug may answer with.
fn cloud_subject(renew_after: Option<Duration>) -> Subject {
    subject(CLOUD, 7, Vec::new(), renew_after)
}

/// Run `scenario` with an edge whose border asks `plugs`. No peer reaches it:
/// the test is its border binding.
fn guarded(
    open_frames: Capacity,
    plugs: impl FnOnce(&mut Boot<Edge>) -> Plugs,
    scenario: impl AsyncFnOnce(StartedEdge),
) -> Pin<Box<impl Future<Output = ()>>> {
    guarded_over(Wired::Here, open_frames, plugs, scenario)
}

/// As [`guarded`], with the devices of the edge as `wired` has them.
fn guarded_over(
    wired: Wired,
    open_frames: Capacity,
    plugs: impl FnOnce(&mut Boot<Edge>) -> Plugs,
    scenario: impl AsyncFnOnce(StartedEdge),
) -> Pin<Box<impl Future<Output = ()>>> {
    Box::pin(async move {
        let binding = TokioLocal::current().unwrap();
        let socket = Socket::bind(&authority(), SEVEN);
        let nowhere = socket.address();
        let border = LocalBorderConfig::builder()
            .open_frames(open_frames)
            .plug_timeout(PLUG)
            .build();
        let started = &binding;
        let run = Box::pin(async move {
            let hosted = (&nowhere, wired);
            let edge = StartedEdge::start_guarded(started, (socket, 70), border, hosted, plugs);
            scenario(edge).await;
        });
        binding.run_until(run).await;
    })
}

/// The place it held comes back, or the second frame would find none.
#[tokio::test(start_paused = true)]
async fn an_edge_gives_up_on_an_authentication_plug_that_never_answers() {
    let (who, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let who = local::pin_all(boot, HostConfig::default(), AskedWho(who));
        (who, permitting_the_cloud(boot))
    };
    guarded(Capacity::ONE, plugs, async |edge: StartedEdge| {
        let mut unanswered = Vec::new();
        for _ in 0..2 {
            let since = Instant::now();
            let answer = edge.submit(cloud_peer(), setting()).await;
            assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
            assert!(since.elapsed() >= PLUG && since.elapsed() < DEADLINE);
            unanswered.push(next(&mut asked).await);
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_gives_up_on_an_authorisation_plug_that_never_answers() {
    let (what, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let what = local::pin_all(boot, HostConfig::default(), AskedWhat(what));
        (by_certificate(boot), what)
    };
    guarded(Capacity::ONE, plugs, async |mut edge: StartedEdge| {
        let mut unanswered = Vec::new();
        for _ in 0..2 {
            let since = Instant::now();
            let answer = edge.submit(cloud_peer(), setting()).await;
            assert_eq!(answer, Some(refused(Refusal::Denied)));
            assert!(since.elapsed() >= PLUG && since.elapsed() < DEADLINE);
            unanswered.push(next(&mut asked).await);
        }
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_refuses_when_a_plug_fails() {
    let (who, mut asked_who) = mpsc::unbounded_channel();
    let (what, mut asked_what) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        (
            local::pin_all(boot, HostConfig::default(), AskedWho(who)),
            local::pin_all(boot, HostConfig::default(), AskedWhat(what)),
        )
    };
    guarded(ROOM, plugs, async |mut edge: StartedEdge| {
        let answered = arrive(&edge.silo, cloud_peer(), setting()).await;
        drop(next(&mut asked_who).await);
        assert_eq!(
            recv(answered).await,
            Some(refused(Refusal::Unauthenticated))
        );

        let answered = arrive(&edge.silo, cloud_peer(), setting()).await;
        let who = next(&mut asked_who).await;
        who.send(Ok(cloud_subject(None))).unwrap();
        drop(next(&mut asked_what).await);
        assert_eq!(recv(answered).await, Some(refused(Refusal::Denied)));
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_asks_no_plug_about_a_frame_it_never_takes() {
    let (who, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let who = local::pin_all(boot, HostConfig::default(), AskedWho(who));
        (who, permitting_the_cloud(boot))
    };
    guarded(ROOM, plugs, async |edge: StartedEdge| {
        let replayable = Credentials {
            replay_protected: false,
            ..cloud_peer()
        };
        let answer = edge.submit(replayable, setting()).await;
        assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
        let reply = asking(Kind::Reply(1), &Set { target: 1 });
        let answer = edge.submit(cloud_peer(), reply).await;
        assert_eq!(answer, Some(refused(Refusal::NotAccepted)));
        assert!(asked.try_recv().is_err());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_refuses_credentials_its_authenticator_does_not_trust() {
    guarded(ROOM, cloud_only, async |mut edge: StartedEdge| {
        let front = Vouched::Front(FrontName(b"proxy".to_vec()));
        let untrusted = [
            Credentials {
                vouched: Vouched::Nobody,
                ..cloud_peer()
            },
            Credentials {
                vouched: front,
                ..cloud_peer()
            },
            Credentials {
                scheme: Scheme::BEARER,
                ..cloud_peer()
            },
        ];
        for credentials in untrusted {
            let answer = edge.submit(credentials, setting()).await;
            assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
        }
        assert_eq!(already(&mut edge.told), []);
        let answer = edge.submit(cloud_peer(), setting()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_refuses_a_key_the_rule_of_a_peer_does_not_admit() {
    let plugs = |boot: &mut Boot<Edge>| {
        let own = KeyRule::EqualsAttribute(b"device".to_vec());
        let rule = Rule {
            attributes: Attributes::default(),
            grants: vec![Grant::call::<DeviceApi, Set>(own)],
        };
        let rules = RulePolicyConfig::builder().rules(vec![rule]).build();
        let policy = RulePolicy::new(rules);
        let policy = local::pin_all(boot, HostConfig::default(), policy);
        (by_certificate(boot), policy)
    };
    guarded(ROOM, plugs, async |mut edge: StartedEdge| {
        let known = AttributeTable::new().attribute(CLOUD, "device", encoded(&7_u32));
        edge.knowing(known).await;
        let answer = edge.submit(cloud_peer(), setting()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
        assert_eq!(next(&mut edge.told).await, Told::Set(7, 1));
        let others = OutsideFrame {
            key: encoded(&8_u32),
            ..setting()
        };
        let answer = edge.submit(cloud_peer(), others).await;
        assert_eq!(answer, Some(refused(Refusal::Denied)));
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

/// A border that keeps nothing between two frames asks about each with its
/// key, so it cannot go by an answer that leaves that open.
#[tokio::test(start_paused = true)]
async fn an_edge_asks_about_each_frame_with_its_key_and_wire_names() {
    let (what, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let what = local::pin_all(boot, HostConfig::default(), AskedWhat(what));
        (by_certificate(boot), what)
    };
    guarded(ROOM, plugs, async |mut edge: StartedEdge| {
        let decisions = [
            (Decision::AskEach, Refusal::Denied),
            (Decision::Challenge, Refusal::Challenged),
            (Decision::Deny, Refusal::Denied),
            (
                Decision::Permit(KeyRule::EqualsAttribute(b"device".to_vec())),
                Refusal::Denied,
            ),
        ];
        for (decision, refusal) in decisions {
            let answered = arrive(&edge.silo, cloud_peer(), setting()).await;
            let (question, answer) = next(&mut asked).await;
            assert_eq!(question.resource.key, Some(encoded(&7_u32)));
            assert_eq!(question.resource.interface_name, DeviceApi::NAME);
            assert_eq!(question.resource.message_name, <Set as Message>::NAME);
            assert_eq!(question.resource.version, DeviceApi::VERSION);
            assert_eq!(
                question.context,
                Context {
                    scheme: Scheme::CERTIFICATE,
                    vouched: Vouched::Transport,
                    epoch: 0,
                    interactive: false,
                }
            );
            answer.send(decision).unwrap();
            assert_eq!(recv(answered).await, Some(refused(refusal)));
        }
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_keeps_no_permit() {
    let (what, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let what = local::pin_all(boot, HostConfig::default(), AskedWhat(what));
        (by_certificate(boot), what)
    };
    guarded(ROOM, plugs, async |edge: StartedEdge| {
        let decisions = [
            (Decision::Permit(KeyRule::Any), replied(&70_u32)),
            (Decision::Deny, refused(Refusal::Denied)),
        ];
        for (decision, expected) in decisions {
            let answered = arrive(&edge.silo, cloud_peer(), setting()).await;
            let (_, answer) = next(&mut asked).await;
            answer.send(decision).unwrap();
            assert_eq!(recv(answered).await, Some(expected));
        }
    })
    .await;
}

/// A policy may go by how the peer proved who it is.
#[tokio::test(start_paused = true)]
async fn an_edge_tells_the_authoriser_how_the_peer_proved_who_it_is() {
    let (what, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let by_token = authenticator();
        let by_token = local::pin_all(boot, HostConfig::default(), by_token);
        let what = local::pin_all(boot, HostConfig::default(), AskedWhat(what));
        (by_token, what)
    };
    guarded(ROOM, plugs, async |edge: StartedEdge| {
        let bearer = Credentials {
            scheme: Scheme::BEARER,
            presented: token(3600).into_bytes(),
            vouched: Vouched::Nobody,
            ..cloud_peer()
        };
        let answered = arrive(&edge.silo, bearer, setting()).await;
        let (question, answer) = next(&mut asked).await;
        assert_eq!(
            question.context,
            Context {
                scheme: Scheme::BEARER,
                vouched: Vouched::Nobody,
                epoch: 0,
                interactive: false,
            }
        );
        answer.send(Decision::Deny).unwrap();
        assert_eq!(recv(answered).await, Some(refused(Refusal::Denied)));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_refuses_a_subject_with_no_time_left() {
    let (who, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let who = local::pin_all(boot, HostConfig::default(), AskedWho(who));
        (who, permitting_the_cloud(boot))
    };
    guarded(ROOM, plugs, async |mut edge: StartedEdge| {
        let answered = arrive(&edge.silo, cloud_peer(), setting()).await;
        let answer = next(&mut asked).await;
        answer
            .send(Ok(cloud_subject(Some(Duration::ZERO))))
            .unwrap();
        assert_eq!(
            recv(answered).await,
            Some(refused(Refusal::Unauthenticated))
        );
        assert_eq!(already(&mut edge.told), []);
    })
    .await;
}

/// Whether the message is exported is for those who are let in to learn.
#[tokio::test(start_paused = true)]
async fn an_edge_tells_a_peer_it_does_not_let_in_nothing_about_its_exports() {
    guarded(ROOM, cloud_only, async |edge: StartedEdge| {
        for frame in [setting(), wiping()] {
            let stranger = verified(certificate(STRANGER));
            let answer = edge.submit(stranger, frame).await;
            assert_eq!(answer, Some(refused(Refusal::Denied)));
        }
        edge.knowing(AttributeTable::new().revoke(CLOUD)).await;
        for frame in [setting(), wiping()] {
            let answer = edge.submit(cloud_peer(), frame).await;
            assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_peer_revoked_on_an_edge_is_refused_from_the_next_frame_on() {
    guarded(ROOM, cloud_only, async |edge: StartedEdge| {
        let answer = edge.submit(cloud_peer(), setting()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
        edge.knowing(AttributeTable::new().revoke(CLOUD)).await;
        let answer = edge.submit(cloud_peer(), setting()).await;
        assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
        edge.knowing(AttributeTable::new()).await;
        let answer = edge.submit(cloud_peer(), setting()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
    })
    .await;
}

/// TLS reads the dates as a connection opens. The edge reads them for every
/// frame.
#[tokio::test(start_paused = true)]
async fn an_edge_refuses_a_certificate_that_expired_on_an_open_connection() {
    guarded(ROOM, cloud_only, async |edge: StartedEdge| {
        let connection = cloud_peer();
        let answer = edge.submit(connection.clone(), setting()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
        // It is good for an hour.
        tokio::time::advance(Duration::from_hours(2)).await;
        let answer = edge.submit(connection, setting()).await;
        assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_frame_that_waits_for_a_plug_holds_its_place() {
    let (who, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let who = local::pin_all(boot, HostConfig::default(), AskedWho(who));
        (who, permitting_the_cloud(boot))
    };
    guarded(Capacity::ONE, plugs, async |edge: StartedEdge| {
        let first = arrive(&edge.silo, cloud_peer(), setting()).await;
        let answer = next(&mut asked).await;
        let second = edge.submit(cloud_peer(), setting()).await;
        assert_eq!(second, Some(refused(Refusal::Busy)));
        assert!(asked.try_recv().is_err());
        answer.send(Ok(cloud_subject(None))).unwrap();
        assert_eq!(recv(first).await, Some(replied(&70_u32)));
    })
    .await;
}

/// The activator of a virtual grain starts nothing once its silo drains, so a
/// frame proxied then would fail at its timeout without having run.
#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_a_frame_whose_plug_is_asked() {
    let (what, mut asked) = mpsc::unbounded_channel();
    let plugs = |boot: &mut Boot<Edge>| {
        let what = local::pin_all(boot, HostConfig::default(), AskedWhat(what));
        (by_certificate(boot), what)
    };
    guarded_over(Wired::Virtual, ROOM, plugs, async |edge: StartedEdge| {
        let silo = &edge.silo;
        let first = arrive(silo, cloud_peer(), setting()).await;
        let (_, answer) = next(&mut asked).await;
        let mut drain = pin!(edge.running.drain(DrainConfig::default()));
        let later = async { recv(arrive(silo, cloud_peer(), setting()).await).await };
        tokio::select! {
            biased;
            _drained = &mut drain => panic!("the drain left a frame unanswered"),
            later = later => assert_eq!(later, Some(refused(Refusal::Draining))),
        }
        assert!(asked.try_recv().is_err());
        answer.send(Decision::Permit(KeyRule::Any)).unwrap();
        let (report, first) = tokio::join!(drain, recv(first));
        assert_eq!(first, Some(refused(Refusal::Draining)));
        assert!(report.is_clean(), "{report:?}");
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_edge_authenticates_a_bearer_token_by_the_plug_for_those() {
    let plugs = |boot: &mut Boot<Edge>| {
        let by_token = authenticator();
        let by_token = local::pin_all(boot, HostConfig::default(), by_token);
        let everyone = PermitExported::to_every_authenticated_peer();
        let everyone = local::pin_all(boot, HostConfig::default(), everyone);
        (by_token, everyone)
    };
    guarded(ROOM, plugs, async |edge: StartedEdge| {
        let bearer = |token: String| Credentials {
            scheme: Scheme::BEARER,
            presented: token.into_bytes(),
            ..cloud_peer()
        };
        let good = bearer(token(3600));
        let answer = edge.submit(good, setting()).await;
        assert_eq!(answer, Some(replied(&70_u32)));
        let expired = bearer(token(0));
        let answer = edge.submit(expired, setting()).await;
        assert_eq!(answer, Some(refused(Refusal::Unauthenticated)));
    })
    .await;
}

/// All streams share the name of their interface, so a front-end that goes by
/// names could not tell two topics apart by it.
#[test]
fn an_export_for_a_topic_is_named_by_its_namespace() {
    let exports = Exports::<Cloud>::new().publish::<Reports, _>(Postcard);
    let name = <Publish<Reports> as Message>::NAME;
    let exported = exports.named(Reports::NAMESPACE, name).unwrap();
    let streams = Fingerprint::interface::<StreamApi<Reports>>();
    assert_eq!(exported.interface, streams);
    assert!(exports.named(StreamApi::<Reports>::NAME, name).is_none());
}
