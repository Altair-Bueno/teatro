//! Two silos on a multi-thread runtime, reaching each other's grains over
//! gRPC on localhost.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::{Future, ready};
use core::net::SocketAddr;
use core::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use teatro::runtime::{
    Access, Codec, Decode, DecodeError, DecodeRequest, Dispatch, Encode, Fingerprint, Respond,
};
use teatro::system::{
    Advertise, Claim, Claimed, DirectoryApi, DirectoryRequest, Eligible, Locate, Release, SpawnApi,
    StoreApi,
};
use teatro::{
    Accepts, Activated, Anywhere, Grain, GrainId, GrainInterface, Message, NoReply, OnSilo, Pinned,
    SiloOnly, Virtual,
};
use teatro_silo::{
    Boot, Client, Cluster, ClusterConfig, Exposed, Host, HostConfig, Joining, Network, Route,
    Running, SendTask, Silo, SiloConfig, shared,
};
use teatro_tokio::{MemoryStore, Tokio};
use teatro_tonic::{Listener, Peer, TonicConfig, TonicLink};

/// Encodes with postcard whatever serde can.
#[derive(Debug, Clone, Copy, Default)]
struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Bump(u32);

impl Message for Bump {
    const NAME: &'static str = "grpc.tally.bump";
    type Reply = u32;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Read;

impl Message for Read {
    const NAME: &'static str = "grpc.tally.read";
    type Reply = (u32, u32);
}

/// A counter that also counts its activations.
enum TallyApi {}

impl GrainInterface for TallyApi {
    const NAME: &'static str = "grpc.tally";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = TallyRequest;
    type Placement = Anywhere;
}

#[derive(Debug)]
enum TallyRequest {
    Bump(Bump),
    Read(Read),
    Activated(Activated),
}

impl From<Bump> for TallyRequest {
    fn from(msg: Bump) -> Self {
        Self::Bump(msg)
    }
}

impl From<Read> for TallyRequest {
    fn from(msg: Read) -> Self {
        Self::Read(msg)
    }
}

impl From<Activated> for TallyRequest {
    fn from(msg: Activated) -> Self {
        Self::Activated(msg)
    }
}

impl Accepts<Bump> for TallyApi {}
impl Accepts<Read> for TallyApi {}
impl Accepts<Activated> for TallyApi {}

impl DecodeRequest<Postcard> for TallyApi {
    fn decode_request(
        codec: &Postcard,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<TallyRequest, DecodeError<postcard::Error>> {
        if message == Fingerprint::message::<Bump>() {
            return Decode::<Bump>::decode(codec, payload)
                .map(TallyRequest::from)
                .map_err(DecodeError::Codec);
        }
        if message == Fingerprint::message::<Read>() {
            return Decode::<Read>::decode(codec, payload)
                .map(TallyRequest::from)
                .map_err(DecodeError::Codec);
        }
        Err(DecodeError::UnknownMessage)
    }
}

#[derive(Debug, Default, Clone)]
struct Tally {
    count: u32,
    activations: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C, R> Dispatch<C, R> for Tally
where
    C: Send,
    R: Respond<Bump> + Respond<Read> + Respond<Activated> + Send,
{
    fn access(request: &TallyRequest) -> Access {
        match request {
            TallyRequest::Read(_) => Access::Read,
            TallyRequest::Bump(_) | TallyRequest::Activated(_) => Access::Write,
        }
    }

    fn activated() -> Option<TallyRequest> {
        Some(teatro::runtime::activated().into())
    }

    fn dispatch(
        &mut self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        match request {
            TallyRequest::Bump(Bump(by)) => {
                self.count += by;
                Respond::<Bump>::respond(responder, self.count);
            }
            TallyRequest::Activated(_) => {
                self.activations += 1;
                Respond::<Activated>::respond(responder, ());
            }
            TallyRequest::Read(_) => {
                Respond::<Read>::respond(responder, (self.count, self.activations));
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, TallyRequest>> + Send {
        ready(match request {
            TallyRequest::Read(_) => {
                Respond::<Read>::respond(responder, (self.count, self.activations));
                Ok(Ok(()))
            }
            write @ (TallyRequest::Bump(_) | TallyRequest::Activated(_)) => Err(write),
        })
    }
}

/// The directory both silos share, keyed by the silo asking.
enum RegistryApi {}

impl GrainInterface for RegistryApi {
    const NAME: &'static str = "grpc.registry";
    const VERSION: u16 = 1;
    type Key = Peer;
    type Request = DirectoryRequest<Bytes, Peer>;
    type Placement = SiloOnly;
}

impl Accepts<Advertise<Bytes>> for RegistryApi {}
impl Accepts<Claim<Bytes, Peer>> for RegistryApi {}
impl Accepts<Release<Bytes>> for RegistryApi {}
impl Accepts<Locate<Bytes, Peer>> for RegistryApi {}

/// The grains each silo advertises and the activations each holds.
#[derive(Debug, Default)]
struct Registry {
    advertised: Vec<(Fingerprint, Eligible<Bytes>, Peer, u16)>,
    claims: Vec<(Fingerprint, Bytes, Peer)>,
}

impl Grain for Registry {
    type Interface = RegistryApi;
    type Error = NoReply;
}

impl Pinned for Registry {}

impl Registry {
    fn holder(&self, interface: Fingerprint, key: &[u8]) -> Option<Peer> {
        self.claims
            .iter()
            .find(|(at, held, _)| *at == interface && held == key)
            .map(|(_, _, holder)| holder.clone())
    }

    fn locate(&self, interface: Fingerprint, key: &[u8]) -> Option<Peer> {
        self.holder(interface, key).or_else(|| {
            self.advertised
                .iter()
                .find(|(at, eligible, _, _)| {
                    *at == interface
                        && match eligible {
                            Eligible::AnyKey => true,
                            Eligible::Key(only) => only == key,
                        }
                })
                .map(|(_, _, peer, _)| peer.clone())
        })
    }
}

impl<C, R> Dispatch<C, R> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
    R: Respond<Advertise<Bytes>>
        + Respond<Claim<Bytes, Peer>>
        + Respond<Release<Bytes>>
        + Respond<Locate<Bytes, Peer>>
        + Send,
{
    fn access(_: &DirectoryRequest<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DirectoryRequest<Bytes, Peer>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let asking = cx.id().key().clone();
        match request {
            DirectoryRequest::Advertise(advert) => {
                self.advertised
                    .retain(|(at, _, peer, _)| !(*at == advert.interface && *peer == asking));
                if !advert.lease.is_zero() {
                    self.advertised.push((
                        advert.interface,
                        advert.eligible,
                        asking,
                        advert.version,
                    ));
                }
                Respond::<Advertise<Bytes>>::respond(responder, ());
            }
            DirectoryRequest::Claim(claim) => {
                let outcome = match self.holder(claim.interface, &claim.key) {
                    Some(holder) if holder != asking => Err(Claimed(holder)),
                    Some(_) => Ok(()),
                    None => {
                        self.claims.push((claim.interface, claim.key, asking));
                        Ok(())
                    }
                };
                Respond::<Claim<Bytes, Peer>>::respond(responder, outcome);
            }
            DirectoryRequest::Release(release) => {
                self.claims.retain(|(at, key, holder)| {
                    !(*at == release.interface && *key == release.key && *holder == asking)
                });
                Respond::<Release<Bytes>>::respond(responder, ());
            }
            DirectoryRequest::Locate(locate) => {
                let found = self.locate(locate.interface, &locate.key);
                Respond::<Locate<Bytes, Peer>>::respond(responder, found);
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: DirectoryRequest<Bytes, Peer>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, DirectoryRequest<Bytes, Peer>>> + Send
    {
        ready(Err(request))
    }
}

/// A silo's view of the shared registry: it asks as the silo `me`.
#[derive(Debug)]
struct View {
    me: Peer,
}

impl Grain for View {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = NoReply;
}

impl Pinned for View {}

impl<C, R> Dispatch<C, R> for View
where
    C: OnSilo<RegistryApi, Advertise<Bytes>>
        + OnSilo<RegistryApi, Claim<Bytes, Peer>>
        + OnSilo<RegistryApi, Release<Bytes>>
        + OnSilo<RegistryApi, Locate<Bytes, Peer>>
        + Send,
    R: Respond<Advertise<Bytes>>
        + Respond<Claim<Bytes, Peer>>
        + Respond<Release<Bytes>>
        + Respond<Locate<Bytes, Peer>>
        + Send,
{
    fn access(_: &DirectoryRequest<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DirectoryRequest<Bytes, Peer>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let me = self.me.clone();
        async move {
            match request {
                DirectoryRequest::Advertise(msg) => {
                    OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Advertise<Bytes>>::respond(responder, ());
                }
                DirectoryRequest::Claim(msg) => {
                    let outcome = OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Claim<Bytes, Peer>>::respond(responder, outcome);
                }
                DirectoryRequest::Release(msg) => {
                    OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Release<Bytes>>::respond(responder, ());
                }
                DirectoryRequest::Locate(msg) => {
                    let found = OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Locate<Bytes, Peer>>::respond(responder, found);
                }
            }
            Ok(())
        }
    }

    fn query(
        &self,
        request: DirectoryRequest<Bytes, Peer>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, DirectoryRequest<Bytes, Peer>>> + Send
    {
        ready(Err(request))
    }
}

/// What the silos carry across their gRPC links.
enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

/// A silo reached over gRPC.
struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self>,
    store: Host<StoreApi<Tally>, Self>,
    registry: Host<RegistryApi, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Config = SiloConfig;
    type Cluster = Grpc;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

impl Route<SpawnApi<SendTask>> for Node {
    fn host(&self) -> &Host<SpawnApi<SendTask>, Self> {
        &self.spawner
    }
}

impl Route<TallyApi> for Node {
    fn host(&self) -> &Host<TallyApi, Self> {
        &self.tallies
    }
}

impl Route<StoreApi<Tally>> for Node {
    fn host(&self) -> &Host<StoreApi<Tally>, Self> {
        &self.store
    }
}

impl Route<RegistryApi> for Node {
    fn host(&self) -> &Host<RegistryApi, Self> {
        &self.registry
    }
}

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

fn listener() -> Listener {
    let config = TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build();
    Listener::bind(&config, teatro_tokio::entropy).unwrap()
}

/// A silo known to its cluster as `me`, not yet started, sharing the store
/// and registry of `shared` when given.
fn node(me: Peer, hosts: bool, shared: Option<&'static Node>) -> (&'static Node, Boot<Node>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let store = shared
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), MemoryStore::<Tally>::default()));
    let registry = shared
        .and_then(|other| other.registry.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), Registry::default()));
    let settings = TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build();
    let links = shared::pin_all(&mut boot, config(), TonicLink::new(me.clone(), &settings));
    let directory = shared::pin_all(&mut boot, config(), View { me: me.clone() });
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, config())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, config())
    };
    let mut exposed = Exposed::new();
    if hosts {
        shared::expose::<TallyApi, Node>(&mut exposed);
    }
    let joining = Joining {
        me,
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining, exposed);
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder()
            .response_timeout(RESPONSE_TIMEOUT)
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        registry,
        network: Some(network),
    }));
    (silo, boot)
}

/// Start `silo` and serve its frames over gRPC.
fn serve(silo: &'static Node, boot: Boot<Node>, listener: Listener) -> Running<Node> {
    let running = boot.start(silo).unwrap();
    tokio::spawn(listener.serve(silo, core::future::pending()));
    running
}

/// Two silos serving each other; `left_hosts` and `right_hosts` say which
/// host tallies.
fn pair(left_hosts: bool, right_hosts: bool) -> (Client<Node>, Client<Node>) {
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = node(left_ear.me().clone(), left_hosts, None);
    let (right, right_boot) = node(right_ear.me().clone(), right_hosts, Some(left));
    let _left = serve(left, left_boot, left_ear);
    let _right = serve(right, right_boot, right_ear);
    (Client::new(left), Client::new(right))
}

async fn ask<M>(client: Client<Node>, key: u32, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

/// Whether the registry learnt of a silo hosting tallies in time.
async fn advertised(client: Client<Node>, asking: &Peer) -> bool {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &0, &mut buf).unwrap();
    let key = Bytes::copy_from_slice(&buf[..written]);
    for _ in 0..200 {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, key.clone());
        let found = match client
            .request(&GrainId::<RegistryApi>::new(asking.clone()), locate)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(NoReply),
        };
        if matches!(found, Ok(Some(_))) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) -> bool {
    for _ in 0..200 {
        if check().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

fn anyone() -> Peer {
    Peer {
        endpoint: "test".to_owned(),
        incarnation: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_grains_on_other_silos() {
    let (left, right) = pair(false, true);
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    assert_eq!(ask(left, 7, Bump(2)).await, Ok(2));
    assert_eq!(ask(left, 7, Bump(3)).await, Ok(5));
    assert_eq!(ask(right, 7, Read).await, Ok((5, 1)));
    assert_eq!(ask(left, 7, Read).await, Ok((5, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_reach_other_silos() {
    let (left, right) = pair(false, true);
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    let sent = left.post(&GrainId::<TallyApi>::new(8), Bump(3)).await;
    assert!(sent.is_ok(), "the message was not delivered");
    assert!(eventually(|| async { ask(right, 8, Read).await == Ok((3, 1)) }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos() {
    let (left, right) = pair(true, true);
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    for key in 0..16 {
        let (from_left, from_right) =
            tokio::join!(ask(left, key, Bump(1)), ask(right, key, Bump(1)));
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(left, key, Read).await, Ok((2, 1)));
        assert_eq!(ask(right, key, Read).await, Ok((2, 1)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_for_an_earlier_incarnation_are_refused() {
    let (left_ear, right_ear) = (listener(), listener());
    let mut earlier = right_ear.me().clone();
    earlier.incarnation = earlier.incarnation.wrapping_add(1);
    let (left, left_boot) = node(left_ear.me().clone(), false, None);
    let (right, right_boot) = node(earlier, true, Some(left));
    let _left = serve(left, left_boot, left_ear);
    let _right = serve(right, right_boot, right_ear);
    let (left, right) = (Client::new(left), Client::new(right));
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    let asked = Instant::now();
    assert_eq!(ask(left, 3, Bump(1)).await, Err(NoReply));
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(ask(right, 3, Read).await, Ok((0, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_unreachable_silos_answer_no_reply_early() {
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = node(left_ear.me().clone(), false, None);
    let (right, right_boot) = node(right_ear.me().clone(), true, Some(left));
    drop(right_ear);
    let _left = serve(left, left_boot, left_ear);
    let _right = right_boot.start(right).unwrap();
    let left = Client::new(left);
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    let asked = Instant::now();
    assert_eq!(ask(left, 3, Bump(1)).await, Err(NoReply));
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
    let asked = Instant::now();
    assert_eq!(ask(left, 3, Bump(1)).await, Err(NoReply));
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
}
