//! Two silos on a multi-thread runtime, hosting `Send` grains and reaching
//! each other through channel-backed links, with frames encoded by postcard.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Receive;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TraceContext;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Exposed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::conformance::KitClaims;
use teatro_silo::conformance::KitClaimsApi;
use teatro_silo::conformance::KitDirectory;
use teatro_silo::conformance::KitLink;
use teatro_silo::conformance::KitPeer;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::StdChannels;
use teatro_tokio::Tokio;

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
    const NAME: &'static str = "pool.tally.bump";
    type Reply = u32;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Read;

impl Message for Read {
    const NAME: &'static str = "pool.tally.read";
    type Reply = (u32, u32);
}

/// A counter that also counts its activations, which it learns of from
/// [`Activated`]: a message no codec encodes.
enum TallyApi {}

impl GrainInterface for TallyApi {
    const NAME: &'static str = "pool.tally";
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

const LEFT: KitPeer = 1;
const RIGHT: KitPeer = 2;

/// What the pool's silos carry across links.
enum PoolCluster {}

impl Cluster for PoolCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

/// A silo of the pool.
struct Pool {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self>,
    store: Host<StoreApi<Tally>, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Pool {
    type Binding = Tokio;
    type Cluster = PoolCluster;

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

impl Route<SpawnApi<SendTask>> for Pool {
    fn host(&self) -> &Host<SpawnApi<SendTask>, Self> {
        &self.spawner
    }
}

impl Route<TallyApi> for Pool {
    fn host(&self) -> &Host<TallyApi, Self> {
        &self.tallies
    }
}

impl Route<StoreApi<Tally>> for Pool {
    fn host(&self) -> &Host<StoreApi<Tally>, Self> {
        &self.store
    }
}

impl Route<KitClaimsApi> for Pool {
    fn host(&self) -> &Host<KitClaimsApi, Self> {
        &self.claims
    }
}

type Frames = <StdChannels as Channels>::Sender<Receive<Vec<u8>, KitPeer>>;
type Inbox = <StdChannels as Channels>::Receiver<Receive<Vec<u8>, KitPeer>>;

/// A silo of the pool, not yet started, sharing the store and directory
/// backend of `shared` when given.
fn member(
    binding: Tokio,
    me: KitPeer,
    hosts: bool,
    shared: Option<&'static Pool>,
    peers: Vec<(KitPeer, Frames)>,
) -> (&'static Pool, Boot<Pool>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let store = shared
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), MemoryStore::<Tally>::default()));
    let claims = shared
        .and_then(|other| other.claims.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), KitClaims::default()));
    let links = shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, config(), KitDirectory::new(me));
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, config())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, config())
    };
    let mut exposed = Exposed::new();
    if hosts {
        shared::expose::<TallyApi, Pool>(&mut exposed);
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
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        claims,
        network: Some(network),
    }));
    (silo, boot)
}

/// Deliver every frame arriving on `frames` to `silo`.
fn read(silo: &'static Pool, mut frames: Inbox) {
    tokio::spawn(async move {
        let client = Client::new(silo);
        while let Some(Receive { from, frame }) =
            poll_fn(|cx| StdChannels::poll_recv(&mut frames, cx)).await
        {
            let _refused = client.receive(from, frame).await;
        }
    });
}

/// Two started silos; `left_hosts` and `right_hosts` say which host
/// tallies.
fn pool(left_hosts: bool, right_hosts: bool) -> (Client<Pool>, Client<Pool>) {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = StdChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let (left, left_boot) = member(binding.clone(), LEFT, left_hosts, None, peers());
    let (right, right_boot) = member(binding, RIGHT, right_hosts, Some(left), peers());
    let _left_running = left_boot.start(left).unwrap();
    let _right_running = right_boot.start(right).unwrap();
    read(left, left_frames);
    read(right, right_frames);
    (Client::new(left), Client::new(right))
}

async fn ask<M>(client: Client<Pool>, key: u32, msg: M) -> Result<M::Reply, NoReply>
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

/// Whether the directory learnt of a silo hosting tallies in time.
async fn advertised(client: Client<Pool>) -> bool {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &0, &mut buf).unwrap();
    let key = buf[..written].to_vec();
    for _ in 0..200 {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, key.clone());
        let found = match client
            .request(&GrainId::<KitClaimsApi>::new(LEFT), locate)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_send_grains_on_other_silos() {
    let (left, right) = pool(false, true);
    assert!(advertised(left).await, "no silo advertised tallies");
    assert_eq!(ask(left, 7, Bump(2)).await, Ok(2));
    assert_eq!(ask(left, 7, Bump(3)).await, Ok(5));
    assert_eq!(ask(right, 7, Read).await, Ok((5, 1)));
    assert_eq!(ask(left, 7, Read).await, Ok((5, 1)));
}

/// Silos hand back the trace context of a message whether or not they trace it,
/// so clusters may mix both kinds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_carry_the_trace_context_of_their_call() {
    let trace = Some(TraceContext {
        trace: NonZeroU128::MAX,
        span: NonZeroU64::MIN,
        flags: 1,
    });
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, mut left_frames) = StdChannels::channel(Capacity::Unbounded);
    let (silo, boot) = member(binding, RIGHT, true, None, vec![(LEFT, to_left)]);
    let _running = boot.start(silo).unwrap();
    let mut buf = [0; 16];
    let written = Encode::<u32>::encode(&Postcard, &7, &mut buf).unwrap();
    let key = buf[..written].to_vec();
    let written = Encode::<Bump>::encode(&Postcard, &Bump(2), &mut buf).unwrap();
    let call = Frame {
        header: Header {
            interface: Fingerprint::interface::<TallyApi>(),
            version: 1,
            message: Fingerprint::message::<Bump>(),
            kind: Kind::Call(9),
            ttl: None,
            hops: 0,
            trace,
        },
        key,
        payload: buf[..written].to_vec(),
        continuation: None,
        peer: None,
    };
    assert!(Client::new(silo).receive(LEFT, call).await.is_ok());
    let answered = poll_fn(|cx| StdChannels::poll_recv(&mut left_frames, cx));
    let Receive { frame, .. } = tokio::time::timeout(Duration::from_secs(2), answered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.header.kind, Kind::Reply(9));
    assert_eq!(frame.header.trace, trace);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_grains_have_one_activation_across_silos() {
    let (left, right) = pool(true, true);
    assert!(advertised(left).await, "no silo advertised tallies");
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
