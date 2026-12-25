//! Two silos on a multi-thread runtime, hosting `Send` grains and reaching
//! each other through channel-backed links, with frames encoded by postcard.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;

use futures_util::FutureExt as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_sdk::trace::SpanData;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
use teatro::ChannelId;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Refusal;
use teatro::Settled;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Entry;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Progress;
use teatro::system::Receive;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TraceContext;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitFrames;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::KitReceipt;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::NotStarted;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tracing::Instrument as _;
use tracing_subscriber::layer::SubscriberExt as _;

/// A counter that also counts its activations, which it learns of from
/// [`Activated`]: a message no codec encodes.
#[teatro::interface(
    name = "pool.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait TallyApi {
    fn bump(by: u32) -> u32;
    #[query]
    fn read() -> (u32, u32);
    #[silo_only]
    fn peek() -> u32;
}

#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(LifecycleApi)]
struct Tally {
    count: u32,
    activations: u32,
    settled: Settled,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {
    fn settled(&mut self) -> Option<&mut Settled> {
        Some(&mut self.settled)
    }
}

impl<C> Handle<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        self.count += by;
        ready(Ok(self.count))
    }
}

impl<C> Handle<Peek, C> for Tally {
    fn handle(&mut self, _: Peek, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.count))
    }
}

impl<C> Handle<Activated, C> for Tally {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

impl<C> Query<Read, C> for Tally {
    fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        ready(Ok((self.count, self.activations)))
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
    tallies: Host<TallyApi, Self, <Tally as Interfaces>::Mailbox>,
    store: Host<StoreApi<Tally>, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Pool {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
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

teatro_silo::routes!(Pool {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    KitClaimsApi => claims,
});
teatro_silo::tasks!(Pool {
    virtual Tally,
    pinned KitClaims,
    pinned KitLink<Tokio>,
    pinned KitDirectory,
});

type Frames = KitFrames<Tokio>;
type Inbox = <TokioChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, KitReceipt<Tokio>)>;

/// A silo of the pool, not yet started, sharing the store and directory
/// backend of `shared` when given.
fn member(
    binding: Tokio,
    me: KitPeer,
    hosts: bool,
    shared: Option<&'static Pool>,
    peers: Vec<(KitPeer, Frames)>,
    spawns: bool,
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
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining);
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .build(),
        spawner: if spawns {
            shared::spawner(&mut boot, config())
        } else {
            Host::nothing()
        },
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
        while let Some((Receive { from, frame }, receipt)) =
            poll_fn(|cx| TokioChannels::poll_recv(&mut frames, cx)).await
        {
            tokio::spawn(async move {
                let taken = Client::new(silo).receive(from, frame).await;
                let _sender_gone = TokioChannels::try_send(&receipt, taken.map(|()| None));
            });
        }
    });
}

/// Two started silos; `left_hosts` and `right_hosts` say which host
/// tallies.
fn pool(left_hosts: bool, right_hosts: bool) -> (Client<Pool>, Client<Pool>) {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
    let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
    let (left, left_boot) = member(binding.clone(), LEFT, left_hosts, None, peers(), true);
    let (right, right_boot) = member(binding, RIGHT, right_hosts, Some(left), peers(), true);
    let _left_running = left_boot.start(left).unwrap();
    let _right_running = right_boot.start(right).unwrap();
    read(left, left_frames);
    read(right, right_frames);
    (Client::new(left), Client::new(right))
}

async fn ask<M>(client: &Client<Pool>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

/// Whether the directory learnt of a silo hosting tallies in time.
async fn advertised(client: &Client<Pool>) -> bool {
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
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        if matches!(found, Ok(Located::At(_))) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_send_grains_on_other_silos() {
    let (left, right) = pool(false, true);
    assert!(advertised(&left).await, "no silo advertised tallies");
    assert_eq!(ask(&left, 7, Bump { by: 2 }).await, Ok(2));
    assert_eq!(ask(&left, 7, Bump { by: 3 }).await, Ok(5));
    assert_eq!(ask(&right, 7, Read).await, Ok((5, 1)));
    assert_eq!(ask(&left, 7, Read).await, Ok((5, 1)));
}

/// An attempt handed over on any thread runs once, also when it comes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attempts_run_once_from_any_thread() {
    let (left, _right) = pool(true, false);
    let mut payload = vec![0; 8];
    let written = Encode::<Bump>::encode(&Postcard, &Bump { by: 2 }, &mut payload).unwrap();
    payload.truncate(written);
    let attempt = Attempt {
        channel: ChannelId::from_bytes([7; 16]),
        limit: Duration::from_secs(60),
        entries: vec![Entry {
            position: 1,
            message: Fingerprint::message::<Bump>(),
            payload,
            ttl: None,
        }],
    };
    for _ in 0..2 {
        let (client, attempt) = (left.clone(), attempt.clone());
        let attempting = async move { client.attempt(&GrainId::<TallyApi>::new(7), attempt).await };
        let progress = tokio::spawn(attempting).await.unwrap();
        let settled = Progress {
            settled: Some(1),
            ..Progress::default()
        };
        assert_eq!(progress, Some(settled));
    }
    assert_eq!(ask(&left, 7, Read).await, Ok((2, 1)));
}

/// A call that may not leave its silo reaches a grain there, and comes back
/// at once from one that another silo holds, whether its silo could host it
/// or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_delivered_on_its_silo_never_leaves_it() {
    for left_hosts in [true, false] {
        let (left, right) = pool(left_hosts, true);
        assert!(advertised(&left).await, "no silo advertised tallies");
        let bump = async |silo: &Client<Pool>, by| {
            let tally = GrainId::<TallyApi>::new(7);
            let taken = silo.deliver_call(&tally, Bump { by }).await;
            match taken {
                Ok(awaiting) => Ok(awaiting.reply().await),
                Err(undelivered) => Err(undelivered.into_message()),
            }
        };
        assert_eq!(bump(&right, 2).await, Ok(Ok(2)));
        assert_eq!(bump(&left, 3).await, Err(Bump { by: 3 }));
        assert_eq!(bump(&right, 4).await, Ok(Ok(6)));
    }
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
    let (to_left, mut left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (silo, boot) = member(binding, RIGHT, true, None, vec![(LEFT, to_left)], true);
    let _running = boot.start(silo).unwrap();
    let mut buf = [0; 16];
    let written = Encode::<u32>::encode(&Postcard, &7, &mut buf).unwrap();
    let key = buf[..written].to_vec();
    let written = Encode::<Bump>::encode(&Postcard, &Bump { by: 2 }, &mut buf).unwrap();
    let call = Frame {
        header: Header {
            interface: Fingerprint::interface::<TallyApi>(),
            version: 1,
            message: Fingerprint::message::<Bump>(),
            kind: Kind::Call(9),
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace,
        },
        key,
        payload: buf[..written].to_vec(),
        continuation: None,
        peer: None,
        id: None,
    };
    assert!(Client::new(silo).receive(LEFT, call).await.is_ok());
    let answered = poll_fn(|cx| TokioChannels::poll_recv(&mut left_frames, cx));
    let (Receive { frame, .. }, _) = tokio::time::timeout(Duration::from_secs(2), answered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.header.kind, Kind::Reply(9));
    assert_eq!(frame.header.trace, trace);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_grains_have_one_activation_across_silos() {
    let (left, right) = pool(true, true);
    assert!(advertised(&left).await, "no silo advertised tallies");
    for key in 0..16 {
        let (from_left, from_right) = tokio::join!(
            ask(&left, key, Bump { by: 1 }),
            ask(&right, key, Bump { by: 1 })
        );
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(&left, key, Read).await, Ok((2, 1)));
        assert_eq!(ask(&right, key, Read).await, Ok((2, 1)));
    }
}

/// A `#[silo_only]` message cannot be sent to a grain on another silo, so a
/// frame naming one is a peer's mistake: the silo refuses the call
/// rather than serving it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_with_silo_only_messages_from_other_silos_are_refused() {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (to_left, mut left_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (silo, boot) = member(binding, RIGHT, true, None, vec![(LEFT, to_left)], true);
    let _running = boot.start(silo).unwrap();
    let mut buf = [0; 16];
    let written = Encode::<u32>::encode(&Postcard, &7, &mut buf).unwrap();
    let call = Frame {
        header: Header {
            interface: Fingerprint::interface::<TallyApi>(),
            version: 1,
            message: Fingerprint::message::<Peek>(),
            kind: Kind::Call(9),
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: buf[..written].to_vec(),
        payload: Vec::new(),
        continuation: None,
        peer: None,
        id: None,
    };
    assert!(Client::new(silo).receive(LEFT, call).await.is_ok());
    let answered = poll_fn(|cx| TokioChannels::poll_recv(&mut left_frames, cx));
    let (Receive { frame, .. }, _receipt) = tokio::time::timeout(Duration::from_secs(2), answered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        frame.header.kind,
        Kind::NoReply(9, CallError::Refused(Refusal::Other))
    );
}

fn is_bump(span: &SpanData) -> bool {
    span.attributes
        .iter()
        .any(|at| at.key.as_str() == "request" && at.value.as_str() == "pool.tally.bump")
}

/// What the silos of the pool exported of the message to the tally `key`,
/// once the turn it caused on the right silo ended.
async fn exported(exporter: &InMemorySpanExporter, key: u32) -> Option<Vec<SpanData>> {
    let has = |span: &SpanData, name: &str, value: &str| {
        span.attributes
            .iter()
            .any(|at| at.key.as_str() == name && at.value.as_str() == value)
    };
    let key = key.to_string();
    let of_key = |span: &SpanData| has(span, "key", &key);
    for _ in 0..200 {
        let spans: Vec<_> = exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .filter(of_key)
            .collect();
        if spans
            .iter()
            .any(|span| span.name == "receive" && is_bump(span))
        {
            return Some(spans);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    None
}

/// Silos that implement no trace hook link their spans when the
/// `opentelemetry` feature is on: the turn on the right silo descends from
/// the span of the message sent from the left one, calls and one-way sends
/// alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turns_on_other_silos_continue_the_trace_of_their_message() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    tracing::subscriber::set_global_default(subscriber).unwrap();
    let (left, _right) = pool(false, true);
    assert!(advertised(&left).await, "no silo advertised tallies");

    let caller = tracing::info_span!(parent: None, "caller");
    assert_eq!(
        ask(&left, 4001, Bump { by: 1 }).instrument(caller).await,
        Ok(1)
    );
    let spans = exported(&exporter, 4001).await.unwrap();
    let sent = spans.iter().find(|span| span.name == "ask").unwrap();
    let turn = spans
        .iter()
        .find(|span| span.name == "receive" && span.span_context.is_valid() && is_bump(span))
        .unwrap();
    assert_eq!(turn.span_context.trace_id(), sent.span_context.trace_id());
    assert_eq!(turn.parent_span_id, sent.span_context.span_id());

    let caller = tracing::info_span!(parent: None, "caller");
    let posted = left
        .post(&GrainId::<TallyApi>::new(4002), Bump { by: 1 })
        .instrument(caller)
        .await;
    assert!(posted.is_ok());
    let spans = exported(&exporter, 4002).await.unwrap();
    let sent = spans.iter().find(|span| span.name == "tell").unwrap();
    let turn = spans
        .iter()
        .find(|span| span.name == "receive" && span.span_context.is_valid() && is_bump(span))
        .unwrap();
    assert_eq!(turn.span_context.trace_id(), sent.span_context.trace_id());
    assert_eq!(turn.parent_span_id, sent.span_context.span_id());
    provider.shutdown().unwrap();
}

/// A silo of `Send` grains needs a spawner to join a cluster too.
#[tokio::test]
async fn a_send_silo_in_a_cluster_needs_a_spawner() {
    let binding = Tokio::new(tokio::runtime::Handle::current());
    let (silo, boot) = member(binding.clone(), LEFT, true, None, Vec::new(), false);
    assert_eq!(boot.start(silo).err(), Some(NotStarted::NoSpawner));
    let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, Vec::new());
    let claims = GrainId::<KitClaimsApi>::new(LEFT);
    let asked = Client::new(silo).request(&claims, locate).now_or_never();
    assert!(matches!(asked, Some(Err(_))), "a grain started");

    let (silo, boot) = member(binding, LEFT, true, None, Vec::new(), true);
    assert!(boot.start(silo).is_ok());
}
