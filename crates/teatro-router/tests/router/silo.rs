//! A border silo for the scenarios: counters inside the domain, the
//! router's plugs and session shards, on a work-stealing tokio binding.

use alloc::sync::Arc;
use core::convert::Infallible;
use core::future::Future;
use core::time::Duration;
use std::collections::HashMap;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Also;
use teatro::runtime::Fingerprint;
use teatro::runtime::Postcard;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::SpawnApi;
use teatro_router::Answer;
use teatro_router::AuthenticateApi;
use teatro_router::Authenticated;
use teatro_router::AuthorizeApi;
use teatro_router::Close;
use teatro_router::Credentials;
use teatro_router::Exports;
use teatro_router::Inbound;
use teatro_router::OutsideFrame;
use teatro_router::Refresh;
use teatro_router::RouterConfig;
use teatro_router::SessionKey;
use teatro_router::SessionsApi;
use teatro_router::Subject;
use teatro_router::sessions;
use teatro_router::shard_of;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::runtime::Handle as Runtime;
use tokio::sync::mpsc;

/// Counters inside the domain, one per key.
#[teatro::interface(
    name = "test.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
pub(crate) trait CounterApi {
    /// Add `n` and answer the new count.
    fn add(n: u32) -> u32;
    /// Answer the count.
    #[query]
    fn get() -> u32;
    /// Answer once the test opens the gate, with what it put through.
    fn hold() -> u32;
    /// Set the count to zero. Never exported.
    fn reset();
}

/// What a counter was sent: its key and the message's name.
pub(crate) type Seen = (u32, &'static str);

/// Every counter, in one pinned grain that tells the test what reaches it.
#[derive(Dispatch)]
pub(crate) struct Counters {
    counts: HashMap<u32, u32>,
    seen: mpsc::UnboundedSender<Seen>,
    gate: mpsc::UnboundedReceiver<u32>,
}

impl Grain for Counters {
    type Interface = CounterApi;
    type Error = Infallible;
}

impl Pinned for Counters {}

impl Counters {
    fn saw<C: Activation<Interface = CounterApi>>(&self, cx: &C, name: &'static str) -> u32 {
        let key = *cx.id().key();
        let _test_gone = self.seen.send((key, name));
        key
    }
}

impl<C: Activation<Interface = CounterApi> + Send> Handle<Add, C> for Counters {
    fn handle(
        &mut self,
        msg: Add,
        cx: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> + Send {
        let key = self.saw(cx, Add::NAME);
        let count = self.counts.entry(key).or_default();
        *count += msg.n;
        core::future::ready(Ok(*count))
    }
}

impl<C: Activation<Interface = CounterApi> + Send> Query<Get, C> for Counters {
    fn query(&self, _: Get, cx: &mut C) -> impl Future<Output = Result<u32, Infallible>> + Send {
        let key = self.saw(cx, Get::NAME);
        core::future::ready(Ok(self.counts.get(&key).copied().unwrap_or_default()))
    }
}

impl<C: Activation<Interface = CounterApi> + Send> Handle<Hold, C> for Counters {
    fn handle(
        &mut self,
        _: Hold,
        cx: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> + Send {
        self.saw(cx, Hold::NAME);
        async move { Ok(self.gate.recv().await.unwrap_or_default()) }
    }
}

impl<C: Activation<Interface = CounterApi> + Send> Handle<Reset, C> for Counters {
    fn handle(
        &mut self,
        _: Reset,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let key = self.saw(cx, Reset::NAME);
        self.counts.remove(&key);
        core::future::ready(Ok(()))
    }
}

/// The time on the border's wall clock when its binding started: a fixed
/// instant, so tokens can be minted for it.
pub(crate) const EPOCH: Duration = Duration::from_hours(500_000);

/// A border silo of the domain.
pub(crate) struct Edge {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Host<CounterApi, Self>,
    authenticate: Host<AuthenticateApi, Self>,
    authorize: Host<AuthorizeApi, Self>,
    sessions: Host<SessionsApi<TokioChannels>, Self>,
    /// The router's settings.
    pub(crate) router: RouterConfig,
}

impl Silo for Edge {
    type Binding = Tokio;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl Clock for Edge {
    type Instant = Duration;

    fn now(&self) -> Duration {
        EPOCH + self.binding.now()
    }
}

macro_rules! route {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl Route<$interface> for Edge {
                type Mail = <$interface as GrainInterface>::Request;
                type Implements = Also<$interface, Infallible>;

                fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
                    match request {
                        Also::Here(request) => request,
                        Also::There(never) => match never {},
                    }
                }

                fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
                    Also::Here(mail)
                }

                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

route!(
    SpawnApi<SendTask> => spawner,
    CounterApi => counters,
    AuthenticateApi => authenticate,
    AuthorizeApi => authorize,
    SessionsApi<TokioChannels> => sessions,
);

/// What the border exports: calls of `add`, `get` and `hold` and one-way
/// `add`, never `reset`.
pub(crate) fn exports() -> Exports<Edge> {
    Exports::new()
        .call::<CounterApi, Add, _>(Postcard)
        .call::<CounterApi, Get, _>(Postcard)
        .call::<CounterApi, Hold, _>(Postcard)
        .send::<CounterApi, Add, _>(Postcard)
}

/// A started border, and what its counters saw.
pub(crate) struct Started {
    /// The silo.
    pub(crate) silo: &'static Edge,
    /// What reached a counter, in order.
    pub(crate) seen: mpsc::UnboundedReceiver<Seen>,
    /// Opens the gate of `hold` once per value.
    pub(crate) gate: mpsc::UnboundedSender<u32>,
    /// What the border exports.
    pub(crate) exports: Arc<Exports<Edge>>,
}

impl Started {
    /// What reached a counter since last asked.
    pub(crate) fn seen(&mut self) -> Vec<Seen> {
        let mut seen = Vec::new();
        while let Ok(one) = self.seen.try_recv() {
            seen.push(one);
        }
        seen
    }

    /// Hand `frame` to the session `session`, with `token` as its
    /// credentials, and wait for its answer: `None` when the router dropped
    /// it unanswered.
    pub(crate) async fn submit(
        &self,
        session: &str,
        token: Option<&str>,
        frame: OutsideFrame,
    ) -> Option<Answer> {
        let answer = self.post(session, token, frame).await;
        recv(answer).await
    }

    /// [`submit`](Self::submit), without waiting for the answer.
    pub(crate) async fn post(
        &self,
        session: &str,
        token: Option<&str>,
        frame: OutsideFrame,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        let (answer, answered) = TokioChannels::channel(Capacity::ONE);
        let session = SessionKey(session.as_bytes().to_vec());
        let shard = shard_of(&session, self.silo.router.session_shards);
        let inbound = Inbound::<TokioChannels> {
            session,
            credentials: token.map(|token| Credentials::bearer(token.as_bytes().to_vec())),
            frame,
            answer,
        };
        let posted = Client::new(self.silo)
            .post(&GrainId::<SessionsApi<TokioChannels>>::new(shard), inbound)
            .await;
        assert!(posted.is_ok(), "the shard took no frame");
        answered
    }

    /// Refresh the session `session` with `token`.
    pub(crate) async fn refresh(&self, session: &str, token: &str) -> Option<Answer> {
        let (answer, answered) = TokioChannels::channel(Capacity::ONE);
        let session = SessionKey(session.as_bytes().to_vec());
        let shard = shard_of(&session, self.silo.router.session_shards);
        let refresh = Refresh::<TokioChannels> {
            session,
            credentials: Credentials::bearer(token.as_bytes().to_vec()),
            extends: true,
            answer,
        };
        let posted = Client::new(self.silo)
            .post(&GrainId::<SessionsApi<TokioChannels>>::new(shard), refresh)
            .await;
        assert!(posted.is_ok(), "the shard took no refresh");
        recv(answered).await
    }

    /// Close the session `session`.
    pub(crate) async fn close(&self, session: &str) {
        let session = SessionKey(session.as_bytes().to_vec());
        let shard = shard_of(&session, self.silo.router.session_shards);
        let posted = Client::new(self.silo)
            .post(
                &GrainId::<SessionsApi<TokioChannels>>::new(shard),
                Close { session },
            )
            .await;
        assert!(posted.is_ok(), "the shard took no close");
    }

    /// Tell the shard of `session` that its request `ticket` established
    /// `subject`, as the shard's own task does.
    pub(crate) async fn authenticated(&self, session: &str, ticket: u64, subject: Subject) {
        let session = SessionKey(session.as_bytes().to_vec());
        let shard = shard_of(&session, self.silo.router.session_shards);
        let answer = Authenticated {
            session,
            ticket,
            subject: Some(subject),
        };
        let posted = Client::new(self.silo)
            .post(&GrainId::<SessionsApi<TokioChannels>>::new(shard), answer)
            .await;
        assert!(posted.is_ok(), "the shard took no answer");
    }
}

/// The answer on `answered`, or `None` once its sender is gone.
pub(crate) async fn recv(
    mut answered: <TokioChannels as Channels>::Receiver<Answer>,
) -> Option<Answer> {
    TokioChannels::recv(&mut answered).await
}

/// Start a border on the current runtime with `router` settings, whose
/// authentication and authorisation plugs `plugs` hosts.
pub(crate) fn start(
    router: RouterConfig,
    plugs: impl FnOnce(&mut Boot<Edge>) -> (Host<AuthenticateApi, Edge>, Host<AuthorizeApi, Edge>),
) -> Started {
    start_with(router, HostConfig::default(), plugs)
}

/// [`start`], with the counters hosted with `hosted`.
pub(crate) fn start_with(
    router: RouterConfig,
    hosted: HostConfig,
    plugs: impl FnOnce(&mut Boot<Edge>) -> (Host<AuthenticateApi, Edge>, Host<AuthorizeApi, Edge>),
) -> Started {
    let (seen, seen_rx) = mpsc::unbounded_channel();
    let (gate, gate_rx) = mpsc::unbounded_channel();
    let mut boot = Boot::new();
    let counters = Counters {
        counts: HashMap::new(),
        seen,
        gate: gate_rx,
    };
    let exports = Arc::new(exports());
    let (authenticate, authorize) = plugs(&mut boot);
    let silo = Box::leak(Box::new(Edge {
        binding: Tokio::new(Runtime::current()),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        counters: shared::pin_all(&mut boot, hosted, counters),
        authenticate,
        authorize,
        sessions: shared::pin(&mut boot, HostConfig::default(), sessions(router, &exports)),
        router,
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    Started {
        silo,
        seen: seen_rx,
        gate,
        exports,
    }
}

/// A frame from outside for counter `key`, carrying `msg` as `kind`.
pub(crate) fn frame<M: Message + Serialize>(key: u32, kind: Kind, msg: &M) -> OutsideFrame {
    Frame {
        header: Header {
            interface: Fingerprint::interface::<CounterApi>(),
            version: CounterApi::VERSION,
            message: Fingerprint::message::<M>(),
            kind,
            ttl: None,
            hops: 0,
            trace: None,
        },
        key: encoded(&key),
        payload: encoded(msg),
        continuation: None,
        peer: None,
    }
}

/// A call from outside of counter `key` with `msg`.
pub(crate) fn call<M: Message + Serialize>(key: u32, msg: &M) -> OutsideFrame {
    frame(key, Kind::Call(1), msg)
}

/// `value` in the border's codec.
pub(crate) fn encoded<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).unwrap_or_default()
}

/// The reply `value`, as the router answers it.
pub(crate) fn replied<T: Serialize>(value: &T) -> Answer {
    Answer::Replied(encoded(value))
}

/// A continuation sending an outcome to counter `key` as `add`.
pub(crate) fn continuation(key: u32) -> Continuation<Vec<u8>> {
    Continuation {
        interface: Fingerprint::interface::<CounterApi>(),
        version: CounterApi::VERSION,
        key: encoded(&key),
        message: Fingerprint::message::<Add>(),
        context: Vec::new(),
    }
}
