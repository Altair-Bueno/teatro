//! A border silo for the scenarios: counters inside the domain, the
//! router's plugs and session shards, on a work-stealing tokio binding.

use alloc::rc::Rc;
use alloc::sync::Arc;
use core::convert::Infallible;
use core::future::Future;
use core::pin::Pin;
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
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::SpawnApi;
use teatro::system::Wanted;
use teatro_postcard::Postcard;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authorize::AttributeTable;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::RulePolicy;
use teatro_router::border::Exports;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::border::pin_sessions;
use teatro_router::front::Answer;
use teatro_router::front::Border;
use teatro_router::front::ChannelsOf;
use teatro_router::front::Close;
use teatro_router::front::Inbound;
use teatro_router::front::OutsideFrame;
use teatro_router::front::Refresh;
use teatro_router::front::Report;
use teatro_router::front::SessionKey;
use teatro_router::front::shard_of;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Spawn;
use teatro_silo::Standalone;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::runtime::Handle as Runtime;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

/// Counters inside the domain, one per key.
#[teatro::interface(
    name = "test.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
pub trait CounterApi {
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
pub type Seen = (u32, &'static str);

/// Every counter, in one pinned grain that tells the test what reaches it.
#[derive(Dispatch)]
pub struct Counters {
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
    /// Counters at zero that tell the test on `seen` what reaches them, and
    /// wait for `gate` to hold no longer.
    pub fn new(seen: mpsc::UnboundedSender<Seen>, gate: mpsc::UnboundedReceiver<u32>) -> Self {
        Self {
            counts: HashMap::new(),
            seen,
            gate,
        }
    }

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

/// A wait on a clock that stands still: it lapses when the test says so.
pub struct Wait {
    /// For how long the border meant to wait.
    pub wanted: Duration,
    lapse: oneshot::Sender<()>,
    dropped: oneshot::Receiver<Infallible>,
}

impl Wait {
    /// Whether the border no longer waits, as when what it waited for came
    /// first.
    pub fn is_over(&mut self) -> bool {
        self.dropped.try_recv() == Err(oneshot::error::TryRecvError::Closed)
    }

    /// Wait until the border no longer does.
    pub async fn over(self) {
        let _dropped = self.dropped.await;
    }

    /// Let the time pass, and wait until the border noticed.
    pub async fn lapse(self) {
        assert!(self.lapse.send(()).is_ok(), "the border waits no longer");
        let _dropped = self.dropped.await;
    }
}

/// The tokio binding, on the runtime's clock, or on one that stands still
/// and hands every wait to the test.
pub struct Timed {
    tokio: Tokio,
    still: Option<mpsc::UnboundedSender<Wait>>,
    /// Takes tasks while there is room here.
    room: mpsc::Sender<()>,
    /// Runs tasks at once while there is room here.
    prompt: mpsc::Sender<()>,
    /// Where the others go.
    late: mpsc::UnboundedSender<SendTask>,
}

impl Timed {
    /// On the current runtime, and on its clock.
    pub fn running() -> Self {
        Self {
            tokio: Tokio::new(Runtime::current()),
            still: None,
            room: mpsc::channel(1).0,
            prompt: mpsc::channel(1).0,
            late: mpsc::unbounded_channel().0,
        }
    }
}

impl Binding for Timed {
    type Channels = TokioChannels;
    type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

    fn now(&self) -> Duration {
        match &self.still {
            Some(_) => Duration::ZERO,
            None => self.tokio.now(),
        }
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.tokio.since_epoch()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        let Some(waits) = &self.still else {
            return Box::pin(self.tokio.sleep(duration));
        };
        let (lapse, lapsed) = oneshot::channel();
        let (waiting, dropped) = oneshot::channel();
        let _test_gone = waits.send(Wait {
            wanted: duration,
            lapse,
            dropped,
        });
        Box::pin(async move {
            let _waiting: oneshot::Sender<Infallible> = waiting;
            if lapsed.await.is_err() {
                core::future::pending::<()>().await;
            }
        })
    }

    /// The late tasks are the test's to run or drop.
    fn end(&self) -> impl Future<Output = ()> {
        self.tokio.end()
    }
}

impl Spawn for Timed {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        if self.room.capacity() == 0 {
            return Err(task);
        }
        if self.prompt.capacity() == 0 {
            return self.late.send(task).map_err(|refused| refused.0);
        }
        Spawn::spawn(&self.tokio, task)
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        self.tokio.offer(task)
    }
}

/// The time on the border's wall clock when its binding started: a fixed
/// instant, so tokens can be minted for it.
pub const EPOCH: Duration = Duration::from_hours(500_000);

/// The one border of [`Edge`].
pub struct Plant;

/// A border silo of the domain.
pub struct Edge {
    binding: Timed,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Host<CounterApi, Self>,
    authenticate: Host<AuthenticateApi<Plant>, Self>,
    authorize: Host<AuthorizeApi<Plant>, Self>,
    attributes: Host<AttributesApi<Plant>, Self>,
    sessions: Host<SessionsApi<TokioChannels, Plant>, Self>,
    /// The router's settings.
    pub router: RouterConfig,
}

impl Silo for Edge {
    type Binding = Timed;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Timed {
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
    AuthenticateApi<Plant> => authenticate,
    AuthorizeApi<Plant> => authorize,
    AttributesApi<Plant> => attributes,
    SessionsApi<TokioChannels, Plant> => sessions,
);

teatro_silo::tasks!(Edge {
    pinned Counters,
    pinned AttributeTable<Plant>,
    pinned RulePolicy<Plant>,
});

/// [`shared::pin_all`] for a plug that [`Edge`] does not list, such as one of a
/// test program. A macro, as the compiler sees that the plug's task is `Send`
/// only where the plug is named.
#[macro_export]
macro_rules! pin_plug {
    ($boot:expr, $config:expr, $plug:expr $(,)?) => {
        ::teatro_silo::shared::pin_all_by($boot, $config, $plug, |job| {
            ::std::boxed::Box::pin(job.run())
        })
    };
}

/// What a codec that panics does so on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Breaks {
    /// Decoding a key.
    Key,
    /// Decoding a message.
    Message,
    /// Encoding a reply.
    Reply,
}

/// A codec that panics.
#[derive(Debug, Clone)]
struct Breaking(Breaks);

impl Breaking {
    fn at(&self, step: Breaks) {
        let step = if self.0 == step { Err(step) } else { Ok(()) };
        step.unwrap();
    }
}

impl Codec for Breaking {
    type Error = <Postcard as Codec>::Error;
}

impl Decode<u32> for Breaking {
    fn decode(&self, bytes: &[u8]) -> Result<u32, Self::Error> {
        self.at(Breaks::Key);
        Postcard.decode(bytes)
    }
}

impl Decode<Add> for Breaking {
    fn decode(&self, bytes: &[u8]) -> Result<Add, Self::Error> {
        self.at(Breaks::Message);
        Postcard.decode(bytes)
    }
}

impl Decode<Reset> for Breaking {
    fn decode(&self, bytes: &[u8]) -> Result<Reset, Self::Error> {
        self.at(Breaks::Message);
        Postcard.decode(bytes)
    }
}

impl Decode<Hold> for Breaking {
    fn decode(&self, bytes: &[u8]) -> Result<Hold, Self::Error> {
        self.at(Breaks::Message);
        Postcard.decode(bytes)
    }
}

impl Encode<u32> for Breaking {
    fn encode(&self, value: &u32, buf: &mut [u8]) -> Result<usize, Self::Error> {
        self.at(Breaks::Reply);
        Postcard.encode(value, buf)
    }
}

impl Encode<()> for Breaking {
    fn encode(&self, value: &(), buf: &mut [u8]) -> Result<usize, Self::Error> {
        self.at(Breaks::Reply);
        Postcard.encode(value, buf)
    }
}

/// What the border exports: calls of `add`, `get` and `hold` and one-way
/// `add`, never `reset`.
pub fn exports() -> Exports<Edge> {
    Exports::new()
        .call::<CounterApi, Add, _>(Postcard)
        .call::<CounterApi, Get, _>(Postcard)
        .call::<CounterApi, Hold, _>(Postcard)
        .send::<CounterApi, Add, _>(Postcard)
}

/// A started border, and what its counters saw.
pub struct Started {
    /// The silo.
    pub silo: &'static Edge,
    /// Drains the silo.
    pub running: Rc<Running<Edge>>,
    /// What reached a counter, in order.
    pub seen: mpsc::UnboundedReceiver<Seen>,
    /// Opens the gate of `hold` once per value.
    pub gate: mpsc::UnboundedSender<u32>,
    /// What the border exports.
    pub exports: Arc<Exports<Edge>>,
    /// Whether the binding takes tasks: not while there is something here.
    full: mpsc::Receiver<()>,
    /// Whether tasks run at once: not while there is something here.
    busy: mpsc::Receiver<()>,
    /// The tasks that did not run yet.
    late: mpsc::UnboundedReceiver<SendTask>,
}

impl Started {
    /// Have the binding take no task, until [`take_tasks`](Self::take_tasks).
    pub fn refuse_tasks(&self) {
        assert!(self.silo.binding.room.try_send(()).is_ok());
    }

    /// Have the binding take tasks again.
    pub fn take_tasks(&mut self) {
        assert!(self.full.try_recv().is_ok());
    }

    /// Have the binding take tasks but run none of them, until
    /// [`run_tasks`](Self::run_tasks), as an executor with much to do does.
    pub fn delay_tasks(&self) {
        assert!(self.silo.binding.prompt.try_send(()).is_ok());
    }

    /// Have the binding run the tasks it took, and new ones at once: how many
    /// waited.
    pub fn run_tasks(&mut self) -> usize {
        let late = self.take_late();
        let waited = late.len();
        for task in late {
            assert!(Spawn::spawn(&self.silo.binding.tokio, task).is_ok());
        }
        waited
    }

    /// Have the binding run new tasks at once, and leave those it took to the
    /// test.
    pub fn take_late(&mut self) -> Vec<SendTask> {
        assert!(self.busy.try_recv().is_ok());
        core::iter::from_fn(|| self.late.try_recv().ok()).collect()
    }

    /// What reached a counter since last asked.
    pub fn seen(&mut self) -> Vec<Seen> {
        let mut seen = Vec::new();
        while let Ok(one) = self.seen.try_recv() {
            seen.push(one);
        }
        seen
    }

    /// Hand `frame` to the session `session`, with `token` as its
    /// credentials, and wait for its answer: `None` when the router dropped
    /// it unanswered.
    pub async fn submit(
        &self,
        session: &str,
        token: Option<&str>,
        frame: OutsideFrame,
    ) -> Option<Answer> {
        let answer = self.post(session, token, frame).await;
        recv(answer).await
    }

    /// [`submit`](Self::submit), without waiting for the answer.
    pub async fn post(
        &self,
        session: &str,
        token: Option<&str>,
        frame: OutsideFrame,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        let credentials = token.map(|token| Credentials::bearer(token.as_bytes().to_vec()));
        self.post_as(session, credentials, frame).await
    }

    /// [`post`](Self::post), with `credentials` as they are.
    pub async fn post_as(
        &self,
        session: &str,
        credentials: Option<Credentials>,
        frame: OutsideFrame,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        let (answer, answered) = TokioChannels::channel(Capacity::ONE);
        self.post_for(session, credentials, frame, answer).await;
        answered
    }

    /// [`post_as`](Self::post_as), to be answered on `answer`.
    pub async fn post_for(
        &self,
        session: &str,
        credentials: Option<Credentials>,
        frame: OutsideFrame,
        answer: <TokioChannels as Channels>::Sender<Answer>,
    ) {
        let inbound = Inbound {
            session: SessionKey(session.as_bytes().to_vec()),
            credentials,
            frame,
            interactive: false,
            answer,
        };
        self.deliver(inbound).await;
    }

    /// [`post`](Self::post), by a caller that waits for a person.
    pub async fn post_waiting(
        &self,
        session: &str,
        token: &str,
        frame: OutsideFrame,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        let (answer, answered) = TokioChannels::channel(Capacity::ONE);
        let inbound = Inbound {
            session: SessionKey(session.as_bytes().to_vec()),
            credentials: Some(Credentials::bearer(token.as_bytes().to_vec())),
            frame,
            interactive: true,
            answer,
        };
        self.deliver(inbound).await;
        answered
    }

    async fn deliver(&self, inbound: Inbound<TokioChannels>) {
        let shard = shard_of(&inbound.session, self.silo.router.session_shards);
        let posted = Client::new(self.silo)
            .post(
                &GrainId::<SessionsApi<TokioChannels, Plant>>::new(shard),
                inbound,
            )
            .await;
        assert!(posted.is_ok(), "the shard took no frame");
    }

    /// Refresh the session `session` with `token`.
    pub async fn refresh(&self, session: &str, token: &str) -> Option<Answer> {
        let answered = self.post_refresh(session, token).await;
        recv(answered).await
    }

    /// [`refresh`](Self::refresh), without waiting for the answer.
    pub async fn post_refresh(
        &self,
        session: &str,
        token: &str,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        let credentials = Credentials::bearer(token.as_bytes().to_vec());
        self.post_refresh_as(session, credentials).await
    }

    /// [`post_refresh`](Self::post_refresh), with `credentials` as they are.
    pub async fn post_refresh_as(
        &self,
        session: &str,
        credentials: Credentials,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        self.post_refresh_for(session, credentials, true).await
    }

    /// [`post_refresh_as`](Self::post_refresh_as), which extends the session
    /// only if `extends` says so.
    pub async fn post_refresh_for(
        &self,
        session: &str,
        credentials: Credentials,
        extends: bool,
    ) -> <TokioChannels as Channels>::Receiver<Answer> {
        let (answer, answered) = TokioChannels::channel(Capacity::ONE);
        let session = SessionKey(session.as_bytes().to_vec());
        let shard = shard_of(&session, self.silo.router.session_shards);
        let refresh = Refresh::<TokioChannels> {
            session,
            credentials,
            extends,
            answer,
        };
        let posted = Client::new(self.silo)
            .post(
                &GrainId::<SessionsApi<TokioChannels, Plant>>::new(shard),
                refresh,
            )
            .await;
        assert!(posted.is_ok(), "the shard took no refresh");
        answered
    }

    /// Close the session `session`.
    pub async fn close(&self, session: &str) {
        let session = SessionKey(session.as_bytes().to_vec());
        let shard = shard_of(&session, self.silo.router.session_shards);
        let posted = Client::new(self.silo)
            .post(
                &GrainId::<SessionsApi<TokioChannels, Plant>>::new(shard),
                Close { session },
            )
            .await;
        assert!(posted.is_ok(), "the shard took no close");
    }
}

/// Wait until the counters saw `name`, and hand back what they saw.
pub async fn until_seen(border: &mut Started, name: &str) -> Vec<(u32, &'static str)> {
    let mut seen = Vec::new();
    for _ in 0..1000 {
        seen.extend(border.seen());
        if seen.iter().any(|(_, seen)| *seen == name) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(
        seen.iter().any(|(_, seen)| *seen == name),
        "the counters never saw {name}: {seen:?}"
    );
    seen
}

/// The answer on `answered`, or `None` once its sender is gone.
pub async fn recv(mut answered: <TokioChannels as Channels>::Receiver<Answer>) -> Option<Answer> {
    TokioChannels::recv(&mut answered).await
}

/// Start a border on the current runtime with `router` settings, whose
/// authentication and authorisation plugs `plugs` hosts.
pub fn start(
    router: RouterConfig,
    plugs: impl FnOnce(
        &mut Boot<Edge>,
    ) -> (
        Host<AuthenticateApi<Plant>, Edge>,
        Host<AuthorizeApi<Plant>, Edge>,
    ),
) -> Started {
    start_with(router, HostConfig::default(), plugs)
}

/// [`start`], with the counters hosted with `hosted`.
pub fn start_with(
    router: RouterConfig,
    hosted: HostConfig,
    plugs: impl FnOnce(
        &mut Boot<Edge>,
    ) -> (
        Host<AuthenticateApi<Plant>, Edge>,
        Host<AuthorizeApi<Plant>, Edge>,
    ),
) -> Started {
    let hosting = Hosting {
        counters: hosted,
        shards: HostConfig::default(),
        still: None,
    };
    start_on(router, hosting, exports(), nobody, plugs)
}

/// [`start`], with the table of attributes that `attributes` hosts.
pub fn start_knowing(
    router: RouterConfig,
    attributes: impl FnOnce(&mut Boot<Edge>) -> Host<AttributesApi<Plant>, Edge>,
    plugs: impl FnOnce(
        &mut Boot<Edge>,
    ) -> (
        Host<AuthenticateApi<Plant>, Edge>,
        Host<AuthorizeApi<Plant>, Edge>,
    ),
) -> Started {
    let hosting = Hosting {
        counters: HostConfig::default(),
        shards: HostConfig::default(),
        still: None,
    };
    start_on(router, hosting, exports(), attributes, plugs)
}

/// A table that knows nobody.
fn nobody(boot: &mut Boot<Edge>) -> Host<AttributesApi<Plant>, Edge> {
    shared::pin_all(boot, HostConfig::default(), AttributeTable::new())
}

/// [`start`], but calls of `reset` and `hold` and one-way `add` are exported
/// in a codec that panics on what `breaks` says.
pub fn start_breaking(
    router: RouterConfig,
    breaks: Breaks,
    plugs: impl FnOnce(
        &mut Boot<Edge>,
    ) -> (
        Host<AuthenticateApi<Plant>, Edge>,
        Host<AuthorizeApi<Plant>, Edge>,
    ),
) -> Started {
    let hosting = Hosting {
        counters: HostConfig::default(),
        shards: HostConfig::default(),
        still: None,
    };
    let exports = exports()
        .call::<CounterApi, Reset, _>(Breaking(breaks))
        .call::<CounterApi, Hold, _>(Breaking(breaks))
        .send::<CounterApi, Add, _>(Breaking(breaks));
    start_on(router, hosting, exports, nobody, plugs)
}

/// [`start`], with the shards hosted with `hosted`, on a clock that stands
/// still, and with every wait of the border.
pub fn start_still(
    router: RouterConfig,
    hosted: HostConfig,
    plugs: impl FnOnce(
        &mut Boot<Edge>,
    ) -> (
        Host<AuthenticateApi<Plant>, Edge>,
        Host<AuthorizeApi<Plant>, Edge>,
    ),
) -> (Started, mpsc::UnboundedReceiver<Wait>) {
    let (wait, waits) = mpsc::unbounded_channel();
    let hosting = Hosting {
        counters: HostConfig::default(),
        shards: hosted,
        still: Some(wait),
    };
    (start_on(router, hosting, exports(), nobody, plugs), waits)
}

/// How a border hosts its grains, and on which clock.
struct Hosting {
    counters: HostConfig,
    shards: HostConfig,
    /// Where the waits go when the clock stands still.
    still: Option<mpsc::UnboundedSender<Wait>>,
}

/// Host the session shards of any border silo: what a library that builds
/// silos writes, which shows that it can name every bound it needs.
fn host_shards<S>(
    boot: &mut Boot<S>,
    hosted: HostConfig,
    router: RouterConfig,
    exports: &Arc<Exports<S>>,
) -> Host<SessionsApi<ChannelsOf<S>, Plant>, S>
where
    S: Border<Plant> + SharedRoute<SessionsApi<ChannelsOf<S>, Plant>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Report<ChannelsOf<S>>>: Send + Sync,
    <ChannelsOf<S> as Channels>::Sender<Infallible>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Infallible>: Send,
{
    pin_sessions::<Plant, _>(boot, hosted, router, exports)
}

fn start_on(
    router: RouterConfig,
    hosting: Hosting,
    exports: Exports<Edge>,
    attributes: impl FnOnce(&mut Boot<Edge>) -> Host<AttributesApi<Plant>, Edge>,
    plugs: impl FnOnce(
        &mut Boot<Edge>,
    ) -> (
        Host<AuthenticateApi<Plant>, Edge>,
        Host<AuthorizeApi<Plant>, Edge>,
    ),
) -> Started {
    let (seen, seen_rx) = mpsc::unbounded_channel();
    let (gate, gate_rx) = mpsc::unbounded_channel();
    let (room, full) = mpsc::channel(1);
    let (prompt, busy) = mpsc::channel(1);
    let (later, late) = mpsc::unbounded_channel();
    let mut boot = Boot::new();
    let counters = Counters::new(seen, gate_rx);
    let exports = Arc::new(exports);
    let (authenticate, authorize) = plugs(&mut boot);
    let silo = Box::leak(Box::new(Edge {
        binding: Timed {
            tokio: Tokio::new(Runtime::current()),
            still: hosting.still,
            room,
            prompt,
            late: later,
        },
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        counters: shared::pin_all(&mut boot, hosting.counters, counters),
        authenticate,
        authorize,
        attributes: attributes(&mut boot),
        sessions: host_shards(&mut boot, hosting.shards, router, &exports),
        router,
    }));
    let running = boot.start(silo);
    Started {
        silo,
        running: Rc::new(running.unwrap()),
        seen: seen_rx,
        gate,
        exports,
        full,
        busy,
        late,
    }
}

/// A frame from outside for counter `key`, carrying `msg` as `kind`.
pub fn frame<M: Message + Serialize>(key: u32, kind: Kind, msg: &M) -> OutsideFrame {
    Frame {
        header: Header {
            interface: Fingerprint::interface::<CounterApi>(),
            version: CounterApi::VERSION,
            message: Fingerprint::message::<M>(),
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: encoded(&key),
        payload: encoded(msg),
        continuation: None,
        peer: None,
        id: None,
    }
}

/// A call from outside of counter `key` with `msg`.
pub fn call<M: Message + Serialize>(key: u32, msg: &M) -> OutsideFrame {
    frame(key, Kind::Call(1), msg)
}

/// `value` in the border's codec.
pub fn encoded<T: Serialize + ?Sized>(value: &T) -> Vec<u8> {
    postcard::to_allocvec(value).unwrap_or_default()
}

/// The reply `value`, as the router answers it.
pub fn replied<T: Serialize>(value: &T) -> Answer {
    Answer::Replied(encoded(value))
}

/// A continuation sending an outcome to counter `key` as `add`.
pub fn continuation(key: u32) -> Continuation<Vec<u8>> {
    Continuation {
        interface: Fingerprint::interface::<CounterApi>(),
        version: CounterApi::VERSION,
        key: encoded(&key),
        message: Fingerprint::message::<Add>(),
        context: Vec::new(),
        wanted: Wanted::Reply,
    }
}
