use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::poll_fn;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use duplicate::duplicate;
use futures_util::future::select;
use hashbrown::HashMap;
use teatro::Activation as _;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::system::LinkApi;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;

use crate::activator::ActivatorApi;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::config::Pacing;
use crate::config::TimersConfig;
use crate::context::Client;
use crate::context::Cx;
use crate::host::Envelope;
use crate::host::Implemented;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Resolution;
use crate::host::Resolver;

type TimerKey<I> = (GrainId<I>, &'static str);

/// Timers delivering requests `Q` to grains of interface `I`, each running
/// as a task that the silo's spawner grain starts, and ending when stopped,
/// replaced or when this grain is dropped. Requests are cloned for each
/// delivery.
///
/// Each task listens on a channel of `C` whose only sender the grain drops
/// to stop it. Periodic deliveries are spaced as the [`Pacing`] of the
/// grain's [`TimersConfig`] says, and a delivery that finds the target's
/// mailbox full waits for room, delaying the next ones. A delivery for a
/// grain another silo holds goes there encoded with the silo's codec, as
/// [`TimerApi`] says. A `due` too far away to represent never fires.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct Timers<I: GrainInterface, Q, C: Channels> {
    config: TimersConfig,
    running: HashMap<TimerKey<I>, C::Sender<Infallible>>,
    requests: PhantomData<fn() -> Q>,
}

impl<I: GrainInterface, Q, C: Channels> Timers<I, Q, C> {
    /// Timers configured by `config`.
    #[must_use]
    pub fn new(config: TimersConfig) -> Self {
        Self {
            config,
            running: HashMap::new(),
            requests: PhantomData,
        }
    }
}

impl<I: GrainInterface, Q, C: Channels> fmt::Debug for Timers<I, Q, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timers")
            .field("config", &self.config)
            .field("running", &self.running.len())
            .finish()
    }
}

impl<I: GrainInterface, Q: 'static, C: Channels> Grain for Timers<I, Q, C> {
    type Interface = TimerApi<I, Q>;
    type Error = Infallible;
}

impl<I: GrainInterface, Q: 'static, C: Channels> Pinned for Timers<I, Q, C> {}

struct Ticking<S: 'static, I: GrainInterface, Q, C: Channels> {
    silo: &'static S,
    target: GrainId<I>,
    due: Duration,
    period: Option<Duration>,
    pacing: Pacing,
    request: Q,
    halted: C::Receiver<Infallible>,
}

fn sleep_until<B: Binding>(binding: &B, at: Option<Duration>) -> Option<B::Sleep> {
    at.map(|at| binding.sleep(at.saturating_sub(binding.now())))
}

fn next_due(pacing: Pacing, due: Duration, now: Duration, period: Duration) -> Option<Duration> {
    match pacing {
        Pacing::FixedDelay => now.checked_add(period),
        Pacing::FixedRate => due
            .checked_add(period)
            .filter(|at| *at > now)
            .or_else(|| now.checked_add(period)),
    }
}

macro_rules! run {
    ($name:ident, $flavor:ident, [$($bounds:tt)*]) => {
        impl<S, I, Q, C> Ticking<S, I, Q, C>
        where
            S: Route<I, Implements: EncodeMail<CodecOf<S>>>,
            I: GrainInterface<Key: Hash>,
            Q: Clone,
            C: Channels,
            CodecOf<S>: Encode<I::Key>,
            Implemented<I, S>: From<Q>,
            $($bounds)*
        {
            async fn $name(self) {
                let Self {
                    silo,
                    target,
                    due,
                    period,
                    pacing,
                    request,
                    mut halted,
                } = self;
                let fire = async {
                    let mut at = silo.binding().now().checked_add(due);
                    loop {
                        let sleeping = sleep_until(silo.binding(), at);
                        match sleeping {
                            Some(sleeping) => sleeping.await,
                            None => pending().await,
                        }
                        let request = <Implemented<I, S> as From<Q>>::from(request.clone());
                        let _gone =
                            crate::delivery::$flavor::deliver_anywhere(silo, target.key().clone(), request)
                                .await;
                        let Some(period) = period else { break };
                        at = at.and_then(|due| next_due(pacing, due, silo.binding().now(), period));
                    }
                };
                let halt = poll_fn(|cx| C::poll_recv(&mut halted, cx));
                let _stopped = select(pin!(fire), pin!(halt)).await;
            }
        }
    };
}

run!(run_local, local, []);
run!(run_shared, shared, [
    S: Sync,
    I::Key: Send,
    Q: Send + Sync,
    Implemented<I, S>: Send,
    C::Receiver<Infallible>: Send,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<I, S, Mail<I, S>>: Send,
    Envelope<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    Mailbox<I, S, Mail<I, S>>: Send,
    Mailbox<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    Resolution<I, S, Mail<I, S>>: Send,
    Resolver<I, S, Mail<I, S>>: Send,
    ReplySender<S>: Send,
    ReplyReceiver<S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
]);

impl<I: GrainInterface<Key: Hash>, Q, C: Channels> Timers<I, Q, C> {
    fn stop(&mut self, key: &TimerKey<I>) {
        self.running.remove(key);
    }

    fn start<S: Silo>(
        &mut self,
        cx: &Cx<S, TimerApi<I, Q>>,
        start: Start<I, Q>,
    ) -> Ticking<S, I, Q, C>
    where
        Q: 'static,
    {
        let key = cx.id().key().clone();
        self.stop(&key);
        let (halt, halted) = C::channel(Capacity::ONE);
        let ticking = Ticking {
            silo: cx.silo(),
            target: key.0.clone(),
            due: start.due,
            period: start.period,
            pacing: self.config.pacing,
            request: start.request,
            halted,
        };
        self.running.insert(key, halt);
        ticking
    }
}

impl<S, I, Q, C> LocalHandle<Start<I, Q>, Cx<S, TimerApi<I, Q>>> for Timers<I, Q, C>
where
    S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<SpawnApi<LocalTask>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
    C: Channels,
    CodecOf<S>: Encode<I::Key>,
    Implemented<I, S>: From<Q>,
{
    fn handle(
        &mut self,
        start: Start<I, Q>,
        cx: &mut Cx<S, TimerApi<I, Q>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let ticking = self.start(cx, start);
        let task: LocalTask = Box::pin(ticking.run_local());
        let client = Client::new(cx.silo());
        async move {
            let spawner = GrainId::<SpawnApi<LocalTask>>::new(());
            let _refused = client.deliver_local(&spawner, Run(task).into()).await;
            Ok(())
        }
    }
}

impl<S, I, Q, C> Handle<Start<I, Q>, Cx<S, TimerApi<I, Q>>> for Timers<I, Q, C>
where
    S: Route<I, Implements: EncodeMail<CodecOf<S>>> + Route<SpawnApi<SendTask>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
    C: Channels,
    C::Sender<Infallible>: Send,
    C::Receiver<Infallible>: Send,
    CodecOf<S>: Encode<I::Key>,
    Implemented<I, S>: From<Q> + Send,
    Envelope<I, S, Mail<I, S>>: Send,
    Envelope<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    Mailbox<I, S, Mail<I, S>>: Send,
    Mailbox<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    Envelope<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
    Envelope<ActivatorApi<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>, S>: Send,
    Mailbox<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
    Mailbox<ActivatorApi<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>, S>: Send,
    Resolution<I, S, Mail<I, S>>: Send,
    Resolver<I, S, Mail<I, S>>: Send,
    Resolution<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
    Resolver<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
    ReplySender<S>: Send,
    ReplyReceiver<S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
{
    fn handle(
        &mut self,
        start: Start<I, Q>,
        cx: &mut Cx<S, TimerApi<I, Q>>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let ticking = self.start(cx, start);
        let task: SendTask = Box::pin(ticking.run_shared());
        let client = Client::new(cx.silo());
        let spawner = GrainId::<SpawnApi<SendTask>>::new(());
        let started = client.deliver(&spawner, Run(task).into());
        async move {
            let _refused = started.await;
            Ok(())
        }
    }
}

duplicate! {
    [
        handle_trait maybe_send shared_bounds sender_bounds;
        [LocalHandle] [] [] [];
        [Handle] [+ Send] [+ Send + Sync] [C::Sender<Infallible>: Send,];
    ]
    impl<A, I, Q, C> handle_trait<Stop, A> for Timers<I, Q, C>
    where
        A: teatro::Activation<Interface = TimerApi<I, Q>>,
        I: GrainInterface<Key: Hash shared_bounds>,
        Q: 'static,
        C: Channels,
        sender_bounds
    {
        fn handle(
            &mut self,
            Stop: Stop,
            cx: &mut A,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            self.stop(cx.id().key());
            ready(Ok(()))
        }
    }
}
