use alloc::fmt;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;
use std::collections::HashMap;

use futures_util::future::AbortHandle;
use futures_util::future::Abortable;
use teatro::Activation as _;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro::system::TimerRequest;
use teatro_silo::ActivatorApi;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::Envelope;
use teatro_silo::LocalTask;
use teatro_silo::Mail;
use teatro_silo::Mailbox;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::SendChannels;
use teatro_silo::SendTask;
use teatro_silo::Silo;

/// Timers delivering requests `Q` to grains of interface `I`, running as tasks
/// started by the silo's spawner grain. Requests are cloned for each
/// delivery.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
pub struct Timers<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    running: HashMap<(GrainId<I>, &'static str), AbortHandle>,
    requests: PhantomData<fn() -> Q>,
}

impl<I: GrainInterface, Q> fmt::Debug for Timers<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timers")
            .field("running", &self.running.len())
            .finish()
    }
}

impl<I: GrainInterface, Q> Default for Timers<I, Q> {
    fn default() -> Self {
        Self {
            running: HashMap::new(),
            requests: PhantomData,
        }
    }
}

impl<I: GrainInterface, Q: 'static> Grain for Timers<I, Q> {
    type Interface = TimerApi<I, Q>;
    type Error = Infallible;
}

impl<I: GrainInterface, Q: 'static> Pinned for Timers<I, Q> {}

macro_rules! fire {
    ($name:ident, $deliver:ident, [$($bounds:tt)*]) => {
        async fn $name<S, I, Q>(
            silo: &'static S,
            target: GrainId<I>,
            due: Duration,
            period: Option<Duration>,
            request: Q,
        ) where
            S: Route<I>,
            I: GrainInterface<Key: Hash>,
            Q: Clone,
            Mail<I, S>: From<Q>,
            $($bounds)*
        {
            let client = Client::new(silo);
            let mail = || <Mail<I, S> as From<Q>>::from(request.clone());
            silo.binding().sleep(due).await;
            let _gone = client.$deliver(&target, mail()).await;
            if let Some(period) = period {
                loop {
                    silo.binding().sleep(period).await;
                    let _gone = client.$deliver(&target, mail()).await;
                }
            }
        }
    };
}

fire!(fire_local, deliver_mail_local, []);
fire!(fire_shared, deliver_mail, [
    S: Sync,
    I::Key: Send,
    Q: Send + Sync,
    Mail<I, S>: Send,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<I, S, Mail<I, S>>: Send,
    Envelope<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    Mailbox<I, S, Mail<I, S>>: Send,
    Mailbox<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    Resolution<I, S, Mail<I, S>>: Send,
    Resolver<I, S, Mail<I, S>>: Send,
]);

impl<I: GrainInterface<Key: Hash>, Q> Timers<I, Q> {
    fn stop(&mut self, key: &(GrainId<I>, &'static str)) {
        if let Some(handle) = self.running.remove(key) {
            handle.abort();
        }
    }

    fn start<S, T>(
        &mut self,
        cx: &Cx<S, TimerApi<I, Q>>,
        start: Start<I, Q>,
        task: impl FnOnce(&'static S, GrainId<I>, Duration, Option<Duration>, Q) -> T,
    ) -> Abortable<T>
    where
        S: Silo,
        Q: 'static,
    {
        let key = cx.id().key().clone();
        self.stop(&key);
        let (handle, registration) = AbortHandle::new_pair();
        let fired = task(
            cx.silo(),
            key.0.clone(),
            start.due,
            start.period,
            start.request,
        );
        self.running.insert(key, handle);
        Abortable::new(fired, registration)
    }
}

impl<S, I, Q, R> LocalDispatch<Cx<S, TimerApi<I, Q>>, R> for Timers<I, Q>
where
    S: Route<I> + Route<SpawnApi<LocalTask>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
    Mail<I, S>: From<Q>,
    R: Respond<Start<I, Q>> + Respond<Stop>,
{
    type Mailbox = TimerRequest<I, Q>;

    fn access(_: &TimerRequest<I, Q>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TimerRequest<I, Q>,
        cx: &mut Cx<S, TimerApi<I, Q>>,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let task = match request {
            TimerRequest::Start(start) => {
                let fired = self.start(cx, start, fire_local::<S, I, Q>);
                Respond::<Start<I, Q>>::respond(responder, ());
                let task: LocalTask = Box::pin(async move {
                    let _aborted = fired.await;
                });
                Some(task)
            }
            TimerRequest::Stop(Stop) => {
                self.stop(cx.id().key());
                Respond::<Stop>::respond(responder, ());
                None
            }
        };
        let client = Client::new(cx.silo());
        async move {
            if let Some(task) = task {
                let spawner = GrainId::<SpawnApi<LocalTask>>::new(());
                let _refused = client.deliver_local(&spawner, Run(task).into()).await;
            }
            Ok(())
        }
    }

    fn query(
        &self,
        request: TimerRequest<I, Q>,
        _: &mut Cx<S, TimerApi<I, Q>>,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TimerRequest<I, Q>>> {
        ready(Err(request))
    }
}

impl<S, I, Q, R> Dispatch<Cx<S, TimerApi<I, Q>>, R> for Timers<I, Q>
where
    S: Route<I> + Route<SpawnApi<SendTask>> + Sync,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
    Mail<I, S>: From<Q> + Send,
    R: Respond<Start<I, Q>> + Respond<Stop>,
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
{
    type Mailbox = TimerRequest<I, Q>;

    fn access(_: &TimerRequest<I, Q>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TimerRequest<I, Q>,
        cx: &mut Cx<S, TimerApi<I, Q>>,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let task = match request {
            TimerRequest::Start(start) => {
                let fired = self.start(cx, start, fire_shared::<S, I, Q>);
                Respond::<Start<I, Q>>::respond(responder, ());
                let task: SendTask = Box::pin(async move {
                    let _aborted = fired.await;
                });
                Some(task)
            }
            TimerRequest::Stop(Stop) => {
                self.stop(cx.id().key());
                Respond::<Stop>::respond(responder, ());
                None
            }
        };
        let client = Client::new(cx.silo());
        let spawner = GrainId::<SpawnApi<SendTask>>::new(());
        let started = task.map(|task| client.deliver(&spawner, Run(task).into()));
        async move {
            if let Some(started) = started {
                let _refused = started.await;
            }
            Ok(())
        }
    }

    fn query(
        &self,
        request: TimerRequest<I, Q>,
        _: &mut Cx<S, TimerApi<I, Q>>,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TimerRequest<I, Q>>> + Send {
        ready(Err(request))
    }
}
