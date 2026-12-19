use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;
use std::collections::HashMap;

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
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::LocalTask;
use teatro_silo::Mail;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio::time::sleep_until;

use crate::Tokio;
use crate::TokioLocal;

type TimerKey<I> = (GrainId<I>, &'static str);

/// Timers delivering requests `Q` to grains of interface `I`, each running as a
/// task that the silo's spawner grain starts on its [`Tokio`] runtime or
/// [`TokioLocal`] set, and ending when stopped, replaced or when this grain
/// is dropped. Requests are cloned for each delivery.
///
/// Periodic deliveries keep a fixed rate from the first one while on time.
/// Ticks missed while the task could not run collapse into the late
/// delivery, and the next one comes a full period after it. A `due` too far
/// away to represent never fires.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
pub struct Timers<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    running: HashMap<TimerKey<I>, oneshot::Sender<Infallible>>,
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

/// A timer about to run: its deliveries and the channel that stops it.
struct Ticking<S: 'static, I: GrainInterface, Q> {
    silo: &'static S,
    target: GrainId<I>,
    first: Option<Instant>,
    period: Option<Duration>,
    request: Q,
    stopped: oneshot::Receiver<Infallible>,
}

macro_rules! run {
    ($name:ident, $deliver:ident, [$($bounds:tt)*]) => {
        impl<S, I, Q> Ticking<S, I, Q>
        where
            S: Route<I>,
            I: GrainInterface<Key: Hash>,
            Q: Clone,
            Mail<I, S>: From<Q>,
            $($bounds)*
        {
            async fn $name(self) {
                let Self {
                    silo,
                    target,
                    first,
                    period,
                    request,
                    stopped,
                } = self;
                let fire = async {
                    let client = Client::new(silo);
                    let mut next = first;
                    while let Some(due) = next {
                        sleep_until(due).await;
                        let _gone = client
                            .$deliver(&target, <Mail<I, S> as From<Q>>::from(request.clone()))
                            .await;
                        next = period.and_then(|period| {
                            let now = Instant::now();
                            due.checked_add(period)
                                .filter(|at| *at > now)
                                .or_else(|| now.checked_add(period))
                        });
                    }
                };
                tokio::select! {
                    biased;
                    _ = stopped => {}
                    () = fire => {}
                }
            }
        }
    };
}

run!(run_local, deliver_mail_local, []);
run!(run_shared, deliver_mail, [
    S: Silo<Binding = Tokio> + Sync,
    I: GrainInterface<Key: Send + Sync>,
    Q: Send + Sync,
    Mail<I, S>: Send,
]);

impl<I: GrainInterface<Key: Hash>, Q> Timers<I, Q> {
    fn stop(&mut self, key: &TimerKey<I>) {
        let _stopped = self.running.remove(key);
    }

    fn start<S, F>(
        &mut self,
        cx: &Cx<S, TimerApi<I, Q>>,
        start: Start<I, Q>,
        task: impl FnOnce(Ticking<S, I, Q>) -> F,
    ) -> F
    where
        S: Route<I>,
        Q: 'static,
    {
        let key = cx.id().key().clone();
        self.stop(&key);
        let (stop, stopped) = oneshot::channel();
        let silo = cx.silo();
        let ticking = Ticking {
            silo,
            target: key.0.clone(),
            first: Instant::now().checked_add(start.due),
            period: start.period,
            request: start.request,
            stopped,
        };
        self.running.insert(key, stop);
        task(ticking)
    }
}

impl<S, I, Q, R> LocalDispatch<Cx<S, TimerApi<I, Q>>, R> for Timers<I, Q>
where
    S: Route<I> + Route<SpawnApi<LocalTask>> + Silo<Binding = TokioLocal>,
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
                let task = self.start(cx, start, |ticking| -> LocalTask {
                    Box::pin(ticking.run_local())
                });
                Respond::<Start<I, Q>>::respond(responder, ());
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
    S: Route<I> + Route<SpawnApi<SendTask>> + Silo<Binding = Tokio> + Sync,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
    Mail<I, S>: From<Q> + Send,
    R: Respond<Start<I, Q>> + Respond<Stop>,
    Mail<SpawnApi<SendTask>, S>: Send,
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
                let task = self.start(cx, start, |ticking| -> SendTask {
                    Box::pin(ticking.run_shared())
                });
                Respond::<Start<I, Q>>::respond(responder, ());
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
