use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::time::Duration;
use std::collections::HashMap;

use teatro::runtime::{Access, Dispatch, LocalDispatch, Respond};
use teatro::system::{Spawn as Run, SpawnApi, Start, Stop, TimerApi, TimerRequest};
use teatro::{Activation as _, Grain, GrainId, GrainInterface, Pinned};
use teatro_silo::{Client, Cx, LocalTask, Route, SendTask, Silo};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep_until};

use crate::{Tokio, TokioLocal};

type TimerKey<I> = (GrainId<I>, &'static str);

/// Timers delivering requests to grains of interface `I`, each running as a
/// task that the silo's spawner grain starts on its [`Tokio`] runtime or
/// [`TokioLocal`] set, and ending when stopped, replaced or when this grain
/// is dropped. Requests are cloned for each delivery.
///
/// Periodic deliveries keep a fixed rate from the first one while on time.
/// Ticks missed while the task could not run collapse into the late
/// delivery, and the next one comes a full period after it. A `due` too far away to represent never
/// fires.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
pub struct Timers<I: GrainInterface> {
    running: HashMap<TimerKey<I>, oneshot::Sender<Infallible>>,
}

impl<I: GrainInterface> fmt::Debug for Timers<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timers")
            .field("running", &self.running.len())
            .finish()
    }
}

impl<I: GrainInterface> Default for Timers<I> {
    fn default() -> Self {
        Self {
            running: HashMap::new(),
        }
    }
}

impl<I: GrainInterface> Grain for Timers<I> {
    type Interface = TimerApi<I>;
    type Error = Infallible;
}

impl<I: GrainInterface> Pinned for Timers<I> {}

/// A timer about to run: its deliveries and the channel that stops it.
struct Ticking<S: 'static, I: GrainInterface> {
    silo: &'static S,
    target: GrainId<I>,
    first: Option<Instant>,
    period: Option<Duration>,
    request: I::Request,
    stopped: oneshot::Receiver<Infallible>,
}

impl<S, I> Ticking<S, I>
where
    S: Route<I>,
    I: GrainInterface<Key: Hash, Request: Clone>,
{
    async fn run(self) {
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
                let _gone = client.deliver(&target, request.clone());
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

impl<I: GrainInterface<Key: Hash>> Timers<I> {
    fn stop(&mut self, key: &TimerKey<I>) {
        let _stopped = self.running.remove(key);
    }

    fn start<S, F>(
        &mut self,
        cx: &Cx<S, TimerApi<I>>,
        start: Start<I>,
        task: impl FnOnce(Ticking<S, I>) -> F,
    ) where
        S: Route<I> + Route<SpawnApi<F>>,
        I: GrainInterface<Request: Clone>,
        F: Future<Output = ()> + 'static,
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
        let spawner = GrainId::<SpawnApi<F>>::new(());
        if Client::new(silo)
            .deliver(&spawner, Run(task(ticking)))
            .is_ok()
        {
            self.running.insert(key, stop);
        }
    }
}

impl<S, I, R> LocalDispatch<Cx<S, TimerApi<I>>, R> for Timers<I>
where
    S: Route<I> + Route<SpawnApi<LocalTask>> + Silo<Binding = TokioLocal>,
    I: GrainInterface<Key: Hash, Request: Clone>,
    R: Respond<Start<I>> + Respond<Stop>,
{
    fn access(_: &TimerRequest<I>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TimerRequest<I>,
        cx: &mut Cx<S, TimerApi<I>>,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        match request {
            TimerRequest::Start(start) => {
                self.start(cx, start, |ticking| -> LocalTask {
                    Box::pin(ticking.run())
                });
                Respond::<Start<I>>::respond(responder, ());
            }
            TimerRequest::Stop(Stop) => {
                self.stop(cx.id().key());
                Respond::<Stop>::respond(responder, ());
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TimerRequest<I>,
        _: &mut Cx<S, TimerApi<I>>,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TimerRequest<I>>> {
        ready(Err(request))
    }
}

impl<S, I, R> Dispatch<Cx<S, TimerApi<I>>, R> for Timers<I>
where
    S: Route<I> + Route<SpawnApi<SendTask>> + Silo<Binding = Tokio> + Sync,
    I: GrainInterface<Key: Hash + Send + Sync, Request: Clone + Send + Sync>,
    R: Respond<Start<I>> + Respond<Stop>,
{
    fn access(_: &TimerRequest<I>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TimerRequest<I>,
        cx: &mut Cx<S, TimerApi<I>>,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        match request {
            TimerRequest::Start(start) => {
                self.start(cx, start, |ticking| -> SendTask { Box::pin(ticking.run()) });
                Respond::<Start<I>>::respond(responder, ());
            }
            TimerRequest::Stop(Stop) => {
                self.stop(cx.id().key());
                Respond::<Stop>::respond(responder, ());
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TimerRequest<I>,
        _: &mut Cx<S, TimerApi<I>>,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TimerRequest<I>>> + Send {
        ready(Err(request))
    }
}
