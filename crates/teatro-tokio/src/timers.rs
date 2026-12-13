use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::time::Duration;
use std::collections::HashMap;

use teatro::runtime::{Access, Dispatch, LocalDispatch, Respond};
use teatro::system::{Start, Stop, TimerApi, TimerRequest};
use teatro::{Activation as _, Grain, GrainId, GrainInterface, Pinned};
use teatro_silo::{Client, Cx, Route, Silo};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::{Instant, sleep_until};

use crate::{Tokio, TokioLocal};

type TimerKey<I> = (GrainId<I>, &'static str);

/// Timers delivering requests to grains of interface `I`, each running as a
/// task on the silo's [`Tokio`] runtime or [`TokioLocal`] set, and aborted
/// when stopped, replaced or when this grain is dropped. Requests are cloned
/// for each delivery.
///
/// Periodic deliveries keep a fixed rate from the first one while on time.
/// Ticks missed while the task could not run collapse into the late
/// delivery, and the next one comes a full period after it. A `due` too far away to represent never
/// fires.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
pub struct Timers<I: GrainInterface> {
    running: HashMap<TimerKey<I>, AbortHandle>,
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

impl<I: GrainInterface> Drop for Timers<I> {
    fn drop(&mut self) {
        for handle in self.running.values() {
            handle.abort();
        }
    }
}

impl<I: GrainInterface> Grain for Timers<I> {
    type Interface = TimerApi<I>;
    type Error = Infallible;
}

impl<I: GrainInterface> Pinned for Timers<I> {}

async fn fire<S, I>(
    silo: &'static S,
    target: GrainId<I>,
    first: Option<Instant>,
    period: Option<Duration>,
    request: I::Request,
) where
    S: Route<I>,
    I: GrainInterface<Key: Hash, Request: Clone>,
{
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
}

impl<I: GrainInterface<Key: Hash>> Timers<I> {
    fn stop(&mut self, key: &TimerKey<I>) {
        if let Some(handle) = self.running.remove(key) {
            handle.abort();
        }
    }

    fn start<S: Silo>(
        &mut self,
        cx: &Cx<S, TimerApi<I>>,
        start: Start<I>,
        spawn: impl FnOnce(
            &'static S,
            GrainId<I>,
            Option<Instant>,
            Option<Duration>,
            I::Request,
        ) -> JoinHandle<()>,
    ) {
        let key = cx.id().key().clone();
        self.stop(&key);
        let first = Instant::now().checked_add(start.due);
        let task = spawn(cx.silo(), key.0.clone(), first, start.period, start.request);
        self.running.insert(key, task.abort_handle());
    }
}

impl<S, I, R> LocalDispatch<Cx<S, TimerApi<I>>, R> for Timers<I>
where
    S: Route<I> + Silo<Binding = TokioLocal>,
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
                self.start(cx, start, |silo, target, first, period, request| {
                    silo.binding()
                        .spawn_local(fire::<S, I>(silo, target, first, period, request))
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
    S: Route<I> + Silo<Binding = Tokio> + Sync,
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
                self.start(cx, start, |silo, target, first, period, request| {
                    silo.binding()
                        .spawn(fire::<S, I>(silo, target, first, period, request))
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
    ) -> impl Future<Output = Result<Result<(), Infallible>, TimerRequest<I>>> + Send {
        ready(Err(request))
    }
}
