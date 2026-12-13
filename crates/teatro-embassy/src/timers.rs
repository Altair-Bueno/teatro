use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::time::Duration;

use embassy_time::{Instant, Timer};
use futures_util::future::{AbortHandle, Abortable};
use hashbrown::HashMap;
use teatro::runtime::{Access, LocalDispatch, Respond};
use teatro::system::{Start, Stop, TimerApi, TimerRequest};
use teatro::{Activation as _, Grain, GrainId, GrainInterface, Pinned};
use teatro_silo::{Client, Cx, Route, SpawnLocal};

use crate::deadline;

/// Timers delivering requests to grains of interface `I`, each running as a
/// task of the silo's binding and waiting on [`embassy_time::Timer`].
///
/// As with the timers of `teatro-std`, each period is waited after the
/// previous delivery, so a late delivery delays the next ones rather than
/// bursting to catch up with a mailbox of bounded capacity. Requests are
/// cloned for each delivery. A delivery finding the target's mailbox full
/// is dropped. Restarting a timer replaces it, and stopping it drops
/// its task.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
pub struct Timers<I: GrainInterface> {
    running: HashMap<(GrainId<I>, &'static str), AbortHandle>,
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

async fn fire<S, I>(
    silo: &'static S,
    target: GrainId<I>,
    due: Duration,
    period: Option<Duration>,
    request: I::Request,
) where
    S: Route<I>,
    I: GrainInterface<Key: Hash, Request: Clone>,
{
    let client = Client::new(silo);
    Timer::at(deadline(Instant::now(), due)).await;
    let _gone = client.deliver(&target, request.clone());
    if let Some(period) = period {
        loop {
            Timer::at(deadline(Instant::now(), period)).await;
            let _gone = client.deliver(&target, request.clone());
        }
    }
}

impl<I: GrainInterface<Key: Hash>> Timers<I> {
    fn stop(&mut self, key: &(GrainId<I>, &'static str)) {
        if let Some(handle) = self.running.remove(key) {
            handle.abort();
        }
    }
}

impl<S, I, R> LocalDispatch<Cx<S, TimerApi<I>>, R> for Timers<I>
where
    S: Route<I>,
    S::Binding: SpawnLocal,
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
                let key = cx.id().key().clone();
                self.stop(&key);
                let (handle, registration) = AbortHandle::new_pair();
                let silo = cx.silo();
                let fired = Abortable::new(
                    fire::<S, I>(silo, key.0.clone(), start.due, start.period, start.request),
                    registration,
                );
                silo.binding().spawn_local(Box::pin(async move {
                    let _aborted = fired.await;
                }));
                self.running.insert(key, handle);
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
