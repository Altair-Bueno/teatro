use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::hash::Hash;
use core::pin::pin;
use core::time::Duration;

use embassy_time::Instant;
use embassy_time::Timer;
use futures_util::future::select;
use hashbrown::HashMap;
use teatro::Activation as _;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro::system::TimerRequest;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::LocalTask;
use teatro_silo::Route;

use crate::channel::EmbassyChannels;
use crate::channel::EmbassySender;
use crate::deadline;

type Halt = EmbassyChannels<1>;

/// Timers delivering requests to grains of interface `I`, each running as a
/// task started by the silo's spawner grain and waiting on
/// [`embassy_time::Timer`].
///
/// As with the timers of `teatro-std`, each period is waited after the
/// previous delivery, so a late delivery delays the next ones rather than
/// bursting to catch up with a mailbox of bounded capacity. Requests are
/// cloned for each delivery. A delivery finding the target's mailbox full
/// waits for room, delaying the next ones, and is dropped once the silo's
/// response timeout passes; a timer whose task the spawner grain cannot
/// take is dropped.
/// Restarting a timer replaces it, and stopping it ends its task: each task
/// listens on a channel whose only sender the grain drops to stop it.
///
/// One instance serves every timer of `I` on its silo: pin it for all keys.
pub struct Timers<I: GrainInterface> {
    running: HashMap<(GrainId<I>, &'static str), EmbassySender<Infallible, 1>>,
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
    let _gone = client.deliver_local(&target, request.clone()).await;
    if let Some(period) = period {
        loop {
            Timer::at(deadline(Instant::now(), period)).await;
            let _gone = client.deliver_local(&target, request.clone()).await;
        }
    }
}

impl<I: GrainInterface<Key: Hash>> Timers<I> {
    fn stop(&mut self, key: &(GrainId<I>, &'static str)) {
        self.running.remove(key);
    }
}

impl<S, I, R> LocalDispatch<Cx<S, TimerApi<I>>, R> for Timers<I>
where
    S: Route<I> + Route<SpawnApi<LocalTask>>,
    I: GrainInterface<Key: Hash, Request: Clone>,
    R: Respond<Start<I>> + Respond<Stop>,
{
    type Mailbox = TimerRequest<I>;

    fn access(_: &TimerRequest<I>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TimerRequest<I>,
        cx: &mut Cx<S, TimerApi<I>>,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let task = match request {
            TimerRequest::Start(start) => {
                let key = cx.id().key().clone();
                self.stop(&key);
                let (halt, mut halted) = Halt::channel::<Infallible>(Capacity::ONE);
                let silo = cx.silo();
                let fired =
                    fire::<S, I>(silo, key.0.clone(), start.due, start.period, start.request);
                let task: LocalTask = Box::pin(async move {
                    let halted = poll_fn(|cx| Halt::poll_recv(&mut halted, cx));
                    let _stopped = select(pin!(fired), pin!(halted)).await;
                });
                self.running.insert(key, halt);
                Respond::<Start<I>>::respond(responder, ());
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
                let _refused = client.deliver_local(&spawner, Run(task)).await;
            }
            Ok(())
        }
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
