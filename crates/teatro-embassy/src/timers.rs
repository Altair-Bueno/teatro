use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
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
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::LocalTask;
use teatro_silo::Mail;
use teatro_silo::Route;

use crate::channel::EmbassyChannels;
use crate::channel::EmbassySender;
use crate::deadline;

type Halt = EmbassyChannels<1>;

/// Timers delivering requests `Q` to grains of interface `I`, each running as a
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
#[derive(LocalDispatch)]
pub struct Timers<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    running: HashMap<(GrainId<I>, &'static str), EmbassySender<Infallible, 1>>,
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

async fn fire<S, I, Q>(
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
{
    let client = Client::new(silo);
    let mail = || <Mail<I, S> as From<Q>>::from(request.clone());
    Timer::at(deadline(Instant::now(), due)).await;
    let _gone = client.deliver_mail_local(&target, mail()).await;
    if let Some(period) = period {
        loop {
            Timer::at(deadline(Instant::now(), period)).await;
            let _gone = client.deliver_mail_local(&target, mail()).await;
        }
    }
}

impl<I: GrainInterface<Key: Hash>, Q> Timers<I, Q> {
    fn stop(&mut self, key: &(GrainId<I>, &'static str)) {
        self.running.remove(key);
    }
}

impl<S, I, Q> LocalHandle<Start<I, Q>, Cx<S, TimerApi<I, Q>>> for Timers<I, Q>
where
    S: Route<I> + Route<SpawnApi<LocalTask>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
    Mail<I, S>: From<Q>,
{
    fn handle(
        &mut self,
        start: Start<I, Q>,
        cx: &mut Cx<S, TimerApi<I, Q>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let key = cx.id().key().clone();
        self.stop(&key);
        let (halt, mut halted) = Halt::channel::<Infallible>(Capacity::ONE);
        let silo = cx.silo();
        let fired = fire::<S, I, Q>(silo, key.0.clone(), start.due, start.period, start.request);
        let task: LocalTask = Box::pin(async move {
            let halted = poll_fn(|cx| Halt::poll_recv(&mut halted, cx));
            let _stopped = select(pin!(fired), pin!(halted)).await;
        });
        self.running.insert(key, halt);
        let client = Client::new(silo);
        async move {
            let spawner = GrainId::<SpawnApi<LocalTask>>::new(());
            let _refused = client.deliver_local(&spawner, Run(task).into()).await;
            Ok(())
        }
    }
}

impl<C, I, Q> LocalHandle<Stop, C> for Timers<I, Q>
where
    C: teatro::Activation<Interface = TimerApi<I, Q>>,
    I: GrainInterface<Key: Hash>,
    Q: 'static,
{
    fn handle(&mut self, Stop: Stop, cx: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        self.stop(cx.id().key());
        ready(Ok(()))
    }
}
