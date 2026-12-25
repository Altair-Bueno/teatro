//! The clock's tasks, its host and the handlers of its messages, for a flavour
//! `F`.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Receives;
use teatro::system::SpawnApi;

use super::Asking;
use super::Clock;
use super::ClockApi;
use super::ClockConfig;
use super::ClockFlavor;
use super::ClockFull;
use super::Ended;
use super::Flush;
use super::Flushed;
use super::Local;
use super::Missed;
use super::Settle;
use super::Shared;
use super::Sleeping;
use super::Slots;
use super::Steer;
use super::Tick;
use super::Told;
use super::Wake as _;
use super::WakeAt;
use crate::activation::PinnedJob;
use crate::activation::Requests;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::cluster::Sends;
use crate::context::Cx;
use crate::crash::fatal;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::SharedRoute;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Mail;
use crate::host::Reply;
use crate::host::ReplySender;
use crate::part::MakesTask;
use crate::spawner::spawn_detached;
use crate::spawner::try_spawn_detached;

/// Tell the grain of `wake`, as its silo drains, that it is due, again after
/// each `retry`, until it answered, no silo can host it, or it is lost. The
/// outcome is [`Told::Missed`] only once the clock is gone, as after the tasks
/// of the silo ended: a drain may run this outside of them, where the grain
/// would never answer and the sleep may end at once.
async fn tell_until<S, T>(silo: &SiloHandle<S>, wake: &T::Wake, retry: Duration) -> Told
where
    S: Route<ClockApi<T>>,
    T: Posts<S>,
{
    loop {
        match wake.tell().await {
            Told::Missed if gone::<T, S>(silo) => return Told::Missed,
            Told::Missed => silo.binding().sleep(retry).await,
            told @ (Told::Answered | Told::Nowhere | Told::Lost) => return told,
        }
    }
}

/// Wait until `ended` closes, as the sleeper holding its sender ends.
async fn until_ended<C: Channels>(mut ended: C::Receiver<()>) {
    while C::recv(&mut ended).await.is_some() {}
}

/// Wait until `at`, or until poked: `false` once the clock is gone, also when
/// `at` has passed.
async fn sleep_until<S: Silo, T: ClockFlavor>(
    silo: &SiloHandle<S>,
    at: Option<Duration>,
    steered: &mut <ChannelsOf<S> as Channels>::Receiver<Steer<T>>,
) -> bool {
    let poked = poll_fn(|cx| ChannelsOf::<S>::poll_recv(steered, cx));
    match at {
        Some(at) => {
            let sleeping = silo.binding().sleep_until(at);
            match select(pin!(poked), pin!(sleeping)).await {
                Either::Left((Some(_), _)) | Either::Right(((), _)) => true,
                Either::Left((None, _)) => false,
            }
        }
        None => poked.await.is_some(),
    }
}

/// Wait for `wait`, telling the grains in `telling` meanwhile, each as soon
/// as it can be told, none waiting for another.
async fn telling_while<W: Future, T: Future<Output = ()> + Unpin>(
    telling: &mut FuturesUnordered<T>,
    wait: W,
) -> W::Output {
    let mut wait = pin!(wait);
    poll_fn(|cx| {
        while let Poll::Ready(Some(())) = telling.poll_next_unpin(cx) {}
        wait.as_mut().poll(cx)
    })
    .await
}

/// Wait for the clock's answer to [`Tick`]: `None` once the clock is gone.
async fn ticked<S: Silo, T: ClockFlavor>(
    steered: &mut <ChannelsOf<S> as Channels>::Receiver<Steer<T>>,
) -> Option<(Vec<T::Boxed<()>>, Option<Duration>)> {
    loop {
        match ChannelsOf::<S>::recv(steered).await? {
            Steer::Poke => {}
            Steer::Ticked(due, next) => return Some((due, next)),
        }
    }
}

/// A flavour that posts messages to the clock of silo `S`.
pub(crate) trait Posts<S: Route<ClockApi<Self>>>:
    ClockFlavor
    + Reaches<ClockApi<Self>, S, Mail<ClockApi<Self>, S>>
    + Crosses<S>
    + Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>
{
}

impl<F, S: Route<ClockApi<F>>> Posts<S> for F where
    F: ClockFlavor
        + Reaches<ClockApi<F>, S, Mail<ClockApi<F>, S>>
        + Crosses<S>
        + Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>
{
}

/// Post `msg` to the silo's clock, again after each `retry` until the clock
/// had room for it, which takes it once, or is gone, which drops it.
async fn post_until<F, S, M>(silo: &SiloHandle<S>, mut msg: M, retry: Duration)
where
    S: Route<ClockApi<F>>,
    F: Posts<S>,
    ClockApi<F>: Receives<M> + GrainInterface<Key = (), Placement: Sends<S, ClockApi<F>, M>>,
    M: Message,
{
    while let Err(refused) = Delivery::<F>::send::<S, ClockApi<F>, M>(silo, None, (), msg).await {
        if gone::<F, S>(silo) {
            return;
        }
        msg = refused.into_message();
        silo.binding().sleep(retry).await;
    }
}

/// Whether the silo's clock takes no message any more.
fn gone<F: ClockFlavor, S: Route<ClockApi<F>>>(silo: &SiloHandle<S>) -> bool {
    <S as Route<ClockApi<F>>>::host(silo)
        .mailbox(silo, &())
        .and_then(ChannelsOf::<S>::room)
        .is_none()
}

/// Tell the silo's clock that the grain of `wake` did not answer, again after
/// each `retry` until the clock had room for it or is gone.
pub(crate) async fn missed<F, S>(silo: &SiloHandle<S>, wake: Box<F::Wake>, retry: Duration)
where
    S: Route<ClockApi<F>>,
    F: Posts<S>,
{
    post_until::<F, S, _>(silo, Missed::<F> { wake }, retry).await;
}

/// The sleeper of the silo's clock: asks it what is due, tells those grains,
/// and sleeps until the next deadline or a poke. A clock that did not take the
/// question is asked again after `retry`, or once it pokes. It holds `alive`
/// until it ends, once the clock let go of the channel it steers it by.
struct Sleeper<F: ClockFlavor, S: Silo> {
    steered: <ChannelsOf<S> as Channels>::Receiver<Steer<F>>,
    alive: <ChannelsOf<S> as Channels>::Sender<()>,
    retry: Duration,
    silo: Waiting<S>,
}

impl<F, S> Job<F> for Sleeper<F, S>
where
    S: Route<ClockApi<F>>,
    F: Posts<S>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            mut steered,
            alive,
            retry,
            silo,
        } = self;
        fatal("the sleeper of the clock", async move {
            let Some(silo) = &silo.hold() else { return };
            let _alive = alive;
            let mut telling = FuturesUnordered::<F::Boxed<()>>::new();
            loop {
                let asked = Delivery::<F>::send::<S, ClockApi<F>, Tick>(silo, None, (), Tick);
                if telling_while(&mut telling, asked).await.is_err() {
                    // The clock is gone only once its channel closes: it may
                    // have had no room.
                    let again = silo.binding().now().saturating_add(retry);
                    let waited = sleep_until::<S, F>(silo, Some(again), &mut steered);
                    if !telling_while(&mut telling, waited).await {
                        return;
                    }
                    continue;
                }
                let answered = ticked::<S, F>(&mut steered);
                let Some((due, next)) = telling_while(&mut telling, answered).await else {
                    return;
                };
                telling.extend(due);
                let slept = sleep_until::<S, F>(silo, next, &mut steered);
                if !telling_while(&mut telling, slept).await {
                    return;
                }
            }
        })
    }
}

/// Tells the grain of `wake`, for its entry `asking`, until that [`Ended`], and
/// tells the clock.
struct Telling<F: ClockFlavor, S: Silo> {
    asking: Asking,
    wake: Box<F::Wake>,
    retry: Duration,
    silo: Waiting<S>,
}

impl<F, S> Job<F> for Telling<F, S>
where
    S: Route<ClockApi<F>>,
    F: Posts<S>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            asking,
            wake,
            retry,
            silo,
        } = self;
        fatal("a wake-up of the clock", async move {
            let Some(silo) = &silo.hold() else { return };
            let told = tell_until::<S, F>(silo, &*wake, retry).await;
            post_until::<F, S, _>(silo, Ended::<F> { wake, asking, told }, retry).await;
        })
    }
}

/// Waits until the channel closes, as the sleeper holding its sender ends.
struct UntilEnded<C: Channels>(C::Receiver<()>);

impl<F, C: Channels> Job<F> for UntilEnded<C> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        until_ended::<C>(self.0)
    }
}

/// Tells the grains a flushed clock handed over, none waiting for another.
struct TellingAll<F: Flavor>(Vec<F::Boxed<()>>);

impl<F: Flavor> Job<F> for TellingAll<F> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        self.0
            .into_iter()
            .collect::<FuturesUnordered<_>>()
            .collect()
    }
}

duplicate! {
    [
        kind;
        [Sleeper];
        [Telling];
    ]
    impl<S> Makes<kind<Self, S>> for Shared
    where
        S: SharedRoute<ClockApi<Self>>,
        ChannelsOf<S>: Channels<Sender<Steer<Self>>: Send + Sync, Receiver<Steer<Self>>: Send>,
    {
        fn task(job: kind<Self, S>) -> SendTask {
            Box::pin(Job::<Self>::run(job))
        }
    }
}

impl<C: Channels> Makes<UntilEnded<C>> for Shared
where
    C::Receiver<()>: Send,
{
    fn task(job: UntilEnded<C>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

impl Makes<TellingAll<Self>> for Shared {
    fn task(job: TellingAll<Self>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// A flavour whose clock on silo `S` starts tasks.
trait Starts<S: Route<ClockApi<Self>>>:
    Posts<S> + Makes<Sleeper<Self, S>> + Makes<Telling<Self, S>> + Makes<UntilEnded<ChannelsOf<S>>>
{
    /// Start the [`Sleeper`] of the silo's clock; `false` when the spawner did
    /// not take it. It is the clock's own loop, so that a panic in it ends the
    /// process, as one in a turn does.
    fn start_sleeper(
        silo: &SiloHandle<S>,
        steered: <ChannelsOf<S> as Channels>::Receiver<Steer<Self>>,
        alive: <ChannelsOf<S> as Channels>::Sender<()>,
        retry: Duration,
    ) -> bool
    where
        S: Route<SpawnApi<Self::Boxed<()>>>,
    {
        let sleeper = Self::task(Sleeper {
            steered,
            alive,
            retry,
            silo: silo.waiting(),
        });
        spawn_detached(silo, sleeper)
    }
}

impl<F, S: Route<ClockApi<F>>> Starts<S> for F where
    F: Posts<S> + Makes<Sleeper<F, S>> + Makes<Telling<F, S>> + Makes<UntilEnded<ChannelsOf<S>>>
{
}

/// A flavour whose clock a drain of silo `S` flushes.
trait Drains<S: Route<ClockApi<Self>>>: Posts<S> {
    /// [`hand_over`] to the drain that reads `handed`.
    fn hands_over(
        silo: &SiloHandle<S>,
        handed: <ChannelsOf<S> as Channels>::Sender<Vec<Self::Boxed<()>>>,
    ) -> Box<Self::HandOver>;

    /// [`count`] for the drain that reads `tells`.
    fn counts(tells: ReplySender<S>) -> Box<Self::Settled>;
}

impl<S> Drains<S> for Local
where
    S: Route<ClockApi<Self>> + Route<SpawnApi<LocalTask>>,
{
    fn hands_over(
        silo: &SiloHandle<S>,
        handed: <ChannelsOf<S> as Channels>::Sender<Vec<LocalTask>>,
    ) -> Box<<Self as ClockFlavor>::HandOver> {
        let silo = silo.waiting();
        Box::new(move |flushed| {
            if let Some(silo) = silo.hold() {
                hand_over::<Self, S>(&silo, &handed, flushed);
            }
        })
    }

    fn counts(tells: ReplySender<S>) -> Box<<Self as ClockFlavor>::Settled> {
        Box::new(move |lost| count::<S>(&tells, lost))
    }
}

impl<S> Drains<S> for Shared
where
    S: SharedRoute<ClockApi<Self>> + Route<SpawnApi<SendTask>>,
    ReplySender<S>: Sync,
    <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
{
    fn hands_over(
        silo: &SiloHandle<S>,
        handed: <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>,
    ) -> Box<<Self as ClockFlavor>::HandOver> {
        let silo = silo.waiting();
        Box::new(move |flushed| {
            if let Some(silo) = silo.hold() {
                hand_over::<Self, S>(&silo, &handed, flushed);
            }
        })
    }

    fn counts(tells: ReplySender<S>) -> Box<<Self as ClockFlavor>::Settled> {
        Box::new(move |lost| count::<S>(&tells, lost))
    }
}

/// Have the spawner tell the grains a flushed clock handed over, and send the
/// drain what it is to wait for: what ends with the clock's sleeper, and that
/// task when the spawner did not take it.
fn hand_over<F, S>(
    silo: &SiloHandle<S>,
    handed: &<ChannelsOf<S> as Channels>::Sender<Vec<F::Boxed<()>>>,
    Flushed { due, sleeper }: Flushed<F>,
) where
    F: ClockFlavor + Makes<TellingAll<F>>,
    S: Silo + Route<SpawnApi<F::Boxed<()>>>,
{
    let mut awaited = Vec::new();
    if let Err(telling) = try_spawn_detached(silo, F::task(TellingAll::<F>(due))) {
        awaited.push(telling);
    }
    awaited.extend(sleeper);
    let _drain_given_up = ChannelsOf::<S>::try_send(handed, awaited);
}

/// Tell the drain that reads `tells` how many grains the clock gave up with
/// their state; `false` once nobody wants the count.
fn count<S: Silo>(tells: &ReplySender<S>, lost: usize) -> bool {
    ChannelsOf::<S>::try_send(tells, Ok(Reply(Box::new(lost)))).is_ok()
}

/// Flush the clock when the silo drains, and wait until it holds no grain. Only
/// the first call for a flavour counts: each wait would count the lost grains.
fn on_drains<F, S>(boot: &mut Boot<S>, retry: Duration)
where
    S: Route<ClockApi<F>>,
    F: Drains<S>,
{
    if !boot.asks_clock::<F>() {
        return;
    }
    boot.on_drain(move |silo| {
        let silo = silo.clone();
        async move { flush::<F, S>(&silo, retry).await }
    });
    boot.on_moved(move |silo, until| {
        let silo = silo.clone();
        async move { settled::<F, S>(&silo, until, retry).await }
    });
}

/// Wait until the silo's flushed clock holds no grain, or until `until`, and
/// tell how many grains were lost with their state. A clock without room is
/// asked again after each `retry`.
async fn settled<F, S>(silo: &SiloHandle<S>, until: Option<Duration>, retry: Duration) -> Drained
where
    S: Route<ClockApi<F>>,
    F: Drains<S>,
{
    // Activations may still run then, and ask the clock for deadlines.
    if until.is_some_and(|until| silo.binding().now() >= until) {
        return Drained::cut(true);
    }
    let (tells, mut heard) = ChannelsOf::<S>::channel::<Result<Reply, CallError>>(Capacity::ONE);
    let settle = Settle::<F> {
        told: F::counts(tells),
    };
    let settling = async {
        post_until::<F, S, _>(silo, settle, retry).await;
        ChannelsOf::<S>::recv(&mut heard).await
    };
    let told = match until {
        None => settling.await,
        Some(until) => {
            let lapsed = silo.binding().sleep_until(until);
            match select(pin!(settling), pin!(lapsed)).await {
                Either::Left((told, _)) => told,
                Either::Right(_) => None,
            }
        }
    };
    // The clock forgets a count that it could send, so one sent just as the
    // window passed is read, and later ones are refused.
    let told = told.or_else(|| {
        ChannelsOf::<S>::close(&mut heard);
        ChannelsOf::<S>::try_recv(&mut heard)
    });
    let lost = told.and_then(Result::ok);
    let lost = lost.and_then(|lost| crate::context::downcast::<usize>(lost).ok());
    // Without a count, by the window or as the clock is gone, grains may be
    // left behind.
    Drained {
        unwoken: lost.unwrap_or_default(),
        cut_short: lost.is_none(),
        ..Drained::default()
    }
}

/// Flush the silo's clock, have every grain it woke told, each as soon as it
/// can be, and wait until its sleeper ended. A clock without room is asked
/// again after each `retry`.
async fn flush<F, S>(silo: &SiloHandle<S>, retry: Duration)
where
    S: Route<ClockApi<F>>,
    F: Drains<S>,
{
    let (handed, mut taken) = ChannelsOf::<S>::channel::<Vec<F::Boxed<()>>>(Capacity::ONE);
    let flush = Flush::<F> {
        hand_over: F::hands_over(silo, handed),
    };
    post_until::<F, S, _>(silo, flush, retry).await;
    if let Some(awaited) = ChannelsOf::<S>::recv(&mut taken).await {
        join_all(awaited).await;
    }
}

pub(crate) mod shared {
    use super::*;
    use crate::activation::shared::PinAll;

    /// [`local::clock`](crate::local::clock) for `Send` grains.
    pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<Shared>, S>
    where
        S: Silo + Route<ClockApi<Shared>> + Route<SpawnApi<SendTask>>,
        Clock<Shared, ChannelsOf<S>>: PinAll<S, Interface = ClockApi<Shared>>,
        S: SharedRoute<ClockApi<Shared>>,
        ReplySender<S>: Sync,
        <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
    {
        drain_clock(boot, config.retry);
        Clock::<Shared, ChannelsOf<S>>::new(&config).hosted(boot, config.host)
    }

    /// [`local::drain_clock`](crate::local::drain_clock) for a clock of `Send`
    /// grains.
    pub fn drain_clock<S>(boot: &mut Boot<S>, retry: Duration)
    where
        S: SharedRoute<ClockApi<Shared>> + Route<SpawnApi<SendTask>>,
        ReplySender<S>: Sync,
        <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
    {
        on_drains::<Shared, S>(boot, retry);
    }
}

pub(crate) mod local {
    use super::*;
    use crate::activation::local::PinAll;

    /// Hosts the silo's clock. See [host the
    /// clock](crate::clock#host-the-clock).
    pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<Local>, S>
    where
        S: Silo + Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
        Clock<Local, ChannelsOf<S>>: PinAll<S, Interface = ClockApi<Local>>,
    {
        drain_clock(boot, config.retry);
        Clock::<Local, ChannelsOf<S>>::new(&config).hosted(boot, config.host)
    }

    /// Has the drains of the silo [flush](crate::clock::Flush) the clock it
    /// routes, whoever wrote it, and then ask it which grains it
    /// [gave up](crate::clock::Settle).
    ///
    /// Call it for [a clock of your own](crate::clock#a-clock-of-your-own),
    /// before or after you host it. [`clock`](crate::local::clock) does so
    /// itself. A drain asks a clock that had no room again after `retry`, as
    /// [`ClockConfig::retry`] says for the clock of this crate. The first call
    /// for a silo counts, and later ones change nothing.
    pub fn drain_clock<S>(boot: &mut Boot<S>, retry: Duration)
    where
        S: Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
    {
        on_drains::<Local, S>(boot, retry);
    }
}

/// How a clock on silo `S` answers `M`, within its turn. Every message of
/// [`ClockApi`] is one of these.
trait Takes<M: Message, S: Silo> {
    fn take(&mut self, msg: M, silo: &SiloHandle<S>) -> M::Reply;
}

impl<F: Starts<S>, S: Route<ClockApi<F>>> Takes<Flush<F>, S> for Clock<F, ChannelsOf<S>> {
    fn take(&mut self, flush: Flush<F>, silo: &SiloHandle<S>) {
        let retry = self.retry;
        let (wakes, ended) = self.flush();
        let due = wakes
            .into_iter()
            .map(|(asking, wake)| {
                F::task(Telling {
                    asking,
                    wake,
                    retry,
                    silo: silo.waiting(),
                })
            })
            .collect();
        let sleeper = ended.map(|ended| F::task(UntilEnded::<ChannelsOf<S>>(ended)));
        (flush.hand_over)(Flushed { due, sleeper });
    }
}

impl<F: ClockFlavor, S: Silo> Takes<Ended<F>, S> for Clock<F, ChannelsOf<S>> {
    fn take(&mut self, ended: Ended<F>, _: &SiloHandle<S>) {
        self.ended(&ended);
    }
}

impl<F: ClockFlavor, S: Silo> Takes<Settle<F>, S> for Clock<F, ChannelsOf<S>> {
    fn take(&mut self, Settle { told }: Settle<F>, _: &SiloHandle<S>) {
        self.settle_for(told);
    }
}

impl<F, S> Takes<Missed<F>, S> for Clock<F, ChannelsOf<S>>
where
    F: Starts<S>,
    S: Route<ClockApi<F>> + Route<SpawnApi<F::Boxed<()>>>,
{
    fn take(&mut self, Missed { wake }: Missed<F>, silo: &SiloHandle<S>) {
        let retry = self.retry;
        if self.missed(silo.binding().now(), &*wake) {
            self.poke(|steered, alive| F::start_sleeper(silo, steered, alive, retry));
        }
    }
}

impl<F, S> Takes<WakeAt<F>, S> for Clock<F, ChannelsOf<S>>
where
    F: Starts<S>,
    S: Route<ClockApi<F>> + Route<SpawnApi<F::Boxed<()>>>,
{
    fn take(&mut self, wake: WakeAt<F>, silo: &SiloHandle<S>) -> Result<(), ClockFull> {
        let retry = self.retry;
        if self.flushed {
            return self.wake_flushed(wake, |asking, wake| {
                let telling = F::task(Telling {
                    asking,
                    wake,
                    retry,
                    silo: silo.waiting(),
                });
                spawn_detached(silo, telling)
            });
        }
        self.wake_at(wake, |steered, alive| {
            F::start_sleeper(silo, steered, alive, retry)
        })
    }
}

impl<F, S> Takes<Tick, S> for Clock<F, ChannelsOf<S>>
where
    F: Starts<S>,
    S: Route<ClockApi<F>> + Route<SpawnApi<F::Boxed<()>>>,
{
    fn take(&mut self, Tick: Tick, silo: &SiloHandle<S>) {
        let retry = self.retry;
        self.tick(silo.binding().now(), |steered, alive| {
            F::start_sleeper(silo, steered, alive, retry)
        });
    }
}

impl<F: ClockFlavor, S: Silo> Takes<Slots, S> for Clock<F, ChannelsOf<S>> {
    fn take(&mut self, Slots: Slots, _: &SiloHandle<S>) -> usize {
        self.index.len()
    }
}

impl<F: ClockFlavor, S: Silo> Takes<Sleeping, S> for Clock<F, ChannelsOf<S>> {
    fn take(&mut self, Sleeping: Sleeping, _: &SiloHandle<S>) -> bool {
        self.sleeping()
    }
}

impl<F, S, M: Message> Handle<M, Cx<S, ClockApi<F>>> for Clock<F, ChannelsOf<S>>
where
    F: ClockFlavor,
    S: Route<ClockApi<F>>,
    Self: Takes<M, S>,
{
    fn handle(
        &mut self,
        msg: M,
        cx: &mut Cx<S, ClockApi<F>>,
    ) -> impl Future<Output = Result<M::Reply, NoReply>> {
        ready(Ok(self.take(msg, cx.held())))
    }
}

impl<S> MakesTask<PinnedJob<Clock<Shared, ChannelsOf<S>>, S>, Shared> for S
where
    Clock<Shared, ChannelsOf<S>>: Send + Sync,
    S: SharedRoute<ClockApi<Shared>> + Route<SpawnApi<SendTask>>,
    ChannelsOf<S>: Channels<Sender<Steer<Shared>>: Send + Sync, Receiver<Steer<Shared>>: Send>,
    Requests<Clock<Shared, ChannelsOf<S>>, S>: Send,
    <ClockApi<Shared> as GrainInterface>::Request: Send,
{
    fn task(job: PinnedJob<Clock<Shared, ChannelsOf<S>>, S>) -> SendTask {
        Box::pin(job.run())
    }
}
