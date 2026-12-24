//! The clock's tasks, its host and the handlers of its messages, for a flavour
//! `F`.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::marker::PhantomData;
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
use teatro::LocalHandle;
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
use crate::binding::Binding;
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
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Mail;
use crate::host::Reply;
use crate::host::ReplySender;
use crate::spawner::spawn_detached;
use crate::spawner::try_spawn_detached;

/// Tell the grain of `wake`, as its silo drains, that it is due, again after
/// each `retry`, until it answered or no silo can host it: the outcome is
/// never [`Told::Missed`].
async fn tell_until<S: Silo, T: ClockFlavor>(
    silo: &'static S,
    wake: &T::Wake,
    retry: Duration,
) -> Told {
    loop {
        match wake.tell().await {
            Told::Missed => silo.binding().sleep(retry).await,
            told @ (Told::Answered | Told::Nowhere { .. }) => return told,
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
    silo: &'static S,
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
async fn post_until<F, S, M>(silo: &'static S, mut msg: M, retry: Duration)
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
fn gone<F: ClockFlavor, S: Route<ClockApi<F>>>(silo: &'static S) -> bool {
    Route::<ClockApi<F>>::host(silo)
        .mailbox(silo, &())
        .and_then(ChannelsOf::<S>::room)
        .is_none()
}

/// Tell the silo's clock that the grain of `wake` did not answer, again after
/// each `retry` until the clock had room for it or is gone.
pub(crate) async fn missed<F, S>(silo: &'static S, wake: Box<F::Wake>, retry: Duration)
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
    silo: &'static S,
    steered: <ChannelsOf<S> as Channels>::Receiver<Steer<F>>,
    alive: <ChannelsOf<S> as Channels>::Sender<()>,
    retry: Duration,
}

impl<F, S> Job<F> for Sleeper<F, S>
where
    S: Route<ClockApi<F>>,
    F: Posts<S>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            mut steered,
            alive,
            retry,
        } = self;
        fatal("the sleeper of the clock", async move {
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
struct Telling<F: ClockFlavor, S: 'static> {
    silo: &'static S,
    asking: Asking,
    wake: Box<F::Wake>,
    retry: Duration,
}

impl<F, S> Job<F> for Telling<F, S>
where
    S: Route<ClockApi<F>>,
    F: Posts<S>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            asking,
            wake,
            retry,
        } = self;
        fatal("a wake-up of the clock", async move {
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

/// What a silo's clock asks of it for the tasks of [`Shared`] to move between
/// threads.
trait SharedClock:
    SharedRoute<ClockApi<Shared>>
    + Silo<
        Binding: Binding<
            Channels: Channels<Sender<Steer<Shared>>: Send + Sync, Receiver<Steer<Shared>>: Send>,
        >,
    >
{
}

impl<S> SharedClock for S where
    S: SharedRoute<ClockApi<Shared>>
        + Silo<
            Binding: Binding<
                Channels: Channels<
                    Sender<Steer<Shared>>: Send + Sync,
                    Receiver<Steer<Shared>>: Send,
                >,
            >,
        >
{
}

duplicate! {
    [
        kind;
        [Sleeper];
        [Telling];
    ]
    impl<S: SharedClock> Makes<kind<Self, S>> for Shared {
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

/// The turns of a clock of flavour `F` on silo `S` that start tasks.
struct Turns<F, S>(PhantomData<(F, S)>);

impl<F, S> Turns<F, S>
where
    S: Route<ClockApi<F>>,
    F: Posts<S> + Makes<Sleeper<F, S>> + Makes<Telling<F, S>> + Makes<UntilEnded<ChannelsOf<S>>>,
{
    /// The task that tells the grain of `wake`.
    fn telling(
        silo: &'static S,
        asking: Asking,
        wake: Box<F::Wake>,
        retry: Duration,
    ) -> F::Boxed<()> {
        F::task(Telling {
            silo,
            asking,
            wake,
            retry,
        })
    }

    /// Start the [`Sleeper`] of the silo's clock; `false` when the spawner did
    /// not take it. It is the clock's own loop, so that a panic in it ends the
    /// process, as one in a turn does.
    fn start_sleeper(
        silo: &'static S,
        steered: <ChannelsOf<S> as Channels>::Receiver<Steer<F>>,
        alive: <ChannelsOf<S> as Channels>::Sender<()>,
        retry: Duration,
    ) -> bool
    where
        S: Route<SpawnApi<F::Boxed<()>>>,
    {
        let sleeper = F::task(Sleeper {
            silo,
            steered,
            alive,
            retry,
        });
        spawn_detached(silo, sleeper)
    }

    fn flush(clock: &mut Clock<F, ChannelsOf<S>>, flush: Flush<F>, silo: &'static S) {
        let retry = clock.retry;
        let (wakes, ended) = clock.flush();
        let due = wakes
            .into_iter()
            .map(|(asking, wake)| Self::telling(silo, asking, wake, retry))
            .collect();
        let sleeper = ended.map(|ended| F::task(UntilEnded::<ChannelsOf<S>>(ended)));
        (flush.hand_over)(Flushed { due, sleeper });
    }

    fn missed(clock: &mut Clock<F, ChannelsOf<S>>, Missed { wake }: Missed<F>, silo: &'static S)
    where
        S: Route<SpawnApi<F::Boxed<()>>>,
    {
        let retry = clock.retry;
        if clock.missed(silo.binding().now(), &*wake) {
            clock.poke(|steered, alive| Self::start_sleeper(silo, steered, alive, retry));
        }
    }

    fn wake_at(
        clock: &mut Clock<F, ChannelsOf<S>>,
        wake: WakeAt<F>,
        silo: &'static S,
    ) -> Result<(), ClockFull>
    where
        S: Route<SpawnApi<F::Boxed<()>>>,
    {
        let retry = clock.retry;
        if clock.flushed {
            return clock.wake_flushed(wake, |asking, wake| {
                spawn_detached(silo, Self::telling(silo, asking, wake, retry))
            });
        }
        clock.wake_at(wake, |steered, alive| {
            Self::start_sleeper(silo, steered, alive, retry)
        })
    }

    fn tick(clock: &mut Clock<F, ChannelsOf<S>>, silo: &'static S)
    where
        S: Route<SpawnApi<F::Boxed<()>>>,
    {
        let retry = clock.retry;
        clock.tick(silo.binding().now(), |steered, alive| {
            Self::start_sleeper(silo, steered, alive, retry)
        });
    }
}

/// A flavour whose clock a drain of silo `S` flushes.
trait Drains<S: Route<ClockApi<Self>>>: Posts<S> {
    /// [`hand_over`] to the drain that reads `handed`.
    fn hands_over(
        silo: &'static S,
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
        silo: &'static S,
        handed: <ChannelsOf<S> as Channels>::Sender<Vec<LocalTask>>,
    ) -> Box<<Self as ClockFlavor>::HandOver> {
        Box::new(move |flushed| hand_over::<Self, S>(silo, &handed, flushed))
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
        silo: &'static S,
        handed: <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>,
    ) -> Box<<Self as ClockFlavor>::HandOver> {
        Box::new(move |flushed| hand_over::<Self, S>(silo, &handed, flushed))
    }

    fn counts(tells: ReplySender<S>) -> Box<<Self as ClockFlavor>::Settled> {
        Box::new(move |lost| count::<S>(&tells, lost))
    }
}

/// Have the spawner tell the grains a flushed clock handed over, and send the
/// drain what it is to wait for: what ends with the clock's sleeper, and that
/// task when the spawner did not take it.
fn hand_over<F, S>(
    silo: &'static S,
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

/// Flush the clock when the silo drains, and wait until it holds no grain.
fn on_drains<F, S>(boot: &mut Boot<S>, retry: Duration)
where
    S: Route<ClockApi<F>>,
    F: Drains<S>,
{
    boot.on_drain(move |silo| flush::<F, S>(silo, retry));
    boot.on_moved(move |silo, until| settled::<F, S>(silo, until, retry));
}

/// Wait until the silo's flushed clock holds no grain, or until `until`, and
/// tell how many it gave up with their state. A clock without room is asked
/// again after each `retry`.
async fn settled<F, S>(silo: &'static S, until: Option<Duration>, retry: Duration) -> Drained
where
    S: Route<ClockApi<F>>,
    F: Drains<S>,
{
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
async fn flush<F, S>(silo: &'static S, retry: Duration)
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

    /// Host the silo's [`Clock`], configured by `config`: the one
    /// grain of the silo that sleeps until the deadlines of the
    /// grains asking it, such as the reminder grains keeping reminders.
    /// Its sleeper starts with the first deadline.
    ///
    /// The silo routes `ClockApi` of the flavor's task type through
    /// the host returned.
    ///
    /// When the silo drains, the clock hands every grain it wakes
    /// over to the silo where that grain lives next: it tells each one
    /// it is due, through the silo's activators, which send it on to
    /// that silo, and the grain asks that silo's clock for its
    /// deadline. A grain that did not answer, because its message was
    /// given up on its way, waiting for a grain still retiring or for
    /// the directory, or because no clock keeps its deadline, is told
    /// again after the clock's retry, unless no silo can host it: see
    /// [`Clock`](crate::Clock). The drain returns once each grain
    /// answered or was given up and the clock's sleeper ended, when the
    /// clock holds no entry, or at its window. While the clock's bounded
    /// mailbox has no room, the drain asks it again after each retry, and
    /// waits for no clock that is gone, but is then
    /// [cut short](Drained::cut_short), as nothing tells whether the clock
    /// left a grain behind. The grains are told by a
    /// task of their own, which a drain cut short by its window leaves
    /// running, telling them again for as long as the drained silo runs:
    /// a later drain waits for them, and one still unanswered when the
    /// silo stops is lost. A grain whose state stays in the drained silo's own
    /// store, such as a reminder grain on [`MemoryStores`](crate::MemoryStores), forgets its deadlines on
    /// the next silo.
    pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<Shared>, S>
    where
        S: Silo + Route<ClockApi<Shared>> + Route<SpawnApi<SendTask>>,
        Clock<Shared, ChannelsOf<S>>: PinAll<S, Interface = ClockApi<Shared>>,
        S: SharedRoute<ClockApi<Shared>>,
        ReplySender<S>: Sync,
        <ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
    {
        on_drains::<Shared, S>(boot, config.retry);
        Clock::<Shared, ChannelsOf<S>>::new(&config).hosted(boot, config.host)
    }
}

pub(crate) mod local {
    use super::*;
    use crate::activation::local::PinAll;

    /// [`shared::clock`](crate::shared::clock), for grains that stay on the
    /// current thread.
    pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<Local>, S>
    where
        S: Silo + Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
        Clock<Local, ChannelsOf<S>>: PinAll<S, Interface = ClockApi<Local>>,
    {
        on_drains::<Local, S>(boot, config.retry);
        Clock::<Local, ChannelsOf<S>>::new(&config).hosted(boot, config.host)
    }
}

impl<S> LocalHandle<Flush<Local>, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>>,
{
    fn handle(
        &mut self,
        flush: Flush<Local>,
        cx: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S>::flush(self, flush, cx.silo());
        ready(Ok(()))
    }
}

impl<S> Handle<Flush<Shared>, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock,
{
    fn handle(
        &mut self,
        flush: Flush<Shared>,
        cx: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S>::flush(self, flush, cx.silo());
        ready(Ok(()))
    }
}

impl<S> LocalHandle<Ended<Local>, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>>,
{
    fn handle(
        &mut self,
        ended: Ended<Local>,
        _: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.ended(&ended);
        ready(Ok(()))
    }
}

impl<S> Handle<Ended<Shared>, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock,
{
    fn handle(
        &mut self,
        ended: Ended<Shared>,
        _: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.ended(&ended);
        ready(Ok(()))
    }
}

impl<S> LocalHandle<Settle<Local>, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>>,
{
    fn handle(
        &mut self,
        Settle { told }: Settle<Local>,
        _: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.settle_for(told);
        ready(Ok(()))
    }
}

impl<S> Handle<Settle<Shared>, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock,
{
    fn handle(
        &mut self,
        Settle { told }: Settle<Shared>,
        _: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.settle_for(told);
        ready(Ok(()))
    }
}

impl<S> LocalHandle<Missed<Local>, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
{
    fn handle(
        &mut self,
        missed: Missed<Local>,
        cx: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S>::missed(self, missed, cx.silo());
        ready(Ok(()))
    }
}

impl<S> Handle<Missed<Shared>, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock + Route<SpawnApi<SendTask>>,
{
    fn handle(
        &mut self,
        missed: Missed<Shared>,
        cx: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S>::missed(self, missed, cx.silo());
        ready(Ok(()))
    }
}

impl<S> LocalHandle<WakeAt<Local>, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
{
    fn handle(
        &mut self,
        wake: WakeAt<Local>,
        cx: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<Result<(), ClockFull>, NoReply>> {
        ready(Ok(Turns::<Local, S>::wake_at(self, wake, cx.silo())))
    }
}

impl<S> Handle<WakeAt<Shared>, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock + Route<SpawnApi<SendTask>>,
{
    fn handle(
        &mut self,
        wake: WakeAt<Shared>,
        cx: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<Result<(), ClockFull>, NoReply>> + Send {
        ready(Ok(Turns::<Shared, S>::wake_at(self, wake, cx.silo())))
    }
}

impl<S> LocalHandle<Tick, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>> + Route<SpawnApi<LocalTask>>,
{
    fn handle(
        &mut self,
        Tick: Tick,
        cx: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S>::tick(self, cx.silo());
        ready(Ok(()))
    }
}

impl<S> Handle<Tick, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock + Route<SpawnApi<SendTask>>,
{
    fn handle(
        &mut self,
        Tick: Tick,
        cx: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S>::tick(self, cx.silo());
        ready(Ok(()))
    }
}

impl<S> LocalHandle<Slots, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>>,
{
    fn handle(
        &mut self,
        Slots: Slots,
        _: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<usize, NoReply>> {
        ready(Ok(self.index.len()))
    }
}

impl<S> Handle<Slots, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock,
{
    fn handle(
        &mut self,
        Slots: Slots,
        _: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<usize, NoReply>> + Send {
        ready(Ok(self.index.len()))
    }
}

impl<S> LocalHandle<Sleeping, Cx<S, ClockApi<Local>>> for Clock<Local, ChannelsOf<S>>
where
    S: Route<ClockApi<Local>>,
{
    fn handle(
        &mut self,
        Sleeping: Sleeping,
        _: &mut Cx<S, ClockApi<Local>>,
    ) -> impl Future<Output = Result<bool, NoReply>> {
        ready(Ok(self.sleeping()))
    }
}

impl<S> Handle<Sleeping, Cx<S, ClockApi<Shared>>> for Clock<Shared, ChannelsOf<S>>
where
    S: SharedClock,
{
    fn handle(
        &mut self,
        Sleeping: Sleeping,
        _: &mut Cx<S, ClockApi<Shared>>,
    ) -> impl Future<Output = Result<bool, NoReply>> + Send {
        ready(Ok(self.sleeping()))
    }
}
