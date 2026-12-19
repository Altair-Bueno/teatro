use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::Activation;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Interfaces;
use teatro_core::LocalOnSilo;
use teatro_core::Message;
use teatro_core::NoReply;
use teatro_core::OnSilo;
use teatro_core::SiloOnly;
use teatro_core::runtime::Embed;
use teatro_core::runtime::Pick;

/// Timers that deliver requests `Q` to grains of interface `I`: the
/// interface's own requests, or what a grain that implements other
/// interfaces too takes, such as a message of an interface only it knows.
///
/// One timer is keyed by its target grain and a name. Timers live as long as
/// the silo that runs them; use [`ReminderApi`](crate::ReminderApi) for
/// deliveries that must survive restarts.
pub struct TimerApi<I: GrainInterface, Q = <I as GrainInterface>::Request>(
    PhantomData<fn() -> (I, Q)>,
);

impl<I: GrainInterface, Q> fmt::Debug for TimerApi<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TimerApi")
    }
}

impl<I: GrainInterface, Q: 'static> GrainInterface for TimerApi<I, Q> {
    const NAME: &'static str = "teatro.timer";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<I>()];
    type Key = (GrainId<I>, &'static str);
    type Request = TimerRequest<I, Q>;
    type Placement = SiloOnly;
}

/// Mailbox of [`TimerApi`].
pub enum TimerRequest<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    /// See [`Start`].
    Start(Start<I, Q>),
    /// See [`Stop`].
    Stop(Stop),
}

impl<I: GrainInterface, Q> fmt::Debug for TimerRequest<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Start(_) => "Start",
            Self::Stop(_) => "Stop",
        })
    }
}

/// Start or replace the timer: deliver `request` to the target after `due`,
/// then every `period`.
pub struct Start<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries; `None` fires once.
    pub period: Option<Duration>,
    /// Request delivered to the target grain.
    pub request: Q,
    interface: PhantomData<fn() -> I>,
}

impl<I: GrainInterface, Q> Start<I, Q> {
    /// Deliver `request` after `due`, then every `period`, or once.
    pub const fn new(due: Duration, period: Option<Duration>, request: Q) -> Self {
        Self {
            due,
            period,
            request,
            interface: PhantomData,
        }
    }
}

impl<I: GrainInterface, Q> fmt::Debug for Start<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Start")
            .field("due", &self.due)
            .field("period", &self.period)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, Q: 'static> Message for Start<I, Q> {
    const NAME: &'static str = "teatro.timer.start";
    type Reply = ();
}

impl<I: GrainInterface, Q> From<Start<I, Q>> for TimerRequest<I, Q> {
    fn from(msg: Start<I, Q>) -> Self {
        Self::Start(msg)
    }
}

impl<I: GrainInterface, Q: 'static> Accepts<Start<I, Q>> for TimerApi<I, Q> {}

/// Stop the timer, if it is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stop;

impl Message for Stop {
    const NAME: &'static str = "teatro.timer.stop";
    type Reply = ();
}

impl<I: GrainInterface, Q> From<Stop> for TimerRequest<I, Q> {
    fn from(msg: Stop) -> Self {
        Self::Stop(msg)
    }
}

impl<I: GrainInterface, Q: 'static> Accepts<Stop> for TimerApi<I, Q> {}

/// The timers of grain `G`, which hold its own mailbox.
type TimersOf<G> = TimerApi<<G as teatro_core::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// The timer start of grain `G`.
type StartOf<G> = Start<<G as teatro_core::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// Capability: set timers that deliver messages of grain `G`'s own
/// interfaces to the running activation, including those of interfaces
/// only `G` implements, which no other grain can send.
///
/// Every context that reaches the timers of `G`'s mailbox has it.
pub trait LocalSetTimer<G: Interfaces>:
    Activation<Interface = G::Interface> + LocalOnSilo<TimersOf<G>, StartOf<G>>
{
    /// Deliver `msg` to this grain once, after `due`, replacing the timer
    /// called `name`.
    fn after<M, N>(
        &mut self,
        name: &'static str,
        due: Duration,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>>
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        start_local(self, name, StartOf::<G>::new(due, None, G::mail(msg)))
    }

    /// Deliver `msg` to this grain after `due`, then every `period`,
    /// replacing the timer called `name`.
    fn every<M, N>(
        &mut self,
        name: &'static str,
        due: Duration,
        period: Duration,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>>
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        start_local(
            self,
            name,
            StartOf::<G>::new(due, Some(period), G::mail(msg)),
        )
    }
}

/// Start the timer `name` of the grain running in `cx`.
async fn start_local<G: Interfaces, C: LocalSetTimer<G> + ?Sized>(
    cx: &mut C,
    name: &'static str,
    start: StartOf<G>,
) -> Result<(), NoReply> {
    let timer = (cx.id().clone(), name);
    LocalOnSilo::<TimersOf<G>, _>::call_local(cx, &timer, start).await
}

impl<G, C> LocalSetTimer<G> for C
where
    G: Interfaces,
    C: Activation<Interface = G::Interface> + LocalOnSilo<TimersOf<G>, StartOf<G>>,
{
}

/// [`LocalSetTimer`] for work-stealing executors.
pub trait SetTimer<G: Interfaces<Mailbox: Send, Interface: GrainInterface<Key: Send>>>:
    Activation<Interface = G::Interface> + OnSilo<TimersOf<G>, StartOf<G>> + Send
{
    /// Deliver `msg` to this grain once, after `due`, replacing the timer
    /// called `name`.
    fn after<M, N>(
        &mut self,
        name: &'static str,
        due: Duration,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>> + Send
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        start_shared(self, name, StartOf::<G>::new(due, None, G::mail(msg)))
    }

    /// Deliver `msg` to this grain after `due`, then every `period`,
    /// replacing the timer called `name`.
    fn every<M, N>(
        &mut self,
        name: &'static str,
        due: Duration,
        period: Duration,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>> + Send
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        start_shared(
            self,
            name,
            StartOf::<G>::new(due, Some(period), G::mail(msg)),
        )
    }
}

/// [`start_local`] for work-stealing executors.
async fn start_shared<G, C>(
    cx: &mut C,
    name: &'static str,
    start: StartOf<G>,
) -> Result<(), NoReply>
where
    G: Interfaces<Mailbox: Send, Interface: GrainInterface<Key: Send>>,
    C: SetTimer<G> + ?Sized,
{
    let timer = (cx.id().clone(), name);
    OnSilo::<TimersOf<G>, _>::call_local(cx, &timer, start).await
}

impl<G, C> SetTimer<G> for C
where
    G: Interfaces<Mailbox: Send, Interface: GrainInterface<Key: Send>>,
    C: Activation<Interface = G::Interface> + OnSilo<TimersOf<G>, StartOf<G>> + Send,
{
}
