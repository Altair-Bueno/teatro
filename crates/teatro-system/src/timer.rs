use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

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
///
/// A timer runs on the silo where it was started, and each delivery goes
/// where the grain is, as a one-way message: to its activation on this
/// silo, or, encoded, to the silo that holds it; when no silo holds the
/// grain, it is activated where the directory places it. A request whose
/// message is never decoded from a frame, such as a `#[local]` one, reaches
/// the grain only on this silo, and is dropped when another silo holds it,
/// without a frame for the silo's undelivered hooks to hear of. Stopping or
/// replacing a timer reaches the timers of the silo asked only: a grain that
/// moved to another silo since it started a timer stops or replaces its
/// namesake there, while the first keeps delivering until it is stopped where
/// it runs, or that silo stops.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.timer",
    version = 1,
    key = (GrainId<I>, &'static str),
    placement = SiloOnly,
    params = &[InterfaceId::of::<I>()],
)]
pub trait TimerApi<I: GrainInterface, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[local]
    fn start(_: Start<I, Q>);
    #[accepts]
    #[local]
    fn stop(_: Stop);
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
    const NAME: &'static str = "_teatro.timer.start";
    type Reply = ();
}

/// Stop the timer, if it is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stop;

impl Message for Stop {
    const NAME: &'static str = "_teatro.timer.stop";
    type Reply = ();
}

/// The timers of grain `G`, which hold its own mailbox.
type TimersOf<G> = TimerApi<<G as teatro_core::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// The timer start of grain `G`.
type StartOf<G> = Start<<G as teatro_core::Grain>::Interface, <G as Interfaces>::Mailbox>;

/// Capability: set timers that deliver messages of grain `G`'s own
/// interfaces to the grain, including those of interfaces only `G`
/// implements, which no other grain can send. They reach it on another
/// silo only if they are decoded from frames, as [`TimerApi`] says.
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
