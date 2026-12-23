use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Activation;
use teatro_core::CallError;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Interfaces;
use teatro_core::LocalOnSilo;
use teatro_core::Message;
use teatro_core::OnSilo;
use teatro_core::SiloOnly;
use teatro_core::runtime::Decodes;
use teatro_core::runtime::Embed;
use teatro_core::runtime::Pick;

/// Timers that deliver requests `Q` to grains of interface `I`: the
/// interface's own requests, or what a grain that implements other
/// interfaces too takes, such as a message of an interface only it knows.
///
/// One timer is keyed by its target grain and a name: the grain behind this
/// interface on each silo hands every start and stop to the reminder grain
/// that keeps the timers of the target grain, a stored virtual grain placed
/// wherever the directory says, first on the silo that asks. While that
/// reminder grain is active, a grain that moved to another silo since it
/// started a timer replaces or stops that same timer, and a timer started
/// again under its name replaces it wherever it ran. Every message a timer
/// delivers can cross silos: grains start timers through [`LocalSetTimer`]
/// and [`SetTimer`], which accept only messages their interface decodes
/// from a frame.
///
/// Only a start or stop answered `Ok` comes before the later ones of its
/// timer. One still on its way, or that got no reply, may take effect after
/// them, even some response timeouts later and although they were answered
/// `Ok`: see [`Stop`].
///
/// Each delivery goes where the grain is, as a one-way message from its
/// reminder grain: to its activation on that silo, or, encoded, to the silo
/// that holds it; when no silo holds the grain, it is activated where the
/// directory places it.
///
/// A start is answered `Ok` once the timer is kept, whether or not a silo
/// can hold the target grain. While none can, each firing fails to leave and
/// is tried again.
///
/// Timers live where the silo's store for reminder grains keeps them. With a
/// store of each silo's own, such as a memory store, the timers a silo keeps
/// end when it drains, is fenced, crashes or stops; nothing starts them again
/// until the grain does. A store that outlives the silo keeps them with
/// deadlines in time since the Unix epoch, so a silo that knows that time
/// reads them as they were set, and one with a network keeps only messages
/// its codec encodes. Nothing wakes them yet after their silo crashed or
/// restarted: use [`ReminderApi`](crate::ReminderApi) for deliveries that must
/// survive that.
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
///
/// A stop can overtake a start sent just before it, one way or without
/// waiting for its reply, and the timer then runs on: wait until the start
/// is answered `Ok`, then stop. A start that got no reply is not settled by
/// a stop answered `Ok`: it may still land after the stop, so stop such a
/// timer again if it still fires.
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
/// implements, which no other grain can send.
///
/// A timer may run on another silo than the grain and reach it there, so
/// its message must be decoded from frames: a private message only if
/// `#[message(name)]` names it, and never a `#[local]` one, refused at
/// compile time as reminders refuse them, since the interface does not
/// [`Decodes`] it. A silo without a network delivers it as it is.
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
    ) -> impl Future<Output = Result<(), CallError>>
    where
        M: Message,
        G::Implements: Pick<M, N, Interface: Decodes<M>>,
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
    ) -> impl Future<Output = Result<(), CallError>>
    where
        M: Message,
        G::Implements: Pick<M, N, Interface: Decodes<M>>,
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
) -> Result<(), CallError> {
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
    ) -> impl Future<Output = Result<(), CallError>> + Send
    where
        M: Message,
        G::Implements: Pick<M, N, Interface: Decodes<M>>,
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
    ) -> impl Future<Output = Result<(), CallError>> + Send
    where
        M: Message,
        G::Implements: Pick<M, N, Interface: Decodes<M>>,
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
) -> Result<(), CallError>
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
