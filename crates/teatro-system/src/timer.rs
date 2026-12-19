use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;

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
