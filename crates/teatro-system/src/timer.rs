use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;

/// Timers that deliver requests to grains of interface `I`.
///
/// One timer is keyed by its target grain and a name. Timers live as long as
/// the silo that runs them; use [`ReminderApi`](crate::ReminderApi) for
/// deliveries that must survive restarts.
pub struct TimerApi<I>(PhantomData<fn() -> I>);

impl<I> fmt::Debug for TimerApi<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TimerApi")
    }
}

impl<I: GrainInterface> GrainInterface for TimerApi<I> {
    const NAME: &'static str = "teatro.timer";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<I>()];
    type Key = (GrainId<I>, &'static str);
    type Request = TimerRequest<I>;
    type Placement = SiloOnly;
}

/// Mailbox of [`TimerApi`].
pub enum TimerRequest<I: GrainInterface> {
    /// See [`Start`].
    Start(Start<I>),
    /// See [`Stop`].
    Stop(Stop),
}

impl<I: GrainInterface> fmt::Debug for TimerRequest<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Start(_) => "Start",
            Self::Stop(_) => "Stop",
        })
    }
}

/// Start or replace the timer: deliver `request` to the target after `due`,
/// then every `period`.
pub struct Start<I: GrainInterface> {
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries; `None` fires once.
    pub period: Option<Duration>,
    /// Request delivered to the target grain.
    pub request: I::Request,
}

impl<I: GrainInterface> fmt::Debug for Start<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Start")
            .field("due", &self.due)
            .field("period", &self.period)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface> Message for Start<I> {
    const NAME: &'static str = "teatro.timer.start";
    type Reply = ();
}

impl<I: GrainInterface> From<Start<I>> for TimerRequest<I> {
    fn from(msg: Start<I>) -> Self {
        Self::Start(msg)
    }
}

impl<I: GrainInterface> Accepts<Start<I>> for TimerApi<I> {}

/// Stop the timer, if it is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stop;

impl Message for Stop {
    const NAME: &'static str = "teatro.timer.stop";
    type Reply = ();
}

impl<I: GrainInterface> From<Stop> for TimerRequest<I> {
    fn from(msg: Stop) -> Self {
        Self::Stop(msg)
    }
}

impl<I: GrainInterface> Accepts<Stop> for TimerApi<I> {}
