use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;

use crate::reminder::ReminderName;
use crate::reminder::Schedule;

/// Reminders that deliver requests `Q` to grains of interface `I`, keyed by the
/// target grain and a name.
///
/// `Q` is the interface's own requests, or what a grain with several
/// interfaces takes. Grains do not call this: they use
/// [`LocalSetReminder`](crate::reminder::LocalSetReminder) or
/// [`SetReminder`](crate::reminder::SetReminder). See
/// [where reminders are kept](crate::reminder#where-they-are-kept).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.set_reminder",
    version = 1,
    key = (GrainId<I>, ReminderName),
    placement = SiloOnly,
    params = &[InterfaceId::of::<I>()],
)]
pub trait SetReminderApi<I: GrainInterface, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[silo_only]
    fn start(_: Start<I, Q>);
    #[accepts]
    #[silo_only]
    fn stop(_: Stop);
}

/// Start or replace the reminder: deliver `request` to the target on
/// `schedule`.
pub struct Start<I: GrainInterface, Q = <I as GrainInterface>::Request> {
    /// When to deliver the request.
    pub schedule: Schedule,
    /// How long after it came due the request is still worth delivering, as
    /// [`Message::TTL`]; `None` for ever.
    pub ttl: Option<Duration>,
    /// Request delivered to the target grain.
    pub request: Q,
    interface: PhantomData<fn() -> I>,
}

impl<I: GrainInterface, Q> Start<I, Q> {
    /// Deliver `request` on `schedule`, however late.
    pub const fn new(schedule: Schedule, request: Q) -> Self {
        Self {
            schedule,
            ttl: None,
            request,
            interface: PhantomData,
        }
    }

    /// The same start, whose request is worth delivering for `ttl` after
    /// each time it comes due, if any.
    #[must_use]
    pub const fn with_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.ttl = ttl;
        self
    }
}

impl<I: GrainInterface, Q> fmt::Debug for Start<I, Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Start")
            .field("schedule", &self.schedule)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, Q: 'static> Message for Start<I, Q> {
    const NAME: &'static str = "_teatro.set_reminder.start";
    type Reply = ();
}

/// Stop the reminder, if it is running.
///
/// A stop can overtake a start sent just before it: see
/// [stopping](crate::reminder#stopping).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stop;

impl Message for Stop {
    const NAME: &'static str = "_teatro.set_reminder.stop";
    type Reply = ();
}
