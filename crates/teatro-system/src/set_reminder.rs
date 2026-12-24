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

/// Reminders that deliver requests `Q` to grains of interface `I`: the
/// interface's own requests, or what a grain that implements other
/// interfaces too takes, such as a message of an interface only it knows.
///
/// One reminder is keyed by its target grain and a name: the grain behind this
/// interface on each silo hands every start and stop to the reminder grain of
/// the target grain, a stored virtual grain placed wherever the directory says,
/// first on the silo that asks. While that reminder grain is active, a grain
/// that moved to another silo since it started a reminder replaces or stops
/// that same reminder, and a reminder started again under its name replaces it
/// wherever it ran. Every message a reminder delivers can cross silos: grains set reminders through [`LocalSetReminder`](crate::LocalSetReminder)
/// and [`SetReminder`](crate::SetReminder), which accept only messages their
/// interface decodes from a frame.
///
/// Only a start or stop answered `Ok` comes before the later ones of its
/// reminder. One still on its way, or that got no reply, may take effect after
/// them, even some response timeouts later and although they were answered
/// `Ok`: see [`Stop`].
///
/// Each delivery goes where the grain is, as a one-way message from its
/// reminder grain: to its activation on that silo, or, encoded, to the silo
/// that holds it; when no silo holds the grain, it is activated where the
/// directory places it.
///
/// A start is answered `Ok` once the reminder is kept, whether or not a silo
/// can hold the target grain. While none can, each firing fails to leave and
/// is tried again.
///
/// Reminders live where the silo's store for reminder grains keeps them. With a
/// store of each silo's own, such as a memory store, the reminders a silo keeps
/// end when it drains, is fenced, crashes or stops; nothing starts them again
/// until the grain does. A store that outlives the silo keeps them with
/// deadlines in time since the Unix epoch, so a silo that knows that time
/// reads them as they were set, and one with a network keeps only messages
/// its codec encodes. After their silo crashed or restarted, a silo that
/// looks through that store finds them, and they fire late rather than never,
/// unless their message [expired](Start::ttl) meanwhile: a one-shot reminder is
/// then given up, which its silo reports, and a periodic one goes on with its
/// next period.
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
/// A stop can overtake a start sent just before it, one way or without
/// waiting for its reply, and the reminder then runs on: wait until the start
/// is answered `Ok`, then stop. A start that got no reply is not settled by
/// a stop answered `Ok`: it may still land after the stop, so stop such a
/// reminder again if it still fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stop;

impl Message for Stop {
    const NAME: &'static str = "_teatro.set_reminder.stop";
    type Reply = ();
}
