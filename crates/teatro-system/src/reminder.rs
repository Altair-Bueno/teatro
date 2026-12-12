use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::{Accepts, GrainId, GrainInterface, InterfaceId, Message, SiloOnly};

/// Durable reminders that deliver requests to grains of interface `I`,
/// reactivating them if needed and surviving silo restarts.
///
/// One reminder is keyed by its target grain and a name.
pub struct ReminderApi<I>(PhantomData<fn() -> I>);

impl<I> fmt::Debug for ReminderApi<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReminderApi")
    }
}

impl<I: GrainInterface> GrainInterface for ReminderApi<I> {
    const NAME: &'static str = "teatro.reminder";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<I>()];
    type Key = (GrainId<I>, &'static str);
    type Request = ReminderRequest<I>;
    type Placement = SiloOnly;
}

/// Mailbox of [`ReminderApi`].
pub enum ReminderRequest<I: GrainInterface> {
    /// See [`Register`].
    Register(Register<I>),
    /// See [`Unregister`].
    Unregister(Unregister),
}

impl<I: GrainInterface> fmt::Debug for ReminderRequest<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Register(_) => "Register",
            Self::Unregister(_) => "Unregister",
        })
    }
}

/// Register or replace the reminder: deliver `request` to the target after
/// `due`, then every `period`.
pub struct Register<I: GrainInterface> {
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries.
    pub period: Duration,
    /// Request delivered to the target grain.
    pub request: I::Request,
}

impl<I: GrainInterface> fmt::Debug for Register<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Register")
            .field("due", &self.due)
            .field("period", &self.period)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface> Message for Register<I> {
    const NAME: &'static str = "teatro.reminder.register";
    type Reply = ();
}

impl<I: GrainInterface> From<Register<I>> for ReminderRequest<I> {
    fn from(msg: Register<I>) -> Self {
        Self::Register(msg)
    }
}

impl<I: GrainInterface> Accepts<Register<I>> for ReminderApi<I> {}

/// Remove the reminder, if it exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unregister;

impl Message for Unregister {
    const NAME: &'static str = "teatro.reminder.unregister";
    type Reply = ();
}

impl<I: GrainInterface> From<Unregister> for ReminderRequest<I> {
    fn from(msg: Unregister) -> Self {
        Self::Unregister(msg)
    }
}

impl<I: GrainInterface> Accepts<Unregister> for ReminderApi<I> {}
