use core::num::NonZeroU32;
use core::time::Duration;

use crate::binding::Capacity;

/// Zero milliseconds means "never", as const-generic defaults encode it.
const fn millis(ms: u64) -> Option<Duration> {
    if ms == 0 {
        None
    } else {
        Some(Duration::from_millis(ms))
    }
}

/// Settings of a whole silo, with the default compile-time defaults.
pub type SiloConfig = SiloConfigWith;

/// Settings of a whole silo.
///
/// Every value has a builder default given by a const parameter, so a
/// deployment can change the defaults at compile time, as in
/// `SiloConfigWith::<5_000, 2>::builder()`, and any value at run time
/// through the builder. [`SiloConfig`] names it with the default defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct SiloConfigWith<const RESPONSE_TIMEOUT_MS: u64 = 30_000, const RESOLVE_ATTEMPTS: u32 = 2>
{
    /// How long an awaited reply may take before it resolves to
    /// [`NoReply`](teatro::NoReply), and how long a sender waits for room
    /// in a full mailbox before the message is handed back undelivered.
    #[builder(default = Duration::from_millis(RESPONSE_TIMEOUT_MS))]
    response_timeout: Duration,
    /// How many activations of a virtual grain a request may be offered
    /// to: the one its activator named, and more if each ended before the
    /// request reached it, as an idle activation does. Activations ending
    /// every time mean the grain cannot be activated now, and the request
    /// is handed back undelivered.
    #[builder(default = RESOLVE_ATTEMPTS)]
    resolve_attempts: u32,
}

impl<const R: u64, const A: u32> Default for SiloConfigWith<R, A> {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The silo settings the engine reads, whatever the compile-time defaults
/// of the [`SiloConfigWith`] they came from.
pub trait SiloSettings {
    /// How long an awaited reply, or a sender waiting for room, may take.
    fn response_timeout(&self) -> Duration;
    /// How many activations of a virtual grain a request may be offered to.
    fn resolve_attempts(&self) -> u32;
}

impl<const R: u64, const A: u32> SiloSettings for SiloConfigWith<R, A> {
    fn response_timeout(&self) -> Duration {
        self.response_timeout
    }

    fn resolve_attempts(&self) -> u32 {
        self.resolve_attempts
    }
}

/// Settings of the grains of one interface on a silo, with the default
/// compile-time defaults.
pub type HostConfig = HostConfigWith;

/// Settings of the grains of one interface on a silo.
///
/// Capacities given as const parameters use `0` for
/// [`Capacity::Unbounded`]; `IDLE_MS` uses `0` for activations that never
/// retire; `DEFER_TURNS` and `DEFER_MS` use `0` for no such bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct HostConfigWith<
    const IDLE_MS: u64 = 0,
    const MAILBOX: usize = 0,
    const ACTIVATOR: usize = 0,
    const DEFER_TURNS: u32 = 0,
    const DEFER_MS: u64 = 0,
> {
    /// How long a virtual activation may receive nothing before it retires;
    /// `None` keeps it until the silo stops.
    #[builder(required, default = millis(IDLE_MS))]
    idle: Option<Duration>,
    /// Mailbox of each activation or pinned grain.
    #[builder(default = Capacity::from_const(MAILBOX))]
    mailbox: Capacity,
    /// Mailbox of the interface's activator: how many senders may wait for
    /// it to resolve the mailbox of an activation.
    #[builder(default = Capacity::from_const(ACTIVATOR))]
    activator: Capacity,
    /// How many deferred turns a virtual activation may hold unsaved; the
    /// one reaching it is saved before the next request runs.
    #[builder(required, default = NonZeroU32::new(DEFER_TURNS))]
    defer_turns: Option<NonZeroU32>,
    /// How long the first unsaved deferred turn of a virtual activation may
    /// wait for its save.
    ///
    /// With neither bound, a deferred turn is saved like any other.
    /// Deferred turns are also saved by the next turn that saves, and
    /// before the activation ends.
    #[builder(required, default = millis(DEFER_MS))]
    defer_for: Option<Duration>,
}

impl<const I: u64, const M: usize, const A: usize, const T: u32, const D: u64> Default
    for HostConfigWith<I, M, A, T, D>
{
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The host settings the engine reads, whatever the compile-time defaults
/// of the [`HostConfigWith`] they came from.
pub trait HostSettings {
    /// How long a virtual activation may receive nothing before it retires.
    fn idle(&self) -> Option<Duration>;
    /// Mailbox of each activation or pinned grain.
    fn mailbox(&self) -> Capacity;
    /// Mailbox of the interface's activator.
    fn activator(&self) -> Capacity;
    /// How many deferred turns a virtual activation may hold unsaved.
    fn defer_turns(&self) -> Option<NonZeroU32>;
    /// How long a deferred turn may wait for its save.
    fn defer_for(&self) -> Option<Duration>;
}

impl<const I: u64, const M: usize, const A: usize, const T: u32, const D: u64> HostSettings
    for HostConfigWith<I, M, A, T, D>
{
    fn idle(&self) -> Option<Duration> {
        self.idle
    }

    fn mailbox(&self) -> Capacity {
        self.mailbox
    }

    fn activator(&self) -> Capacity {
        self.activator
    }

    fn defer_turns(&self) -> Option<NonZeroU32> {
        self.defer_turns
    }

    fn defer_for(&self) -> Option<Duration> {
        self.defer_for
    }
}

/// When the deferred turns of a virtual activation are saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Deferral {
    /// How many unsaved deferred turns trigger a save.
    pub(crate) turns: Option<NonZeroU32>,
    /// How long the first unsaved deferred turn waits for its save.
    pub(crate) within: Option<Duration>,
}

impl Deferral {
    /// Deferred turns are saved like any other.
    pub(crate) const NEVER: Self = Self {
        turns: None,
        within: None,
    };

    pub(crate) fn of(config: &impl HostSettings) -> Self {
        Self {
            turns: config.defer_turns(),
            within: config.defer_for(),
        }
    }

    /// Whether a deferred turn may reply before it is saved.
    pub(crate) const fn defers(&self) -> bool {
        self.turns.is_some() || self.within.is_some()
    }
}
