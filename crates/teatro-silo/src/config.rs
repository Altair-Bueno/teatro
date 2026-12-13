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
/// `SiloConfigWith::<5_000, 1>::builder()`, and any value at run time
/// through the builder. [`SiloConfig`] names it with the default defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct SiloConfigWith<const RESPONSE_TIMEOUT_MS: u64 = 30_000, const RETRY_MS: u64 = 1> {
    /// How long an awaited reply may take before it resolves to
    /// [`NoReply`](teatro::NoReply).
    #[builder(default = Duration::from_millis(RESPONSE_TIMEOUT_MS))]
    response_timeout: Duration,
    /// How long the engine waits before offering a request again to a
    /// mailbox that was full, such as a store's or an activator's.
    #[builder(default = Duration::from_millis(RETRY_MS))]
    retry: Duration,
}

impl<const R: u64, const T: u64> Default for SiloConfigWith<R, T> {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The silo settings the engine reads, whatever the compile-time defaults
/// of the [`SiloConfigWith`] they came from.
pub trait SiloSettings {
    /// How long an awaited reply may take.
    fn response_timeout(&self) -> Duration;
    /// The pause before offering a request again to a full mailbox.
    fn retry(&self) -> Duration;
}

impl<const R: u64, const T: u64> SiloSettings for SiloConfigWith<R, T> {
    fn response_timeout(&self) -> Duration {
        self.response_timeout
    }

    fn retry(&self) -> Duration {
        self.retry
    }
}

/// Settings of the grains of one interface on a silo, with the default
/// compile-time defaults.
pub type HostConfig = HostConfigWith;

/// Settings of the grains of one interface on a silo.
///
/// Capacities given as const parameters use `0` for
/// [`Capacity::Unbounded`]; `IDLE_MS` uses `0` for activations that never
/// retire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct HostConfigWith<
    const IDLE_MS: u64 = 0,
    const MAILBOX: usize = 0,
    const ACTIVATOR: usize = 0,
    const BACKLOG: usize = 0,
> {
    /// How long a virtual activation may receive nothing before it retires;
    /// `None` keeps it until the silo stops.
    #[builder(required, default = millis(IDLE_MS))]
    idle: Option<Duration>,
    /// Mailbox of each activation or pinned grain.
    #[builder(default = Capacity::from_const(MAILBOX))]
    mailbox: Capacity,
    /// Mailbox of the interface's activator: how many requests may wait to
    /// be routed before senders get their message handed back.
    #[builder(default = Capacity::from_const(ACTIVATOR))]
    activator: Capacity,
    /// Requests the activator holds for an activation whose mailbox is
    /// full; beyond it, requests are answered with no reply.
    #[builder(default = Capacity::from_const(BACKLOG))]
    backlog: Capacity,
}

impl<const I: u64, const M: usize, const A: usize, const B: usize> Default
    for HostConfigWith<I, M, A, B>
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
    /// Requests held for an activation whose mailbox is full.
    fn backlog(&self) -> Capacity;
}

impl<const I: u64, const M: usize, const A: usize, const B: usize> HostSettings
    for HostConfigWith<I, M, A, B>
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

    fn backlog(&self) -> Capacity {
        self.backlog
    }
}
