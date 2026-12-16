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
///
/// `DELIVERY_ATTEMPTS` uses `0` for topic items delivered again until their
/// subscriber takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct SiloConfigWith<
    const RESPONSE_TIMEOUT_MS: u64 = 30_000,
    const RESOLVE_ATTEMPTS: u32 = 2,
    const DELIVERY_ATTEMPTS: u32 = 10,
    const DELIVERY_RETRY_MS: u64 = 1_000,
> {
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
    /// How many times the cluster's topic backend tries to hand an item to
    /// a subscriber, or to the grain keeping the subscribers of a type,
    /// before it drops the item for them; `None` tries until they take it.
    ///
    /// More than one attempt may deliver an item twice, when its subscriber
    /// took it but the reply did not arrive in time.
    #[builder(required, default = NonZeroU32::new(DELIVERY_ATTEMPTS))]
    delivery_attempts: Option<NonZeroU32>,
    /// How long the topic backend waits between those attempts.
    #[builder(default = Duration::from_millis(DELIVERY_RETRY_MS))]
    delivery_retry_every: Duration,
}

impl<const R: u64, const A: u32, const D: u32, const W: u64> Default
    for SiloConfigWith<R, A, D, W>
{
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
    /// How many times a topic item is offered to each subscriber; `None`
    /// until it takes it.
    fn delivery_attempts(&self) -> Option<NonZeroU32>;
    /// How long to wait before offering a topic item again.
    fn delivery_retry_every(&self) -> Duration;
}

impl<const R: u64, const A: u32, const D: u32, const W: u64> SiloSettings
    for SiloConfigWith<R, A, D, W>
{
    fn response_timeout(&self) -> Duration {
        self.response_timeout
    }

    fn resolve_attempts(&self) -> u32 {
        self.resolve_attempts
    }

    fn delivery_attempts(&self) -> Option<NonZeroU32> {
        self.delivery_attempts
    }

    fn delivery_retry_every(&self) -> Duration {
        self.delivery_retry_every
    }
}

/// Settings of a silo's part in a cluster, with the default compile-time
/// defaults.
pub type ClusterConfig = ClusterConfigWith;

/// Settings of a silo's part in a cluster: how it advertises itself, how
/// large its frames may grow and how much its network grains queue.
///
/// Capacities given as const parameters use `0` for
/// [`Capacity::Unbounded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ClusterConfigWith<
    const LEASE_MS: u64 = 30_000,
    const RENEW_MS: u64 = 10_000,
    const MAX_FORWARDS: u8 = 2,
    const FRAME_LIMIT: usize = 65_536,
    const PENDING_CALLS: usize = 0,
    const CALLS_MAILBOX: usize = 0,
    const INGRESS_MAILBOX: usize = 0,
> {
    /// How long the directory keeps the silo's advertisements. A silo that
    /// could not renew them for that long retires its virtual activations,
    /// since another silo may have claimed their grains.
    #[builder(default = Duration::from_millis(LEASE_MS))]
    lease: Duration,
    /// How often the silo renews its advertisements; shorter than the
    /// lease, so a renewal or two may fail without losing it.
    #[builder(default = Duration::from_millis(RENEW_MS))]
    renew_every: Duration,
    /// How many silos may forward a request whose grain moved on before it
    /// is answered with no reply.
    #[builder(default = MAX_FORWARDS)]
    max_forwards: u8,
    /// The largest encoded key, message or reply the silo sends.
    #[builder(default = FRAME_LIMIT)]
    frame_limit: usize,
    /// How many calls to other silos may await their replies at once;
    /// calls beyond it never receive one.
    #[builder(default = Capacity::from_const(PENDING_CALLS))]
    pending_calls: Capacity,
    /// Mailbox of the grain that files replies from other silos.
    #[builder(default = Capacity::from_const(CALLS_MAILBOX))]
    calls_mailbox: Capacity,
    /// Mailbox of the grain that takes the frames links receive.
    #[builder(default = Capacity::from_const(INGRESS_MAILBOX))]
    ingress_mailbox: Capacity,
}

impl<
    const L: u64,
    const R: u64,
    const H: u8,
    const F: usize,
    const P: usize,
    const C: usize,
    const I: usize,
> Default for ClusterConfigWith<L, R, H, F, P, C, I>
{
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The cluster settings the engine reads, whatever the compile-time
/// defaults of the [`ClusterConfigWith`] they came from.
pub trait ClusterSettings {
    /// How long the directory keeps the silo's advertisements.
    fn lease(&self) -> Duration;
    /// How often the silo renews its advertisements.
    fn renew_every(&self) -> Duration;
    /// How many silos may forward a request whose grain moved on.
    fn max_forwards(&self) -> u8;
    /// The largest encoded key, message or reply the silo sends.
    fn frame_limit(&self) -> usize;
    /// How many calls to other silos may await their replies at once.
    fn pending_calls(&self) -> Capacity;
    /// Mailbox of the grain that files replies from other silos.
    fn calls_mailbox(&self) -> Capacity;
    /// Mailbox of the grain that takes the frames links receive.
    fn ingress_mailbox(&self) -> Capacity;
}

impl<
    const L: u64,
    const R: u64,
    const H: u8,
    const F: usize,
    const P: usize,
    const C: usize,
    const I: usize,
> ClusterSettings for ClusterConfigWith<L, R, H, F, P, C, I>
{
    fn lease(&self) -> Duration {
        self.lease
    }

    fn renew_every(&self) -> Duration {
        self.renew_every
    }

    fn max_forwards(&self) -> u8 {
        self.max_forwards
    }

    fn frame_limit(&self) -> usize {
        self.frame_limit
    }

    fn pending_calls(&self) -> Capacity {
        self.pending_calls
    }

    fn calls_mailbox(&self) -> Capacity {
        self.calls_mailbox
    }

    fn ingress_mailbox(&self) -> Capacity {
        self.ingress_mailbox
    }
}

/// Settings of the grains of one interface on a silo, with the default
/// compile-time defaults.
pub type HostConfig = HostConfigWith;

/// Settings of the grains of one interface on a silo.
///
/// Capacities given as const parameters use `0` for
/// [`Capacity::Unbounded`]; `IDLE_MS` uses `0` for activations that never
/// retire; `DEFER_TURNS` and `DEFER_MS` use `0` for no such bound;
/// `LOCATION_TTL_MS` uses `0` for locations trusted until a link refuses
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct HostConfigWith<
    const IDLE_MS: u64 = 0,
    const MAILBOX: usize = 0,
    const ACTIVATOR: usize = 0,
    const DEFER_TURNS: u32 = 0,
    const DEFER_MS: u64 = 0,
    const LOCATIONS: usize = 0,
    const LOCATION_TTL_MS: u64 = 30_000,
    const PREFER_LOCAL: bool = true,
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
    /// How many grains living on other silos the interface's activator
    /// remembers the location of.
    #[builder(default = Capacity::from_const(LOCATIONS))]
    locations: Capacity,
    /// How long a remembered location is trusted before the directory is
    /// asked again; `None` trusts it until a link refuses it.
    #[builder(required, default = millis(LOCATION_TTL_MS))]
    location_ttl: Option<Duration>,
    /// Whether a silo that may host a grain claims it for itself when no
    /// silo holds it, rather than asking the directory where to place it.
    #[builder(default = PREFER_LOCAL)]
    prefer_local: bool,
}

impl<
    const I: u64,
    const M: usize,
    const A: usize,
    const T: u32,
    const D: u64,
    const L: usize,
    const LT: u64,
    const P: bool,
> Default for HostConfigWith<I, M, A, T, D, L, LT, P>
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
    /// How many locations of grains on other silos the activator keeps.
    fn locations(&self) -> Capacity;
    /// How long a remembered location is trusted.
    fn location_ttl(&self) -> Option<Duration>;
    /// Whether the silo claims grains for itself before asking the
    /// directory.
    fn prefer_local(&self) -> bool;
}

impl<
    const I: u64,
    const M: usize,
    const A: usize,
    const T: u32,
    const D: u64,
    const L: usize,
    const LT: u64,
    const P: bool,
> HostSettings for HostConfigWith<I, M, A, T, D, L, LT, P>
{
    fn locations(&self) -> Capacity {
        self.locations
    }

    fn location_ttl(&self) -> Option<Duration> {
        self.location_ttl
    }

    fn prefer_local(&self) -> bool {
        self.prefer_local
    }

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

/// How an activator places grains and remembers where other silos hold
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Locating {
    /// How many locations of grains on other silos it keeps.
    pub(crate) locations: Capacity,
    /// How long a remembered location is trusted.
    pub(crate) ttl: Option<Duration>,
    /// Whether it claims grains for its silo before asking the directory.
    pub(crate) prefer_local: bool,
}

impl Locating {
    pub(crate) fn of(config: &impl HostSettings) -> Self {
        Self {
            locations: config.locations(),
            ttl: config.location_ttl(),
            prefer_local: config.prefer_local(),
        }
    }
}
