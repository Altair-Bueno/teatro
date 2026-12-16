use alloc::borrow::Cow;
use core::num::NonZeroUsize;
use core::time::Duration;

/// Settings of reminders, with the default compile-time defaults.
pub type ReminderConfig = ReminderConfigWith;

/// Settings of the reminders kept in `JetStream`.
///
/// `IN_FLIGHT`, `MAX_PENDING` and `DELIVERY_ATTEMPTS` use `0` for no bound.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct ReminderConfigWith<
    const REPLICAS: usize = 1,
    const IN_FLIGHT: usize = 64,
    const MAX_PENDING: u32 = 1_000,
    const ACK_WAIT_MS: u64 = 30_000,
    const RETRY_MS: u64 = 5_000,
    const DELIVERY_ATTEMPTS: u32 = 0,
    const MAX_KEY_LEN: usize = 256,
    const INITIAL_BUFFER_LEN: usize = 64,
> {
    /// Name of the stream holding the reminders, `teatro-reminders` by
    /// default. It is created if missing.
    #[builder(into, default = Cow::Borrowed("teatro-reminders"))]
    stream: Cow<'static, str>,
    /// What the subjects of the stream start with, `teatro.reminders` by
    /// default.
    #[builder(into, default = Cow::Borrowed("teatro.reminders"))]
    prefix: Cow<'static, str>,
    /// How many NATS servers keep a copy of the stream, when it is created.
    #[builder(default = REPLICAS)]
    replicas: usize,
    /// How many fired reminders of one interface a silo delivers at once.
    #[builder(default = IN_FLIGHT)]
    in_flight: usize,
    /// How many fired reminders of one interface the whole cluster delivers
    /// at once.
    #[builder(default = MAX_PENDING)]
    max_pending: u32,
    /// How long after a silo stops working on a fired reminder another one
    /// takes it over. A silo still working on one says so every half of it,
    /// so it does not bound how long grains take.
    #[builder(default = Duration::from_millis(ACK_WAIT_MS))]
    ack_wait: Duration,
    /// How long after a failed delivery the next one comes, and after losing
    /// NATS a silo looks for fired reminders again.
    #[builder(default = Duration::from_millis(RETRY_MS))]
    retry_every: Duration,
    /// How many times a fired reminder is delivered before it is given up.
    #[builder(default = DELIVERY_ATTEMPTS)]
    delivery_attempts: u32,
    /// Longest encoded grain key a reminder may have. Keys are part of NATS
    /// subjects, at two characters a byte, and servers bound those.
    #[builder(default = MAX_KEY_LEN)]
    max_key_len: usize,
    /// Size of the first buffer a key is encoded into, doubled until the key
    /// fits or reaches `max_key_len`.
    #[builder(default = INITIAL_BUFFER_LEN)]
    initial_buffer_len: usize,
}

impl<
    const R: usize,
    const F: usize,
    const P: u32,
    const A: u64,
    const E: u64,
    const D: u32,
    const K: usize,
    const B: usize,
> Default for ReminderConfigWith<R, F, P, A, E, D, K, B>
{
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The settings of reminders, whatever the compile-time defaults of the
/// [`ReminderConfigWith`] they came from.
pub trait ReminderSettings {
    /// Name of the stream holding the reminders.
    fn stream(&self) -> &str;
    /// What the subjects of the stream start with.
    fn prefix(&self) -> &str;
    /// How many NATS servers keep a copy of the stream.
    fn replicas(&self) -> usize;
    /// How many fired reminders of one interface a silo delivers at once;
    /// `None` for no bound.
    fn in_flight(&self) -> Option<NonZeroUsize>;
    /// How many fired reminders of one interface the cluster delivers at
    /// once; `0` for no bound.
    fn max_pending(&self) -> u32;
    /// How long after a silo stops working on a fired reminder another one
    /// takes it over.
    fn ack_wait(&self) -> Duration;
    /// How long after a failed delivery the next one comes.
    fn retry_every(&self) -> Duration;
    /// How many times a fired reminder is delivered; `0` for no bound.
    fn delivery_attempts(&self) -> u32;
    /// Longest encoded grain key a reminder may have.
    fn max_key_len(&self) -> usize;
    /// Size of the first buffer a key is encoded into.
    fn initial_buffer_len(&self) -> usize;
}

impl<
    const R: usize,
    const F: usize,
    const P: u32,
    const A: u64,
    const E: u64,
    const D: u32,
    const K: usize,
    const B: usize,
> ReminderSettings for ReminderConfigWith<R, F, P, A, E, D, K, B>
{
    fn stream(&self) -> &str {
        &self.stream
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn replicas(&self) -> usize {
        self.replicas
    }

    fn in_flight(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(self.in_flight)
    }

    fn max_pending(&self) -> u32 {
        self.max_pending
    }

    fn ack_wait(&self) -> Duration {
        self.ack_wait
    }

    fn retry_every(&self) -> Duration {
        self.retry_every
    }

    fn delivery_attempts(&self) -> u32 {
        self.delivery_attempts
    }

    fn max_key_len(&self) -> usize {
        self.max_key_len
    }

    fn initial_buffer_len(&self) -> usize {
        self.initial_buffer_len
    }
}

/// Settings of a silo's NATS links, with the default compile-time defaults.
pub type LinkConfig = LinkConfigWith;

/// Settings of a silo's NATS links.
///
/// `IN_FLIGHT` and `SERVING` use `0` for no bound.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LinkConfigWith<
    const IN_FLIGHT: usize = 64,
    const SERVING: usize = 1_024,
    const MAX_MESSAGE: usize = 1_048_576,
    const TIMEOUT_MS: u64 = 5_000,
    const INITIAL_BUFFER_LEN: usize = 256,
> {
    /// What the subjects of the cluster's silos start with, `teatro.link`
    /// by default. Clusters sharing NATS servers need one each.
    #[builder(into, default = Cow::Borrowed("teatro.link"))]
    prefix: Cow<'static, str>,
    /// How many frames may be on their way to one peer at once; frames
    /// beyond it are refused.
    #[builder(default = IN_FLIGHT)]
    in_flight: usize,
    /// How many frames from peers the silo takes in at once; others wait in
    /// the NATS client.
    #[builder(default = SERVING)]
    serving: usize,
    /// The largest message the silo sends, in bytes: at most the
    /// `max_payload` of the NATS servers, 1 MiB unless configured.
    #[builder(default = MAX_MESSAGE)]
    max_message: usize,
    /// How long a peer may take to accept a frame.
    #[builder(default = Duration::from_millis(TIMEOUT_MS))]
    timeout: Duration,
    /// Size of the first buffer a frame is encoded into, doubled until the
    /// frame fits or reaches `max_message`.
    #[builder(default = INITIAL_BUFFER_LEN)]
    initial_buffer_len: usize,
}

impl<const F: usize, const S: usize, const M: usize, const T: u64, const B: usize> Default
    for LinkConfigWith<F, S, M, T, B>
{
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The settings of NATS links, whatever the compile-time defaults of the
/// [`LinkConfigWith`] they came from.
pub trait LinkSettings {
    /// What the subjects of the cluster's silos start with.
    fn prefix(&self) -> &str;
    /// How many frames may be on their way to one peer at once; `None` for
    /// no bound.
    fn in_flight(&self) -> Option<NonZeroUsize>;
    /// How many frames from peers the silo takes in at once; `None` for no
    /// bound.
    fn serving(&self) -> Option<NonZeroUsize>;
    /// The largest message the silo sends, in bytes.
    fn max_message(&self) -> usize;
    /// How long a peer may take to accept a frame.
    fn timeout(&self) -> Duration;
    /// Size of the first buffer a frame is encoded into.
    fn initial_buffer_len(&self) -> usize;
}

impl<const F: usize, const S: usize, const M: usize, const T: u64, const B: usize> LinkSettings
    for LinkConfigWith<F, S, M, T, B>
{
    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn in_flight(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(self.in_flight)
    }

    fn serving(&self) -> Option<NonZeroUsize> {
        NonZeroUsize::new(self.serving)
    }

    fn max_message(&self) -> usize {
        self.max_message
    }

    fn timeout(&self) -> Duration {
        self.timeout
    }

    fn initial_buffer_len(&self) -> usize {
        self.initial_buffer_len
    }
}

/// Settings of a store of grains, with the default compile-time defaults.
pub type StoreConfig = StoreConfigWith;

/// Settings of a [`NatsStore`](crate::NatsStore).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct StoreConfigWith<
    const REPLICAS: usize = 1,
    const MAX_KEY_LEN: usize = 256,
    const MAX_ENCODED_LEN: usize = 1_048_576,
    const INITIAL_BUFFER_LEN: usize = 256,
> {
    /// Name of the bucket holding the grains, `teatro-grains` by default. It
    /// is created if missing.
    #[builder(into, default = Cow::Borrowed("teatro-grains"))]
    bucket: Cow<'static, str>,
    /// How many NATS servers keep a copy of the bucket, when it is created.
    #[builder(default = REPLICAS)]
    replicas: usize,
    /// Longest encoded key of a stored grain. Keys are part of NATS
    /// subjects, at two characters a byte, and servers bound those.
    #[builder(default = MAX_KEY_LEN)]
    max_key_len: usize,
    /// Largest encoded grain; larger ones fail to save. A grain is one NATS
    /// message, so the `max_payload` of the servers, 1 MiB unless
    /// configured, bounds it too.
    #[builder(default = MAX_ENCODED_LEN)]
    max_encoded_len: usize,
    /// Size of the first buffer a grain or key is encoded into, doubled
    /// until it fits or reaches its bound.
    #[builder(default = INITIAL_BUFFER_LEN)]
    initial_buffer_len: usize,
}

impl<const R: usize, const K: usize, const M: usize, const B: usize> Default
    for StoreConfigWith<R, K, M, B>
{
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The settings of a store of grains, whatever the compile-time defaults of
/// the [`StoreConfigWith`] they came from.
pub trait StoreSettings {
    /// Name of the bucket holding the grains.
    fn bucket(&self) -> &str;
    /// How many NATS servers keep a copy of the bucket.
    fn replicas(&self) -> usize;
    /// Longest encoded key of a stored grain.
    fn max_key_len(&self) -> usize;
    /// Largest encoded grain.
    fn max_encoded_len(&self) -> usize;
    /// Size of the first buffer a grain or key is encoded into.
    fn initial_buffer_len(&self) -> usize;
}

impl<const R: usize, const K: usize, const M: usize, const B: usize> StoreSettings
    for StoreConfigWith<R, K, M, B>
{
    fn bucket(&self) -> &str {
        &self.bucket
    }

    fn replicas(&self) -> usize {
        self.replicas
    }

    fn max_key_len(&self) -> usize {
        self.max_key_len
    }

    fn max_encoded_len(&self) -> usize {
        self.max_encoded_len
    }

    fn initial_buffer_len(&self) -> usize {
        self.initial_buffer_len
    }
}

/// Settings of a directory, with the default compile-time defaults.
pub type DirectoryConfig = DirectoryConfigWith;

/// Settings of a [`NatsDirectory`](crate::NatsDirectory).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct DirectoryConfigWith<
    const REPLICAS: usize = 1,
    const REQUEST_TIMEOUT_MS: u64 = 5_000,
    const TTL_MARGIN_MS: u64 = 15_000,
    const COALESCE_MS: u64 = 1_000,
    const KEEPALIVE_MS: u64 = 5_000,
    const MARKER_TTL_MS: u64 = 60_000,
    const SWEEP_MS: u64 = 300_000,
    const CLAIM_ATTEMPTS: u32 = 8,
    const MAX_KEY_LEN: usize = 256,
    const INITIAL_BUFFER_LEN: usize = 64,
> {
    /// Name of the stream holding the directory, `teatro-directory` by
    /// default. It is created if missing. Clusters sharing NATS servers need
    /// one each.
    #[builder(into, default = Cow::Borrowed("teatro-directory"))]
    stream: Cow<'static, str>,
    /// What the subjects of the stream start with, `teatro.directory` by
    /// default.
    #[builder(into, default = Cow::Borrowed("teatro.directory"))]
    prefix: Cow<'static, str>,
    /// The subject prefix of the `JetStream` API, `$JS.API` by default and
    /// `$JS.{domain}.API` for a domain. It must be that of the context the
    /// directory is opened with.
    #[builder(into, default = Cow::Borrowed("$JS.API"))]
    api_prefix: Cow<'static, str>,
    /// Stable name of the silo across restarts, such as the pod name of a
    /// `StatefulSet`; none by default.
    ///
    /// A silo starting under a name ends the session of the silo that
    /// started under it before, so that one's grains are free at once
    /// instead of when its session expires.
    #[builder(into)]
    name: Option<String>,
    /// How many NATS servers keep a copy of the stream, when it is created.
    #[builder(default = REPLICAS)]
    replicas: usize,
    /// How long a lookup may take. Claims and advertisements follow the
    /// timeout of the `JetStream` context.
    #[builder(default = Duration::from_millis(REQUEST_TIMEOUT_MS))]
    request_timeout: Duration,
    /// How much longer than the silo's lease and renewal period its session
    /// lasts. A silo out of reach of NATS fences when its lease ends; the
    /// margin must leave its grains time to finish the turns they are in,
    /// and exceed how far apart the clocks of the NATS servers are.
    #[builder(default = Duration::from_millis(TTL_MARGIN_MS))]
    ttl_margin: Duration,
    /// How long after a renewal advertisements count on it instead of
    /// renewing the session again. The session lasts this much longer.
    #[builder(default = Duration::from_millis(COALESCE_MS))]
    coalesce: Duration,
    /// How often [`Upkeep`](crate::Upkeep) renews the session between
    /// advertisements.
    #[builder(default = Duration::from_millis(KEEPALIVE_MS))]
    keepalive_every: Duration,
    /// How long the traces of ended sessions and released claims stay in the
    /// stream, at least a second.
    #[builder(default = Duration::from_millis(MARKER_TTL_MS))]
    marker_ttl: Duration,
    /// How often one silo of the cluster removes what ended sessions left,
    /// at least a second.
    #[builder(default = Duration::from_millis(SWEEP_MS))]
    sweep_every: Duration,
    /// How often a claim, or a silo taking its name, starts over when other
    /// silos interfere, before it fails.
    #[builder(default = CLAIM_ATTEMPTS)]
    claim_attempts: u32,
    /// Longest encoded grain key the directory takes. Keys are part of NATS
    /// subjects, at two characters a byte, and servers bound those.
    #[builder(default = MAX_KEY_LEN)]
    max_key_len: usize,
    /// Size of the first buffer the silo's address is encoded into, doubled
    /// until it fits or reaches the cluster's frame limit.
    #[builder(default = INITIAL_BUFFER_LEN)]
    initial_buffer_len: usize,
}

impl<
    const R: usize,
    const Q: u64,
    const T: u64,
    const C: u64,
    const K: u64,
    const M: u64,
    const S: u64,
    const A: u32,
    const L: usize,
    const B: usize,
> Default for DirectoryConfigWith<R, Q, T, C, K, M, S, A, L, B>
{
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The settings of a directory, whatever the compile-time defaults of the
/// [`DirectoryConfigWith`] they came from.
pub trait DirectorySettings {
    /// Name of the stream holding the directory.
    fn stream(&self) -> &str;
    /// What the subjects of the stream start with.
    fn prefix(&self) -> &str;
    /// The subject prefix of the `JetStream` API.
    fn api_prefix(&self) -> &str;
    /// Stable name of the silo across restarts.
    fn name(&self) -> Option<&str>;
    /// How many NATS servers keep a copy of the stream.
    fn replicas(&self) -> usize;
    /// How long a lookup may take.
    fn request_timeout(&self) -> Duration;
    /// How much longer than the silo's lease and renewal period its session
    /// lasts.
    fn ttl_margin(&self) -> Duration;
    /// How long after a renewal advertisements count on it.
    fn coalesce(&self) -> Duration;
    /// How often the session is renewed between advertisements.
    fn keepalive_every(&self) -> Duration;
    /// How long traces of ended sessions and released claims stay.
    fn marker_ttl(&self) -> Duration;
    /// How often what ended sessions left is removed.
    fn sweep_every(&self) -> Duration;
    /// How often a claim starts over before it fails.
    fn claim_attempts(&self) -> u32;
    /// Longest encoded grain key the directory takes.
    fn max_key_len(&self) -> usize;
    /// Size of the first buffer the silo's address is encoded into.
    fn initial_buffer_len(&self) -> usize;
}

impl<
    const R: usize,
    const Q: u64,
    const T: u64,
    const C: u64,
    const K: u64,
    const M: u64,
    const S: u64,
    const A: u32,
    const L: usize,
    const B: usize,
> DirectorySettings for DirectoryConfigWith<R, Q, T, C, K, M, S, A, L, B>
{
    fn stream(&self) -> &str {
        &self.stream
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn api_prefix(&self) -> &str {
        &self.api_prefix
    }

    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    fn replicas(&self) -> usize {
        self.replicas
    }

    fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    fn ttl_margin(&self) -> Duration {
        self.ttl_margin
    }

    fn coalesce(&self) -> Duration {
        self.coalesce
    }

    fn keepalive_every(&self) -> Duration {
        self.keepalive_every
    }

    fn marker_ttl(&self) -> Duration {
        self.marker_ttl
    }

    fn sweep_every(&self) -> Duration {
        self.sweep_every
    }

    fn claim_attempts(&self) -> u32 {
        self.claim_attempts
    }

    fn max_key_len(&self) -> usize {
        self.max_key_len
    }

    fn initial_buffer_len(&self) -> usize {
        self.initial_buffer_len
    }
}
