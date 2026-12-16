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
