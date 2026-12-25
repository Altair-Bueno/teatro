use alloc::borrow::Cow;
use alloc::format;
use core::num::NonZeroU64;
use core::num::NonZeroUsize;
use core::time::Duration;

use teatro_silo::Capacity;
use teatro_silo::HostConfig;
use teatro_silo::StoredConfig;

/// Settings of a silo's NATS links.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LinkConfig {
    /// What the subjects of the cluster's silos start with, `teatro.link`
    /// by default. Clusters sharing NATS servers need one each.
    #[builder(into, default = Cow::Borrowed("teatro.link"))]
    pub prefix: Cow<'static, str>,
    /// The name the silo goes by in the subjects of its links, `silo` by
    /// default: one subject token, with no dots, wildcards or white space.
    /// [Permissions](crate::link#permissions) rest on it.
    #[builder(into, default = Cow::Borrowed("silo"))]
    pub name: Cow<'static, str>,
    /// The largest message the silo sends, in bytes of headers and body
    /// together, as NATS servers count them: at most their `max_payload`,
    /// 1 MiB unless configured. A frame that is larger is refused before it
    /// leaves. Keys, and the contexts callers attach to calls, travel in
    /// headers, where they take a third more than their encoding.
    #[builder(default = 1_048_576)]
    pub max_message: usize,
    /// How long a peer may take to answer a frame, beyond how long the
    /// frame may wait for room in its grain's mailbox there: its TTL, or
    /// the sending silo's response timeout when it has none.
    #[builder(default = Duration::from_secs(5))]
    pub timeout: Duration,
    /// How long a silo that takes a call holds back its receipt, to send it
    /// with the reply in one message, 5 ms by default; `None` never does. A
    /// peer hears that a call whose reply takes longer was taken later by at
    /// most this, and only then gives the
    /// [turn](teatro_silo::ClusterConfig::offers) or place the call held, if
    /// any, to the next one. Keep it well below the peers' [`timeout`](Self::timeout),
    /// past which they give up on an answer.
    #[builder(required, default = Some(Duration::from_millis(5)))]
    pub answer_within: Option<Duration>,
}

impl Default for LinkConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a [`NatsGrainLink`](crate::grain_link::NatsGrainLink). Silos
/// that differ in [`prefix`](Self::prefix) do not find each other's grains by
/// name, and ask the directory for them.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct GrainLinkConfig {
    /// What the subjects of the cluster's grains start with, `teatro.grain`
    /// by default. Clusters sharing NATS servers need one each.
    #[builder(into, default = Cow::Borrowed("teatro.grain"))]
    pub prefix: Cow<'static, str>,
    /// The largest message the silo sends, in bytes of headers and body
    /// together, as [`LinkConfig::max_message`] is.
    #[builder(default = 1_048_576)]
    pub max_message: usize,
    /// How long the holder of a grain may take to answer a frame, beyond how
    /// long the frame may wait for room in the grain's mailbox, as
    /// [`LinkConfig::timeout`] is.
    #[builder(default = Duration::from_secs(5))]
    pub timeout: Duration,
    /// Longest encoded key of a grain found by name. Keys are part of NATS
    /// subjects, at two characters a byte, and a server closes the connection
    /// of a client whose line is longer than its `max_control_line`, 4096 bytes
    /// by default, so keep this well below half of that. A grain with a longer
    /// key is found through the directory.
    #[builder(default = 256)]
    pub max_key_len: usize,
    /// How many subscriptions the silo keeps at once, one for each grain
    /// active on it, 10,000 by default. Grains beyond that are found through
    /// the directory for as long as they stay active, which is told at the
    /// `debug` level with the feature `tracing`. Keep it well below
    /// `max_subscriptions` of the NATS servers and accounts, which count
    /// everything else on the connection too, and for a moment the
    /// subscriptions that are ending: they disconnect a client that goes
    /// beyond.
    #[builder(default = Capacity::from_const(10_000))]
    pub max_subscriptions: Capacity,
}

impl Default for GrainLinkConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a [`NatsStore`](crate::store::NatsStore).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct StoreConfig {
    /// Name of the bucket holding the grains, `teatro-grains` by default. It
    /// is created if missing.
    #[builder(into, default = Cow::Borrowed("teatro-grains"))]
    pub bucket: Cow<'static, str>,
    /// How many NATS servers keep a copy of the bucket, when it is created.
    #[builder(default = 1)]
    pub replicas: usize,
    /// How long a cleared grain leaves a marker in the bucket, at least a
    /// second and in whole seconds, rounded up. After that nothing is left
    /// of it. Tags never repeat, marker or not, so the length is no matter
    /// of safety.
    #[builder(default = Duration::from_secs(60))]
    pub marker_ttl: Duration,
    /// Longest encoded key of a stored grain. Keys are part of NATS
    /// subjects, at two characters a byte, and servers bound those.
    #[builder(default = 256)]
    pub max_key_len: usize,
    /// Largest encoded grain; larger ones fail to save. A grain is one NATS
    /// message, so the `max_payload` of the servers, 1 MiB unless
    /// configured, bounds it too.
    #[builder(default = 1_048_576)]
    pub max_encoded_len: usize,
    /// Size of the first buffer a grain or key is encoded into, doubled
    /// until it fits or reaches its bound.
    #[builder(default = 256)]
    pub initial_buffer_len: usize,
    /// How long after the servers refused a write, as another one to the
    /// same entry was still undecided, it is sent again.
    #[builder(default = Duration::from_millis(20))]
    pub resend_every: Duration,
    /// How long the writes of one save or clear are sent again as
    /// [`resend_every`](Self::resend_every) says, before it fails.
    #[builder(default = Duration::from_secs(1))]
    pub resend_for: Duration,
    /// How long one page of a [`Scan`](teatro::system::Scan) may take, from
    /// the consumer that reads it to the last entry, before the turn fails.
    /// Removing the consumer afterwards follows the timeout of the
    /// `JetStream` context.
    #[builder(default = Duration::from_secs(5))]
    pub scan_timeout: Duration,
    /// How long the servers keep the consumer of a page that nobody asks for
    /// entries, in case its turn was dropped before removing it. Keep it
    /// above [`scan_timeout`](Self::scan_timeout).
    #[builder(default = Duration::from_secs(10))]
    pub scan_inactive_threshold: Duration,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a [`NatsDirectory`](crate::directory::NatsDirectory).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct DirectoryConfig {
    /// Name of the stream holding the directory, `teatro-directory` by
    /// default. It is created if missing. Clusters sharing NATS servers need
    /// one each.
    #[builder(into, default = Cow::Borrowed("teatro-directory"))]
    pub stream: Cow<'static, str>,
    /// What the subjects of the stream start with, `teatro.directory` by
    /// default.
    #[builder(into, default = Cow::Borrowed("teatro.directory"))]
    pub prefix: Cow<'static, str>,
    /// The subject prefix of the `JetStream` API, `$JS.API` by default and
    /// `$JS.{domain}.API` for a domain. It must be that of the context the
    /// directory is opened with.
    #[builder(into, default = Cow::Borrowed("$JS.API"))]
    pub api_prefix: Cow<'static, str>,
    /// How many NATS servers keep a copy of the stream, when it is created.
    #[builder(default = 1)]
    pub replicas: usize,
    /// How long a claim, a release or a lookup may take as a whole before it
    /// gets no reply, and how long NATS may pause while it lists what the
    /// directory holds. A renewal of the session waits for those being
    /// served, so keep this well below the silo's lease less its renewal
    /// period. A claim cut off while it is written may still land, after it
    /// was released too. Renewals and advertisements are not cut off: they
    /// follow the timeout of the `JetStream` context.
    #[builder(default = Duration::from_secs(5))]
    pub request_timeout: Duration,
    /// How much longer than the silo's lease and renewal period its session
    /// lasts, 15 s by default. A silo out of reach of NATS fences when its
    /// lease ends; the margin must leave its grains time to finish their
    /// turns, and exceed how far apart the clocks of the NATS servers are. A
    /// longer one keeps a fenced silo out for longer, as
    /// [sessions](crate::directory#sessions) tells.
    #[builder(default = Duration::from_secs(15))]
    pub ttl_margin: Duration,
    /// How long after a renewal of the session the next ones count on it
    /// instead of renewing it again. The session lasts this much longer.
    #[builder(default = Duration::from_secs(1))]
    pub coalesce: Duration,
    /// How much later than
    /// [`NatsDirectory::open`](crate::directory::NatsDirectory::open) a silo
    /// may start, on top of [`coalesce`](Self::coalesce), and still claim
    /// grains before its first renewal, 15 s by default. See [opening and
    /// running](crate::directory#opening-and-running).
    #[builder(default = Duration::from_secs(15))]
    pub start_allowance: Duration,
    /// How long after the servers refused a write, as another one to the
    /// same record was still undecided, it is sent again.
    #[builder(default = Duration::from_millis(20))]
    pub resend_every: Duration,
    /// How long a write is sent again as
    /// [`resend_every`](Self::resend_every) says, before it fails. A renewal
    /// of the session is a turn that writes, so it holds up the claims,
    /// releases and lookups behind it for as long. Keep this well below
    /// [`ttl_margin`](Self::ttl_margin): a renewal first sent just before the
    /// session is too old for one may otherwise land as it expires.
    #[builder(default = Duration::from_secs(1))]
    pub resend_for: Duration,
    /// How long the traces of ended sessions and released claims stay in the
    /// stream, at least a second.
    #[builder(default = Duration::from_secs(60))]
    pub marker_ttl: Duration,
    /// How often one silo of the cluster removes what ended sessions left,
    /// at least a second.
    #[builder(default = Duration::from_secs(300))]
    pub sweep_every: Duration,
    /// How long a silo publishing presence waits before publishing an event
    /// again that its topic did not take, or before reaching for NATS again,
    /// and how often a silo standing by checks for the publishing one. Each
    /// further failure in a row doubles the wait before trying again, up to
    /// [`retry_max`](Self::retry_max).
    #[builder(default = Duration::from_secs(1))]
    pub retry_every: Duration,
    /// The longest a silo publishing presence waits before trying again.
    #[builder(default = Duration::from_secs(30))]
    pub retry_max: Duration,
    /// Whether the waits before trying again are stretched by a random share
    /// of themselves, so silos that failed together do not retry together.
    /// The first wait then lasts between [`retry_every`](Self::retry_every),
    /// the shortest wait, and twice that.
    #[builder(default = true)]
    pub retry_jitter: bool,
    /// How often the silo publishing presence compares all silos it
    /// announced with those in the cluster. It is told of changes as they
    /// happen, except for a while after losing the NATS server telling it.
    #[builder(default = Duration::from_secs(10))]
    pub recheck_every: Duration,
    /// How often a claim, or a silo taking its name, starts over when other
    /// silos interfere, before it fails.
    #[builder(default = 8)]
    pub claim_attempts: u32,
    /// Longest encoded grain key the directory takes. Keys are part of NATS
    /// subjects, at two characters a byte, and servers bound those.
    #[builder(default = 256)]
    pub max_key_len: usize,
    /// Size of the first buffer the silo's address is encoded into, doubled
    /// until it fits or reaches [`max_peer_len`](Self::max_peer_len).
    #[builder(default = 64)]
    pub initial_buffer_len: usize,
    /// Longest encoded address of a silo.
    #[builder(default = teatro::system::DEFAULT_FRAME_LIMIT)]
    pub max_peer_len: usize,
}

impl Default for DirectoryConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a [`NatsLog`](crate::log::NatsLog).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LogConfig {
    /// Name of the stream holding the log, which is created if missing. It
    /// has no default, as every silo needs a stream of its own that no other
    /// one opens, under the same name each time it starts.
    #[builder(into)]
    pub stream: Cow<'static, str>,
    /// What the subjects of the stream start with, `teatro.log.{stream}` by
    /// default. Those of two streams must not overlap.
    #[builder(into, default = Cow::Owned(format!("teatro.log.{stream}")))]
    pub prefix: Cow<'static, str>,
    /// How many NATS servers keep a copy of the stream, when it is created. One
    /// that exists keeps the number it has. What a loss of power can take
    /// is told under [durability](crate::log#durability).
    #[builder(default = 1)]
    pub replicas: usize,
    /// How long one request to the servers may take before the turn fails:
    /// all of an [`Append`](teatro::system::log::Append) sent once, and each
    /// message of a [`Read`](teatro::system::log::Read). It is also how long
    /// NATS may pause while it lists what the stream holds.
    #[builder(default = Duration::from_secs(5))]
    pub request_timeout: Duration,
    /// How long a turn tries to find out what became of a write that got no
    /// answer, before it fails and the next turn goes on trying. Longer than
    /// it takes the servers to elect another leader, turns outlast that. An
    /// [`Append`](teatro::system::log::Append) is also sent again for so long while
    /// the servers refuse it because the write before it is still undecided.
    #[builder(default = Duration::from_secs(15))]
    pub settle_for: Duration,
    /// How long it pauses between two tries of either.
    #[builder(default = Duration::from_millis(20))]
    pub settle_every: Duration,
    /// How many messages of a [`Read`](teatro::system::log::Read) are asked for at
    /// the same time.
    #[builder(default = NonZeroUsize::MIN.saturating_add(15))]
    pub concurrent_reads: NonZeroUsize,
    /// Longest encoded key of a grain whose messages the log takes. Keys are
    /// part of NATS subjects, at two characters a byte, and servers bound
    /// those.
    #[builder(default = 256)]
    pub max_key_len: usize,
}

/// Settings of a [`TopicStream`](crate::topic::TopicStream), the same on every silo
/// that opens it.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct TopicStreamConfig {
    /// Name of the stream holding the items, `teatro-topics` by default. It
    /// is created if missing. Clusters sharing NATS servers need one each.
    #[builder(into, default = Cow::Borrowed("teatro-topics"))]
    pub stream: Cow<'static, str>,
    /// What the subjects of the items start with, `teatro.topic` by default:
    /// subject tokens separated by dots, without wildcards or white space.
    /// Two streams of one NATS account need one each.
    #[builder(into, default = Cow::Borrowed("teatro.topic"))]
    pub prefix: Cow<'static, str>,
    /// How many NATS servers keep a copy of the stream, when it is created.
    /// With one, items wait while that server is away.
    #[builder(default = 1)]
    pub replicas: usize,
    /// How many bytes of items the stream may keep, when it is created: no
    /// limit but that of the servers and the account by default. A full
    /// stream drops nothing and refuses what is published, so what is
    /// published then fails.
    pub max_bytes: Option<NonZeroU64>,
    /// For how long the servers recognise an item sent again, when the stream
    /// is created. Keep it above [`NatsTopicConfig::resend_for`] of every
    /// topic by more than NATS connections are lost for: a client may hold an
    /// item back until it is connected again, and a repeat that arrives later
    /// than this is stored as a second item.
    #[builder(default = Duration::from_secs(120))]
    pub duplicate_window: Duration,
}

impl Default for TopicStreamConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of one topic on a [`TopicStream`](crate::topic::TopicStream).
///
/// Those of the consumers, [`ack_wait`](Self::ack_wait) and
/// [`max_ack_pending`](Self::max_ack_pending), are kept by the servers: where
/// silos differ, they hold to those of the last one to open the topic.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct NatsTopicConfig {
    /// Settings of the grain that publishes. It takes items as they come and
    /// publishes them side by side, so a bound on its mailbox does not limit
    /// how many are being published: each stays in memory until the stream
    /// confirmed it or it was given up.
    #[builder(default)]
    pub publisher: HostConfig,
    /// Settings of the grains keeping the subscribers of each type, and of
    /// their store.
    #[builder(default)]
    pub subscribers: StoredConfig,
    /// How long the servers wait for a sign that a silo still works on an
    /// item before they hand it to another. The silo sends one every third of
    /// this, so it is no limit on how long subscribers may take. A silo that
    /// hangs or is cut off for longer counts as crashed, and the item is
    /// handed out again while it may still work on it.
    #[builder(default = Duration::from_secs(30))]
    pub ack_wait: Duration,
    /// How many items of one type of subscriber may be handed out and not
    /// settled, on all silos together. An item keeps its place until its
    /// slowest subscriber answered or was given up, and while it waits for
    /// [`retry_after`](Self::retry_after): once slow or dead subscribers hold
    /// them all, the type hears nothing new. Other types and topics are not
    /// held up.
    #[builder(default = Capacity::Bounded(NonZeroUsize::MIN.saturating_add(999)))]
    pub max_ack_pending: Capacity,
    /// How many items of one type of subscriber this silo hands out at once.
    /// It asks NATS for no more than it has room for. `Unbounded` asks for as
    /// many as [`max_ack_pending`](Self::max_ack_pending) allows.
    #[builder(default = Capacity::Bounded(NonZeroUsize::MIN.saturating_add(63)))]
    pub at_once: Capacity,
    /// How long after an item could not be handed out it is handed out again:
    /// when the subscribers of its stream could not be read, or the item could
    /// not be decoded. Not zero, as such an item would come back at once.
    #[builder(default = Duration::from_secs(1))]
    pub retry_after: Duration,
    /// How long one request for items stays open while there are none. After
    /// the silo lost its connection, or the stream its leader, it may take
    /// this long and [`resend_every`](Self::resend_every) more until it asks
    /// again.
    #[builder(default = Duration::from_secs(10))]
    pub pull_timeout: Duration,
    /// How long after a request for items failed the next one is sent.
    #[builder(default = Duration::from_secs(1))]
    pub pull_retry: Duration,
    /// How long the servers have to answer before an item being published is
    /// sent again, and before they are told again that one was handed out.
    /// It must be longer than a normal answer takes, as an attempt is dropped
    /// when the next one is sent, and not zero. A silo stops telling them
    /// that an item was handed out when about
    /// [`ack_wait`](Self::ack_wait) passed: they hand it out again by then,
    /// unless they heard it. When handing out stops, it also bounds how long
    /// the silo waits for items nobody began to go back, and then for the
    /// client to send what it still holds.
    #[builder(default = Duration::from_secs(2))]
    pub resend_every: Duration,
    /// How long one item is sent again as
    /// [`resend_every`](Self::resend_every) says, before publishing it fails.
    /// It must be less than the
    /// [`duplicate_window`](TopicStreamConfig::duplicate_window) of the
    /// stream.
    #[builder(default = Duration::from_secs(20))]
    pub resend_for: Duration,
    /// Longest encoded key of a stream of the topic. Keys are part of NATS
    /// subjects, at two characters a byte, and the subject must fit the
    /// `max_control_line` of the servers, 4,096 bytes unless configured,
    /// together with what else that line holds.
    #[builder(default = 256)]
    pub max_key_len: usize,
    /// Largest encoded item; larger ones fail to publish. An item is one NATS
    /// message, which with its headers must fit the `max_payload` of the
    /// servers, 1 MiB unless configured.
    #[builder(default = 1_048_576)]
    pub max_encoded_len: usize,
    /// Size of the first buffer an item or key is encoded into, doubled until
    /// it fits or reaches its bound.
    #[builder(default = 256)]
    pub initial_buffer_len: usize,
}

impl Default for NatsTopicConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}
