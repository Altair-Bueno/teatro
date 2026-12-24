//! Topics whose items a `JetStream` stream keeps: the stream, a consumer for
//! each type of subscriber, and hosting them on a silo. [`hand_out`] reads
//! them.

mod hand_out;
mod item;
mod publisher;
mod types;
mod wire;

use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::ErrorCode;
use async_nats::jetstream::consumer::AckPolicy;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::context::CreateStreamError;
use async_nats::jetstream::context::CreateStreamErrorKind;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::ConsumerError;
use async_nats::jetstream::stream::ConsumerErrorKind;
use async_nats::jetstream::stream::DiscardPolicy;
use async_nats::jetstream::stream::PersistenceMode;
use async_nats::jetstream::stream::RetentionPolicy;
use async_nats::jetstream::stream::StorageType;
use duplicate::duplicate;
pub use hand_out::HandOut;
#[doc(hidden)]
pub use publisher::NatsTopic;
use teatro::Receives;
use teatro::system::Delivery;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::Prepend;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SourcedHosts;
use teatro_silo::StoredConfig;
use teatro_silo::local;
use teatro_silo::shared;
#[doc(hidden)]
pub use types::HandOutTo;
#[doc(hidden)]
pub use types::HandsOutTypes;
#[doc(hidden)]
pub use types::HostsTypes;
#[doc(hidden)]
pub use types::SubscriberType;
#[doc(hidden)]
pub use types::SubscriberTypes;

pub use crate::config::NatsTopicConfig;
pub use crate::config::TopicStreamConfig;
use crate::server::outdated;
use crate::timer::Timer;
use crate::wire::named;

/// Why a [`TopicStream`], or a topic on it, could not be opened.
#[derive(Debug)]
#[non_exhaustive]
pub enum TopicError {
    /// The stream could not be reached or created.
    Stream(CreateStreamError),
    /// A stream of that name exists whose setting of this name, or that of its
    /// servers, could drop items or keeps the topics from working.
    Unsuitable(&'static str),
    /// The setting of this name cannot work.
    Setting(&'static str),
    /// [`resend_for`](NatsTopicConfig::resend_for) is not less than this, the
    /// duplicate window of the stream, so an item sent again could be stored
    /// twice.
    DuplicateWindow(Duration),
    /// A consumer could not be created, changed or deleted.
    Consumer(ConsumerError),
    /// The client is connected to a nats-server older than 2.14.
    OldServer,
}

impl fmt::Display for TopicError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stream(_) => f.write_str("opening the stream failed"),
            Self::Unsuitable(setting) => {
                write!(f, "the existing stream cannot keep topics: its {setting}")
            }
            Self::Setting(setting) => write!(f, "the setting {setting} cannot work"),
            Self::DuplicateWindow(window) => write!(
                f,
                "resend_for is not less than the stream's duplicate window of {window:?}"
            ),
            Self::Consumer(_) => f.write_str("setting up a consumer failed"),
            Self::OldServer => f.write_str("the server is older than nats-server 2.14"),
        }
    }
}

impl core::error::Error for TopicError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Stream(error) => Some(error),
            Self::Consumer(error) => Some(error),
            Self::Unsuitable(_) | Self::Setting(_) | Self::DuplicateWindow(_) | Self::OldServer => {
                None
            }
        }
    }
}

/// A `JetStream` stream that keeps the items of topics until their
/// subscribers heard them, shared by all silos and by any number of topics.
///
/// Open it before the silo boots, then each topic with
/// [`topic`](Self::topic):
///
/// ```ignore
/// let stream = TopicStream::open(&jetstream, &binding, Postcard, &settings).await?;
/// let opened = stream
///     .topic::<Chatter>()
///     .subscriber::<ListenerApi, Heard>()
///     .open(&NatsTopicConfig::default())
///     .await?;
/// let ((chatter, listening), hand_out) = opened.host(&mut boot, stores);
/// // Once the silo runs, until it shuts down:
/// hand_out.serve(silo, shutdown).await;
/// ```
///
/// # What is promised
///
/// An item that was published, so that its call was answered, reaches every
/// subscriber of each type at least once, if the subscriber was on the roster
/// when the item was handed out, unless the silo gave the item up for it and
/// [reported](Silo::undelivered) that. Items come in no order.
///
/// The stream drops no item for its age: one stays until each type settled it
/// or was [retired](Self::retire). No turn waits for a subscriber, so one may
/// subscribe, unsubscribe or publish while it takes an item.
///
/// - **Types.** The servers keep an item for the types of subscriber that have
///   a consumer when it is published. An item of a topic without any is
///   confirmed and not kept. A new type hears what is published after a silo
///   first opened it.
/// - **A silo that crashes** loses no item it was handing out: another silo
///   gets it once [`ack_wait`](NatsTopicConfig::ack_wait) passed, and hands it
///   to all subscribers of the type, so those that had it hear it again. A silo
///   that hangs or is cut off for as long counts as crashed.
/// - **A clean stop**, as [`HandOut::serve`] describes, repeats no item as long
///   as NATS hears how each one went. One that was still on its way to the silo
///   comes to another after its ack wait.
/// - **A silo that crashes while it publishes** may have stored the item or
///   not, as its caller learns by getting no reply. One that is told to publish
///   and gives up reports it to [`Silo::undelivered`].
/// - **NATS out of reach.** Publishing fails after
///   [`resend_for`](NatsTopicConfig::resend_for), and stored items wait. An
///   item handed out whose settling did not arrive is handed out again. With
///   one replica the server confirms that before it is on disk, so an item may
///   come again after that server was killed.
/// - **An item sent again** by a client that was cut off for longer than the
///   [duplicate window](TopicStreamConfig::duplicate_window) may be stored
///   twice.
///
/// # What the silos must agree on
///
/// All silos of a cluster pick the same backend for a topic, as
/// [`shared::sourced`](teatro_silo::shared::sourced) says, and one store for
/// its subscribers that they all share. A store of one silo alone, such as a
/// file, cannot be told apart, and loses items once a grain moves.
///
/// # What it takes from the servers
///
/// Every type of subscriber of every topic is one consumer of the stream.
/// Servers from 2.15 on allow 1,000 of them by default. A topic takes at most
/// eight types.
///
/// An item costs a write to the stream and, for each type, a delivery, a call
/// to the grain keeping its subscribers and an acknowledgement, also for a key
/// without subscribers.
///
/// The subscribers of one key and type must fit one stored record and one frame
/// between silos. A subscription that no longer fits the record is refused. A
/// list too large for a frame is not read from another silo, so its items stay.
///
/// Items a type has not settled hold places, up to
/// [`max_ack_pending`](NatsTopicConfig::max_ack_pending): slow or dead
/// subscribers may use them up and hold up their own type, and no other. An
/// item no silo can decode holds one until a newer silo can or an operator
/// removes it, and is traced as an error each time.
///
/// A type nobody hosts any more keeps its consumer, and so every later item of
/// the topic. Removing it with [`retire`](Self::retire) is up to the operator,
/// once no silo opens it.
pub struct TopicStream<C> {
    jetstream: JetStream,
    stream: stream::Stream,
    settings: TopicStreamConfig,
    codec: C,
    timer: Timer,
}

impl<C> fmt::Debug for TopicStream<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopicStream")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

impl<C> TopicStream<C> {
    /// Open the stream of `settings`, created if missing, for a silo whose
    /// clock is that of `binding`. Items and keys are encoded with `codec`,
    /// which must be the same on all silos. Requests follow the timeout of
    /// `jetstream`.
    ///
    /// Of a stream that exists, the replicas, the size and the duplicate
    /// window stay as they are, whatever `settings` says.
    ///
    /// # Errors
    ///
    /// When a setting cannot work, the stream cannot be reached or created,
    /// the server is older than nats-server 2.14, or a stream of that name
    /// exists that has other subjects or could drop items.
    pub async fn open<B>(
        jetstream: &JetStream,
        binding: &B,
        codec: C,
        settings: &TopicStreamConfig,
    ) -> Result<Self, TopicError>
    where
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        if !settings.prefix.split('.').all(named) {
            return Err(TopicError::Setting("prefix"));
        }
        if outdated(jetstream) {
            return Err(TopicError::OldServer);
        }
        let mut opened = jetstream.get_or_create_stream(created(settings)).await;
        // Another silo created it meanwhile, with other settings.
        if opened.as_ref().is_err_and(taken) {
            opened = jetstream.get_or_create_stream(created(settings)).await;
        }
        // A client that had not connected before knows its server only now.
        if outdated(jetstream) {
            return Err(TopicError::OldServer);
        }
        let stream = opened.map_err(TopicError::Stream)?;
        if let Some(setting) = unsuitable(&stream.cached_info().config, &settings.prefix) {
            return Err(TopicError::Unsuitable(setting));
        }
        Ok(Self {
            jetstream: jetstream.clone(),
            stream,
            settings: settings.clone(),
            codec,
            timer: Timer::new(binding),
        })
    }

    /// The topic `T` on this stream, which learns its types of subscriber
    /// with [`subscriber`](NatsTopicBuilder::subscriber).
    pub const fn topic<T: Topic>(&self) -> NatsTopicBuilder<'_, T, C> {
        NatsTopicBuilder {
            stream: self,
            types: PhantomData,
        }
    }

    /// Delete the consumer of the grains of interface `J` that receive items
    /// of topic `T` as message `R`, whether or not it exists. The items kept
    /// for that type alone are gone with it.
    ///
    /// Do so once no silo hosts the type. One that still does hears nothing
    /// more, and one that opens it later creates the consumer again, which
    /// gets what is published from then on. Their subscriptions stay in their
    /// store.
    ///
    /// # Errors
    ///
    /// When the servers cannot be reached or refuse it.
    pub async fn retire<T, J, R>(&self) -> Result<(), TopicError>
    where
        T: Topic,
        J: Receives<R>,
        R: Delivery<T>,
    {
        let retired = SubscriberType::of::<T, J, R>();
        match self.stream.delete_consumer(&retired.consumer).await {
            Ok(_deleted) => Ok(()),
            Err(error) if missing(&error) => Ok(()),
            Err(error) => Err(TopicError::Consumer(error)),
        }
    }
}

/// A topic on a [`TopicStream`], learning its types of subscriber `L`: see
/// [`TopicStream::topic`].
#[must_use = "`open` sets up the topic"]
pub struct NatsTopicBuilder<'a, T, C, L = ()> {
    stream: &'a TopicStream<C>,
    types: PhantomData<fn() -> (T, L)>,
}

impl<T, C, L> fmt::Debug for NatsTopicBuilder<'_, T, C, L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsTopicBuilder")
            .field("stream", self.stream)
            .finish_non_exhaustive()
    }
}

impl<'a, T: Topic, C, L> NatsTopicBuilder<'a, T, C, L> {
    /// Hand items to the grains of interface `J` that receive them as message
    /// `R` too.
    pub const fn subscriber<J, R>(self) -> NatsTopicBuilder<'a, T, C, (L, (J, R))>
    where
        J: Receives<R>,
        R: Delivery<T>,
    {
        NatsTopicBuilder {
            stream: self.stream,
            types: PhantomData,
        }
    }

    /// Create the consumer of each type of subscriber, or bring the one it has
    /// to the settings of `config`, without losing its place. Any number of
    /// silos may do so at once. Where their settings differ, those of the last
    /// one hold at the servers. A silo still sends its signs of progress by its
    /// own [`ack_wait`](NatsTopicConfig::ack_wait), so while silos with a
    /// longer one run, their slow items are handed out more than once.
    ///
    /// # Errors
    ///
    /// When a setting cannot work, the servers cannot be reached or refuse a
    /// consumer, or they would delete one that no silo asks for items for a
    /// while. Consumers created before that stay, and keep items.
    pub async fn open(self, config: &NatsTopicConfig) -> Result<OpenTopic<T, C, L>, TopicError>
    where
        C: Clone,
        L: SubscriberTypes<T>,
    {
        let TopicStream {
            jetstream,
            stream,
            settings,
            codec,
            timer,
        } = self.stream;
        check(config, stream.cached_info().config.duplicate_window)?;
        let filter = wire::filter::<T>(&settings.prefix);
        let mut consumers = Vec::new();
        for subscribers in L::all() {
            let consumer = stream
                .create_consumer(consuming(subscribers, filter.clone(), config))
                .await
                .map_err(TopicError::Consumer)?;
            // The stream or its servers may have set one of their own.
            if !consumer.cached_info().config.inactive_threshold.is_zero() {
                return Err(TopicError::Unsuitable("consumer_limits"));
            }
            consumers.push(consumer);
        }
        Ok(OpenTopic {
            publisher: NatsTopic::new(
                jetstream.clone(),
                codec.clone(),
                timer.clone(),
                settings,
                config,
            ),
            publishing: config.publisher,
            subscribers: config.subscribers,
            hand_out: HandOut::new(
                jetstream.clone(),
                codec.clone(),
                timer.clone(),
                consumers,
                config,
            ),
        })
    }
}

/// A topic whose consumers exist, to be hosted while the silo boots with
/// [`host`](Self::host), or [`host_local`](Self::host_local) when its grains
/// stay on one thread.
#[must_use = "nobody publishes or hears the topic until it is hosted"]
pub struct OpenTopic<T, C, L> {
    publisher: NatsTopic<T, C>,
    publishing: HostConfig,
    subscribers: StoredConfig,
    hand_out: HandOut<T, C, L>,
}

impl<T, C, L> fmt::Debug for OpenTopic<T, C, L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenTopic")
            .field("hand_out", &self.hand_out)
            .finish_non_exhaustive()
    }
}

/// The hosts of topic `T` on silo `S`: its [`SourcedHosts`], followed by the
/// [`Stored`](teatro_silo::Stored) hosts of each type of subscriber in `L`, in
/// the order they were added.
pub type NatsTopicHosts<T, S, F, P, L> =
    <<L as HostsTypes<T, S, F, P>>::Hosts as Prepend<SourcedHosts<T, S>>>::Prepended;

/// What hosting a topic returns: its hosts, and what hands its items out.
type Hosted<T, C, S, F, P, L> = (NatsTopicHosts<T, S, F, P, L>, HandOut<T, C, L>);

impl<T: Topic, C, L> OpenTopic<T, C, L> {
    duplicate! {
    [
        method flavor hosting note;
        [host] [Shared] [shared] ["Host the grain that publishes the topic and those keeping its subscribers, in the stores `stores` hands out, which must outlive the silo."];
        [host_local] [Local] [local] ["[`host`](Self::host), for grains that stay on the current thread."];
    ]
    #[doc = note]
    ///
    /// Returns the hosts to route, as
    /// [`shared::sourced`](teatro_silo::shared::sourced) says, and what hands
    /// the items out once the silo runs. Until that is served, items of the
    /// topic wait for the other silos.
    pub fn method<S, P>(
        self,
        boot: &mut Boot<S>,
        stores: P,
    ) -> Hosted<T, C, S, flavor, P, L>
    where
        S: Silo,
        NatsTopic<T, C>: hosting::PinAll<S, Interface = TopicApi<T>>,
        L: HostsTypes<T, S, flavor, P>,
        L::Hosts: Prepend<SourcedHosts<T, S>>,
    {
        let publisher = hosting::PinAll::hosted(self.publisher, boot, self.publishing);
        let topic = hosting::sourced::<T, S, P>(boot, publisher, stores);
        (L::host(topic, self.subscribers).finish(), self.hand_out)
    }
    }
}

/// The stream of `settings`, as it is created.
fn created(settings: &TopicStreamConfig) -> stream::Config {
    // Zero leaves the size without a limit.
    let max_bytes = settings
        .max_bytes
        .map_or(0, |bytes| i64::try_from(bytes.get()).unwrap_or(i64::MAX));
    stream::Config {
        name: settings.stream.to_string(),
        subjects: vec![subjects(&settings.prefix)],
        retention: RetentionPolicy::Interest,
        discard: DiscardPolicy::New,
        max_bytes,
        num_replicas: settings.replicas,
        duplicate_window: settings.duplicate_window,
        ..Default::default()
    }
}

/// The subjects of every item under `prefix`.
fn subjects(prefix: &str) -> String {
    format!("{prefix}.>")
}

/// The first setting of an existing stream that could drop items, or keeps
/// topics under `prefix` from working. Its size may be limited, as it then
/// refuses items instead of dropping them.
fn unsuitable(config: &stream::Config, prefix: &str) -> Option<&'static str> {
    let persists = matches!(config.persist_mode, None | Some(PersistenceMode::Default));
    [
        (config.subjects == [subjects(prefix)], "subjects"),
        (config.storage == StorageType::File, "storage"),
        (config.retention == RetentionPolicy::Interest, "retention"),
        (config.discard == DiscardPolicy::New, "discard"),
        (config.max_age.is_zero(), "max_age"),
        (
            config.max_messages_per_subject <= 0,
            "max_messages_per_subject",
        ),
        (!config.sealed, "sealed"),
        (!config.no_ack, "no_ack"),
        (persists, "persist_mode"),
        (config.mirror.is_none(), "mirror"),
        (config.sources.as_ref().is_none_or(Vec::is_empty), "sources"),
        (config.subject_transform.is_none(), "subject_transform"),
        (config.republish.is_none(), "republish"),
    ]
    .into_iter()
    .find_map(|(suits, setting)| (!suits).then_some(setting))
}

/// Whether a topic can run with `config` on a stream that recognises an item
/// sent again for `window`.
fn check(config: &NatsTopicConfig, window: Duration) -> Result<(), TopicError> {
    let zero = [
        (config.ack_wait, "ack_wait"),
        (config.pull_timeout, "pull_timeout"),
        (config.pull_retry, "pull_retry"),
        (config.resend_every, "resend_every"),
        (config.retry_after, "retry_after"),
    ]
    .into_iter()
    .find_map(|(length, setting)| length.is_zero().then_some(setting));
    if let Some(setting) = zero {
        return Err(TopicError::Setting(setting));
    }
    if config.resend_for >= window {
        return Err(TopicError::DuplicateWindow(window));
    }
    Ok(())
}

/// The consumer that keeps the items matching `filter` for `subscribers`.
///
/// It starts with what is published from now on: one that starts with
/// everything would also hold what the stream keeps for other types.
fn consuming(
    subscribers: SubscriberType,
    filter: String,
    config: &NatsTopicConfig,
) -> pull::Config {
    /// What servers take for no limit.
    const UNLIMITED: i64 = -1;
    let SubscriberType {
        consumer,
        description,
    } = subscribers;
    let max_ack_pending = match config.max_ack_pending {
        Capacity::Bounded(items) => i64::try_from(items.get()).unwrap_or(i64::MAX),
        Capacity::Unbounded => UNLIMITED,
    };
    pull::Config {
        durable_name: Some(consumer),
        description: Some(description),
        deliver_policy: DeliverPolicy::New,
        ack_policy: AckPolicy::Explicit,
        ack_wait: config.ack_wait,
        max_deliver: UNLIMITED,
        max_ack_pending,
        filter_subject: filter,
        ..Default::default()
    }
}

/// Whether the servers have a stream of that name with other settings.
fn taken(error: &CreateStreamError) -> bool {
    matches!(
        error.kind(),
        CreateStreamErrorKind::JetStream(error) if error.error_code() == ErrorCode::STREAM_NAME_EXIST
    )
}

/// Whether the servers know no consumer of that name.
fn missing(error: &ConsumerError) -> bool {
    matches!(
        error.kind(),
        ConsumerErrorKind::JetStream(error) if error.error_code() == ErrorCode::CONSUMER_NOT_FOUND
    )
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const PREFIX: &str = "teatro.topic";
    const WINDOW: Duration = Duration::from_secs(120);

    #[test]
    fn the_stream_it_creates_suits_it() {
        let created = created(&TopicStreamConfig::default());
        assert_eq!(unsuitable(&created, PREFIX), None);
    }

    #[test]
    fn a_limit_of_size_suits_it() {
        let settings = TopicStreamConfig::builder()
            .max_bytes(core::num::NonZeroU64::MAX)
            .build();
        let created = created(&settings);
        assert_eq!(created.max_bytes, i64::MAX);
        assert_eq!(unsuitable(&created, PREFIX), None);
    }

    #[rstest]
    #[case::prefix(|config: &mut stream::Config| config.subjects = vec!["other.>".into()], "subjects")]
    #[case::more_subjects(|config: &mut stream::Config| config.subjects.push("other.>".into()), "subjects")]
    #[case::memory(|config: &mut stream::Config| config.storage = StorageType::Memory, "storage")]
    #[case::limits(|config: &mut stream::Config| config.retention = RetentionPolicy::Limits, "retention")]
    #[case::work_queue(|config: &mut stream::Config| config.retention = RetentionPolicy::WorkQueue, "retention")]
    #[case::drops_old(|config: &mut stream::Config| config.discard = DiscardPolicy::Old, "discard")]
    #[case::ages(|config: &mut stream::Config| config.max_age = Duration::from_secs(1), "max_age")]
    #[case::per_subject(
        |config: &mut stream::Config| config.max_messages_per_subject = 1,
        "max_messages_per_subject"
    )]
    #[case::sealed(|config: &mut stream::Config| config.sealed = true, "sealed")]
    #[case::no_ack(|config: &mut stream::Config| config.no_ack = true, "no_ack")]
    #[case::persists_later(
        |config: &mut stream::Config| config.persist_mode = Some(PersistenceMode::Async),
        "persist_mode"
    )]
    #[case::mirror(|config: &mut stream::Config| config.mirror = Some(stream::Source::default()), "mirror")]
    #[case::sources(|config: &mut stream::Config| config.sources = Some(vec![stream::Source::default()]), "sources")]
    #[case::subject_transform(
        |config: &mut stream::Config| config.subject_transform = Some(stream::SubjectTransform {
            source: ">".into(),
            destination: "other.>".into(),
        }),
        "subject_transform"
    )]
    #[case::republish(
        |config: &mut stream::Config| config.republish = Some(stream::Republish {
            source: ">".into(),
            destination: "other.>".into(),
            headers_only: false,
        }),
        "republish"
    )]
    fn an_existing_stream_that_could_drop_items_is_refused(
        #[case] change: fn(&mut stream::Config),
        #[case] setting: &str,
    ) {
        let mut config = created(&TopicStreamConfig::default());
        change(&mut config);
        assert_eq!(unsuitable(&config, PREFIX), Some(setting));
    }

    #[test]
    fn the_defaults_work_together() {
        let window = TopicStreamConfig::default().duplicate_window;
        assert!(check(&NatsTopicConfig::default(), window).is_ok());
    }

    #[rstest]
    #[case::less(WINDOW.saturating_sub(Duration::from_nanos(1)), true)]
    #[case::equal(WINDOW, false)]
    #[case::more(WINDOW + Duration::from_nanos(1), false)]
    fn an_item_is_sent_again_only_within_the_duplicate_window(
        #[case] resend_for: Duration,
        #[case] works: bool,
    ) {
        let config = NatsTopicConfig::builder().resend_for(resend_for).build();
        match check(&config, WINDOW) {
            Ok(()) => assert!(works),
            Err(TopicError::DuplicateWindow(window)) => {
                assert!(!works);
                assert_eq!(window, WINDOW);
            }
            Err(error) => panic!("{error}"),
        }
    }

    #[rstest]
    #[case::ack_wait(|config: &mut NatsTopicConfig| config.ack_wait = Duration::ZERO, "ack_wait")]
    #[case::pull_timeout(|config: &mut NatsTopicConfig| config.pull_timeout = Duration::ZERO, "pull_timeout")]
    #[case::pull_retry(|config: &mut NatsTopicConfig| config.pull_retry = Duration::ZERO, "pull_retry")]
    #[case::resend_every(|config: &mut NatsTopicConfig| config.resend_every = Duration::ZERO, "resend_every")]
    #[case::retry_after(|config: &mut NatsTopicConfig| config.retry_after = Duration::ZERO, "retry_after")]
    fn a_wait_that_would_spin_is_refused(
        #[case] change: fn(&mut NatsTopicConfig),
        #[case] setting: &str,
    ) {
        let mut config = NatsTopicConfig::default();
        change(&mut config);
        let refused = check(&config, WINDOW);
        assert!(matches!(refused, Err(TopicError::Setting(name)) if name == setting));
    }

    #[rstest]
    #[case::bounded(Capacity::from_const(7), 7)]
    #[case::unbounded(Capacity::Unbounded, -1)]
    fn a_consumer_gives_up_no_item(#[case] max_ack_pending: Capacity, #[case] expected: i64) {
        let subscribers = SubscriberType {
            consumer: "name".into(),
            description: "what it is".into(),
        };
        let config = NatsTopicConfig::builder()
            .max_ack_pending(max_ack_pending)
            .ack_wait(Duration::from_secs(7))
            .build();
        let consumer = consuming(subscribers, "teatro.topic.x.>".into(), &config);
        assert_eq!(consumer.max_ack_pending, expected);
        assert_eq!(consumer.max_deliver, -1);
        assert_eq!(consumer.deliver_policy, DeliverPolicy::New);
        assert_eq!(consumer.ack_policy, AckPolicy::Explicit);
        assert_eq!(consumer.ack_wait, Duration::from_secs(7));
        assert_eq!(consumer.inactive_threshold, Duration::ZERO);
        assert_eq!(consumer.durable_name.as_deref(), Some("name"));
        assert_eq!(consumer.filter_subject, "teatro.topic.x.>");
    }
}
