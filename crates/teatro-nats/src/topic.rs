//! Topics whose items a `JetStream` stream keeps, so that they outlive the
//! silo that publishes them and the silo that hands them out.
//!
//! What every topic does, and how grains publish and subscribe, is told in
//! [`teatro::system::topic`]. Those grains stay as they are with this backend.
//! This page says what NATS makes different.
//!
//! The topics that [`teatro_silo`] makes of grains keep an item on its way in
//! the memory of the silo passing it on, and lose it when that silo crashes.
//! Here a [`TopicStream`] keeps each item until every type of subscriber is
//! done with it, so that a subscriber hears it at least once. That costs a
//! write to the stream for each item and, for each type, a delivery, a call to
//! the grain keeping its subscribers and an acknowledgement, also for a key
//! without subscribers.
//!
//! # Setting up the stream
//!
//! Open one stream before the silo boots. All silos and any number of topics
//! share it. It is created if missing, from a [`TopicStreamConfig`], whose
//! replicas, size and duplicate window apply only then. `JetStream` must be
//! on, and the server be nats-server 2.14 or later. Clusters sharing NATS
//! servers need a stream each, and two streams of one account need a prefix
//! each.
//!
//! [`TopicStream::open`] refuses an existing stream that could drop items or
//! keep the topics from working. A stream it takes has the subjects
//! `{prefix}.>` alone, file storage, interest retention, discard of new
//! messages, no limit of age or of messages per subject, acknowledgements and
//! the default persistence. It is not sealed, a mirror or fed by sources, and
//! neither transforms nor republishes. Its size may be limited: a full stream
//! drops nothing and refuses what is published.
//!
//! # Hosting a topic
//!
//! [`TopicStream::topic`] names the topic, and
//! [`subscriber`](NatsTopicBuilder::subscriber) each type of subscriber, up to
//! eight. [`open`](NatsTopicBuilder::open) creates a consumer for each type, or
//! brings the one it has to the settings of its [`NatsTopicConfig`], without
//! losing its place. Any number of silos may do so at once. Where their
//! settings differ, the servers keep the last ones. A silo still sends its
//! signs of progress by its own [`ack_wait`](NatsTopicConfig::ack_wait), so
//! while silos with a longer one run, their slow items are handed out more than
//! once.
//!
//! [`OpenTopic::host`] then hosts the topic at boot, as
//! [`shared::sourced`] does, with stores for the
//! subscribers. It returns the hosts to route and a [`HandOut`].
//! [`host_local`](OpenTopic::host_local) is for grains that stay on one
//! thread. Both take the [`Boot`](teatro_silo::lifecycle::Boot) of a silo
//! [written by hand](teatro_silo::part#on-a-silo-written-by-hand).
//!
//! All silos of a cluster must pick this backend for the topic, and share one
//! store for its subscribers. A silo whose store ends with it does not start,
//! but a store in a file that one silo alone reads cannot be told apart: such a
//! silo starts, and loses items once a grain moves.
//!
//! The silo below is the only one of its cluster. Several silos also join a
//! cluster, as the [silo of the crate page](crate#a-silo) does, or each would
//! activate the grains keeping the subscribers for itself.
//!
//! ```no_run
//! # use async_nats::jetstream;
//! # use teatro::grain::{Activation, Grain, Handle, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro::system::topic::{Delivery, Subscriptions, Topic};
//! use teatro_nats::store::{NatsStore, StoreConfig};
//! use teatro_nats::topic::{NatsTopicConfig, TopicStream, TopicStreamConfig};
//! # use teatro_nats::store::StoreGrain;
//! # use teatro_postcard::Postcard;
//! # use teatro_silo::binding::SendTask;
//! # use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! # use teatro_silo::lifecycle::{Boot, DrainConfig};
//! # use teatro_silo::silo::{Silo, SiloConfig};
//! # use teatro_silo::{Standalone, shared};
//! # use teatro_tokio::Tokio;
//! # use tokio::sync::oneshot;
//! # use teatro::system::topic::SubscribersApi;
//! use teatro_silo::{Sourced, SourcedHosts, Subscribers};
//! # enum News {}
//! # impl Topic for News {
//! #     const NAMESPACE: &'static str = "doc.news";
//! #     type Key = u32;
//! #     type Item = u32;
//! # }
//! # #[teatro::interface(name = "doc.reader", version = 1, key = u32, placement = Anywhere,
//! #     derive(serde::Serialize, serde::Deserialize))]
//! # trait ReaderApi {
//! #     fn follow(stream: u32);
//! #     #[accepts]
//! #     fn heard(_: Heard);
//! # }
//! # #[derive(Debug, Clone, teatro::Message, serde::Serialize, serde::Deserialize)]
//! # #[message(name = "doc.reader.heard", reply = ())]
//! # struct Heard(u32);
//! # impl From<(u32, u32)> for Heard {
//! #     fn from((_, item): (u32, u32)) -> Self {
//! #         Self(item)
//! #     }
//! # }
//! # impl Delivery<News> for Heard {
//! #     type Context = u32;
//! # }
//! # #[derive(Default, Clone, serde::Serialize, serde::Deserialize, teatro::Dispatch)]
//! # struct Reader;
//! # impl Grain for Reader {
//! #     type Interface = ReaderApi;
//! #     type Error = NoReply;
//! # }
//! # impl Virtual for Reader {}
//! # impl<C> Handle<Follow, C> for Reader
//! # where
//! #     C: Activation<Interface = ReaderApi> + Subscriptions<News, ReaderApi, Heard>,
//! # {
//! #     async fn handle(&mut self, follow: Follow, cx: &mut C) -> Result<(), NoReply> {
//! #         let me = cx.id().clone();
//! #         cx.subscribe(&follow.stream, &me, follow.stream).await.map_err(|_| NoReply)
//! #     }
//! # }
//! # impl<C> Handle<Heard, C> for Reader {
//! #     async fn handle(&mut self, _: Heard, _: &mut C) -> Result<(), NoReply> {
//! #         Ok(())
//! #     }
//! # }
//! struct Node {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     news: SourcedHosts<News, Self>,
//!     readers: Stored<Reader, Self>,
//!     subscribed: Stored<Subscribers<News, ReaderApi, Heard, Sourced>, Self>,
//! }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &Tokio {
//! #         &self.binding
//! #     }
//! #     fn config(&self) -> &SiloConfig {
//! #         &self.config
//! #     }
//! # }
//! teatro_silo::routes!(Node {
//!     SpawnApi<SendTask> => spawner,
//!     sourced News => news,
//!     stored ReaderApi = Reader => readers,
//!     stored SubscribersApi<News, ReaderApi, Heard> =
//!         Subscribers<News, ReaderApi, Heard, Sourced> => subscribed,
//! });
//! teatro_silo::tasks!(Node {
//!     virtual Reader,
//!     pinned StoreGrain<Reader, Postcard>,
//!     pinned StoreGrain<Subscribers<News, ReaderApi, Heard, Sourced>, Postcard>,
//! });
//! #
//! # #[tokio::main]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! # let js = jetstream::new(async_nats::connect("nats://localhost").await?);
//! # let binding = Tokio::new(tokio::runtime::Handle::current());
//! let store = NatsStore::open(&js, &binding, Postcard, &StoreConfig::default()).await?;
//! let stream = TopicStream::open(&js, &binding, Postcard, &TopicStreamConfig::default()).await?;
//! let opened = stream
//!     .topic::<News>()
//!     .subscriber::<ReaderApi, Heard>()
//!     .open(&NatsTopicConfig::default())
//!     .await?;
//!
//! let mut boot: Boot<Node> = Boot::new();
//! let readers = shared::host_stored(&mut boot, StoredConfig::default(), &store);
//! let ((news, subscribed), hand_out) = opened.host(&mut boot, store);
//! let silo: &'static Node = Box::leak(Box::new(Node {
//!     binding,
//!     config: SiloConfig::default(),
//!     spawner: shared::spawner(&mut boot, HostConfig::default()),
//!     news,
//!     readers,
//!     subscribed,
//! }));
//! let running = boot.start(silo)?;
//!
//! let (stop, stopped) = oneshot::channel::<()>();
//! let handing = tokio::spawn(hand_out.serve(silo, async {
//!     let _ = stopped.await;
//! }));
//! tokio::signal::ctrl_c().await?;
//! // Hand nothing more out before the drain: subscribers are reached through
//! // the silo.
//! let _ = stop.send(());
//! handing.await?;
//! let drained = running.drain(DrainConfig::default()).await;
//! # let _ = drained;
//! # Ok(())
//! # }
//! ```
//!
//! # Handing items out
//!
//! Once the silo runs, [`HandOut::serve`] hands the items out, or
//! [`serve_local`](HandOut::serve_local) on one thread. It runs a loop for each
//! type of subscriber, and each item on its own. A silo takes up to
//! [`at_once`](NatsTopicConfig::at_once) items of a type at a time, and all
//! silos together hold up to
//! [`max_ack_pending`](NatsTopicConfig::max_ack_pending). An item keeps its
//! place until it is settled, so slow or dead subscribers may hold up their own
//! type, and no other. While a silo works on an item it tells the servers every
//! third of [`ack_wait`](NatsTopicConfig::ack_wait), so that a subscriber may
//! take longer than that. No turn waits for a subscriber, so one may subscribe,
//! unsubscribe or publish while it takes an item. While NATS is out of reach
//! the loops wait for it.
//!
//! To stop, resolve the future given to `serve`, wait for it to return, and
//! then [drain](teatro_silo::lifecycle::Running::drain) the silo. No new items
//! are asked for, and those not begun go back to the servers, for other silos.
//! One that does not get back, as NATS is out of reach or it was still on its
//! way here, comes to another silo after its ack wait. It returns once the
//! subscribers of the items begun answered or were given up, which without a
//! limit on [attempts](teatro_silo::silo::SiloConfig::delivery_attempts) may
//! take for ever. Dropping it instead has the items it was working on handed
//! out again. A panic while it runs ends the process.
//!
//! # Publishing
//!
//! A publish is answered once the stream confirmed the item, which is then as
//! safe as the stream: a server that keeps the only copy may still lose it in a
//! crash. Until then the item is sent again every
//! [`resend_every`](NatsTopicConfig::resend_every), under one id by which the
//! server knows it, for up to [`resend_for`](NatsTopicConfig::resend_for). That
//! may be longer than the caller waits, which then hears
//! [`NoReply`](teatro::messaging::NoReply) while the publishing goes on: the
//! item is still stored, or reported as given up, unless the silo stops first.
//! An item given up fails the call and is reported to [`Silo::undelivered`];
//! with [`Loss::Lost`](teatro_silo::Loss::Lost) the stream may still have
//! stored it. A silo that crashes while it publishes may have stored the item
//! or not.
//!
//! An item is one NATS message. One larger than
//! [`max_encoded_len`](NatsTopicConfig::max_encoded_len), or with a key longer
//! than [`max_key_len`](NatsTopicConfig::max_key_len), is not published.
//!
//! # What is kept
//!
//! The stream drops no item for its age. The servers keep one for the types
//! that have a consumer when it is published, until each of them settled it or
//! was retired. An item of a topic without any is confirmed and not kept. A
//! new type hears what is published after a silo first opened it.
//!
//! # What may be repeated, reordered or lost
//!
//! Items come in no order.
//!
//! A subscriber may hear an item again:
//!
//! - when the silo handing it out crashes, hangs or is cut off for
//!   [`ack_wait`](NatsTopicConfig::ack_wait): another silo then hands it to all
//!   subscribers of the type;
//! - when the servers did not hear that it was handed out, or a server that
//!   keeps the only copy was killed before it wrote that to disk;
//! - when a client cut off for longer than the [duplicate
//!   window](TopicStreamConfig::duplicate_window) sends it again, or when it is
//!   sent again to a server that restarted and forgot the id of an item already
//!   done with;
//! - when a silo that hung while the item waited in its connection gives it
//!   back late.
//!
//! A clean stop repeats no item as long as NATS hears how each one went.
//!
//! An item does not reach a subscriber that was not on the roster when that
//! was read, or for which the silo gave the item up and
//! [reported](teatro_silo::silo::Silo::undelivered) that. A roster may be
//! outdated, as [`shared::sourced`] says, and a
//! list of subscribers that the store lost has its items forgotten unheard.
//!
//! An item may also stay. One that cannot be decoded, or whose list of
//! subscribers cannot be read, is handed out again every
//! [`retry_after`](NatsTopicConfig::retry_after) and keeps a place meanwhile.
//! It is traced as an error each time it cannot be decoded. Such an item stays
//! until a newer silo can decode it or an operator removes it. A list too large
//! for a frame is not read from another silo.
//!
//! # Retiring a type of subscriber
//!
//! A type that no silo hosts any more keeps its consumer, and so every later
//! item of the topic. Once no silo opens it, delete the consumer with
//! [`TopicStream::retire`]. The items kept for that type alone go with it. A
//! silo that still hosts the type hears nothing more, and one that opens it
//! later creates the consumer again. The subscriptions stay in their store.
//!
//! # Limits
//!
//! Every type of subscriber of every topic is one consumer of the stream.
//! Servers from 2.15 on allow 1,000 of them by default. The subscribers of one
//! key and type must fit one stored record and one frame between silos. A
//! subscription that no longer fits the record fails. The settings and their
//! defaults are those of [`TopicStreamConfig`] and [`NatsTopicConfig`].

mod hand_out;
mod item;
mod publisher;
mod types;
mod wire;

use alloc::boxed::Box;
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
pub use hand_out::HandOut;
#[doc(hidden)]
pub use publisher::NatsTopic;
use teatro::Anywhere;
use teatro::Receives;
use teatro::runtime::Encode;
use teatro::system::Delivery;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Cluster;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::Prepend;
use teatro_silo::Serves;
use teatro_silo::Shared;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::SourcedHosts;
use teatro_silo::Spawn;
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
/// [`topic`](Self::topic). See [the module](crate::topic).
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
    /// `jetstream`. See
    /// [setting up the stream](crate::topic#setting-up-the-stream).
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
    /// of topic `T` as message `R`, whether or not it exists. See
    /// [retiring a type](crate::topic#retiring-a-type-of-subscriber).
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
    /// to the settings of `config`. See
    /// [hosting a topic](crate::topic#hosting-a-topic).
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
    /// Host the grain that publishes the topic and those keeping its
    /// subscribers, in the stores `stores` hands out, which must outlive the
    /// silo.
    ///
    /// Returns the hosts to route, as
    /// [`shared::sourced`] says, and what hands
    /// the items out once the silo runs. Until that is served, items of the
    /// topic wait for the other silos.
    pub fn host<S, P>(self, boot: &mut Boot<S>, stores: P) -> Hosted<T, C, S, Shared, P, L>
    where
        T: Topic<Key: Send + Sync, Item: Send>,
        C: Encode<T::Key> + Encode<T::Item> + Send + Sync + 'static,
        S: SharedRoute<TopicApi<T>> + Silo<Binding: Spawn, Cluster: Cluster<Codec: Encode<()>>>,
        Anywhere: Serves<S, TopicApi<T>, Shared>,
        L: HostsTypes<T, S, Shared, P>,
        L::Hosts: Prepend<SourcedHosts<T, S>>,
    {
        let publisher = shared::pin_all_by(boot, self.publishing, self.publisher, |job| {
            Box::pin(job.run())
        });
        let topic = shared::sourced::<T, S, P>(boot, publisher, stores);
        (L::host(topic, self.subscribers).finish(), self.hand_out)
    }

    /// [`host`](Self::host), for grains that stay on the current thread.
    ///
    /// Returns the hosts to route, as
    /// [`shared::sourced`] says, and what hands
    /// the items out once the silo runs. Until that is served, items of the
    /// topic wait for the other silos.
    pub fn host_local<S, P>(self, boot: &mut Boot<S>, stores: P) -> Hosted<T, C, S, Local, P, L>
    where
        S: Silo,
        NatsTopic<T, C>: local::PinAll<S, Interface = TopicApi<T>>,
        L: HostsTypes<T, S, Local, P>,
        L::Hosts: Prepend<SourcedHosts<T, S>>,
    {
        let publisher = local::PinAll::hosted(self.publisher, boot, self.publishing);
        let topic = local::sourced::<T, S, P>(boot, publisher, stores);
        (L::host(topic, self.subscribers).finish(), self.hand_out)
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
