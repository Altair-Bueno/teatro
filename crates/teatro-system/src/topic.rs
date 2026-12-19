use core::fmt;
use core::future::Future;
use core::marker::PhantomData;

use teatro_core::Accepts;
use teatro_core::Anywhere;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::Receives;
use teatro_core::Remote;
use teatro_core::SiloOnly;
use teatro_core::Undelivered;
use teatro_core::runtime::Decode;
use teatro_core::runtime::DecodeError;
use teatro_core::runtime::DecodeRequest;
use teatro_core::runtime::Fingerprint;

/// A typed stream namespace, such as dead letters of devices.
pub trait Topic: 'static {
    /// Stable name of the namespace.
    const NAMESPACE: &'static str;
    /// Identity of one stream inside the namespace.
    type Key: Clone + Eq + fmt::Debug + 'static;
    /// Items published on the stream.
    type Item: 'static;
}

/// The streams of topic `T`, one stream grain per key. Backed by a local
/// broadcast, MQTT, Kafka or anything else.
///
/// Publishing is a message to the stream grain. Subscribing is a message to
/// the [`SubscribersApi`] grain keeping the subscribers of one type.
///
/// Items may reach a subscriber in another order than they were published
/// in, even from one publisher. Subscribers that depend on the order carry
/// what tells it in [`Topic::Item`], such as a revision, and compare it in
/// their own state.
///
/// Items may also reach a subscriber more than once: a backend may deliver
/// an item again when the subscriber failed it or did not reply in time.
/// Subscribers that must not handle an item twice tell repeats apart the
/// same way.
pub struct TopicApi<T>(PhantomData<fn() -> T>);

impl<T> fmt::Debug for TopicApi<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TopicApi")
    }
}

impl<T: Topic> GrainInterface for TopicApi<T> {
    const NAME: &'static str = T::NAMESPACE;
    const VERSION: u16 = 1;
    type Key = T::Key;
    type Request = Publish<T>;
    type Placement = Anywhere;
}

/// Publish an item on the stream.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(
        transparent,
        bound(
            serialize = "T::Item: serde::Serialize",
            deserialize = "T::Item: serde::Deserialize<'de>"
        )
    )
)]
pub struct Publish<T: Topic>(pub T::Item);

impl<T: Topic<Item: fmt::Debug>> fmt::Debug for Publish<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Publish").field(&self.0).finish()
    }
}

impl<T: Topic> Message for Publish<T> {
    const NAME: &'static str = "teatro.topic.publish";
    type Reply = ();
}

impl<T: Topic> Accepts<Publish<T>> for TopicApi<T> {}

impl<T: Topic, D: Decode<Publish<T>>> DecodeRequest<D> for TopicApi<T> {
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Publish<T>, DecodeError<D::Error>> {
        if message == Fingerprint::message::<Publish<T>>() {
            codec.decode(payload).map_err(DecodeError::Codec)
        } else {
            Err(DecodeError::UnknownMessage)
        }
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        message.name_of::<Publish<T>>()
    }
}

/// The streams of topic `T` inside the cluster, one virtual grain per key.
///
/// A stream knows which types of subscriber it has, not who they are: each
/// type keeps its own subscribers in the [`SubscribersApi`] grain of the same
/// key, and the stream hands it every item. Types are erased to their
/// [`SubscriberType`], so a stream runs on silos built without some of them.
pub struct StreamApi<T>(PhantomData<fn() -> T>);

impl<T> fmt::Debug for StreamApi<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StreamApi")
    }
}

impl<T: Topic> GrainInterface for StreamApi<T> {
    const NAME: &'static str = "teatro.stream";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<TopicApi<T>>()];
    type Key = T::Key;
    type Request = StreamRequest<T>;
    type Placement = Anywhere;
}

/// Mailbox of [`StreamApi`].
pub enum StreamRequest<T: Topic> {
    /// See [`Publish`].
    Publish(Publish<T>),
    /// See [`Enlist`].
    Enlist(Enlist),
}

impl<T: Topic> fmt::Debug for StreamRequest<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Publish(_) => f.debug_tuple("Publish").finish_non_exhaustive(),
            Self::Enlist(msg) => f.debug_tuple("Enlist").field(msg).finish(),
        }
    }
}

impl<T: Topic> From<Publish<T>> for StreamRequest<T> {
    fn from(msg: Publish<T>) -> Self {
        Self::Publish(msg)
    }
}

impl<T: Topic> From<Enlist> for StreamRequest<T> {
    fn from(msg: Enlist) -> Self {
        Self::Enlist(msg)
    }
}

impl<T: Topic> Accepts<Publish<T>> for StreamApi<T> {}
impl<T: Topic> Accepts<Enlist> for StreamApi<T> {}

impl<T, D> DecodeRequest<D> for StreamApi<T>
where
    T: Topic,
    D: Decode<Publish<T>> + Decode<Enlist>,
{
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<StreamRequest<T>, DecodeError<D::Error>> {
        if message == Fingerprint::message::<Publish<T>>() {
            Decode::<Publish<T>>::decode(codec, payload).map(StreamRequest::from)
        } else if message == Fingerprint::message::<Enlist>() {
            Decode::<Enlist>::decode(codec, payload).map(StreamRequest::from)
        } else {
            return Err(DecodeError::UnknownMessage);
        }
        .map_err(DecodeError::Codec)
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        message
            .name_of::<Publish<T>>()
            .or_else(|| message.name_of::<Enlist>())
    }
}

/// A type of subscriber, erased to the identity of the [`SubscribersApi`]
/// keeping them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SubscriberType {
    /// Fingerprint of its [`SubscribersApi`].
    #[cfg_attr(feature = "serde", serde(with = "crate::fingerprint"))]
    pub interface: Fingerprint,
    /// Version of that interface.
    pub version: u16,
}

impl SubscriberType {
    /// The type of the subscribers of interface `J` that receive items of
    /// topic `T` as message `R`.
    #[must_use]
    pub const fn of<T, J, R>() -> Self
    where
        T: Topic,
        J: Receives<R>,
        R: Delivery<T>,
    {
        Self {
            interface: Fingerprint::interface::<SubscribersApi<T, J, R>>(),
            version: SubscribersApi::<T, J, R>::VERSION,
        }
    }
}

/// Hand every later item of the stream to the subscribers of this type.
/// Enlisting again changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Enlist(pub SubscriberType);

impl Message for Enlist {
    const NAME: &'static str = "teatro.stream.enlist";
    type Reply = ();
}

/// The subscribers of interface `J` to the streams of topic `T` that receive
/// items as message `R`: one virtual grain per stream.
///
/// Subscribers and their contexts are the grain's plain state, saved like any
/// other grain's, so they last as long as the silo's store keeps them.
pub struct SubscribersApi<T, J, R> {
    topic: PhantomData<fn() -> T>,
    subscriber: PhantomData<fn() -> J>,
    message: PhantomData<fn() -> R>,
}

impl<T, J, R> fmt::Debug for SubscribersApi<T, J, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SubscribersApi")
    }
}

/// Names message `R` among the parameters of an interface.
struct Carrying<R>(PhantomData<fn() -> R>);

impl<R: Message> GrainInterface for Carrying<R> {
    const NAME: &'static str = R::NAME;
    const VERSION: u16 = 1;
    type Key = ();
    type Request = ();
    type Placement = SiloOnly;
}

impl<T, J, R> GrainInterface for SubscribersApi<T, J, R>
where
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
    const NAME: &'static str = "teatro.subscribers";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[
        InterfaceId::of::<TopicApi<T>>(),
        InterfaceId::of::<J>(),
        InterfaceId::of::<Carrying<R>>(),
    ];
    type Key = T::Key;
    type Request = SubscribersRequest<T, J::Key, R::Context>;
    type Placement = Anywhere;
}

/// Mailbox of [`SubscribersApi`], for subscribers with keys `K` and contexts
/// `C`.
pub enum SubscribersRequest<T: Topic, K, C> {
    /// See [`Subscribe`].
    Subscribe(Subscribe<K, C>),
    /// See [`Unsubscribe`].
    Unsubscribe(Unsubscribe<K>),
    /// See [`Publish`].
    Publish(Publish<T>),
}

impl<T: Topic, K: fmt::Debug, C> fmt::Debug for SubscribersRequest<T, K, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Subscribe(msg) => f
                .debug_tuple("Subscribe")
                .field(&msg.subscriber)
                .finish_non_exhaustive(),
            Self::Unsubscribe(msg) => f.debug_tuple("Unsubscribe").field(msg).finish(),
            Self::Publish(_) => f.debug_tuple("Publish").finish_non_exhaustive(),
        }
    }
}

/// Deliver every later item to grain `subscriber`, with `context`. A
/// subscriber already there gets its context replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Subscribe<K, C> {
    /// Key of the subscriber.
    pub subscriber: K,
    /// What each item reaches it with.
    pub context: C,
}

impl<K: 'static, C: 'static> Message for Subscribe<K, C> {
    const NAME: &'static str = "teatro.subscribers.subscribe";
    type Reply = ();
}

impl<T: Topic, K, C> From<Subscribe<K, C>> for SubscribersRequest<T, K, C> {
    fn from(msg: Subscribe<K, C>) -> Self {
        Self::Subscribe(msg)
    }
}

/// Deliver nothing more to grain `subscriber`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Unsubscribe<K> {
    /// Key of the subscriber.
    pub subscriber: K,
}

impl<K: 'static> Message for Unsubscribe<K> {
    const NAME: &'static str = "teatro.subscribers.unsubscribe";
    type Reply = ();
}

impl<T: Topic, K, C> From<Unsubscribe<K>> for SubscribersRequest<T, K, C> {
    fn from(msg: Unsubscribe<K>) -> Self {
        Self::Unsubscribe(msg)
    }
}

impl<T: Topic, K, C> From<Publish<T>> for SubscribersRequest<T, K, C> {
    fn from(msg: Publish<T>) -> Self {
        Self::Publish(msg)
    }
}

impl<T, J, R> Accepts<Subscribe<J::Key, R::Context>> for SubscribersApi<T, J, R>
where
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
}

impl<T, J, R> Accepts<Unsubscribe<J::Key>> for SubscribersApi<T, J, R>
where
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
}

impl<T, J, R> Accepts<Publish<T>> for SubscribersApi<T, J, R>
where
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
}

impl<T, J, R, D> DecodeRequest<D> for SubscribersApi<T, J, R>
where
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
    D: Decode<Subscribe<J::Key, R::Context>> + Decode<Unsubscribe<J::Key>> + Decode<Publish<T>>,
{
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Self::Request, DecodeError<D::Error>> {
        if message == Fingerprint::message::<Subscribe<J::Key, R::Context>>() {
            Decode::<Subscribe<J::Key, R::Context>>::decode(codec, payload).map(Into::into)
        } else if message == Fingerprint::message::<Unsubscribe<J::Key>>() {
            Decode::<Unsubscribe<J::Key>>::decode(codec, payload).map(Into::into)
        } else if message == Fingerprint::message::<Publish<T>>() {
            Decode::<Publish<T>>::decode(codec, payload).map(Into::into)
        } else {
            return Err(DecodeError::UnknownMessage);
        }
        .map_err(DecodeError::Codec)
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        message
            .name_of::<Subscribe<J::Key, R::Context>>()
            .or_else(|| message.name_of::<Unsubscribe<J::Key>>())
            .or_else(|| message.name_of::<Publish<T>>())
    }
}

/// A message that carries one item of topic `T`, together with the context
/// its subscriber attached when subscribing, so the subscriber can tell its
/// subscriptions apart.
///
/// Built with `From` for every delivery, so a subscription feeding several
/// deliveries needs `Context: Clone`. It travels to subscribers on other
/// silos like any other message.
pub trait Delivery<T: Topic>: Message + From<(Self::Context, T::Item)> {
    /// What the subscriber attaches to its subscription.
    type Context: Clone + 'static;
}

/// Capability: subscribe grains of interface `J` to the streams of topic
/// `T`, receiving items as message `R`.
///
/// Sends [`Subscribe`] and [`Unsubscribe`] to the [`SubscribersApi`] grain of
/// the stream. Subscriptions are kept for each `R`, so a grain may receive one
/// stream as several messages. Operations without a payload hand back `()`
/// when undelivered.
pub trait LocalSubscriptions<T, J, R>
where
    T: Topic,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Delivery<T>,
{
    /// Deliver every later item of `stream` to `subscriber`, as `R` built
    /// with `context`. Subscribing again replaces the context.
    fn subscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<R::Context>>>;

    /// Stop delivering items of `stream` to `subscriber`.
    fn unsubscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
    ) -> impl Future<Output = Result<(), Undelivered<()>>>;
}

/// [`LocalSubscriptions`] for work-stealing executors.
pub trait Subscriptions<T, J, R>
where
    T: Topic,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Delivery<T>,
{
    /// Deliver every later item of `stream` to `subscriber`, as `R` built
    /// with `context`. Subscribing again replaces the context.
    fn subscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> + Send;

    /// Stop delivering items of `stream` to `subscriber`.
    fn unsubscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
    ) -> impl Future<Output = Result<(), Undelivered<()>>> + Send;
}
