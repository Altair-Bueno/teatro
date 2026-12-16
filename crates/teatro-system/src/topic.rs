use core::fmt;
use core::future::Future;
use core::marker::PhantomData;

use teatro_core::Accepts;
use teatro_core::Anywhere;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::Remote;
use teatro_core::SiloOnly;
use teatro_core::Undelivered;
use teatro_core::runtime::Decode;
use teatro_core::runtime::DecodeError;
use teatro_core::runtime::DecodeRequest;
use teatro_core::runtime::Fingerprint;

use crate::Continuation;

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
/// Publishing is a message to the stream grain. Subscribing goes through
/// [`SubscriptionApi`], the same backend's capability on each silo.
///
/// Items may reach a subscriber in another order than they were published
/// in, even from one publisher. Subscribers that depend on the order carry
/// what tells it in [`Topic::Item`], such as a revision, and compare it in
/// their own state.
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
}

/// Subscriptions to the streams of topic `T`, keeping subscriber addresses
/// encoded in buffers of type `B`. One subscription grain is keyed by the
/// stream it serves.
///
/// A capability: the topic backend's client on each silo. Subscriptions are
/// kept by the backend, so they survive restarts of the silo that made
/// them. Grains subscribe through [`LocalSubscriptions`], whose context
/// encodes their address and context.
pub struct SubscriptionApi<T, B>(PhantomData<fn() -> (T, B)>);

impl<T, B> fmt::Debug for SubscriptionApi<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SubscriptionApi")
    }
}

impl<T: Topic, B: 'static> GrainInterface for SubscriptionApi<T, B> {
    const NAME: &'static str = "teatro.subscription";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<TopicApi<T>>()];
    type Key = T::Key;
    type Request = SubscriptionRequest<B>;
    type Placement = SiloOnly;
}

/// Mailbox of [`SubscriptionApi`].
#[derive(Debug)]
pub enum SubscriptionRequest<B> {
    /// See [`Subscribe`].
    Subscribe(Subscribe<B>),
    /// See [`Unsubscribe`].
    Unsubscribe(Unsubscribe<B>),
}

/// Add or replace a subscription: deliver every later item to the grain
/// named by `subscriber`, as its message built from the item and the
/// subscriber's encoded context.
///
/// A subscription is a standing [`Continuation`]: each item travels to it in
/// a [`Kind::Delivery`](crate::Kind::Delivery) frame.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Subscribe<B> {
    /// Where items go.
    pub subscriber: Continuation<B>,
}

impl<B: 'static> Message for Subscribe<B> {
    const NAME: &'static str = "teatro.subscription.subscribe";
    type Reply = ();
}

impl<B> From<Subscribe<B>> for SubscriptionRequest<B> {
    fn from(msg: Subscribe<B>) -> Self {
        Self::Subscribe(msg)
    }
}

impl<T: Topic, B: 'static> Accepts<Subscribe<B>> for SubscriptionApi<T, B> {}

/// Remove the subscription of grain `key` of `interface`, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Unsubscribe<B> {
    /// Interface of the subscriber.
    #[cfg_attr(feature = "serde", serde(with = "crate::fingerprint"))]
    pub interface: Fingerprint,
    /// Encoded key of the subscriber.
    pub key: B,
}

impl<B: 'static> Message for Unsubscribe<B> {
    const NAME: &'static str = "teatro.subscription.unsubscribe";
    type Reply = ();
}

impl<B> From<Unsubscribe<B>> for SubscriptionRequest<B> {
    fn from(msg: Unsubscribe<B>) -> Self {
        Self::Unsubscribe(msg)
    }
}

impl<T: Topic, B: 'static> Accepts<Unsubscribe<B>> for SubscriptionApi<T, B> {}

/// A message that carries one item of topic `T`, together with the context
/// its subscriber attached when subscribing, so the subscriber can tell its
/// subscriptions apart.
///
/// Built with `From` for every delivery, so a subscription feeding several
/// deliveries in one process needs `Context: Clone`. On the wire the context
/// and the item travel separately, each in its own encoding, and the
/// receiving silo rebuilds the message with
/// [`DecodeRequest::decode_delivery`].
pub trait Delivery<T: Topic>: Message + From<(Self::Context, T::Item)> {
    /// What the subscriber attaches to its subscription.
    type Context: Clone;
}

/// Capability: subscribe grains of interface `J` to the streams of topic
/// `T`, receiving items as message `R`.
///
/// The context encodes the subscriber's address and context into a
/// [`Subscribe`] for [`SubscriptionApi`]; an in-process runtime may keep
/// typed subscriptions instead. Operations without a payload hand back `()`
/// when undelivered.
pub trait LocalSubscriptions<T, J, R>
where
    T: Topic,
    J: Accepts<R> + GrainInterface<Placement: Remote>,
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
    J: Accepts<R> + GrainInterface<Placement: Remote>,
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
