//! Topics: streams of items that grains subscribe to.
//!
//! A [`Topic`] names a family of streams, one per key, and the type of their
//! items. A publisher does not know who listens. Each later item is sent to
//! every subscriber as a message of its own, built by [`Delivery`] from the
//! item and a context it chose when it subscribed.
//!
//! # Publishing and subscribing
//!
//! 1. Implement [`Topic`].
//! 2. Define the message a subscriber receives, implement [`Delivery`] for it,
//!    and list it in the subscriber's interface with `#[accepts]`.
//! 3. Subscribe with [`LocalSubscriptions`] on the context.
//! 4. Publish by sending [`Publish`] to the [`TopicApi`] grain of the stream.
//!
//! ```
//! use teatro::LocalDispatch;
//! use teatro::Message;
//! use teatro::grain::{Activation, Grain, LocalHandle, Virtual};
//! use teatro::interface;
//! use teatro::messaging::{LocalMessenger, NoReply};
//! use teatro::placement::Anywhere;
//! use teatro::system::topic::{Delivery, LocalSubscriptions, Publish, Topic, TopicApi};
//!
//! /// Temperatures, one stream per room.
//! pub struct Temperatures;
//!
//! impl Topic for Temperatures {
//!     const NAMESPACE: &'static str = "doc.temperatures";
//!     type Key = u8;
//!     type Item = i16;
//! }
//!
//! /// What a subscriber gets: the room it subscribed to, and the item.
//! #[derive(Message)]
//! #[message(name = "doc.fan.heard", reply = ())]
//! pub struct Heard {
//!     pub room: u8,
//!     pub celsius: i16,
//! }
//!
//! impl From<(u8, i16)> for Heard {
//!     fn from((room, celsius): (u8, i16)) -> Self {
//!         Self { room, celsius }
//!     }
//! }
//!
//! impl Delivery<Temperatures> for Heard {
//!     type Context = u8;
//! }
//!
//! #[interface(name = "doc.fan", version = 1, key = u8, placement = Anywhere)]
//! pub trait FanApi {
//!     fn follow(room: u8);
//!     fn report(celsius: i16);
//!     #[accepts]
//!     fn heard(_: Heard);
//! }
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Fan {
//!     on: bool,
//! }
//!
//! impl Grain for Fan {
//!     type Interface = FanApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Fan {}
//!
//! impl<C> LocalHandle<Follow, C> for Fan
//! where
//!     C: Activation<Interface = FanApi> + LocalSubscriptions<Temperatures, FanApi, Heard>,
//! {
//!     async fn handle(&mut self, Follow { room }: Follow, cx: &mut C) -> Result<(), NoReply> {
//!         let me = cx.id().clone();
//!         cx.subscribe(&room, &me, room).await.map_err(|_| NoReply)
//!     }
//! }
//!
//! impl<C: LocalMessenger<TopicApi<Temperatures>, Publish<Temperatures>>>
//!     LocalHandle<Report, C> for Fan
//! {
//!     async fn handle(&mut self, Report { celsius }: Report, cx: &mut C) -> Result<(), NoReply> {
//!         let mut stream = cx.grain::<TopicApi<Temperatures>>(1_u8);
//!         stream.post(Publish(celsius)).await.map_err(|_| NoReply)
//!     }
//! }
//!
//! impl<C> LocalHandle<Heard, C> for Fan {
//!     async fn handle(&mut self, heard: Heard, _: &mut C) -> Result<(), NoReply> {
//!         self.on = heard.celsius > 25;
//!         Ok(())
//!     }
//! }
//! ```
//!
//! [`unsubscribe`](LocalSubscriptions::unsubscribe) takes the same stream and
//! subscriber. Subscribing again replaces the context. Subscriptions are kept
//! for each message type, so a grain may receive one stream as several
//! messages. Every delivery takes a clone of the context. A grain with `Send`
//! futures uses [`Subscriptions`].
//!
//! # What may be lost, repeated or reordered
//!
//! - Items may reach a subscriber in another order than they were published in,
//!   even from one publisher. A subscriber that depends on the order carries
//!   what tells it in [`Topic::Item`], such as a revision, and compares it in
//!   its own state.
//! - Items may reach a subscriber more than once: a backend may deliver an item
//!   again when the subscriber failed it or did not reply in time. A subscriber
//!   that must not handle an item twice tells repeats apart the same way.
//! - Items may be lost. With `teatro-silo`, an item is offered up to
//!   `SiloConfig::delivery_attempts` times. The silo making the attempts is
//!   told of each item given up, once for each grain that missed it. The
//!   attempts live in its memory, so if it crashes they are lost and nobody is
//!   told. A drain waits for them, and tells in its report when some were given
//!   up or are left. They are lost if the process stops then.
//! - Subscriptions are state of virtual grains, so they last as long as the
//!   silo's store keeps them.
//! - With the cluster backend of `teatro-silo`, a stream remembers which
//!   message types have subscribers, and keeps each one until it is sent a
//!   `Delist` (in this module, hidden from these pages), although no silo
//!   serves it any more: it cannot tell a retired type from one whose only silo
//!   is away for a while. Until then, every item costs the attempts to deliver
//!   it, and a silo that drains during them does not drain cleanly.
//!
//! # Hosting
//!
//! The silo must host the topic, and the subscribers of each message type, for
//! a grain's bounds to be met: with `teatro-silo`, through its `topic`
//! function. Other backends serve [`TopicApi`] with a broadcast, MQTT, Kafka
//! or anything else.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro_core::grain::GrainId;
use teatro_core::grain::GrainInterface;
use teatro_core::grain::Message;
use teatro_core::grain::Receives;
use teatro_core::messaging::Undelivered;
use teatro_core::placement::Anywhere;
use teatro_core::placement::Remote;
use teatro_core::placement::SiloOnly;
use teatro_core::runtime::Fingerprint;
use teatro_core::wire::InterfaceId;

/// A typed stream namespace, such as dead letters of devices.
///
/// See [publishing and subscribing](crate::topic#publishing-and-subscribing).
pub trait Topic: 'static {
    /// Stable name of the namespace.
    const NAMESPACE: &'static str;
    /// Identity of one stream inside the namespace.
    type Key: Clone + Eq + fmt::Debug + 'static;
    /// Items published on the stream.
    type Item: 'static;
}

/// The streams of topic `T`, one stream grain per key.
///
/// Publishing is a message to the stream grain. Subscribing is a message to
/// the [`SubscribersApi`] grain that keeps the subscribers of one type. See
/// [what may be lost](crate::topic#what-may-be-lost-repeated-or-reordered).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = T::NAMESPACE,
    version = 1,
    key = T::Key,
    placement = Anywhere,
)]
pub trait TopicApi<T: Topic> {
    #[accepts]
    #[query]
    fn publish(_: Publish<T>);
}

/// Publish an item on the stream.
#[derive_where(Debug, PartialEq, Eq; T::Item)]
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

impl<T: Topic> Message for Publish<T> {
    const NAME: &'static str = "_teatro.topic.publish";
    type Reply = ();
}

/// The streams of topic `T` inside the cluster, one virtual grain per key.
///
/// A stream knows which types of subscriber it has, not who they are: each
/// type keeps its own subscribers in the [`SubscribersApi`] grain of the same
/// key, and the stream hands it every item. Types are erased to their
/// [`SubscriberType`], so a stream runs on silos built without some of them.
///
/// A stream keeps a type until told to [`Delist`] it, although no silo serves
/// it any more: it cannot tell a retired type from one whose only silo is
/// away for a while.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.stream",
    version = 1,
    key = T::Key,
    placement = Anywhere,
    params = &[InterfaceId::of::<TopicApi<T>>()],
)]
#[doc(hidden)]
pub trait StreamApi<T: Topic> {
    #[accepts]
    #[query]
    fn publish(_: Publish<T>);
    #[accepts]
    fn enlist(_: Enlist);
    #[accepts]
    fn delist(_: Delist);
}

/// A type of subscriber, erased to the identity of the [`SubscribersApi`]
/// keeping them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[doc(hidden)]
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
#[doc(hidden)]
pub struct Enlist(pub SubscriberType);

impl Message for Enlist {
    const NAME: &'static str = "_teatro.stream.enlist";
    type Reply = ();
}

/// Hand no later item of the stream to the subscribers of this type, whatever
/// the version it was enlisted with. Delisting a type the stream does not
/// have changes nothing.
///
/// For whoever retires a type of subscriber, sent to each stream that had
/// some: until then every item costs the attempts to deliver it to a type no
/// silo serves. Any silo hosting the stream takes it, also one that does not
/// know the type.
///
/// Do not delist a type while it has subscribers that should hear items. They
/// hear nothing, although the [`SubscribersApi`] grain keeping them is still
/// stored, until one of them subscribes again, which enlists the type for all
/// of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[doc(hidden)]
pub struct Delist(pub SubscriberType);

impl Message for Delist {
    const NAME: &'static str = "_teatro.stream.delist";
    type Reply = ();
}

/// The subscribers of interface `J` to the streams of topic `T` that receive
/// items as message `R`: one virtual grain per stream.
///
/// Subscribers and their contexts are the grain's plain state, saved like any
/// other grain's, so they last as long as the silo's store keeps them.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.subscribers",
    version = 1,
    key = T::Key,
    placement = Anywhere,
    params = &[
        InterfaceId::of::<TopicApi<T>>(),
        InterfaceId::of::<J>(),
        InterfaceId::of::<Carrying<R>>(),
    ],
)]
pub trait SubscribersApi<T: Topic, J: Receives<R>, R: Delivery<T>> {
    #[accepts]
    fn subscribe(_: Subscribe<J::Key, R::Context>);
    #[accepts]
    fn unsubscribe(_: Unsubscribe<J::Key>);
    #[accepts]
    #[query]
    fn publish(_: Publish<T>);
    #[accepts]
    #[query]
    fn roster(_: Roster<J::Key, R::Context>);
}

/// Names message `R` among the parameters of an interface.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = R::NAME,
    version = 1,
    key = (),
    placement = SiloOnly,
)]
trait Carrying<R: Message> {}

/// Deliver every later item to grain `subscriber`, with `context`.
///
/// A subscriber already there gets its context replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Subscribe<K, C> {
    /// Key of the subscriber.
    pub subscriber: K,
    /// What each item reaches it with.
    pub context: C,
}

impl<K: 'static, C: 'static> Message for Subscribe<K, C> {
    const NAME: &'static str = "_teatro.subscribers.subscribe";
    type Reply = ();
}

/// Deliver nothing more to grain `subscriber`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Unsubscribe<K> {
    /// Key of the subscriber.
    pub subscriber: K,
}

impl<K: 'static> Message for Unsubscribe<K> {
    const NAME: &'static str = "_teatro.subscribers.unsubscribe";
    type Reply = ();
}

/// Who the subscribers are, each with the context it subscribed with.
///
/// For whoever hands out the items of a topic itself, such as a backend that
/// keeps them outside the cluster. The answer is the whole state of the grain,
/// so between silos it must fit one frame.
#[derive_where(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(bound = ""))]
pub struct Roster<K, C>(PhantomData<fn() -> (K, C)>);

impl<K: 'static, C: 'static> Message for Roster<K, C> {
    const NAME: &'static str = "_teatro.subscribers.roster";
    type Reply = Vec<(K, C)>;
}

/// A message that carries one item of topic `T`, with the context its
/// subscriber attached when subscribing.
///
/// Built with `From` for every delivery, and it travels to subscribers on
/// other silos like any other message. See
/// [the example](crate::topic#publishing-and-subscribing).
pub trait Delivery<T: Topic>: Message + From<(Self::Context, T::Item)> {
    /// What the subscriber attaches to its subscription.
    type Context: Clone + 'static;
}

/// Capability: subscribe grains of interface `J` to the streams of topic
/// `T`, receiving items as message `R`.
///
/// Sends [`Subscribe`] and [`Unsubscribe`] to the [`SubscribersApi`] grain of
/// the stream. Operations without a payload hand back `()` when undelivered.
/// See [publishing and subscribing](crate::topic#publishing-and-subscribing).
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
