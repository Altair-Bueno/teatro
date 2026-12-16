//! The cluster's own topic backend: publishing and subscribing through the
//! silo's local clients, with the subscribers of each stream kept by one
//! virtual grain of the cluster.
//!
//! - [`Publisher`] serves [`TopicApi`] on every silo: it hands each item to the
//!   [`Stream`] of its key.
//! - [`Subscriber`] serves [`SubscriptionApi`] on every silo: it hands each
//!   subscription to the [`Stream`] of its key.
//! - [`Stream`] is the virtual grain behind [`StreamApi`]: it keeps the
//!   stream's subscribers, encoded, as part of its state, so they survive the
//!   silos that made them, and hands each item, typed, to the [`Locals`] of its
//!   own silo.
//! - [`Locals`] serves [`LocalStreamApi`] on every silo: it keeps the typed
//!   subscriptions made on its silo. Given an item, it delivers it without
//!   encoding to the subscribers it knows, and encodes it once for the others,
//!   which get it in a [`Kind::Delivery`](teatro::system::Kind::Delivery) frame
//!   their silo rebuilds with [`DecodeRequest::decode_delivery`].
//!
//! Grains subscribe through [`LocalSubscriptions`] or [`Subscriptions`] on
//! their context, which attach a typed subscription to the [`Locals`] of
//! their silo and, when the silo has a network, hand their encoded address
//! and context to the silo's [`SubscriptionApi`] grain. A silo without a
//! network keeps its subscriptions typed only: they need no encoding, and
//! last as long as the silo.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;

use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::Messenger;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::Remote;
use teatro::SiloOnly;
use teatro::Undelivered;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Continuation;
use teatro::system::Delivery;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Subscribe;
use teatro::system::SubscriptionApi;
use teatro::system::SubscriptionRequest;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::Unsubscribe;

use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::context::Client;
use crate::context::Cx;
use crate::delivery::local;
use crate::delivery::shared;
use crate::host::Envelope;
use crate::host::Sink;

/// The subscribers of the streams of topic `T`, kept in buffers of type
/// `B`: one virtual grain per stream, wherever the cluster places it.
pub struct StreamApi<T, B>(PhantomData<fn() -> (T, B)>);

impl<T, B> fmt::Debug for StreamApi<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StreamApi")
    }
}

impl<T: Topic, B: 'static> GrainInterface for StreamApi<T, B> {
    const NAME: &'static str = "teatro.stream";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<TopicApi<T>>()];
    type Key = T::Key;
    type Request = StreamRequest<T, B>;
    type Placement = Anywhere;
}

/// Mailbox of [`StreamApi`].
pub enum StreamRequest<T: Topic, B> {
    /// See [`Subscribe`].
    Subscribe(Subscribe<B>),
    /// See [`Unsubscribe`].
    Unsubscribe(Unsubscribe<B>),
    /// See [`Publish`].
    Publish(Publish<T>),
}

impl<T: Topic, B: fmt::Debug> fmt::Debug for StreamRequest<T, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Subscribe(msg) => f.debug_tuple("Subscribe").field(msg).finish(),
            Self::Unsubscribe(msg) => f.debug_tuple("Unsubscribe").field(msg).finish(),
            Self::Publish(_) => f.write_str("Publish"),
        }
    }
}

impl<T: Topic, B> From<Subscribe<B>> for StreamRequest<T, B> {
    fn from(msg: Subscribe<B>) -> Self {
        Self::Subscribe(msg)
    }
}

impl<T: Topic, B> From<Unsubscribe<B>> for StreamRequest<T, B> {
    fn from(msg: Unsubscribe<B>) -> Self {
        Self::Unsubscribe(msg)
    }
}

impl<T: Topic, B> From<Publish<T>> for StreamRequest<T, B> {
    fn from(msg: Publish<T>) -> Self {
        Self::Publish(msg)
    }
}

impl<T: Topic, B: 'static> Accepts<Subscribe<B>> for StreamApi<T, B> {}
impl<T: Topic, B: 'static> Accepts<Unsubscribe<B>> for StreamApi<T, B> {}
impl<T: Topic, B: 'static> Accepts<Publish<T>> for StreamApi<T, B> {}

impl<T, B, D> DecodeRequest<D> for StreamApi<T, B>
where
    T: Topic,
    B: 'static,
    D: Decode<Subscribe<B>> + Decode<Unsubscribe<B>> + Decode<Publish<T>>,
{
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<StreamRequest<T, B>, DecodeError<D::Error>> {
        if message == Fingerprint::message::<Subscribe<B>>() {
            Decode::<Subscribe<B>>::decode(codec, payload).map(StreamRequest::from)
        } else if message == Fingerprint::message::<Unsubscribe<B>>() {
            Decode::<Unsubscribe<B>>::decode(codec, payload).map(StreamRequest::from)
        } else if message == Fingerprint::message::<Publish<T>>() {
            Decode::<Publish<T>>::decode(codec, payload).map(StreamRequest::from)
        } else {
            return Err(DecodeError::UnknownMessage);
        }
        .map_err(DecodeError::Codec)
    }
}

/// The subscribers of one stream of topic `T` on silo `S`: the state of
/// the virtual grain behind [`StreamApi`], saved through the silo's
/// `StoreApi<Stream<T, S>>` whenever it changes.
pub struct Stream<T, S: Silo> {
    subscribers: Vec<Continuation<BufferOf<S>>>,
    topic: PhantomData<fn() -> T>,
}

impl<T, S: Silo> Stream<T, S> {
    /// Where the stream delivers its items.
    #[must_use]
    pub fn subscribers(&self) -> &[Continuation<BufferOf<S>>] {
        &self.subscribers
    }

    fn subscribe(&mut self, subscriber: Continuation<BufferOf<S>>) {
        self.unsubscribe(subscriber.interface, subscriber.key.as_ref());
        self.subscribers.push(subscriber);
    }

    fn unsubscribe(&mut self, interface: Fingerprint, key: &[u8]) {
        self.subscribers.retain(|subscriber| {
            subscriber.interface != interface || subscriber.key.as_ref() != key
        });
    }
}

impl<T, S: Silo> Default for Stream<T, S> {
    fn default() -> Self {
        Self {
            subscribers: Vec::new(),
            topic: PhantomData,
        }
    }
}

impl<T, S: Silo> Clone for Stream<T, S> {
    fn clone(&self) -> Self {
        Self {
            subscribers: self.subscribers.clone(),
            topic: PhantomData,
        }
    }
}

impl<T, S: Silo> fmt::Debug for Stream<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("subscribers", &self.subscribers)
            .finish()
    }
}

impl<T: Topic, S: Silo> Grain for Stream<T, S> {
    type Interface = StreamApi<T, BufferOf<S>>;
    type Error = Infallible;
}

impl<T: Topic, S: Silo> Virtual for Stream<T, S> {}

/// The frame delivering the encoded `item` to `subscriber`.
fn delivery_frame<S: Silo>(
    subscriber: &Continuation<BufferOf<S>>,
    item: &BufferOf<S>,
) -> Frame<BufferOf<S>, PeerOf<S>> {
    Frame {
        header: Header {
            interface: subscriber.interface,
            version: subscriber.version,
            message: subscriber.message,
            kind: Kind::Delivery,
            ttl: None,
            hops: 0,
        },
        key: subscriber.key.clone(),
        payload: item.clone(),
        continuation: Some(subscriber.clone()),
        peer: None,
    }
}

/// Whether two subscriptions name the same grain, message and context.
fn same<B: AsRef<[u8]>>(left: &Continuation<B>, right: &Continuation<B>) -> bool {
    left.interface == right.interface
        && left.version == right.version
        && left.message == right.message
        && left.key.as_ref() == right.key.as_ref()
        && left.context.as_ref() == right.context.as_ref()
}

/// Encodes items of topic `T` for silo `S`'s frames.
pub type EncodeItem<S, T> = fn(&CodecOf<S>, &<T as Topic>::Item, usize) -> Option<BufferOf<S>>;

fn encode_item<S: Silo, T: Topic>(
    codec: &CodecOf<S>,
    item: &T::Item,
    limit: usize,
) -> Option<BufferOf<S>>
where
    CodecOf<S>: Encode<T::Item>,
{
    encode(codec, item, limit)
}

/// One typed subscription to a stream of topic `T`, made on silo `S`.
pub trait Attachment<T: Topic, S: Silo>: Send + Sync {
    /// Interface of the subscriber.
    fn interface(&self) -> Fingerprint;

    /// Key of the subscriber.
    fn key(&self) -> &dyn Any;

    /// Whether the subscriber is grain `key` of `interface`.
    fn is(&self, interface: Fingerprint, key: &dyn Any) -> bool;

    /// The subscription as the stream keeps it, encoded, when the silo has
    /// a network.
    fn continuation(&self) -> Option<&Continuation<BufferOf<S>>>;

    /// Deliver `item` to the subscriber, as a task of the silo's spawner,
    /// encoding it with `encode` when the subscriber turns out to live on
    /// another silo.
    fn deliver(&self, silo: &'static S, item: T::Item, encode: EncodeItem<S, T>);
}

/// Builds the task delivering an item, as `R`, to grain `to` of `J`.
type Deliver<S, T, J, R, F> = fn(
    &'static S,
    <J as GrainInterface>::Key,
    <R as Delivery<T>>::Context,
    <T as Topic>::Item,
    Option<Continuation<BufferOf<S>>>,
    EncodeItem<S, T>,
) -> F;

/// A typed subscription of grain `subscriber` of `J`, receiving items as
/// `R` built with `context`, delivered by tasks of type `F`.
struct Typed<S: Silo, T: Topic, J: GrainInterface, R: Delivery<T>, F> {
    subscriber: J::Key,
    context: R::Context,
    continuation: Option<Continuation<BufferOf<S>>>,
    task: Deliver<S, T, J, R, F>,
}

impl<S, T, J, R, F> Attachment<T, S> for Typed<S, T, J, R, F>
where
    S: Route<SpawnApi<F>>,
    T: Topic,
    J: GrainInterface<Key: Send + Sync>,
    R: Delivery<T, Context: Send + Sync>,
    F: Future<Output = ()> + 'static,
{
    fn interface(&self) -> Fingerprint {
        Fingerprint::interface::<J>()
    }

    fn key(&self) -> &dyn Any {
        &self.subscriber
    }

    fn is(&self, interface: Fingerprint, key: &dyn Any) -> bool {
        interface == Fingerprint::interface::<J>()
            && key
                .downcast_ref::<J::Key>()
                .is_some_and(|key| *key == self.subscriber)
    }

    fn continuation(&self) -> Option<&Continuation<BufferOf<S>>> {
        self.continuation.as_ref()
    }

    fn deliver(&self, silo: &'static S, item: T::Item, encode: EncodeItem<S, T>) {
        let task = (self.task)(
            silo,
            self.subscriber.clone(),
            self.context.clone(),
            item,
            self.continuation.clone(),
            encode,
        );
        let _spawner_full =
            Route::<SpawnApi<F>>::host(silo).try_deliver(silo, (), task, |key, task| Envelope {
                key,
                request: Run(task),
                sink: Sink::ignore(),
                deadline: None,
            });
    }
}

/// The envelope carrying `item`, as `R` built with `context`, to grain
/// `key`.
fn delivery_of<S: Silo, T: Topic, J: Accepts<R>, R: Delivery<T>>(
    key: J::Key,
    (context, item): (R::Context, T::Item),
) -> Envelope<J, S> {
    Envelope {
        key,
        request: R::from((context, item)).into(),
        sink: Sink::ignore(),
        deadline: None,
    }
}

/// Send `item`, encoded with `encode`, to `subscriber` on another silo, in
/// a delivery frame routed through this silo's ingress.
fn deliver_elsewhere<S: Silo, T: Topic>(
    silo: &'static S,
    subscriber: &Continuation<BufferOf<S>>,
    item: &T::Item,
    encode: EncodeItem<S, T>,
) {
    let Some(network) = silo.network() else {
        return;
    };
    let Some(item) = encode(&network.codec, item, network.frame_limit) else {
        return;
    };
    let _ingress_full = crate::cluster::route(silo, delivery_frame::<S>(subscriber, &item));
}

/// A task delivering `item` to `to` on this silo, on the current thread, or
/// encoded to the silo it lives on when that is another.
fn deliver_local<S, T, J, R>(
    silo: &'static S,
    to: J::Key,
    context: R::Context,
    item: T::Item,
    continuation: Option<Continuation<BufferOf<S>>>,
    encode: EncodeItem<S, T>,
) -> LocalTask
where
    S: Route<J>,
    T: Topic,
    J: Accepts<R> + GrainInterface<Key: Hash>,
    R: Delivery<T>,
{
    let sent =
        local::forward_to::<J, S, _>(silo, to, (context, item), None, delivery_of::<S, T, J, R>);
    Box::pin(async move {
        if let Err(local::Refusal::Remote(_, _, (_, item))) = sent.await
            && let Some(subscriber) = continuation
        {
            deliver_elsewhere::<S, T>(silo, &subscriber, &item, encode);
        }
    })
}

/// [`deliver_local`], on any thread.
fn deliver_shared<S, T, J, R>(
    silo: &'static S,
    to: J::Key,
    context: R::Context,
    item: T::Item,
    continuation: Option<Continuation<BufferOf<S>>>,
    encode: EncodeItem<S, T>,
) -> SendTask
where
    S: Route<J> + Sync,
    T: Topic<Item: Send>,
    J: Accepts<R> + GrainInterface<Key: Hash + Send>,
    R: Delivery<T, Context: Send + Sync>,
    crate::host::ChannelsOf<S>: crate::binding::SendChannels,
    Envelope<J, S>: Send,
    Envelope<crate::ActivatorApi<J, S>, S>: Send,
    crate::host::Mailbox<J, S>: Send,
    crate::host::Mailbox<crate::ActivatorApi<J, S>, S>: Send,
    crate::host::Resolution<J, S>: Send,
    crate::host::Resolver<J, S>: Send,
    <S::Binding as crate::binding::Binding>::Sleep: Send,
    crate::host::ReplySender<S>: Send,
{
    let sent =
        shared::forward_to::<J, S, _>(silo, to, (context, item), None, delivery_of::<S, T, J, R>);
    Box::pin(async move {
        if let Err(shared::Refusal::Remote(_, _, (_, item))) = sent.await
            && let Some(subscriber) = continuation
        {
            deliver_elsewhere::<S, T>(silo, &subscriber, &item, encode);
        }
    })
}

/// The typed subscriptions made on silo `S` to the streams of topic `T`:
/// one pinned grain per silo, serving every stream.
pub struct LocalStreamApi<T, S>(PhantomData<fn() -> (T, S)>);

impl<T, S> fmt::Debug for LocalStreamApi<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalStreamApi")
    }
}

impl<T: Topic, S: Silo> GrainInterface for LocalStreamApi<T, S> {
    const NAME: &'static str = "teatro.stream.local";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<TopicApi<T>>()];
    type Key = T::Key;
    type Request = LocalStreamRequest<T, S>;
    type Placement = SiloOnly;
}

/// Mailbox of [`LocalStreamApi`].
pub enum LocalStreamRequest<T: Topic, S: Silo> {
    /// See [`Attach`].
    Attach(Attach<T, S>),
    /// See [`Detach`].
    Detach(Detach),
    /// See [`Fanout`].
    Fanout(Fanout<T, S>),
}

impl<T: Topic, S: Silo> fmt::Debug for LocalStreamRequest<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Attach(msg) => f.debug_tuple("Attach").field(msg).finish(),
            Self::Detach(msg) => f.debug_tuple("Detach").field(msg).finish(),
            Self::Fanout(msg) => f.debug_tuple("Fanout").field(msg).finish(),
        }
    }
}

/// Add or replace a typed subscription to the stream.
pub struct Attach<T: Topic, S: Silo>(Box<dyn Attachment<T, S>>);

impl<T: Topic, S: Silo> fmt::Debug for Attach<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attach")
            .field("interface", &self.0.interface())
            .finish_non_exhaustive()
    }
}

impl<T: Topic, S: Silo> Message for Attach<T, S> {
    const NAME: &'static str = "teatro.stream.local.attach";
    type Reply = ();
}

impl<T: Topic, S: Silo> From<Attach<T, S>> for LocalStreamRequest<T, S> {
    fn from(msg: Attach<T, S>) -> Self {
        Self::Attach(msg)
    }
}

impl<T: Topic, S: Silo> Accepts<Attach<T, S>> for LocalStreamApi<T, S> {}

/// Remove the typed subscription of grain `key` of `interface`, if any.
pub struct Detach {
    interface: Fingerprint,
    key: Box<dyn Any + Send>,
}

impl fmt::Debug for Detach {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Detach")
            .field("interface", &self.interface)
            .finish_non_exhaustive()
    }
}

impl Message for Detach {
    const NAME: &'static str = "teatro.stream.local.detach";
    type Reply = ();
}

impl<T: Topic, S: Silo> From<Detach> for LocalStreamRequest<T, S> {
    fn from(msg: Detach) -> Self {
        Self::Detach(msg)
    }
}

impl<T: Topic, S: Silo> Accepts<Detach> for LocalStreamApi<T, S> {}

/// Deliver `item` to the stream's typed subscribers on this silo that
/// `subscribers` still lists, or that have no encoded form, and encoded to
/// every other subscriber `subscribers` lists.
pub struct Fanout<T: Topic, S: Silo> {
    item: T::Item,
    subscribers: Vec<Continuation<BufferOf<S>>>,
}

impl<T: Topic, S: Silo> fmt::Debug for Fanout<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fanout")
            .field("subscribers", &self.subscribers)
            .finish_non_exhaustive()
    }
}

impl<T: Topic, S: Silo> Message for Fanout<T, S> {
    const NAME: &'static str = "teatro.stream.local.fanout";
    type Reply = ();
}

impl<T: Topic, S: Silo> From<Fanout<T, S>> for LocalStreamRequest<T, S> {
    fn from(msg: Fanout<T, S>) -> Self {
        Self::Fanout(msg)
    }
}

impl<T: Topic, S: Silo> Accepts<Fanout<T, S>> for LocalStreamApi<T, S> {}

/// The typed subscriptions to one stream.
type Attached<T, S> = Vec<Box<dyn Attachment<T, S>>>;

/// The grain behind [`LocalStreamApi`]. Pin one on each silo, serving every
/// key.
pub struct Locals<T: Topic, S: Silo> {
    streams: Vec<(T::Key, Attached<T, S>)>,
}

impl<T: Topic, S: Silo> Default for Locals<T, S> {
    fn default() -> Self {
        Self {
            streams: Vec::new(),
        }
    }
}

impl<T: Topic, S: Silo> fmt::Debug for Locals<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Locals")
            .field("streams", &self.streams.len())
            .finish()
    }
}

impl<T: Topic, S: Silo> Grain for Locals<T, S> {
    type Interface = LocalStreamApi<T, S>;
    type Error = Infallible;
}

impl<T: Topic, S: Silo> Pinned for Locals<T, S> {}

impl<T: Topic, S: Silo> Locals<T, S> {
    fn attached(&self, stream: &T::Key) -> &[Box<dyn Attachment<T, S>>] {
        self.streams
            .iter()
            .find(|(key, _)| key == stream)
            .map_or(&[], |(_, attached)| attached.as_slice())
    }

    fn attach(&mut self, stream: &T::Key, attachment: Box<dyn Attachment<T, S>>) {
        self.detach(stream, attachment.interface(), attachment.key());
        if let Some((_, attached)) = self.streams.iter_mut().find(|(key, _)| key == stream) {
            attached.push(attachment);
        } else {
            self.streams.push((stream.clone(), alloc::vec![attachment]));
        }
    }

    fn detach(&mut self, stream: &T::Key, interface: Fingerprint, key: &dyn Any) {
        if let Some((_, attached)) = self.streams.iter_mut().find(|(at, _)| at == stream) {
            attached.retain(|attachment| !attachment.is(interface, key));
        }
        self.streams.retain(|(_, attached)| !attached.is_empty());
    }

    /// The subscribers among `subscribers` that no typed subscription here
    /// stands for, after delivering `item` to those that do and to those
    /// without an encoded form.
    fn fan_out(
        &self,
        silo: &'static S,
        stream: &T::Key,
        item: &T::Item,
        mut subscribers: Vec<Continuation<BufferOf<S>>>,
    ) -> Vec<Continuation<BufferOf<S>>>
    where
        T::Item: Clone,
        CodecOf<S>: Encode<T::Item>,
    {
        for attachment in self.attached(stream) {
            let deliver = match attachment.continuation() {
                None => true,
                Some(own) => subscribers
                    .iter()
                    .position(|listed| same(listed, own))
                    .map(|at| subscribers.swap_remove(at))
                    .is_some(),
            };
            if deliver {
                attachment.deliver(silo, item.clone(), encode_item::<S, T>);
            }
        }
        subscribers
    }
}

/// The silo's client of the cluster's topic backend for publishers: hands
/// every item published on a stream of `T` to that stream's [`Stream`].
/// Pin one on each silo, serving every key.
pub struct Publisher<T, S>(PhantomData<fn() -> (T, S)>);

impl<T, S> Default for Publisher<T, S> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, S> fmt::Debug for Publisher<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Publisher")
    }
}

impl<T: Topic, S: Silo> Grain for Publisher<T, S> {
    type Interface = TopicApi<T>;
    type Error = NoReply;
}

impl<T: Topic, S: Silo> Pinned for Publisher<T, S> {}

/// The silo's client of the cluster's topic backend for subscribers: hands
/// every subscription to a stream of `T` to that stream's [`Stream`]. Pin
/// one on each silo, serving every key.
pub struct Subscriber<T, S>(PhantomData<fn() -> (T, S)>);

impl<T, S> Default for Subscriber<T, S> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, S> fmt::Debug for Subscriber<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Subscriber")
    }
}

impl<T: Topic, S: Silo> Grain for Subscriber<T, S> {
    type Interface = SubscriptionApi<T, BufferOf<S>>;
    type Error = NoReply;
}

impl<T: Topic, S: Silo> Pinned for Subscriber<T, S> {}

/// The continuation delivering items of a stream to `subscriber`, as `R`
/// built with `context`; `None` when the silo has no network or cannot
/// encode them.
fn continuation<S, T, J, R>(
    silo: &'static S,
    subscriber: &GrainId<J>,
    context: &R::Context,
) -> Option<Continuation<BufferOf<S>>>
where
    S: Silo,
    T: Topic,
    J: GrainInterface,
    R: Delivery<T>,
    CodecOf<S>: Encode<J::Key> + Encode<R::Context>,
{
    let network = silo.network()?;
    Some(Continuation {
        interface: Fingerprint::interface::<J>(),
        version: J::VERSION,
        key: encode(&network.codec, subscriber.key(), network.frame_limit)?,
        message: Fingerprint::message::<R>(),
        context: encode(&network.codec, context, network.frame_limit)?,
    })
}

/// The request removing `subscriber`'s subscription.
fn unsubscription<S, J>(
    silo: &'static S,
    subscriber: &GrainId<J>,
) -> Option<Unsubscribe<BufferOf<S>>>
where
    S: Silo,
    J: GrainInterface,
    CodecOf<S>: Encode<J::Key>,
{
    let network = silo.network()?;
    Some(Unsubscribe {
        interface: Fingerprint::interface::<J>(),
        key: encode(&network.codec, subscriber.key(), network.frame_limit)?,
    })
}

macro_rules! flavor {
    (
        $dispatch:ident,
        $messenger:ident,
        $on_silo:ident,
        $subscriptions:ident,
        $receive:ident,
        $task:ty,
        $deliver:ident,
        [$($send:tt)*],
        [$($stream:tt)*],
        [$($subscriber:tt)*]
    ) => {
        impl<T, S, R> $dispatch<Cx<S, StreamApi<T, BufferOf<S>>>, R> for Stream<T, S>
        where
            T: Topic,
            S: Silo,
            R: Respond<Subscribe<BufferOf<S>>>
                + Respond<Unsubscribe<BufferOf<S>>>
                + Respond<Publish<T>>
                $($send)*,
            Cx<S, StreamApi<T, BufferOf<S>>>: $on_silo<LocalStreamApi<T, S>, Fanout<T, S>>,
            $($stream)*
        {
            fn access(request: &StreamRequest<T, BufferOf<S>>) -> Access {
                match request {
                    StreamRequest::Publish(_) => Access::Read,
                    StreamRequest::Subscribe(_) | StreamRequest::Unsubscribe(_) => Access::Write,
                }
            }

            async fn dispatch(
                &mut self,
                request: StreamRequest<T, BufferOf<S>>,
                cx: &mut Cx<S, StreamApi<T, BufferOf<S>>>,
                responder: &mut R,
            ) -> Result<(), Infallible> {
                match request {
                    StreamRequest::Subscribe(Subscribe { subscriber }) => {
                        self.subscribe(subscriber);
                        Respond::<Subscribe<BufferOf<S>>>::respond(responder, ());
                    }
                    StreamRequest::Unsubscribe(Unsubscribe { interface, key }) => {
                        self.unsubscribe(interface, key.as_ref());
                        Respond::<Unsubscribe<BufferOf<S>>>::respond(responder, ());
                    }
                    publish @ StreamRequest::Publish(_) => {
                        return $dispatch::query(&*self, publish, cx, responder)
                            .await
                            .unwrap_or(Ok(()));
                    }
                }
                Ok(())
            }

            async fn query(
                &self,
                request: StreamRequest<T, BufferOf<S>>,
                cx: &mut Cx<S, StreamApi<T, BufferOf<S>>>,
                responder: &mut R,
            ) -> Result<Result<(), Infallible>, StreamRequest<T, BufferOf<S>>> {
                let StreamRequest::Publish(Publish(item)) = request else {
                    return Err(request);
                };
                Respond::<Publish<T>>::respond(responder, ());
                let stream = cx.id().key().clone();
                let fanout = Fanout {
                    item,
                    subscribers: self.subscribers.clone(),
                };
                let _locals_gone = $on_silo::<LocalStreamApi<T, S>, Fanout<T, S>>::call_local(
                    cx, &stream, fanout,
                )
                .await;
                Ok(Ok(()))
            }
        }

        impl<T, S, R> $dispatch<Cx<S, LocalStreamApi<T, S>>, R> for Locals<T, S>
        where
            T: Topic<Item: Clone>,
            S: Silo,
            R: Respond<Attach<T, S>> + Respond<Detach> + Respond<Fanout<T, S>> $($send)*,
            CodecOf<S>: Encode<T::Item>,
            $($stream)*
        {
            fn access(request: &LocalStreamRequest<T, S>) -> Access {
                match request {
                    LocalStreamRequest::Fanout(_) => Access::Read,
                    LocalStreamRequest::Attach(_) | LocalStreamRequest::Detach(_) => Access::Write,
                }
            }

            async fn dispatch(
                &mut self,
                request: LocalStreamRequest<T, S>,
                cx: &mut Cx<S, LocalStreamApi<T, S>>,
                responder: &mut R,
            ) -> Result<(), Infallible> {
                let stream = cx.id().key().clone();
                match request {
                    LocalStreamRequest::Attach(Attach(attachment)) => {
                        self.attach(&stream, attachment);
                        Respond::<Attach<T, S>>::respond(responder, ());
                    }
                    LocalStreamRequest::Detach(Detach { interface, key }) => {
                        self.detach(&stream, interface, &*key);
                        Respond::<Detach>::respond(responder, ());
                    }
                    fanout @ LocalStreamRequest::Fanout(_) => {
                        return $dispatch::query(&*self, fanout, cx, responder)
                            .await
                            .unwrap_or(Ok(()));
                    }
                }
                Ok(())
            }

            async fn query(
                &self,
                request: LocalStreamRequest<T, S>,
                cx: &mut Cx<S, LocalStreamApi<T, S>>,
                responder: &mut R,
            ) -> Result<Result<(), Infallible>, LocalStreamRequest<T, S>> {
                let LocalStreamRequest::Fanout(Fanout { item, subscribers }) = request else {
                    return Err(request);
                };
                Respond::<Fanout<T, S>>::respond(responder, ());
                let silo = cx.silo();
                let stream = cx.id().key().clone();
                let others = self.fan_out(silo, &stream, &item, subscribers);
                if others.is_empty() {
                    return Ok(Ok(()));
                }
                let Some((me, item)) = silo.network().and_then(|network| {
                    let item = encode_item::<S, T>(&network.codec, &item, network.frame_limit)?;
                    Some((network.me.clone(), item))
                }) else {
                    return Ok(Ok(()));
                };
                let client = Client::new(silo);
                for subscriber in &others {
                    let frame = delivery_frame::<S>(subscriber, &item);
                    let _ingress_gone = client.$receive(me.clone(), frame).await;
                }
                Ok(Ok(()))
            }
        }

        impl<T, S, R> $dispatch<Cx<S, TopicApi<T>>, R> for Publisher<T, S>
        where
            T: Topic,
            S: Silo,
            R: Respond<Publish<T>> $($send)*,
            Cx<S, TopicApi<T>>: $messenger<StreamApi<T, BufferOf<S>>, Publish<T>>,
            $($stream)*
        {
            fn access(_: &Publish<T>) -> Access {
                Access::Read
            }

            async fn dispatch(
                &mut self,
                request: Publish<T>,
                cx: &mut Cx<S, TopicApi<T>>,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                $dispatch::query(&*self, request, cx, responder)
                    .await
                    .unwrap_or(Ok(()))
            }

            async fn query(
                &self,
                request: Publish<T>,
                cx: &mut Cx<S, TopicApi<T>>,
                responder: &mut R,
            ) -> Result<Result<(), NoReply>, Publish<T>> {
                let stream = GrainId::<StreamApi<T, BufferOf<S>>>::new(cx.id().key().clone());
                if $messenger::send(cx, &stream, request).await.is_err() {
                    return Ok(Err(NoReply));
                }
                Respond::<Publish<T>>::respond(responder, ());
                Ok(Ok(()))
            }
        }

        impl<T, S, R> $dispatch<Cx<S, SubscriptionApi<T, BufferOf<S>>>, R> for Subscriber<T, S>
        where
            T: Topic,
            S: Silo,
            R: Respond<Subscribe<BufferOf<S>>> + Respond<Unsubscribe<BufferOf<S>>> $($send)*,
            Cx<S, SubscriptionApi<T, BufferOf<S>>>: $messenger<StreamApi<T, BufferOf<S>>, Subscribe<BufferOf<S>>>
                + $messenger<StreamApi<T, BufferOf<S>>, Unsubscribe<BufferOf<S>>>,
            $($stream)*
        {
            fn access(_: &SubscriptionRequest<BufferOf<S>>) -> Access {
                Access::Read
            }

            async fn dispatch(
                &mut self,
                request: SubscriptionRequest<BufferOf<S>>,
                cx: &mut Cx<S, SubscriptionApi<T, BufferOf<S>>>,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                $dispatch::query(&*self, request, cx, responder)
                    .await
                    .unwrap_or(Ok(()))
            }

            async fn query(
                &self,
                request: SubscriptionRequest<BufferOf<S>>,
                cx: &mut Cx<S, SubscriptionApi<T, BufferOf<S>>>,
                responder: &mut R,
            ) -> Result<Result<(), NoReply>, SubscriptionRequest<BufferOf<S>>> {
                let stream = GrainId::<StreamApi<T, BufferOf<S>>>::new(cx.id().key().clone());
                let sent = match request {
                    SubscriptionRequest::Subscribe(msg) => {
                        let sent = $messenger::send(cx, &stream, msg).await.is_ok();
                        Respond::<Subscribe<BufferOf<S>>>::respond(responder, ());
                        sent
                    }
                    SubscriptionRequest::Unsubscribe(msg) => {
                        let sent = $messenger::send(cx, &stream, msg).await.is_ok();
                        Respond::<Unsubscribe<BufferOf<S>>>::respond(responder, ());
                        sent
                    }
                };
                Ok(if sent { Ok(()) } else { Err(NoReply) })
            }
        }

        impl<S, I, T, J, R> $subscriptions<T, J, R> for Cx<S, I>
        where
            S: Silo + Route<SpawnApi<$task>>,
            I: GrainInterface,
            T: Topic,
            J: Accepts<R> + GrainInterface<Placement: Remote, Key: Hash + Send + Sync>,
            R: Delivery<T, Context: Send + Sync>,
            CodecOf<S>: Encode<J::Key> + Encode<R::Context>,
            Self: $on_silo<SubscriptionApi<T, BufferOf<S>>, Subscribe<BufferOf<S>>>
                + $on_silo<SubscriptionApi<T, BufferOf<S>>, Unsubscribe<BufferOf<S>>>
                + $on_silo<LocalStreamApi<T, S>, Attach<T, S>>
                + $on_silo<LocalStreamApi<T, S>, Detach>,
            $($subscriber)*
        {
            fn subscribe(
                &mut self,
                stream: &T::Key,
                subscriber: &GrainId<J>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> $($send)* {
                let continuation = continuation::<S, T, J, R>(self.silo(), subscriber, &context);
                let attachment: Box<dyn Attachment<T, S>> = Box::new(Typed::<S, T, J, R, $task> {
                    subscriber: subscriber.key().clone(),
                    context: context.clone(),
                    continuation: continuation.clone(),
                    task: $deliver::<S, T, J, R>,
                });
                let stream = stream.clone();
                async move {
                    let attached = $on_silo::<LocalStreamApi<T, S>, Attach<T, S>>::call_local(
                        self,
                        &stream,
                        Attach(attachment),
                    )
                    .await;
                    let subscribed = match continuation {
                        Some(subscriber) => {
                            $on_silo::<SubscriptionApi<T, BufferOf<S>>, Subscribe<BufferOf<S>>>::call_local(
                                self,
                                &stream,
                                Subscribe { subscriber },
                            )
                            .await
                        }
                        None => Ok(()),
                    };
                    match (attached, subscribed) {
                        (Ok(()), Ok(())) => Ok(()),
                        (Err(NoReply), _) | (_, Err(NoReply)) => Err(Undelivered::new(context)),
                    }
                }
            }

            fn unsubscribe(
                &mut self,
                stream: &T::Key,
                subscriber: &GrainId<J>,
            ) -> impl Future<Output = Result<(), Undelivered<()>>> $($send)* {
                let unsubscribe = unsubscription(self.silo(), subscriber);
                let detach = Detach {
                    interface: Fingerprint::interface::<J>(),
                    key: Box::new(subscriber.key().clone()),
                };
                let stream = stream.clone();
                async move {
                    let detached = $on_silo::<LocalStreamApi<T, S>, Detach>::call_local(
                        self, &stream, detach,
                    )
                    .await;
                    let unsubscribed = match unsubscribe {
                        Some(msg) => {
                            $on_silo::<SubscriptionApi<T, BufferOf<S>>, Unsubscribe<BufferOf<S>>>::call_local(
                                self, &stream, msg,
                            )
                            .await
                        }
                        None => Ok(()),
                    };
                    match (detached, unsubscribed) {
                        (Ok(()), Ok(())) => Ok(()),
                        (Err(NoReply), _) | (_, Err(NoReply)) => Err(Undelivered::new(())),
                    }
                }
            }
        }
    };
}

flavor!(
    LocalDispatch,
    LocalMessenger,
    LocalOnSilo,
    LocalSubscriptions,
    receive_local,
    LocalTask,
    deliver_local,
    [],
    [],
    [S: Route<J>,]
);

flavor!(
    Dispatch,
    Messenger,
    OnSilo,
    Subscriptions,
    receive,
    SendTask,
    deliver_shared,
    [+ Send],
    [
        S: Sync,
        T::Key: Send + Sync,
        T::Item: Send,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        S: Route<J> + Sync,
        T::Key: Send + Sync,
        T::Item: Send,
        Self: Send,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<J, S>: Send,
        Envelope<crate::ActivatorApi<J, S>, S>: Send,
        crate::host::Mailbox<J, S>: Send,
        crate::host::Mailbox<crate::ActivatorApi<J, S>, S>: Send,
        crate::host::Resolution<J, S>: Send,
        crate::host::Resolver<J, S>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
    ]
);
