//! The cluster's own topic backend: publishing and subscribing through the
//! silo's local clients, with the subscribers of each stream kept by one
//! virtual grain of the cluster.
//!
//! - [`Publisher`] serves [`TopicApi`] on every silo: it hands each item to
//!   the [`Stream`] of its key.
//! - [`Subscriber`] serves [`SubscriptionApi`] on every silo: it hands each
//!   subscription to the [`Stream`] of its key.
//! - [`Stream`] is the virtual grain behind [`StreamApi`]: it keeps the
//!   stream's subscribers as part of its state, so they survive the silos
//!   that made them, and delivers each item to every subscriber in a
//!   [`Kind::Delivery`](teatro::system::Kind::Delivery) frame, which the
//!   subscriber's silo rebuilds with
//!   [`DecodeRequest::decode_delivery`]. Items are encoded once per
//!   publication, even for subscribers on the stream's own silo, since the
//!   subscriptions it keeps are encoded.
//!
//! Grains subscribe through [`LocalSubscriptions`] or [`Subscriptions`] on
//! their context, which encode their address and context for the silo's
//! [`SubscriptionApi`] grain. Deliveries cross the silo's network, so a
//! silo without one delivers nothing.

use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;

use teatro::runtime::{
    Access, Decode, DecodeError, DecodeRequest, Dispatch, Encode, Fingerprint, LocalDispatch,
    Respond,
};
use teatro::system::{
    Continuation, Delivery, Frame, Header, Kind, LocalSubscriptions, Publish, Subscribe,
    SubscriptionApi, SubscriptionRequest, Subscriptions, Topic, TopicApi, Unsubscribe,
};
use teatro::{
    Accepts, Activation as _, Anywhere, Grain, GrainId, GrainInterface, InterfaceId, LocalMessenger,
    LocalOnSilo, Messenger, NoReply, OnSilo, Pinned, Remote, Undelivered, Virtual,
};

use crate::binding::Silo;
use crate::cluster::{BufferOf, CodecOf, PeerOf, encode};
use crate::context::{Client, Cx};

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

    /// The frames delivering `item`, encoded, to every subscriber.
    fn deliveries(&self, item: &BufferOf<S>) -> Vec<Frame<BufferOf<S>, PeerOf<S>>> {
        self.subscribers
            .iter()
            .map(|subscriber| Frame {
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
            })
            .collect()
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
fn unsubscription<S, J>(silo: &'static S, subscriber: &GrainId<J>) -> Option<Unsubscribe<BufferOf<S>>>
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
        [$($send:tt)*],
        [$($stream:tt)*]
    ) => {
        impl<T, S, R> $dispatch<Cx<S, StreamApi<T, BufferOf<S>>>, R> for Stream<T, S>
        where
            T: Topic,
            S: Silo,
            R: Respond<Subscribe<BufferOf<S>>>
                + Respond<Unsubscribe<BufferOf<S>>>
                + Respond<Publish<T>>
                $($send)*,
            CodecOf<S>: Encode<T::Item>,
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
                let silo = cx.silo();
                let Some((me, item)) = silo.network().and_then(|network| {
                    let item = encode(&network.codec, &item, network.frame_limit)?;
                    Some((network.me.clone(), item))
                }) else {
                    return Ok(Ok(()));
                };
                let client = Client::new(silo);
                for frame in self.deliveries(&item) {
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
            S: Silo,
            I: GrainInterface,
            T: Topic,
            J: Accepts<R> + GrainInterface<Placement: Remote>,
            R: Delivery<T>,
            CodecOf<S>: Encode<J::Key> + Encode<R::Context>,
            Self: $on_silo<SubscriptionApi<T, BufferOf<S>>, Subscribe<BufferOf<S>>>
                + $on_silo<SubscriptionApi<T, BufferOf<S>>, Unsubscribe<BufferOf<S>>>,
            R::Context: Send,
        {
            fn subscribe(
                &mut self,
                stream: &T::Key,
                subscriber: &GrainId<J>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> $($send)* {
                let subscribe = continuation::<S, T, J, R>(self.silo(), subscriber, &context)
                    .map(|subscriber| Subscribe { subscriber });
                let subscribed = subscribe.map(|msg| {
                    $on_silo::<SubscriptionApi<T, BufferOf<S>>, Subscribe<BufferOf<S>>>::call_local(
                        self, stream, msg,
                    )
                });
                async move {
                    let Some(subscribed) = subscribed else {
                        return Err(Undelivered::new(context));
                    };
                    match subscribed.await {
                        Ok(()) => Ok(()),
                        Err(NoReply) => Err(Undelivered::new(context)),
                    }
                }
            }

            fn unsubscribe(
                &mut self,
                stream: &T::Key,
                subscriber: &GrainId<J>,
            ) -> impl Future<Output = Result<(), Undelivered<()>>> $($send)* {
                let unsubscribed = unsubscription(self.silo(), subscriber).map(|msg| {
                    $on_silo::<SubscriptionApi<T, BufferOf<S>>, Unsubscribe<BufferOf<S>>>::call_local(
                        self, stream, msg,
                    )
                });
                async move {
                    let Some(unsubscribed) = unsubscribed else {
                        return Err(Undelivered::new(()));
                    };
                    unsubscribed.await.map_err(|NoReply| Undelivered::new(()))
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
    [],
    []
);

flavor!(
    Dispatch,
    Messenger,
    OnSilo,
    Subscriptions,
    receive,
    [+ Send],
    [
        S: Sync,
        T::Key: Send + Sync,
        T::Item: Send,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ]
);
