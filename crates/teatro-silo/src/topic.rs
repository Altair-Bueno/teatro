//! The cluster's own topic backend, made of ordinary grains.
//!
//! - [`Publisher`] serves [`TopicApi`] on every silo: it hands each item to the
//!   [`Stream`] of its key.
//! - [`Stream`] is the virtual grain behind [`StreamApi`]: it keeps which types
//!   of subscriber the stream has, and hands each item to the [`Fanout`] of its
//!   own silo.
//! - [`Fanout`] serves [`FanoutApi`] on every silo: it passes an item on to the
//!   [`Subscribers`] of each type. Types the silo knows get it as a typed
//!   message; the others get it in a
//!   [`Kind::Delivery`](teatro::system::Kind::Delivery) frame, which finds its
//!   way to a silo that knows them.
//! - [`Subscribers`] is the virtual grain behind [`SubscribersApi`]: it keeps
//!   the subscribers of one type and sends each of them every item.
//!
//! A [`Subscribers`] grain or a subscriber that does not take an item is
//! offered it again, as often as
//! [`delivery_attempts`](crate::SiloConfig::delivery_attempts) says. The
//! attempts live in the memory of the silo making them. Delivery frames are
//! sent once.
//!
//! Streams and subscribers are saved through the silo's stores like any other
//! virtual grain, with or without a network, so subscriptions last as long as
//! those stores keep them.
//!
//! Grains subscribe through [`LocalSubscriptions`] or [`Subscriptions`] on
//! their context, which message the [`Subscribers`] grain of their type.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;

use hashbrown::HashMap;
use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Caller;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::LocalCaller;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::Messenger;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::Receives;
use teatro::Remote;
use teatro::SiloOnly;
use teatro::Undelivered;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Delivery;
use teatro::system::Enlist;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::StreamRequest;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::SubscribersRequest;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::Unsubscribe;

use crate::binding::Binding as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::Sends;
use crate::cluster::encode;
use crate::context::Client;
use crate::context::Cx;
use crate::host::Envelope;
use crate::host::Mail;

/// The types of subscriber one stream of topic `T` has: the state of the
/// virtual grain behind [`StreamApi`].
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(bound = ""))]
pub struct Stream<T> {
    types: Vec<SubscriberType>,
    #[cfg_attr(feature = "serde", serde(skip))]
    topic: PhantomData<fn() -> T>,
}

impl<T> Stream<T> {
    fn enlist(&mut self, subscribers: SubscriberType) {
        let known = self
            .types
            .iter_mut()
            .find(|known| known.interface == subscribers.interface);
        match known {
            Some(known) => known.version = known.version.max(subscribers.version),
            None => self.types.push(subscribers),
        }
    }
}

impl<T> Default for Stream<T> {
    fn default() -> Self {
        Self {
            types: Vec::new(),
            topic: PhantomData,
        }
    }
}

impl<T> Clone for Stream<T> {
    fn clone(&self) -> Self {
        Self {
            types: self.types.clone(),
            topic: PhantomData,
        }
    }
}

impl<T> fmt::Debug for Stream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("types", &self.types)
            .finish_non_exhaustive()
    }
}

impl<T: Topic> Grain for Stream<T> {
    type Interface = StreamApi<T>;
    type Error = NoReply;
}

impl<T: Topic> Virtual for Stream<T> {}

/// The subscribers of interface `J` to one stream of topic `T` that receive
/// items as message `R`: the state of the virtual grain behind
/// [`SubscribersApi`].
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "J::Key: serde::Serialize, R::Context: serde::Serialize",
        deserialize = "J::Key: serde::Deserialize<'de>, R::Context: serde::Deserialize<'de>"
    ))
)]
pub struct Subscribers<T: Topic, J: GrainInterface, R: Delivery<T>> {
    subscribers: Vec<(J::Key, R::Context)>,
}

impl<T: Topic, J: GrainInterface, R: Delivery<T>> Subscribers<T, J, R> {
    fn subscribe(&mut self, subscriber: J::Key, context: R::Context) {
        let known = self
            .subscribers
            .iter_mut()
            .find(|(known, _)| *known == subscriber);
        match known {
            Some((_, known)) => *known = context,
            None => self.subscribers.push((subscriber, context)),
        }
    }

    fn unsubscribe(&mut self, subscriber: &J::Key) {
        self.subscribers.retain(|(known, _)| known != subscriber);
    }
}

impl<T: Topic, J: GrainInterface, R: Delivery<T>> Default for Subscribers<T, J, R> {
    fn default() -> Self {
        Self {
            subscribers: Vec::new(),
        }
    }
}

impl<T: Topic, J: GrainInterface, R: Delivery<T>> Clone for Subscribers<T, J, R> {
    fn clone(&self) -> Self {
        Self {
            subscribers: self.subscribers.clone(),
        }
    }
}

impl<T: Topic, J: GrainInterface, R: Delivery<T>> fmt::Debug for Subscribers<T, J, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.subscribers.iter().map(|(subscriber, _)| subscriber))
            .finish()
    }
}

impl<T: Topic, J: Receives<R>, R: Delivery<T>> Grain for Subscribers<T, J, R> {
    type Interface = SubscribersApi<T, J, R>;
    type Error = NoReply;
}

impl<T: Topic, J: Receives<R>, R: Delivery<T>> Virtual for Subscribers<T, J, R> {}

/// The way from this silo to the subscribers of the streams of topic `T`,
/// whatever their type: one pinned grain per silo, serving every stream.
pub struct FanoutApi<T>(PhantomData<fn() -> T>);

impl<T: Topic> GrainInterface for FanoutApi<T> {
    const NAME: &'static str = "teatro.stream.fanout";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<TopicApi<T>>()];
    type Key = T::Key;
    type Request = FanoutRequest<T>;
    type Placement = SiloOnly;
}

impl<T> fmt::Debug for FanoutApi<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FanoutApi")
    }
}

/// Mailbox of [`FanoutApi`].
pub enum FanoutRequest<T: Topic> {
    /// See [`Spread`].
    Spread(Spread<T>),
    /// See [`Reaches`].
    Reaches(Reaches),
}

impl<T: Topic> From<Spread<T>> for FanoutRequest<T> {
    fn from(msg: Spread<T>) -> Self {
        Self::Spread(msg)
    }
}

impl<T: Topic> Accepts<Spread<T>> for FanoutApi<T> {}

impl<T: Topic> From<Reaches> for FanoutRequest<T> {
    fn from(msg: Reaches) -> Self {
        Self::Reaches(msg)
    }
}

impl<T: Topic> Accepts<Reaches> for FanoutApi<T> {}

impl<T: Topic> fmt::Debug for FanoutRequest<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spread(msg) => f.debug_tuple("Spread").field(msg).finish(),
            Self::Reaches(msg) => f.debug_tuple("Reaches").field(msg).finish(),
        }
    }
}

/// Pass `item` on to the subscribers of every type in `types`.
#[derive(Message)]
#[message(name = "teatro.stream.fanout.spread", reply = ())]
pub struct Spread<T: Topic> {
    item: T::Item,
    types: Vec<SubscriberType>,
}

impl<T: Topic> fmt::Debug for Spread<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Spread")
            .field("types", &self.types)
            .finish_non_exhaustive()
    }
}

/// Whether items can get from this silo to subscribers of this type: the silo
/// knows the type, or has peers that may.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "teatro.stream.fanout.reaches", reply = bool)]
pub struct Reaches(SubscriberType);

/// Builds the task handing an item of a stream to the subscribers of one
/// type.
type Forward<T, S, F> = fn(&'static S, <T as Topic>::Key, <T as Topic>::Item) -> F;

/// The grain behind [`FanoutApi`], passing items on in tasks of type `F`.
/// Pin one on each silo, serving every key, that knows every type of
/// subscriber the silo hosts or reaches.
///
/// A silo without a network refuses subscribers of types its fanout does not
/// know, as their items would go nowhere.
pub struct Fanout<T: Topic, S: Silo, F> {
    types: HashMap<Fingerprint, Forward<T, S, F>>,
}

impl<T: Topic, S: Silo, F> Default for Fanout<T, S, F> {
    fn default() -> Self {
        Self {
            types: HashMap::new(),
        }
    }
}

impl<T: Topic, S: Silo, F> fmt::Debug for Fanout<T, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fanout")
            .field("types", &self.types.len())
            .finish()
    }
}

impl<T: Topic, S: Silo, F: 'static> Grain for Fanout<T, S, F> {
    type Interface = FanoutApi<T>;
    type Error = NoReply;
}

impl<T: Topic, S: Silo, F: 'static> Pinned for Fanout<T, S, F> {}

/// The frame carrying `item` of stream `key` to the subscribers of a type
/// this silo does not know; `None` when the silo has no network or cannot
/// encode it.
#[cfg_attr(feature = "tracing", tracing::instrument(
    target = "teatro::message",
    level = "debug",
    name = "tell",
    skip_all,
    fields(
        to = %format_args!("{:#018x}", subscribers.interface.get()),
        key = ?key,
        request = <Publish<T> as Message>::NAME,
    ),
))]
fn delivery_frame<S, T>(
    silo: &'static S,
    subscribers: SubscriberType,
    key: &T::Key,
    item: &Publish<T>,
) -> Option<Frame<BufferOf<S>, PeerOf<S>>>
where
    S: Silo,
    T: Topic,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    let network = silo.network()?;
    Some(Frame {
        header: Header {
            interface: subscribers.interface,
            version: subscribers.version,
            message: Fingerprint::message::<Publish<T>>(),
            kind: Kind::Delivery,
            ttl: None,
            hops: 0,
            trace: crate::cluster::sender(silo),
        },
        key: encode(&network.codec, key, network.frame_limit)?,
        payload: encode(&network.codec, item, network.frame_limit)?,
        continuation: None,
        peer: None,
    })
}

/// Run `task` through the silo's spawner grain, so whoever it messages never
/// holds up the turn that started it.
fn run<S: Route<SpawnApi<F>>, F: Future<Output = ()> + 'static>(silo: &'static S, task: F) {
    let _spawner_full =
        Route::<SpawnApi<F>>::host(silo).try_deliver(silo, (), task, |key, task| {
            Envelope::internal(key, Run(task).into())
        });
}

/// Offer an item with `offer` until it is taken or the silo's delivery
/// attempts run out.
async fn insist<S: Silo, F: Future<Output = bool>>(silo: &'static S, offer: impl Fn() -> F) {
    let limit = silo.config().delivery_attempts.limit();
    let mut attempts: usize = 1;
    while !offer().await {
        if limit.is_some_and(|limit| attempts >= limit) {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                target: crate::trace::TOPIC,
                attempts,
                "topic item given up on"
            );
            return;
        }
        attempts = attempts.saturating_add(1);
        silo.binding()
            .sleep(silo.config().delivery_retry_every)
            .await;
    }
}

/// The silo's client of the cluster's topic backend for publishers: hands
/// every item published on a stream of `T` to that stream's [`Stream`].
/// Pin one on each silo, serving every key.
pub struct Publisher<T>(PhantomData<fn() -> T>);

impl<T> Default for Publisher<T> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T> fmt::Debug for Publisher<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Publisher")
    }
}

impl<T: Topic> Grain for Publisher<T> {
    type Interface = TopicApi<T>;
    type Error = NoReply;
}

impl<T: Topic> Pinned for Publisher<T> {}

macro_rules! flavor {
    (
        $dispatch:ident,
        $messenger:ident,
        $caller:ident,
        $on_silo:ident,
        $subscriptions:ident,
        $receive:ident,
        $request:ident,
        $task:ty,
        [$($send:tt)*],
        [$($common:tt)*],
        [$($frames:tt)*],
        [$($forward:tt)*],
        [$($deliver:tt)*],
        [$($subscriber:tt)*]
    ) => {
        impl<T: Topic, S: Silo> Fanout<T, S, $task> {
            /// Also know the subscribers of interface `J` that receive items
            /// as message `R`.
            #[must_use]
            pub fn knowing<J, R>(mut self) -> Self
            where
                S: Route<SubscribersApi<T, J, R>>,
                T::Key: Hash,
                T::Item: Clone,
                J: Receives<R>,
                R: Delivery<T>,
                Anywhere: Awaits<S, SubscribersApi<T, J, R>, Publish<T>>,
                CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
                $($common)*
                $($forward)*
            {
                self.types.insert(
                    SubscriberType::of::<T, J, R>().interface,
                    |silo, stream, item| {
                        #[cfg(feature = "tracing")]
                        let span = crate::trace::detached::<SubscribersApi<T, J, R>, S>(
                            silo,
                            &stream,
                            <Publish<T> as Message>::NAME,
                        );
                        let spreading = async move {
                            let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream);
                            insist(silo, || {
                                let asked =
                                    Client::new(silo).$request(&subscribers, Publish(item.clone()));
                                async move {
                                    match asked.await {
                                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                                        Err(_undelivered) => false,
                                    }
                                }
                            })
                            .await;
                        };
                        #[cfg(feature = "tracing")]
                        let spreading = tracing::Instrument::instrument(spreading, span);
                        Box::pin(spreading)
                    },
                );
                self
            }
        }

        impl<T, S, R> $dispatch<Cx<S, TopicApi<T>>, R> for Publisher<T>
        where
            T: Topic,
            S: Silo,
            R: Respond<Publish<T>> $($send)*,
            Cx<S, TopicApi<T>>: $messenger<StreamApi<T>, Publish<T>>,
            $($common)*
        {
            type Mailbox = Publish<T>;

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
                let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
                if $messenger::send(cx, &stream, request).await.is_err() {
                    return Ok(Err(NoReply));
                }
                Respond::<Publish<T>>::respond(responder, ());
                Ok(Ok(()))
            }
        }

        impl<T, S, R> $dispatch<Cx<S, StreamApi<T>>, R> for Stream<T>
        where
            T: Topic,
            S: Silo,
            R: Respond<Publish<T>> + Respond<Enlist> $($send)*,
            Cx<S, StreamApi<T>>: $on_silo<FanoutApi<T>, Spread<T>> + $on_silo<FanoutApi<T>, Reaches>,
            $($common)*
        {
            type Mailbox = StreamRequest<T>;

            fn access(request: &StreamRequest<T>) -> Access {
                match request {
                    StreamRequest::Publish(_) => Access::Read,
                    StreamRequest::Enlist(_) => Access::Write,
                }
            }

            async fn dispatch(
                &mut self,
                request: StreamRequest<T>,
                cx: &mut Cx<S, StreamApi<T>>,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                match request {
                    StreamRequest::Enlist(Enlist(subscribers)) => {
                        let stream = cx.id().key().clone();
                        let reached = $on_silo::<FanoutApi<T>, Reaches>::call_local(
                            cx,
                            &stream,
                            Reaches(subscribers),
                        )
                        .await?;
                        if !reached {
                            return Err(NoReply);
                        }
                        self.enlist(subscribers);
                        Respond::<Enlist>::respond(responder, ());
                        Ok(())
                    }
                    publish @ StreamRequest::Publish(_) => {
                        $dispatch::query(&*self, publish, cx, responder)
                            .await
                            .unwrap_or(Ok(()))
                    }
                }
            }

            async fn query(
                &self,
                request: StreamRequest<T>,
                cx: &mut Cx<S, StreamApi<T>>,
                responder: &mut R,
            ) -> Result<Result<(), NoReply>, StreamRequest<T>> {
                let StreamRequest::Publish(Publish(item)) = request else {
                    return Err(request);
                };
                Respond::<Publish<T>>::respond(responder, ());
                if self.types.is_empty() {
                    return Ok(Ok(()));
                }
                let stream = cx.id().key().clone();
                let spread = Spread {
                    item,
                    types: self.types.clone(),
                };
                let _fanout_gone =
                    $on_silo::<FanoutApi<T>, Spread<T>>::call_local(cx, &stream, spread).await;
                Ok(Ok(()))
            }
        }

        impl<T, S, R> $dispatch<Cx<S, FanoutApi<T>>, R> for Fanout<T, S, $task>
        where
            T: Topic<Item: Clone>,
            S: Route<SpawnApi<$task>>,
            R: Respond<Spread<T>> + Respond<Reaches> $($send)*,
            CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
            $($common)*
            $($frames)*
        {
            type Mailbox = FanoutRequest<T>;

            fn access(_: &FanoutRequest<T>) -> Access {
                Access::Read
            }

            async fn dispatch(
                &mut self,
                request: FanoutRequest<T>,
                cx: &mut Cx<S, FanoutApi<T>>,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                $dispatch::query(&*self, request, cx, responder)
                    .await
                    .unwrap_or(Ok(()))
            }

            async fn query(
                &self,
                request: FanoutRequest<T>,
                cx: &mut Cx<S, FanoutApi<T>>,
                responder: &mut R,
            ) -> Result<Result<(), NoReply>, FanoutRequest<T>> {
                let silo = cx.silo();
                let Spread { item, types } = match request {
                    FanoutRequest::Spread(spread) => spread,
                    FanoutRequest::Reaches(Reaches(subscribers)) => {
                        let reached = silo.network().is_some()
                            || self.types.contains_key(&subscribers.interface);
                        Respond::<Reaches>::respond(responder, reached);
                        return Ok(Ok(()));
                    }
                };
                Respond::<Spread<T>>::respond(responder, ());
                let stream = cx.id().key().clone();
                let mut unknown = Vec::new();
                for subscribers in types {
                    match self.types.get(&subscribers.interface) {
                        Some(forward) => run(silo, forward(silo, stream.clone(), item.clone())),
                        None => unknown.push(subscribers),
                    }
                }
                let Some(me) = silo.network().map(|network| network.me.clone()) else {
                    return Ok(Ok(()));
                };
                let item = Publish(item);
                let frames: Vec<_> = unknown
                    .into_iter()
                    .filter_map(|subscribers| delivery_frame(silo, subscribers, &stream, &item))
                    .collect();
                let client = Client::new(silo);
                for frame in frames {
                    let _ingress_gone = client.$receive(me.clone(), frame).await;
                }
                Ok(Ok(()))
            }
        }

        impl<T, S, J, M, R> $dispatch<Cx<S, SubscribersApi<T, J, M>>, R> for Subscribers<T, J, M>
        where
            T: Topic<Item: Clone>,
            S: Route<J> + Route<SpawnApi<$task>>,
            J: Receives<M> + GrainInterface<Key: Hash, Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>>,
            M: Delivery<T> + Message<Reply: Send>,
            R: Respond<Subscribe<J::Key, M::Context>>
                + Respond<Unsubscribe<J::Key>>
                + Respond<Publish<T>>
                $($send)*,
            Cx<S, SubscribersApi<T, J, M>>: $caller<StreamApi<T>, Enlist>,
            $($common)*
            $($deliver)*
        {
            type Mailbox = SubscribersRequest<T, J::Key, M::Context>;

            fn access(request: &SubscribersRequest<T, J::Key, M::Context>) -> Access {
                match request {
                    SubscribersRequest::Publish(_) => Access::Read,
                    SubscribersRequest::Subscribe(_) | SubscribersRequest::Unsubscribe(_) => {
                        Access::Write
                    }
                }
            }

            async fn dispatch(
                &mut self,
                request: SubscribersRequest<T, J::Key, M::Context>,
                cx: &mut Cx<S, SubscribersApi<T, J, M>>,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                match request {
                    SubscribersRequest::Subscribe(Subscribe { subscriber, context }) => {
                        let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
                        let enlist = Enlist(SubscriberType::of::<T, J, M>());
                        $caller::call(cx, &stream, enlist)
                            .await
                            .map_err(|_| NoReply)?
                            .await?;
                        self.subscribe(subscriber, context);
                        Respond::<Subscribe<J::Key, M::Context>>::respond(responder, ());
                        Ok(())
                    }
                    SubscribersRequest::Unsubscribe(Unsubscribe { subscriber }) => {
                        self.unsubscribe(&subscriber);
                        Respond::<Unsubscribe<J::Key>>::respond(responder, ());
                        Ok(())
                    }
                    publish @ SubscribersRequest::Publish(_) => {
                        $dispatch::query(&*self, publish, cx, responder)
                            .await
                            .unwrap_or(Ok(()))
                    }
                }
            }

            fn query(
                &self,
                request: SubscribersRequest<T, J::Key, M::Context>,
                cx: &mut Cx<S, SubscribersApi<T, J, M>>,
                responder: &mut R,
            ) -> impl Future<
                Output = Result<Result<(), NoReply>, SubscribersRequest<T, J::Key, M::Context>>,
            > $($send)* {
                let SubscribersRequest::Publish(Publish(item)) = request else {
                    return ready(Err(request));
                };
                let silo = cx.silo();
                for (subscriber, context) in &self.subscribers {
                    let subscriber = GrainId::<J>::new(subscriber.clone());
                    let (context, item) = (context.clone(), item.clone());
                    #[cfg(feature = "tracing")]
                    let span = crate::trace::detached::<J, S>(silo, subscriber.key(), M::NAME);
                    let delivering = async move {
                        insist(silo, || {
                            let delivery = M::from((context.clone(), item.clone()));
                            let asked = Client::new(silo).$request(&subscriber, delivery);
                            async move {
                                match asked.await {
                                    Ok(awaiting) => awaiting.reply().await.is_ok(),
                                    Err(_undelivered) => false,
                                }
                            }
                        })
                        .await;
                    };
                    #[cfg(feature = "tracing")]
                    let delivering = tracing::Instrument::instrument(delivering, span);
                    let task: $task = Box::pin(delivering);
                    run(silo, task);
                }
                Respond::<Publish<T>>::respond(responder, ());
                ready(Ok(Ok(())))
            }
        }

        impl<S, I, T, J, R> $subscriptions<T, J, R> for Cx<S, I>
        where
            S: Silo,
            I: GrainInterface,
            T: Topic,
            J: Receives<R> + GrainInterface<Placement: Remote>,
            R: Delivery<T>,
            Self: $caller<SubscribersApi<T, J, R>, Subscribe<J::Key, R::Context>>
                + $caller<SubscribersApi<T, J, R>, Unsubscribe<J::Key>>,
            $($subscriber)*
        {
            fn subscribe(
                &mut self,
                stream: &T::Key,
                subscriber: &GrainId<J>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> $($send)* {
                let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream.clone());
                let subscribe = Subscribe {
                    subscriber: subscriber.key().clone(),
                    context: context.clone(),
                };
                async move {
                    let subscribed = match $caller::call(self, &subscribers, subscribe).await {
                        Ok(pending) => pending.await,
                        Err(_) => Err(NoReply),
                    };
                    subscribed.map_err(|NoReply| Undelivered::new(context))
                }
            }

            fn unsubscribe(
                &mut self,
                stream: &T::Key,
                subscriber: &GrainId<J>,
            ) -> impl Future<Output = Result<(), Undelivered<()>>> $($send)* {
                let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream.clone());
                let unsubscribe = Unsubscribe {
                    subscriber: subscriber.key().clone(),
                };
                async move {
                    let unsubscribed = match $caller::call(self, &subscribers, unsubscribe).await {
                        Ok(pending) => pending.await,
                        Err(_) => Err(NoReply),
                    };
                    unsubscribed.map_err(|NoReply| Undelivered::new(()))
                }
            }
        }
    };
}

flavor!(
    LocalDispatch,
    LocalMessenger,
    LocalCaller,
    LocalOnSilo,
    LocalSubscriptions,
    receive_local,
    request_local,
    LocalTask,
    [],
    [],
    [],
    [],
    [],
    []
);

flavor!(
    Dispatch,
    Messenger,
    Caller,
    OnSilo,
    Subscriptions,
    receive,
    request,
    SendTask,
    [+ Send],
    [
        S: Sync,
        T::Key: Send + Sync,
        T::Item: Send,
    ],
    [
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        T::Item: Sync,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>: Send,
        Envelope<crate::ActivatorApi<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>, S>: Send,
        crate::host::Mailbox<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>, S>: Send,
        crate::host::Resolution<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>: Send,
        crate::host::Resolver<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
        Envelope<crate::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        T::Item: Sync,
        J::Key: Send + Sync,
        M: Send,
        M::Context: Send + Sync,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<crate::ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        crate::host::Mailbox<J, S, Mail<J, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        crate::host::Resolution<J, S, Mail<J, S>>: Send,
        crate::host::Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
        Envelope<crate::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        S: Sync,
        T::Key: Send + Sync,
        J::Key: Send,
        R::Context: Send,
        Self: Send,
    ]
);
