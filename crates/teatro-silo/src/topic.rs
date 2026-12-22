//! The cluster's own topic backend, made of ordinary grains.
//!
//! - [`Publisher`] serves [`TopicApi`] on every silo: it hands each item to the
//!   [`Stream`] of its key.
//! - [`Stream`] is the virtual grain behind [`StreamApi`]: it keeps which types
//!   of subscriber the stream has, and hands each item to the [`Fanout`] of its
//!   own silo.
//! - [`Fanout`] serves [`FanoutApi`] on every silo: it passes an item on to the
//!   [`Subscribers`] of each type. Types the silo knows get it as a typed
//!   request; the others get it encoded, in a request to the silo the directory
//!   names for their [`Subscribers`] grain.
//! - [`Subscribers`] is the virtual grain behind [`SubscribersApi`]: it keeps
//!   the subscribers of one type and sends each of them every item.
//!
//! A [`Subscribers`] grain or a subscriber that does not take an item is
//! offered it again, as often as
//! [`delivery_attempts`](crate::SiloConfig::delivery_attempts) says, whether
//! it lives on this silo or another, and whether this silo knows its type or
//! not: an attempt succeeds once its reply arrives. The attempts live in the
//! memory of the silo making them. An item given up on is reported to the
//! [undelivered](crate::Boot::on_undelivered) hooks of that silo, once for
//! each grain that missed it.
//!
//! A [`Subscribers`] grain takes an item by handing it, for all its
//! subscribers, to one task, which shares it out among more. It refuses an
//! item only when no task took it, and an offer expires once the fanout
//! that made it waits for the reply no more, or as much later as it took to
//! reach another silo. So an item offered again
//! repeats only when a task took it but the reply telling so got lost or
//! came too late.
//!
//! A [`Stream`] keeps a type of subscriber until told to [`Delist`] it. Until
//! then, every item costs all its attempts, and a report, for a type that no
//! silo serves any more.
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
use core::time::Duration;

use derive_where::derive_where;
use futures_util::StreamExt as _;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::stream;
use hashbrown::HashMap;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Caller;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::InterfaceId;
use teatro::LocalCaller;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Messenger;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::Query;
use teatro::Receives;
use teatro::Remote;
use teatro::SiloOnly;
use teatro::Undelivered;
use teatro::Virtual;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Delist;
use teatro::system::Delivery;
use teatro::system::Enlist;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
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
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::Sends;
use crate::cluster::encode;
use crate::config::HostConfig;
use crate::config::SiloConfig;
use crate::context::Awaiting;
use crate::context::Cx;
use crate::host::Boot;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Mail;
use crate::host::Target;
use crate::pace::Pace;
use crate::stored::Stored;
use crate::stored::StoredConfig;

/// The types of subscriber one stream of topic `T` has: the state of the
/// virtual grain behind [`StreamApi`].
#[derive_where(Default, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(bound = ""))]
#[derive(LocalDispatch, Dispatch)]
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

    fn delist(&mut self, subscribers: SubscriberType) {
        self.types
            .retain(|known| known.interface != subscribers.interface);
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
#[derive_where(Default, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "J::Key: serde::Serialize, R::Context: serde::Serialize",
        deserialize = "J::Key: serde::Deserialize<'de>, R::Context: serde::Deserialize<'de>"
    ))
)]
#[derive(LocalDispatch, Dispatch)]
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
#[teatro::interface(
    name = "_teatro.stream.fanout",
    version = 1,
    key = T::Key,
    placement = SiloOnly,
    params = &[InterfaceId::of::<TopicApi<T>>()],
)]
pub trait FanoutApi<T: Topic> {
    #[accepts]
    #[local]
    #[query]
    fn spread(_: Spread<T>);
    #[accepts]
    #[local]
    #[query]
    fn reaches(_: Reaches);
}

/// Pass `item` on to the subscribers of every type in `types`.
#[derive(Message)]
#[message(name = "_teatro.stream.fanout.spread", reply = ())]
pub struct Spread<T: Topic> {
    pub(crate) item: T::Item,
    pub(crate) types: Vec<SubscriberType>,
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
#[message(name = "_teatro.stream.fanout.reaches", reply = bool)]
pub struct Reaches(SubscriberType);

/// Builds the task handing an item of a stream to the subscribers of one
/// type.
type Forward<T, S, F> = fn(&'static S, <T as Topic>::Key, <T as Topic>::Item) -> F;

/// The grain behind [`FanoutApi`], passing items on in tasks of type `F`.
/// Pin one on each silo, serving every key, that knows every type of
/// subscriber the silo hosts or reaches.
///
/// Items for subscribers of a type it does not know go, encoded, to the silo
/// the directory names for their [`Subscribers`] grain, be it this one,
/// retried as items for known types are. A silo without a network refuses
/// subscribers of types its fanout does not know, as their items would go
/// nowhere.
#[derive_where(Default)]
#[derive(LocalDispatch, Dispatch)]
pub struct Fanout<T: Topic, S: Silo, F> {
    types: HashMap<Fingerprint, Forward<T, S, F>>,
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

/// Stream `key` and `item`, encoded for the subscribers of types this silo
/// does not know; `None` when the silo has no network or cannot encode them.
fn encoded<S, T>(
    silo: &'static S,
    key: &T::Key,
    item: &Publish<T>,
) -> Option<(BufferOf<S>, BufferOf<S>)>
where
    S: Silo,
    T: Topic,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    let network = silo.network()?;
    let key = encode(&network.codec, key, network.frame(silo))?;
    let item = encode(&network.codec, item, network.frame(silo))?;
    Some((key, item))
}

/// The grain and the message of a delivery: the fingerprint and version of
/// the grain's interface, and the fingerprint of the message.
type Addressee = (Fingerprint, u16, Fingerprint);

/// The [`Addressee`] of message `M` to a grain of `J`.
fn addressee<J: GrainInterface, M: Message>() -> Addressee {
    (
        Fingerprint::interface::<J>(),
        J::VERSION,
        Fingerprint::message::<M>(),
    )
}

/// Wait for the reply to an attempt to deliver an item: [`Loss::Lost`] when
/// none came, as the grain may have taken it.
async fn confirmed<S: Silo, R: 'static>(asked: Awaiting<S, R>) -> Result<(), Loss> {
    match asked.reply().await {
        Ok(_reply) => Ok(()),
        Err(CallError::Refused) => Err(Loss::Refused),
        Err(CallError::NoReply) => Err(Loss::Lost),
    }
}

/// Offer an item with `offer` until it is taken or the delivery attempts of
/// `config` run out, waiting longer after each failure.
///
/// # Errors
///
/// [`Loss::Lost`] when any attempt may have delivered the item, and why the
/// last one did not otherwise.
async fn retry<W: Future<Output = ()>, F: Future<Output = Result<(), Loss>>>(
    config: &SiloConfig,
    seed: u64,
    mut sleep: impl FnMut(Duration) -> W,
    mut offer: impl FnMut() -> F,
) -> Result<(), Loss> {
    let limit = config.delivery_attempts.limit();
    let mut pace = Pace::new(
        config.delivery_retry_every,
        config.delivery_retry_max,
        config.delivery_retry_jitter,
        seed,
    );
    let mut attempts: usize = 1;
    let mut lost = false;
    while let Err(loss) = offer().await {
        lost |= loss == Loss::Lost;
        if limit.is_some_and(|limit| attempts >= limit) {
            return Err(if lost { Loss::Lost } else { loss });
        }
        attempts = attempts.saturating_add(1);
        sleep(pace.wait()).await;
    }
    Ok(())
}

/// The silo's client of the cluster's topic backend for publishers: hands
/// every item published on a stream of `T` to that stream's [`Stream`].
/// Pin one on each silo, serving every key.
#[derive_where(Default, Debug)]
#[derive_where(skip_inner(Debug))]
#[derive(LocalDispatch, Dispatch)]
pub struct Publisher<T>(PhantomData<fn() -> T>);

impl<T: Topic> Grain for Publisher<T> {
    type Interface = TopicApi<T>;
    type Error = NoReply;
}

impl<T: Topic> Pinned for Publisher<T> {}

/// Settings of the hosts of one topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct TopicConfig {
    /// Settings of the [`Publisher`] grain.
    #[builder(default = HostConfig::builder().build())]
    pub publisher: HostConfig,
    /// Settings of the [`Stream`] grains and their store.
    #[builder(default = StoredConfig::builder().build())]
    pub streams: StoredConfig,
    /// Settings of the [`Fanout`] grain.
    #[builder(default = HostConfig::builder().build())]
    pub fanout: HostConfig,
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The hosts that serve one topic `T` on a silo, returned by
/// [`TopicBuilder::finish`] ahead of those of its subscribers.
///
/// A silo holds one as a field and routes each host through a path:
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     topic Chatter => chatter,
/// });
/// ```
pub struct TopicHosts<T: Topic, S: Silo> {
    /// The host of [`TopicApi`].
    pub publisher: Host<TopicApi<T>, S>,
    /// The hosts of [`StreamApi`] and its store.
    pub streams: Stored<Stream<T>, S, <StreamApi<T> as GrainInterface>::Request>,
    /// The host of [`FanoutApi`].
    pub fanout: Host<FanoutApi<T>, S>,
}

impl<T: Topic, S: Silo> fmt::Debug for TopicHosts<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopicHosts")
            .field("publisher", &self.publisher)
            .field("streams", &self.streams)
            .field("fanout", &self.fanout)
            .finish()
    }
}

/// A topic whose publisher and streams are hosted, learning its types of
/// subscriber: see [`shared::topic`](crate::shared::topic) and
/// [`local::topic`](crate::local::topic).
///
/// Each [`subscriber`](Self::subscriber) hosts one type, with a store from
/// the topic's `P`, and [`finish`](Self::finish) hosts the fanout. `H` holds
/// the hosts of the subscribers added so far, as a tuple.
///
/// ```ignore
/// let (chatter, listening) = shared::topic(&mut boot, TopicConfig::default(), MemoryStores)
///     .subscriber::<ListenerApi, Heard>(StoredConfig::default())
///     .finish();
/// ```
#[must_use = "the fanout is only hosted by `finish`"]
pub struct TopicBuilder<'b, T: Topic, S: Silo, F, P, H = ()> {
    boot: &'b mut Boot<S>,
    stores: P,
    fanout: Fanout<T, S, F>,
    publisher: Host<TopicApi<T>, S>,
    streams: Stored<Stream<T>, S, <StreamApi<T> as GrainInterface>::Request>,
    config: HostConfig,
    subscribers: H,
}

impl<T: Topic, S: Silo, F, P, H> fmt::Debug for TopicBuilder<'_, T, S, F, P, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopicBuilder")
            .field("fanout", &self.fanout)
            .finish_non_exhaustive()
    }
}

macro_rules! flavor {
    (
        $flavor:ident,
        $handle:ident,
        $query:ident,
        $messenger:ident,
        $caller:ident,
        $on_silo:ident,
        $subscriptions:ident,
        $task:ty,
        [$($send:tt)*],
        [$($common:tt)*],
        [$($frames:tt)*],
        [$($forward:tt)*],
        [$($deliver:tt)*],
        [$($subscriber:tt)*],
        [$($spawn:tt)*],
        [$($spawning:tt)*],
        [$($sharing:tt)*],
        [$($reporting:tt)*]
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
                            let to = addressee::<SubscribersApi<T, J, R>, Publish<T>>();
                            $flavor::insist(silo, to, || {
                                let key = subscribers.key().clone();
                                let deadline = crate::delivery::$flavor::until(silo, None);
                                let asked = crate::delivery::$flavor::attempt::<S, SubscribersApi<T, J, R>, _>(
                                    silo,
                                    Some(deadline),
                                    key,
                                    Publish(item.clone()),
                                );
                                async move { confirmed(asked.await.map_err(|(_item, loss)| loss)?).await }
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

        impl<T, S> $query<Publish<T>, Cx<S, TopicApi<T>>> for Publisher<T>
        where
            T: Topic,
            S: Silo,
            Cx<S, TopicApi<T>>: $messenger<StreamApi<T>, Publish<T>>,
            $($common)*
        {
            async fn query(
                &self,
                request: Publish<T>,
                cx: &mut Cx<S, TopicApi<T>>,
            ) -> Result<(), NoReply> {
                let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
                if $messenger::send(cx, &stream, request).await.is_err() {
                    return Err(NoReply);
                }
                Ok(())
            }
        }

        impl<T, S> $handle<Enlist, Cx<S, StreamApi<T>>> for Stream<T>
        where
            T: Topic,
            S: Silo,
            Cx<S, StreamApi<T>>: $on_silo<FanoutApi<T>, Spread<T>> + $on_silo<FanoutApi<T>, Reaches>,
            $($common)*
        {
            async fn handle(
                &mut self,
                Enlist(subscribers): Enlist,
                cx: &mut Cx<S, StreamApi<T>>,
            ) -> Result<(), NoReply> {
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
                Ok(())
            }
        }

        impl<T, S> $handle<Delist, Cx<S, StreamApi<T>>> for Stream<T>
        where
            T: Topic,
            S: Silo,
            $($common)*
        {
            fn handle(
                &mut self,
                Delist(subscribers): Delist,
                _: &mut Cx<S, StreamApi<T>>,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                self.delist(subscribers);
                ready(Ok(()))
            }
        }

        impl<T, S> $query<Publish<T>, Cx<S, StreamApi<T>>> for Stream<T>
        where
            T: Topic,
            S: Silo,
            Cx<S, StreamApi<T>>: $on_silo<FanoutApi<T>, Spread<T>> + $on_silo<FanoutApi<T>, Reaches>,
            $($common)*
        {
            async fn query(
                &self,
                Publish(item): Publish<T>,
                cx: &mut Cx<S, StreamApi<T>>,
            ) -> Result<(), NoReply> {
                if self.types.is_empty() {
                    return Ok(());
                }
                let stream = cx.id().key().clone();
                let spread = Spread {
                    item,
                    types: self.types.clone(),
                };
                let _fanout_gone =
                    $on_silo::<FanoutApi<T>, Spread<T>>::call_local(cx, &stream, spread).await;
                Ok(())
            }
        }

        impl<T, S> $query<Reaches, Cx<S, FanoutApi<T>>> for Fanout<T, S, $task>
        where
            T: Topic<Item: Clone>,
            S: Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
            $($common)*
            $($frames)*
            $($spawn)*
        {
            fn query(
                &self,
                Reaches(subscribers): Reaches,
                cx: &mut Cx<S, FanoutApi<T>>,
            ) -> impl Future<Output = Result<bool, NoReply>> $($send)* {
                let reached = cx.silo().network().is_some()
                    || self.types.contains_key(&subscribers.interface);
                ready(Ok(reached))
            }
        }

        impl<T, S> $query<Spread<T>, Cx<S, FanoutApi<T>>> for Fanout<T, S, $task>
        where
            T: Topic<Item: Clone>,
            S: Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
            $($common)*
            $($frames)*
            $($spawn)*
        {
            async fn query(
                &self,
                Spread { item, types }: Spread<T>,
                cx: &mut Cx<S, FanoutApi<T>>,
            ) -> Result<(), NoReply> {
                let silo = cx.silo();
                let stream = cx.id().key().clone();
                let publishing = |to: SubscriberType| (to.interface, to.version, Fingerprint::message::<Publish<T>>());
                let mut unknown = Vec::new();
                for subscribers in types {
                    match self.types.get(&subscribers.interface) {
                        Some(forward) => {
                            let forwarding = forward(silo, stream.clone(), item.clone());
                            if $flavor::spawn(silo, silo.config().spawn_timeout, forwarding).await.is_err() {
                                $flavor::give_up(silo, publishing(subscribers), Loss::Refused).await;
                            }
                        }
                        None => unknown.push(subscribers),
                    }
                }
                if unknown.is_empty() {
                    return Ok(());
                }
                let Some((key, payload)) = encoded(silo, &stream, &Publish(item)) else {
                    for subscribers in unknown {
                        $flavor::give_up(silo, publishing(subscribers), Loss::Undecodable).await;
                    }
                    return Ok(());
                };
                for subscribers in unknown {
                    let handing = $flavor::hand_over::<S, Publish<T>>(silo, subscribers, key.clone(), payload.clone());
                    #[cfg(feature = "tracing")]
                    let handing = tracing::Instrument::instrument(
                        handing,
                        crate::trace::detached_to(silo, subscribers.interface, &stream, <Publish<T> as Message>::NAME),
                    );
                    let handing: $task = Box::pin(handing);
                    if $flavor::spawn(silo, silo.config().spawn_timeout, handing).await.is_err() {
                        $flavor::give_up(silo, publishing(subscribers), Loss::Refused).await;
                    }
                }
                Ok(())
            }
        }

        impl<T, S, J, M> $handle<Subscribe<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
            for Subscribers<T, J, M>
        where
            T: Topic<Item: Clone>,
            S: Route<J> + Route<SpawnApi<$task>>,
            J: Receives<M> + GrainInterface<Key: Hash, Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>>,
            M: Delivery<T> + Message<Reply: Send>,
            Cx<S, SubscribersApi<T, J, M>>: $caller<StreamApi<T>, Enlist>,
            $($common)*
            $($deliver)*
            $($spawn)*
        {
            async fn handle(
                &mut self,
                Subscribe { subscriber, context }: Subscribe<J::Key, M::Context>,
                cx: &mut Cx<S, SubscribersApi<T, J, M>>,
            ) -> Result<(), NoReply> {
                let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
                let enlist = Enlist(SubscriberType::of::<T, J, M>());
                $caller::call(cx, &stream, enlist)
                    .await
                    .map_err(|_| NoReply)?
                    .await?;
                self.subscribe(subscriber, context);
                Ok(())
            }
        }

        impl<T, S, J, M> $handle<Unsubscribe<J::Key>, Cx<S, SubscribersApi<T, J, M>>>
            for Subscribers<T, J, M>
        where
            T: Topic<Item: Clone>,
            S: Route<J> + Route<SpawnApi<$task>>,
            J: Receives<M> + GrainInterface<Key: Hash, Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>>,
            M: Delivery<T> + Message<Reply: Send>,
            Cx<S, SubscribersApi<T, J, M>>: $caller<StreamApi<T>, Enlist>,
            $($common)*
            $($deliver)*
            $($spawn)*
        {
            fn handle(
                &mut self,
                Unsubscribe { subscriber }: Unsubscribe<J::Key>,
                _: &mut Cx<S, SubscribersApi<T, J, M>>,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                self.unsubscribe(&subscriber);
                ready(Ok(()))
            }
        }

        impl<T, S, J, M> $query<Publish<T>, Cx<S, SubscribersApi<T, J, M>>> for Subscribers<T, J, M>
        where
            T: Topic<Item: Clone>,
            S: Route<J> + Route<SpawnApi<$task>>,
            J: Receives<M> + GrainInterface<Key: Hash, Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>>,
            M: Delivery<T> + Message<Reply: Send>,
            Cx<S, SubscribersApi<T, J, M>>: $caller<StreamApi<T>, Enlist>,
            $($common)*
            $($deliver)*
            $($spawn)*
        {
            fn query(
                &self,
                Publish(item): Publish<T>,
                cx: &mut Cx<S, SubscribersApi<T, J, M>>,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                let silo = cx.silo();
                let per_task = silo.config().deliveries_per_task.limit().unwrap_or(usize::MAX);
                #[cfg(feature = "tracing")]
                let key = cx.id().key().clone();
                let deliver = move |subscribers: Vec<(J::Key, M::Context)>, item: T::Item| -> $task {
                    let deliveries = async move {
                        let item = &item;
                        let deliver_one = |(subscriber, context): (J::Key, M::Context)| {
                            let subscriber = GrainId::<J>::new(subscriber);
                            #[cfg(feature = "tracing")]
                            let span = crate::trace::detached::<J, S>(silo, subscriber.key(), M::NAME);
                            let delivering = $flavor::insist(silo, addressee::<J, M>(), move || {
                                let delivery = M::from((context.clone(), item.clone()));
                                let key = subscriber.key().clone();
                                let asked = crate::delivery::$flavor::attempt::<S, J, _>(silo, None, key, delivery);
                                async move { confirmed(asked.await.map_err(|(_item, loss)| loss)?).await }
                            });
                            #[cfg(feature = "tracing")]
                            let delivering = tracing::Instrument::instrument(delivering, span);
                            delivering
                        };
                        match <[_; 1]>::try_from(subscribers) {
                            Ok([subscriber]) => Box::pin(deliver_one(subscriber)).await,
                            Err(subscribers) => {
                                stream::iter(subscribers)
                                    .for_each_concurrent(None, deliver_one)
                                    .await;
                            }
                        }
                    };
                    #[cfg(feature = "tracing")]
                    let deliveries = tracing::Instrument::instrument(
                        deliveries,
                        crate::trace::detached::<SubscribersApi<T, J, M>, S>(silo, &key, M::NAME),
                    );
                    Box::pin(deliveries)
                };
                let mut chunks = self
                    .subscribers
                    .chunks(per_task)
                    .map(|subscribers| deliver(subscribers.to_vec(), item.clone()));
                let first = chunks.next();
                let others: Vec<$task> = chunks.collect();
                let deadline = crate::delivery::$flavor::until(silo, cx.deadline());
                async move {
                    let Some(first) = first else {
                        return Ok(());
                    };
                    let task = if others.is_empty() {
                        first
                    } else {
                        $flavor::share_out(silo, first, others)
                    };
                    let left = deadline.saturating_sub(silo.binding().now());
                    if left.is_zero() {
                        return Err(NoReply);
                    }
                    let patience = silo.config().spawn_timeout.map_or(left, |wait| wait.min(left));
                    $flavor::spawn(silo, Some(patience), task).await.map_err(|_spawner_full| NoReply)
                }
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
                        Err(undelivered) => Err(undelivered.error()),
                    };
                    subscribed.map_err(|error| Undelivered::new(context, error))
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
                        Err(undelivered) => Err(undelivered.error()),
                    };
                    unsubscribed.map_err(|error| Undelivered::new((), error))
                }
            }
        }

        pub(crate) mod $flavor {
            use core::hash::Hash;

            use teatro::GrainInterface;
            use teatro::Receives;
            use teatro::runtime::Encode;
            use teatro::system::Delivery;
            use teatro::system::Publish;
            use teatro::system::StoreApi;
            use teatro::system::StreamApi;
            use teatro::system::SubscribersApi;
            use teatro::system::Topic;
            use teatro::Anywhere;

            use super::Fanout;
            use super::Publisher;
            use super::Stream;
            use super::Subscribers;
            use super::TopicBuilder;
            use super::TopicConfig;
            use super::TopicHosts;
            use crate::activation::$flavor::{HostVirtual, PinAll, host_stored};
            use crate::binding::Route;
            use crate::binding::Silo;
            use crate::cluster::Awaits;
            use crate::cluster::CodecOf;
            use crate::host::Boot;
            use crate::stored::{Stored, StoredConfig, Stores};
            use crate::tuple::{Append, Prepend};
            use super::*;

            /// The task that runs `first` and hands `others` to the silo's
            /// spawner, running itself those the spawner does not take in
            /// time, all at once: none of them waits for another.
            pub(crate) fn share_out<S>(silo: &'static S, first: $task, others: Vec<$task>) -> $task
            where
                S: Route<SpawnApi<$task>>,
                $($sharing)*
            {
                let sharing = join_all(others.into_iter().map(|task| async move {
                    let timeout = silo.config().spawn_timeout;
                    if let Err(task) = spawn(silo, timeout, task).await {
                        task.await;
                    }
                }));
                Box::pin(async move {
                    join(first, sharing).await;
                })
            }

            /// Hand `task` to the silo's spawner, waiting `timeout` for
            /// room in its mailbox, or without limit when `None`. Hands
            /// `task` back when there is none.
            pub(crate) fn spawn<S, F>(
                silo: &'static S,
                timeout: Option<Duration>,
                task: F,
            ) -> impl Future<Output = Result<(), F>> $($send)*
            where
                S: Route<SpawnApi<F>>,
                F: Future<Output = ()> + 'static,
                $($spawning)*
            {
                let spawner = match Route::<SpawnApi<F>>::host(silo).target(silo, &()) {
                    Target::Grain(spawner) => Some(spawner.clone()),
                    Target::Refused | Target::Activator(_) => None,
                };
                async move {
                    let Some(spawner) = spawner else {
                        return Err(task);
                    };
                    crate::delivery::$flavor::offer_for(silo, spawner, timeout, task, |task| {
                        Envelope::internal((), Run(task).into()).into_mailbox()
                    })
                    .await
                }
            }

            /// Hand message `M`, encoded as `payload`, to the subscribers of
            /// type `subscribers` of the stream encoded as `key`, which this
            /// silo does not know, on the silo the directory names for
            /// them: a request whose reply confirms it, offered as often as
            /// the silo's delivery attempts allow.
            pub(crate) fn hand_over<S, M>(
                silo: &'static S,
                subscribers: SubscriberType,
                key: BufferOf<S>,
                payload: BufferOf<S>,
            ) -> impl Future<Output = ()> $($send)*
            where
                S: Silo,
                M: Message,
                $($frames)*
            {
                let to = (subscribers.interface, subscribers.version);
                let missed = (subscribers.interface, subscribers.version, Fingerprint::message::<M>());
                insist(silo, missed, move || {
                    let called = crate::delivery::$flavor::call_unrouted::<S, M>(silo, to, key.clone(), payload.clone());
                    async move { confirmed(called.await?).await }
                })
            }

            /// Offer an item to the grain of `to` with `offer` until it is
            /// taken or the silo's delivery attempts run out, then give it
            /// up.
            pub(crate) async fn insist<S, F>(silo: &'static S, to: Addressee, offer: impl FnMut() -> F)
            where
                S: Silo,
                F: Future<Output = Result<(), Loss>>,
                $($reporting)*
            {
                let now = silo.binding().now().as_nanos();
                let now = u64::try_from(now).unwrap_or(u64::MAX);
                let seed = silo.network().map_or(0, |network| {
                    network.seed.mix(crate::seed::Domain::Pace, &[now])
                });
                let sleep = |wait| silo.binding().sleep(wait);
                if let Err(loss) = retry(silo.config(), seed, sleep, offer).await {
                    give_up(silo, to, loss).await;
                }
            }

            /// Tell the silo's undelivered hooks that the grain of `to`
            /// missed an item, for `loss`. A silo without a network has no
            /// such hooks, and only traces it.
            pub(crate) async fn give_up<S>(silo: &'static S, to: Addressee, loss: Loss)
            where
                S: Silo,
                $($reporting)*
            {
                #[cfg(feature = "tracing")]
                tracing::warn!(target: crate::trace::TOPIC, ?loss, "topic item given up on");
                crate::delivery::$flavor::report(silo, to, loss).await;
            }

            /// Host the publisher and the streams of topic `T`, storing
            /// the streams and the subscribers added later in the grains
            /// `stores` hands out. Add each type of subscriber with
            /// [`subscriber`](TopicBuilder::subscriber), then
            /// [`finish`](TopicBuilder::finish) to host the fanout.
            pub fn topic<T, S, P>(
                boot: &mut Boot<S>,
                config: TopicConfig,
                stores: P,
            ) -> TopicBuilder<'_, T, S, $task, P>
            where
                T: Topic,
                S: Silo,
                Publisher<T>: PinAll<S, Interface = TopicApi<T>>,
                Stream<T>: HostVirtual<S, Interface = StreamApi<T>, Mail = <StreamApi<T> as GrainInterface>::Request>,
                P: Stores<Stream<T>, Grain: PinAll<S, Interface = StoreApi<Stream<T>>>>,
            {
                let publisher = <Publisher<T> as PinAll<S>>::hosted(Publisher::default(), boot, config.publisher);
                let streams = host_stored::<Stream<T>, S, &P>(boot, config.streams, &stores);
                TopicBuilder {
                    boot,
                    stores,
                    fanout: Fanout::default(),
                    publisher,
                    streams,
                    config: config.fanout,
                    subscribers: (),
                }
            }

            impl<'b, T: Topic, S: Silo, P, H> TopicBuilder<'b, T, S, $task, P, H> {
                /// Host the subscribers of interface `J` that receive items
                /// as message `R`, and let the fanout know them.
                pub fn subscriber<J, R>(
                    self,
                    config: StoredConfig,
                ) -> TopicBuilder<
                    'b,
                    T,
                    S,
                    $task,
                    P,
                    <H as Append<Stored<Subscribers<T, J, R>, S, <Subscribers<T, J, R> as HostVirtual<S>>::Mail>>>::Appended,
                >
                where
                    S: Route<SubscribersApi<T, J, R>>,
                    T::Key: Hash,
                    T::Item: Clone,
                    J: Receives<R>,
                    R: Delivery<T>,
                    Anywhere: Awaits<S, SubscribersApi<T, J, R>, Publish<T>>,
                    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
                    Subscribers<T, J, R>: HostVirtual<S, Interface = SubscribersApi<T, J, R>>,
                    P: Stores<Subscribers<T, J, R>, Grain: PinAll<S, Interface = StoreApi<Subscribers<T, J, R>>>>,
                    H: Append<Stored<Subscribers<T, J, R>, S, <Subscribers<T, J, R> as HostVirtual<S>>::Mail>>,
                    $($common)*
                    $($forward)*
                {
                    let Self { boot, stores, fanout, publisher, streams, config: fanout_config, subscribers } = self;
                    let hosts = host_stored::<Subscribers<T, J, R>, S, &P>(boot, config, &stores);
                    TopicBuilder {
                        boot,
                        stores,
                        fanout: fanout.knowing::<J, R>(),
                        publisher,
                        streams,
                        config: fanout_config,
                        subscribers: subscribers.append(hosts),
                    }
                }

                /// Host the fanout, which knows every type of subscriber
                /// added, and return the hosts of the topic followed by
                /// those of each type of subscriber, in the order they were
                /// added: the hosts of the topic alone without subscribers,
                /// a pair with one type, and so on.
                pub fn finish(self) -> <H as Prepend<TopicHosts<T, S>>>::Prepended
                where
                    Fanout<T, S, $task>: PinAll<S, Interface = FanoutApi<T>>,
                    H: Prepend<TopicHosts<T, S>>,
                {
                    let topic = TopicHosts {
                        fanout: <Fanout<T, S, $task> as PinAll<S>>::hosted(self.fanout, self.boot, self.config),
                        publisher: self.publisher,
                        streams: self.streams,
                    };
                    self.subscribers.prepend(topic)
                }
            }
        }
    };
}

flavor!(
    local,
    LocalHandle,
    LocalQuery,
    LocalMessenger,
    LocalCaller,
    LocalOnSilo,
    LocalSubscriptions,
    LocalTask,
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    []
);

flavor!(
    shared,
    Handle,
    Query,
    Messenger,
    Caller,
    OnSilo,
    Subscriptions,
    SendTask,
    [+ Send],
    [
        S: Sync,
        T::Key: Send + Sync,
        T::Item: Send,
    ],
    [
        S: Sync,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
        Envelope<crate::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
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
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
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
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        S: Sync,
        T::Key: Send + Sync,
        J::Key: Send,
        R::Context: Send,
        Self: Send,
    ],
    [
        S: Sync,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
        crate::host::Mailbox<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
    ],
    [
        S: Sync,
        F: Send,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<SpawnApi<F>, S, Mail<SpawnApi<F>, S>>: Send,
        crate::host::Mailbox<SpawnApi<F>, S, Mail<SpawnApi<F>, S>>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
    ],
    [
        S: Sync,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        Envelope<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
        crate::host::Mailbox<SpawnApi<SendTask>, S, Mail<SpawnApi<SendTask>, S>>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
    ],
    [
        S: Sync,
        crate::host::ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
        Envelope<crate::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ]
);

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::future::ready;
    use core::time::Duration;

    use futures_util::FutureExt as _;

    use super::retry;
    use crate::binding::Capacity;
    use crate::cluster::Loss;
    use crate::config::SiloConfig;

    const EVERY: Duration = Duration::from_millis(100);
    const MAX: Duration = Duration::from_millis(350);

    fn config(attempts: usize, jitter: bool) -> SiloConfig {
        SiloConfig::builder()
            .delivery_attempts(Capacity::from_const(attempts))
            .delivery_retry_every(EVERY)
            .delivery_retry_max(MAX)
            .delivery_retry_jitter(jitter)
            .build()
    }

    fn waits(config: &SiloConfig, taken_on: usize) -> Vec<Duration> {
        let mut waits = Vec::new();
        let mut offers = 0;
        let _given_up = retry(
            config,
            7,
            |wait| {
                waits.push(wait);
                ready(())
            },
            || {
                offers += 1;
                ready(if offers == taken_on {
                    Ok(())
                } else {
                    Err(Loss::Refused)
                })
            },
        )
        .now_or_never()
        .unwrap();
        waits
    }

    /// Why an item is given up whose attempts fail for `losses`.
    fn given_up(losses: &[Loss]) -> Result<(), Loss> {
        let mut losses = losses.iter();
        let config = config(losses.len(), false);
        let offer = || ready(losses.next().map_or(Ok(()), |loss| Err(*loss)));
        retry(&config, 7, |_wait| ready(()), offer)
            .now_or_never()
            .unwrap()
    }

    #[test]
    fn an_item_that_may_have_arrived_once_is_lost() {
        let losses = [Loss::Refused, Loss::Lost, Loss::Unserved];
        assert_eq!(given_up(&losses), Err(Loss::Lost));
    }

    #[test]
    fn an_item_that_never_arrived_is_given_up_for_its_last_failure() {
        let losses = [Loss::Unserved, Loss::Unreachable, Loss::Refused];
        assert_eq!(given_up(&losses), Err(Loss::Refused));
    }

    #[test]
    fn waits_double_up_to_the_maximum() {
        let waits = waits(&config(8, false), 8);
        assert_eq!(waits.len(), 7);
        assert_eq!(waits[0], EVERY);
        assert!(waits[1].abs_diff(EVERY * 2) < Duration::from_millis(1));
        assert!(waits[2..].iter().all(|wait| *wait == MAX), "{waits:?}");
    }

    #[test]
    fn an_item_taken_at_once_waits_for_nothing() {
        assert_eq!(waits(&config(8, true), 1).len(), 0);
    }

    #[test]
    fn every_item_starts_over_from_the_shortest_wait() {
        let config = config(8, false);
        for _item in 0..2 {
            assert_eq!(waits(&config, 5)[0], EVERY);
        }
    }

    #[test]
    fn jitter_only_stretches_waits() {
        let waits = waits(&config(8, true), 8);
        for (wait, expected) in waits
            .iter()
            .zip([EVERY, EVERY * 2, MAX, MAX, MAX, MAX, MAX])
        {
            assert!(*wait >= expected && *wait < expected * 2, "{wait:?}");
        }
    }

    #[test]
    fn the_attempts_limit_gives_up_without_a_last_wait() {
        assert_eq!(waits(&config(3, false), usize::MAX).len(), 2);
    }
}
