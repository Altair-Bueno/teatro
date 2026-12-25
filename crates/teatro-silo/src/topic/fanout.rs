//! The way of an item from a silo to the subscribers of every type.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use hashbrown::HashMap;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Receives;
use teatro::SiloOnly;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::IngressApi;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;

use super::Subscribers;
use super::offer::Addressee;
use super::offer::Starts;
use super::offer::addressee;
use super::offer::confirmed;
use super::offer::insist;
use crate::activation::PinnedJob;
use crate::backlog::Backlog;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::context::Cx;
use crate::delivery::Delivery as Sending;
use crate::delivery::report;
use crate::delivery::until;
use crate::flavor;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::flavor::SharedSilo;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::part::MakesTask;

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
    #[silo_only]
    #[query]
    fn spread(_: Spread<T>);
    #[accepts]
    #[silo_only]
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
pub struct Reaches(pub(super) SubscriberType);

/// Builds the task handing an item of a stream to the subscribers of one
/// type.
type Forward<T, S, F> =
    fn(&SiloHandle<S>, <T as Topic>::Key, <T as Topic>::Item) -> <F as Flavor>::Boxed<bool>;

/// The grain behind [`FanoutApi`], passing items on in tasks of flavour `F`.
/// Pin one on each silo, serving every key, that knows every type of
/// subscriber the silo hosts or reaches.
///
/// Items for subscribers of a type it does not know go, encoded, to the silo
/// the directory names for their [`Subscribers`] grain, be it this one,
/// retried as items for known types are. A silo without a network refuses
/// subscribers of types its fanout does not know, as their items would go
/// nowhere.
#[derive_where(Default)]
#[derive(Dispatch)]
pub struct Fanout<T: Topic, S: Silo, F: Flavor> {
    types: HashMap<Fingerprint, Forward<T, S, F>>,
}

impl<T: Topic, S: Silo, F: Flavor> fmt::Debug for Fanout<T, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fanout")
            .field("types", &self.types.len())
            .finish()
    }
}

impl<T: Topic, S: Silo, F: Flavor> Grain for Fanout<T, S, F> {
    type Interface = FanoutApi<T>;
    type Error = NoReply;
}

impl<T: Topic, S: Silo, F: Flavor> Pinned for Fanout<T, S, F> {}

/// Stream `key` and `item`, encoded for the subscribers of types this silo
/// does not know; `None` when the silo has no network or cannot encode them.
fn encoded<S, T>(
    silo: &SiloHandle<S>,
    key: &T::Key,
    item: &Publish<T>,
) -> Option<(BufferOf<S>, BufferOf<S>)>
where
    S: Silo,
    T: Topic,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    let network = silo.network()?;
    let key = encode(&network.codec, key, silo.config().into())?;
    let item = encode(&network.codec, item, silo.config().into())?;
    Some((key, item))
}

/// The task offering `item` to `subscribers`, the grain of a stream for one
/// type of subscriber this silo knows.
struct Forwarding<S: Silo, T: Topic, J: Receives<R>, R: Delivery<T>> {
    subscribers: GrainId<SubscribersApi<T, J, R>>,
    item: T::Item,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
    silo: Waiting<S>,
}

impl<F, S, T, J, R> Job<F> for Forwarding<S, T, J, R>
where
    F: Crosses<S> + flavor::Reaches<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>,
    S: Route<SubscribersApi<T, J, R>>,
    T: Topic<Key: Hash, Item: Clone>,
    J: Receives<R>,
    R: Delivery<T>,
    Anywhere: Awaits<S, SubscribersApi<T, J, R>, Publish<T>>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    type Output = bool;

    fn run(self) -> impl Future<Output = bool> + 'static {
        let Self {
            subscribers,
            item,
            #[cfg(feature = "tracing")]
            span,
            silo,
        } = self;
        let forwarding = async move {
            let Some(silo) = silo.hold() else {
                return false;
            };
            let silo = &silo;
            let to = addressee::<SubscribersApi<T, J, R>, Publish<T>>();
            insist(silo, to, || {
                let key = subscribers.key().clone();
                let deadline = Some(until::<S>(silo, None));
                let item = Publish(item.clone());
                let asked = Sending::<F>::attempt::<S, SubscribersApi<T, J, R>, _>(
                    silo, deadline, key, item,
                );
                async move { confirmed(silo, asked.await.map_err(|(_item, loss)| loss)?).await }
            })
            .await
        };
        #[cfg(feature = "tracing")]
        let forwarding = tracing::Instrument::instrument(forwarding, span);
        forwarding
    }
}

impl<S, T, J, R> Makes<Forwarding<S, T, J, R>, bool> for Shared
where
    S: SharedRoute<SubscribersApi<T, J, R>>,
    T: Topic<Key: Hash + Send + Sync, Item: Clone + Send + Sync>,
    J: Receives<R>,
    R: Delivery<T>,
    Anywhere: Awaits<S, SubscribersApi<T, J, R>, Publish<T>>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    fn task(job: Forwarding<S, T, J, R>) -> Self::Boxed<bool> {
        Box::pin(Job::<Self>::run(job))
    }
}

/// The grain of a stream for one type of subscriber, which the [`Fanout`] of
/// a silo `S` passes the items of topic `T` on to in tasks of flavour `F`:
/// what [`Fanout::knowing`] and
/// [`TopicBuilder::subscriber`](crate::TopicBuilder::subscriber) ask of a type.
///
/// Every [`Subscribers`] grain whose interface `S` routes is one, when the
/// key of the topic is [`Hash`], its item is [`Clone`] and the codec of the
/// silo encodes both. For [`Shared`](crate::Shared), what the topic and the
/// silo hold must be `Send` too. There is nothing to implement.
pub trait Forwards<T: Topic, S: Silo, F: Flavor> {
    /// The task offering `item` of `stream` to the grain of that stream, which
    /// says whether the grain took it.
    fn forward(silo: &SiloHandle<S>, stream: T::Key, item: T::Item) -> F::Boxed<bool>;
}

impl<F, S, T, J, R> Forwards<T, S, F> for Subscribers<T, J, R>
where
    F: Makes<Forwarding<S, T, J, R>, bool>,
    S: Silo,
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
    fn forward(silo: &SiloHandle<S>, stream: T::Key, item: T::Item) -> F::Boxed<bool> {
        let subscribers = GrainId::new(stream);
        #[cfg(feature = "tracing")]
        let span = crate::trace::detached::<SubscribersApi<T, J, R>, S>(
            silo,
            subscribers.key(),
            <Publish<T> as Message>::NAME,
        );
        F::task(Forwarding {
            subscribers,
            item,
            #[cfg(feature = "tracing")]
            span,
            silo: silo.waiting(),
        })
    }
}

/// The task handing `item` to the grain `to` of the stream encoded as `key`,
/// for a type of subscriber this silo does not know, on the silo the
/// directory names for it: a request whose reply confirms it, offered as
/// often as the silo's delivery attempts allow.
struct HandingOver<S: Silo, T> {
    to: Addressee,
    key: BufferOf<S>,
    item: BufferOf<S>,
    topic: PhantomData<fn() -> T>,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
    silo: Waiting<S>,
}

impl<F, S, T> Job<F> for HandingOver<S, T>
where
    F: Crosses<S>
        + 'static
        + Carries<Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
        + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>,
    S: Silo,
    T: Topic,
{
    type Output = bool;

    fn run(self) -> impl Future<Output = bool> + 'static {
        let Self {
            to,
            key,
            item,
            #[cfg(feature = "tracing")]
            span,
            silo,
            ..
        } = self;
        let handing = async move {
            let Some(silo) = silo.hold() else {
                return false;
            };
            let silo = &silo;
            let (interface, version, _) = to;
            insist(silo, to, || {
                let called = Sending::<F>::call_unrouted::<S, Publish<T>>(
                    silo,
                    (interface, version),
                    key.clone(),
                    item.clone(),
                );
                async move { confirmed(silo, called.await?).await }
            })
            .await
        };
        #[cfg(feature = "tracing")]
        let handing = tracing::Instrument::instrument(handing, span);
        handing
    }
}

impl<S: SharedSilo, T: Topic> Makes<HandingOver<S, T>, bool> for Shared {
    fn task(job: HandingOver<S, T>) -> Self::Boxed<bool> {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<T: Topic, S: Silo, F: Flavor> Fanout<T, S, F> {
    /// Also know the subscribers of interface `J` that receive items as
    /// message `R`.
    #[must_use]
    pub fn knowing<J, R>(mut self) -> Self
    where
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>: Forwards<T, S, F>,
    {
        self.types.insert(
            SubscriberType::of::<T, J, R>().interface,
            <Subscribers<T, J, R> as Forwards<T, S, F>>::forward,
        );
        self
    }

    /// Whether items get from `silo` to `subscribers`.
    fn reaches(&self, silo: &SiloHandle<S>, subscribers: SubscriberType) -> bool {
        silo.network().is_some() || self.types.contains_key(&subscribers.interface)
    }

    /// Start a task for each type in `spread`, passing its item on to the
    /// subscribers of `stream`.
    async fn spread(&self, silo: &SiloHandle<S>, stream: T::Key, Spread { item, types }: Spread<T>)
    where
        F: Starts<S> + Makes<HandingOver<S, T>, bool>,
        T::Item: Clone,
        CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
    {
        let publishing = |to: SubscriberType| {
            let publish = Fingerprint::message::<Publish<T>>();
            (to.interface, to.version, publish)
        };
        let mut unknown = Vec::new();
        for subscribers in types {
            match self.types.get(&subscribers.interface) {
                Some(forward) => {
                    let forwarding = forward(silo, stream.clone(), item.clone());
                    F::pass_on(silo, publishing(subscribers), forwarding).await;
                }
                None => unknown.push(subscribers),
            }
        }
        if unknown.is_empty() {
            return;
        }
        let Some((key, item)) = encoded(silo, &stream, &Publish(item)) else {
            for subscribers in unknown {
                report(silo, publishing(subscribers), Loss::Undecodable, None);
            }
            return;
        };
        for subscribers in unknown {
            let to = publishing(subscribers);
            let handing = F::task(HandingOver {
                to,
                key: key.clone(),
                item: item.clone(),
                topic: PhantomData,
                #[cfg(feature = "tracing")]
                span: crate::trace::detached_to::<S>(
                    silo,
                    subscribers.interface,
                    &stream,
                    <Publish<T> as Message>::NAME,
                ),
                silo: silo.waiting(),
            });
            F::pass_on(silo, to, handing).await;
        }
    }
}

impl<T: Topic, S: Silo, F: Flavor> Query<Reaches, Cx<S, FanoutApi<T>>> for Fanout<T, S, F> {
    fn query(
        &self,
        Reaches(subscribers): Reaches,
        cx: &mut Cx<S, FanoutApi<T>>,
    ) -> impl Future<Output = Result<bool, NoReply>> {
        ready(Ok(self.reaches(cx.held(), subscribers)))
    }
}

impl<T, S, F> Query<Spread<T>, Cx<S, FanoutApi<T>>> for Fanout<T, S, F>
where
    T: Topic<Item: Clone>,
    S: Silo,
    F: Starts<S> + Makes<HandingOver<S, T>, bool>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    async fn query(&self, spread: Spread<T>, cx: &mut Cx<S, FanoutApi<T>>) -> Result<(), NoReply> {
        let stream = cx.id().key().clone();
        self.spread(cx.held(), stream, spread).await;
        Ok(())
    }
}

impl<T, S> MakesTask<PinnedJob<Fanout<T, S, Shared>, S>, Shared> for S
where
    T: Topic<Key: Send + Sync, Item: Clone + Send>,
    S: SharedRoute<SpawnApi<SendTask>>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
    Backlog<FanoutApi<T>, S, <FanoutApi<T> as GrainInterface>::Request>: Send,
{
    fn task(job: PinnedJob<Fanout<T, S, Shared>, S>) -> SendTask {
        Box::pin(job.run())
    }
}
