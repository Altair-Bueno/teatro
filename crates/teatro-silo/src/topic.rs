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
//! memory of the silo making them. That silo [hears](Silo::undelivered) of
//! an item given up on, once for each grain that missed it.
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
use teatro::system::DirectoryApi;
use teatro::system::Enlist;
use teatro::system::IngressApi;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::Unsubscribe;

use crate::activation::PinsAll;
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
use crate::delivery::Delivery as Sending;
use crate::delivery::report;
use crate::delivery::until;
use crate::flavor;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::flavor::SharedSilo;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Mail;
use crate::pace::Pace;
use crate::stored::Stored;
use crate::stored::StoredConfig;
use crate::stored::Stores;
use crate::tuple::Append;
use crate::tuple::Prepend;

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

/// A flavour `F` whose tasks the spawner of a silo `S` takes.
trait Starts<S: Silo>: Flavor {
    /// Hand `task` to the silo's spawner, waiting `timeout` for room in its
    /// mailbox, or without limit when `None`. Hands `task` back when there is
    /// none.
    fn spawn(
        silo: &'static S,
        timeout: Option<Duration>,
        task: Self::Boxed<()>,
    ) -> impl Future<Output = Result<(), Self::Boxed<()>>>;

    /// Hand `task`, which passes an item on to the grain of `to`, to the
    /// silo's spawner, and report the item lost to it when there is no room.
    fn pass_on(silo: &'static S, to: Addressee, task: Self::Boxed<()>) -> impl Future<Output = ()> {
        let spawned = Self::spawn(silo, silo.config().spawn_timeout, task);
        async move {
            if spawned.await.is_err() {
                report(silo, to, Loss::Refused, None);
            }
        }
    }
}

/// What the spawner of `S` reads, for tasks of flavour `F`.
type Spawning<F, S> =
    Envelope<SpawnApi<<F as Flavor>::Boxed<()>>, S, Mail<SpawnApi<<F as Flavor>::Boxed<()>>, S>>;

impl<F, S> Starts<S> for F
where
    F: Flavor + Carries<Spawning<F, S>, ChannelsOf<S>>,
    S: Route<SpawnApi<F::Boxed<()>>>,
{
    fn spawn(
        silo: &'static S,
        timeout: Option<Duration>,
        task: F::Boxed<()>,
    ) -> impl Future<Output = Result<(), F::Boxed<()>>> {
        let spawner = Route::<SpawnApi<F::Boxed<()>>>::host(silo)
            .mailbox(silo, &())
            .cloned();
        async move {
            let Some(spawner) = spawner else {
                return Err(task);
            };
            Sending::<F>::offer_for(silo, spawner, timeout, task, |task| {
                Envelope::internal((), Run(task).into()).into_mailbox()
            })
            .await
        }
    }
}

/// Offer an item to the grain of `to` with `offer` until it is taken or the
/// silo's delivery attempts run out, then give it up.
async fn insist<S, W>(silo: &'static S, to: Addressee, offer: impl FnMut() -> W)
where
    S: Silo,
    W: Future<Output = Result<(), Loss>>,
{
    let now = silo.binding().now().as_nanos();
    let now = u64::try_from(now).unwrap_or(u64::MAX);
    let seed = silo.network().map_or(0, |network| {
        network.seed.mix(crate::seed::Domain::Pace, &[now])
    });
    let sleep = |wait| silo.binding().sleep(wait);
    if let Err(loss) = retry(silo.config(), seed, sleep, offer).await {
        report(silo, to, loss, None);
    }
}

/// The reply to `call`, once made and answered.
async fn replied<M, R, P>(
    call: impl Future<Output = Result<P, Undelivered<M>>>,
) -> Result<R, CallError>
where
    P: Future<Output = Result<R, CallError>>,
{
    match call.await {
        Ok(pending) => pending.await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

impl<T, S> LocalQuery<Publish<T>, Cx<S, TopicApi<T>>> for Publisher<T>
where
    T: Topic,
    S: Silo,
    Cx<S, TopicApi<T>>: LocalMessenger<StreamApi<T>, Publish<T>>,
{
    async fn query(&self, request: Publish<T>, cx: &mut Cx<S, TopicApi<T>>) -> Result<(), NoReply> {
        let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
        let sent = LocalMessenger::send(cx, &stream, request).await;
        sent.map_err(|_undelivered| NoReply)
    }
}

impl<T, S> Query<Publish<T>, Cx<S, TopicApi<T>>> for Publisher<T>
where
    T: Topic<Key: Send + Sync, Item: Send>,
    S: Silo + Sync,
    Cx<S, TopicApi<T>>: Messenger<StreamApi<T>, Publish<T>>,
{
    async fn query(&self, request: Publish<T>, cx: &mut Cx<S, TopicApi<T>>) -> Result<(), NoReply> {
        let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
        let sent = Messenger::send(cx, &stream, request).await;
        sent.map_err(|_undelivered| NoReply)
    }
}

impl<T: Topic> Stream<T> {
    /// Enlist `subscribers` if the fanout said that items `reached` them.
    fn enlist_reached(
        &mut self,
        subscribers: SubscriberType,
        reached: Result<bool, CallError>,
    ) -> Result<(), NoReply> {
        if !reached? {
            return Err(NoReply);
        }
        self.enlist(subscribers);
        Ok(())
    }

    /// What the fanout is asked for `item`: nothing without subscribers.
    fn spread(&self, item: T::Item) -> Option<Spread<T>> {
        (!self.types.is_empty()).then(|| Spread {
            item,
            types: self.types.clone(),
        })
    }
}

impl<T, S> LocalHandle<Enlist, Cx<S, StreamApi<T>>> for Stream<T>
where
    T: Topic,
    S: Silo,
    Cx<S, StreamApi<T>>: LocalOnSilo<FanoutApi<T>, Reaches>,
{
    async fn handle(
        &mut self,
        Enlist(subscribers): Enlist,
        cx: &mut Cx<S, StreamApi<T>>,
    ) -> Result<(), NoReply> {
        let stream = cx.id().key().clone();
        let reached = LocalOnSilo::call_on_silo(cx, &stream, Reaches(subscribers)).await;
        self.enlist_reached(subscribers, reached)
    }
}

impl<T, S> Handle<Enlist, Cx<S, StreamApi<T>>> for Stream<T>
where
    T: Topic<Key: Send + Sync>,
    S: Silo + Sync,
    Cx<S, StreamApi<T>>: OnSilo<FanoutApi<T>, Reaches>,
{
    async fn handle(
        &mut self,
        Enlist(subscribers): Enlist,
        cx: &mut Cx<S, StreamApi<T>>,
    ) -> Result<(), NoReply> {
        let stream = cx.id().key().clone();
        let reached = OnSilo::call_on_silo(cx, &stream, Reaches(subscribers)).await;
        self.enlist_reached(subscribers, reached)
    }
}

impl<T: Topic, S: Silo> LocalHandle<Delist, Cx<S, StreamApi<T>>> for Stream<T> {
    fn handle(
        &mut self,
        Delist(subscribers): Delist,
        _: &mut Cx<S, StreamApi<T>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.delist(subscribers);
        ready(Ok(()))
    }
}

impl<T: Topic, S: Silo> Handle<Delist, Cx<S, StreamApi<T>>> for Stream<T> {
    fn handle(
        &mut self,
        Delist(subscribers): Delist,
        _: &mut Cx<S, StreamApi<T>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.delist(subscribers);
        ready(Ok(()))
    }
}

impl<T, S> LocalQuery<Publish<T>, Cx<S, StreamApi<T>>> for Stream<T>
where
    T: Topic,
    S: Silo,
    Cx<S, StreamApi<T>>: LocalOnSilo<FanoutApi<T>, Spread<T>>,
{
    async fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, StreamApi<T>>,
    ) -> Result<(), NoReply> {
        if let Some(spread) = self.spread(item) {
            let stream = cx.id().key().clone();
            let _fanout_gone = LocalOnSilo::call_on_silo(cx, &stream, spread).await;
        }
        Ok(())
    }
}

impl<T, S> Query<Publish<T>, Cx<S, StreamApi<T>>> for Stream<T>
where
    T: Topic<Key: Send + Sync, Item: Send>,
    S: Silo + Sync,
    Cx<S, StreamApi<T>>: OnSilo<FanoutApi<T>, Spread<T>>,
{
    async fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, StreamApi<T>>,
    ) -> Result<(), NoReply> {
        if let Some(spread) = self.spread(item) {
            let stream = cx.id().key().clone();
            let _fanout_gone = OnSilo::call_on_silo(cx, &stream, spread).await;
        }
        Ok(())
    }
}

/// The task offering `item` to `subscribers`, the grain of a stream for one
/// type of subscriber this silo knows.
struct Forwarding<S: Silo, T: Topic, J: Receives<R>, R: Delivery<T>> {
    silo: &'static S,
    subscribers: GrainId<SubscribersApi<T, J, R>>,
    item: T::Item,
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
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            subscribers,
            item,
        } = self;
        #[cfg(feature = "tracing")]
        let span = crate::trace::detached::<SubscribersApi<T, J, R>, S>(
            silo,
            subscribers.key(),
            <Publish<T> as Message>::NAME,
        );
        let forwarding = async move {
            let to = addressee::<SubscribersApi<T, J, R>, Publish<T>>();
            insist(silo, to, || {
                let key = subscribers.key().clone();
                let deadline = Some(until(silo, None));
                let item = Publish(item.clone());
                let asked = Sending::<F>::attempt::<S, SubscribersApi<T, J, R>, _>(
                    silo, deadline, key, item,
                );
                async move { confirmed(asked.await.map_err(|(_item, loss)| loss)?).await }
            })
            .await;
        };
        #[cfg(feature = "tracing")]
        let forwarding = tracing::Instrument::instrument(forwarding, span);
        forwarding
    }
}

impl<S, T, J, R> Makes<Forwarding<S, T, J, R>> for Shared
where
    S: SharedRoute<SubscribersApi<T, J, R>>,
    T: Topic<Key: Hash + Send + Sync, Item: Clone + Send + Sync>,
    J: Receives<R>,
    R: Delivery<T>,
    Anywhere: Awaits<S, SubscribersApi<T, J, R>, Publish<T>>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    fn task(job: Forwarding<S, T, J, R>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// The grain of a stream for one type of subscriber, which the [`Fanout`] of
/// a silo `S` passes the items of topic `T` on to in tasks of flavour `F`:
/// what [`Fanout::knowing`] and [`TopicBuilder::subscriber`] ask of a type.
///
/// Every [`Subscribers`] grain whose interface `S` routes is one, when the
/// key of the topic is [`Hash`], its item is [`Clone`] and the codec of the
/// silo encodes both. For [`Shared`](crate::Shared), what the topic and the
/// silo hold must be `Send` too. There is nothing to implement.
pub trait Forwards<T: Topic, S: Silo, F: Flavor> {
    /// The task offering `item` of `stream` to the grain of that stream.
    fn forward(silo: &'static S, stream: T::Key, item: T::Item) -> F::Boxed<()>;
}

impl<F, S, T, J, R> Forwards<T, S, F> for Subscribers<T, J, R>
where
    F: Makes<Forwarding<S, T, J, R>>,
    S: Silo,
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
    fn forward(silo: &'static S, stream: T::Key, item: T::Item) -> F::Boxed<()> {
        F::task(Forwarding {
            silo,
            subscribers: GrainId::new(stream),
            item,
        })
    }
}

/// The task handing `item` to the grain `to` of the stream encoded as `key`,
/// for a type of subscriber this silo does not know, on the silo the
/// directory names for it: a request whose reply confirms it, offered as
/// often as the silo's delivery attempts allow.
struct HandingOver<S: Silo, T> {
    silo: &'static S,
    to: Addressee,
    key: BufferOf<S>,
    item: BufferOf<S>,
    topic: PhantomData<fn() -> T>,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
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
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            to,
            key,
            item,
            #[cfg(feature = "tracing")]
            span,
            ..
        } = self;
        let (interface, version, _) = to;
        let handing = insist(silo, to, move || {
            let called = Sending::<F>::call_unrouted::<S, Publish<T>>(
                silo,
                (interface, version),
                key.clone(),
                item.clone(),
            );
            async move { confirmed(called.await?).await }
        });
        #[cfg(feature = "tracing")]
        let handing = tracing::Instrument::instrument(handing, span);
        handing
    }
}

impl<S: SharedSilo, T: Topic> Makes<HandingOver<S, T>> for Shared {
    fn task(job: HandingOver<S, T>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<T: Topic, S: Silo, K> Fanout<T, S, K> {
    /// [`knowing`](Fanout::knowing), for the flavour `F` whose tasks are `K`.
    fn know<F, J, R>(mut self) -> Self
    where
        F: Flavor<Boxed<()> = K>,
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
    fn reaches(&self, silo: &'static S, subscribers: SubscriberType) -> bool {
        silo.network().is_some() || self.types.contains_key(&subscribers.interface)
    }

    /// Start a task for each type in `spread`, passing its item on to the
    /// subscribers of `stream`.
    async fn spread<F>(&self, silo: &'static S, stream: T::Key, Spread { item, types }: Spread<T>)
    where
        F: Flavor<Boxed<()> = K> + Starts<S> + Makes<HandingOver<S, T>>,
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
                silo,
                to,
                key: key.clone(),
                item: item.clone(),
                topic: PhantomData,
                #[cfg(feature = "tracing")]
                span: crate::trace::detached_to(
                    silo,
                    subscribers.interface,
                    &stream,
                    <Publish<T> as Message>::NAME,
                ),
            });
            F::pass_on(silo, to, handing).await;
        }
    }
}

impl<T: Topic, S: Silo> Fanout<T, S, LocalTask> {
    /// Also know the subscribers of interface `J` that receive items as
    /// message `R`.
    #[must_use]
    pub fn knowing<J, R>(self) -> Self
    where
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>: Forwards<T, S, Local>,
    {
        self.know::<Local, J, R>()
    }
}

impl<T: Topic, S: Silo> Fanout<T, S, SendTask> {
    /// Also know the subscribers of interface `J` that receive items as
    /// message `R`.
    #[must_use]
    pub fn knowing<J, R>(self) -> Self
    where
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>: Forwards<T, S, Shared>,
    {
        self.know::<Shared, J, R>()
    }
}

impl<T: Topic, S: Silo> LocalQuery<Reaches, Cx<S, FanoutApi<T>>> for Fanout<T, S, LocalTask> {
    fn query(
        &self,
        Reaches(subscribers): Reaches,
        cx: &mut Cx<S, FanoutApi<T>>,
    ) -> impl Future<Output = Result<bool, NoReply>> {
        ready(Ok(self.reaches(cx.silo(), subscribers)))
    }
}

impl<T: Topic, S: Silo> Query<Reaches, Cx<S, FanoutApi<T>>> for Fanout<T, S, SendTask> {
    fn query(
        &self,
        Reaches(subscribers): Reaches,
        cx: &mut Cx<S, FanoutApi<T>>,
    ) -> impl Future<Output = Result<bool, NoReply>> + Send {
        ready(Ok(self.reaches(cx.silo(), subscribers)))
    }
}

impl<T, S> LocalQuery<Spread<T>, Cx<S, FanoutApi<T>>> for Fanout<T, S, LocalTask>
where
    T: Topic<Item: Clone>,
    S: Route<SpawnApi<LocalTask>>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    async fn query(&self, spread: Spread<T>, cx: &mut Cx<S, FanoutApi<T>>) -> Result<(), NoReply> {
        let stream = cx.id().key().clone();
        self.spread::<Local>(cx.silo(), stream, spread).await;
        Ok(())
    }
}

impl<T, S> Query<Spread<T>, Cx<S, FanoutApi<T>>> for Fanout<T, S, SendTask>
where
    T: Topic<Key: Send + Sync, Item: Clone + Send>,
    S: SharedRoute<SpawnApi<SendTask>>,
    CodecOf<S>: Encode<T::Key> + Encode<Publish<T>>,
{
    async fn query(&self, spread: Spread<T>, cx: &mut Cx<S, FanoutApi<T>>) -> Result<(), NoReply> {
        let stream = cx.id().key().clone();
        self.spread::<Shared>(cx.silo(), stream, spread).await;
        Ok(())
    }
}

/// The task sending `item` as message `M` to each of `subscribers`, all at
/// once.
struct Delivering<S: Silo, T: Topic, J: GrainInterface, M: Delivery<T>> {
    silo: &'static S,
    subscribers: Vec<(J::Key, M::Context)>,
    item: T::Item,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
}

impl<F, S, T, J, M> Job<F> for Delivering<S, T, J, M>
where
    F: Crosses<S> + flavor::Reaches<J, S, Mail<J, S>>,
    S: Route<J>,
    T: Topic<Item: Clone>,
    J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
    M: Delivery<T> + Message<Reply: Send>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            subscribers,
            item,
            #[cfg(feature = "tracing")]
            span,
        } = self;
        let deliveries = async move {
            let item = &item;
            let deliver_one = |(subscriber, context): (J::Key, M::Context)| {
                let subscriber = GrainId::<J>::new(subscriber);
                #[cfg(feature = "tracing")]
                let span = crate::trace::detached::<J, S>(silo, subscriber.key(), M::NAME);
                let delivering = insist(silo, addressee::<J, M>(), move || {
                    let delivery = M::from((context.clone(), item.clone()));
                    let key = subscriber.key().clone();
                    let asked = Sending::<F>::attempt::<S, J, _>(silo, None, key, delivery);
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
        let deliveries = tracing::Instrument::instrument(deliveries, span);
        deliveries
    }
}

impl<S, T, J, M> Makes<Delivering<S, T, J, M>> for Shared
where
    S: SharedRoute<J>,
    T: Topic<Item: Clone + Send + Sync>,
    J: Receives<M>
        + GrainInterface<Key: Hash + Send + Sync, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
    M: Delivery<T, Context: Send + Sync> + Message<Reply: Send> + Send,
{
    fn task(job: Delivering<S, T, J, M>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// The task that runs `first` and hands `others` to the silo's spawner,
/// running itself those the spawner does not take in time, all at once: none
/// of them waits for another.
struct SharingOut<F: Flavor, S: Silo> {
    silo: &'static S,
    first: F::Boxed<()>,
    others: Vec<F::Boxed<()>>,
}

impl<F: Starts<S>, S: Silo> Job<F> for SharingOut<F, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            first,
            others,
        } = self;
        let sharing = join_all(others.into_iter().map(|task| async move {
            let timeout = silo.config().spawn_timeout;
            if let Err(task) = F::spawn(silo, timeout, task).await {
                task.await;
            }
        }));
        async move {
            join(first, sharing).await;
        }
    }
}

impl<S: SharedRoute<SpawnApi<SendTask>>> Makes<SharingOut<Self, S>> for Shared {
    fn task(job: SharingOut<Self, S>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<T: Topic, J: Receives<M>, M: Delivery<T>> Subscribers<T, J, M> {
    /// Hand `item`, for every subscriber, to one task.
    fn publish<F, S>(
        &self,
        item: &T::Item,
        cx: &Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> + use<F, S, T, J, M>
    where
        F: Starts<S> + Makes<Delivering<S, T, J, M>> + Makes<SharingOut<F, S>>,
        S: Silo,
        T::Item: Clone,
    {
        let silo = cx.silo();
        let per_task = silo.config().deliveries_per_task.limit();
        let mut tasks =
            self.subscribers
                .chunks(per_task.unwrap_or(usize::MAX))
                .map(|subscribers| {
                    F::task(Delivering {
                        silo,
                        subscribers: subscribers.to_vec(),
                        item: item.clone(),
                        #[cfg(feature = "tracing")]
                        span: crate::trace::detached::<SubscribersApi<T, J, M>, S>(
                            silo,
                            cx.id().key(),
                            M::NAME,
                        ),
                    })
                });
        let first = tasks.next();
        let others: Vec<F::Boxed<()>> = tasks.collect();
        let deadline = until(silo, cx.deadline());
        async move {
            let Some(first) = first else {
                return Ok(());
            };
            let task = if others.is_empty() {
                first
            } else {
                F::task(SharingOut {
                    silo,
                    first,
                    others,
                })
            };
            let left = deadline.saturating_sub(silo.binding().now());
            if left.is_zero() {
                return Err(NoReply);
            }
            let patience = silo
                .config()
                .spawn_timeout
                .map_or(left, |wait| wait.min(left));
            let spawned = F::spawn(silo, Some(patience), task).await;
            spawned.map_err(|_spawner_full| NoReply)
        }
    }
}

impl<T, S, J, M> LocalHandle<Subscribe<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M>
where
    T: Topic,
    S: Silo,
    J: Receives<M>,
    M: Delivery<T>,
    Cx<S, SubscribersApi<T, J, M>>: LocalCaller<StreamApi<T>, Enlist>,
{
    async fn handle(
        &mut self,
        Subscribe {
            subscriber,
            context,
        }: Subscribe<J::Key, M::Context>,
        cx: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> Result<(), NoReply> {
        let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
        let enlist = Enlist(SubscriberType::of::<T, J, M>());
        replied(LocalCaller::call(cx, &stream, enlist)).await?;
        self.subscribe(subscriber, context);
        Ok(())
    }
}

impl<T, S, J, M> Handle<Subscribe<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M>
where
    T: Topic<Key: Send + Sync>,
    S: Silo + Sync,
    J: Receives<M> + GrainInterface<Key: Send>,
    M: Delivery<T, Context: Send>,
    Cx<S, SubscribersApi<T, J, M>>: Caller<StreamApi<T>, Enlist>,
{
    async fn handle(
        &mut self,
        Subscribe {
            subscriber,
            context,
        }: Subscribe<J::Key, M::Context>,
        cx: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> Result<(), NoReply> {
        let stream = GrainId::<StreamApi<T>>::new(cx.id().key().clone());
        let enlist = Enlist(SubscriberType::of::<T, J, M>());
        replied(Caller::call(cx, &stream, enlist)).await?;
        self.subscribe(subscriber, context);
        Ok(())
    }
}

impl<T, S, J, M> LocalHandle<Unsubscribe<J::Key>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M>
where
    T: Topic,
    S: Silo,
    J: Receives<M>,
    M: Delivery<T>,
{
    fn handle(
        &mut self,
        Unsubscribe { subscriber }: Unsubscribe<J::Key>,
        _: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.unsubscribe(&subscriber);
        ready(Ok(()))
    }
}

impl<T, S, J, M> Handle<Unsubscribe<J::Key>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M>
where
    T: Topic,
    S: Silo,
    J: Receives<M> + GrainInterface<Key: Send>,
    M: Delivery<T, Context: Send>,
{
    fn handle(
        &mut self,
        Unsubscribe { subscriber }: Unsubscribe<J::Key>,
        _: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.unsubscribe(&subscriber);
        ready(Ok(()))
    }
}

impl<T, S, J, M> LocalQuery<Publish<T>, Cx<S, SubscribersApi<T, J, M>>> for Subscribers<T, J, M>
where
    T: Topic<Item: Clone>,
    S: Route<SpawnApi<LocalTask>>,
    J: Receives<M>,
    M: Delivery<T>,
    Local: Makes<Delivering<S, T, J, M>>,
{
    fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.publish::<Local, S>(&item, cx)
    }
}

impl<T, S, J, M> Query<Publish<T>, Cx<S, SubscribersApi<T, J, M>>> for Subscribers<T, J, M>
where
    T: Topic<Item: Clone>,
    S: SharedRoute<SpawnApi<SendTask>>,
    J: Receives<M> + GrainInterface<Key: Send + Sync>,
    M: Delivery<T, Context: Send + Sync>,
    Shared: Makes<Delivering<S, T, J, M>>,
{
    fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.publish::<Shared, S>(&item, cx)
    }
}

impl<S, I, T, J, R> LocalSubscriptions<T, J, R> for Cx<S, I>
where
    S: Silo,
    I: GrainInterface,
    T: Topic,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Delivery<T>,
    Self: LocalCaller<SubscribersApi<T, J, R>, Subscribe<J::Key, R::Context>>
        + LocalCaller<SubscribersApi<T, J, R>, Unsubscribe<J::Key>>,
{
    fn subscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> {
        let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream.clone());
        let subscribe = Subscribe {
            subscriber: subscriber.key().clone(),
            context: context.clone(),
        };
        async move {
            let outcome = replied(LocalCaller::call(self, &subscribers, subscribe)).await;
            outcome.map_err(|error| Undelivered::new(context, error))
        }
    }

    fn unsubscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
    ) -> impl Future<Output = Result<(), Undelivered<()>>> {
        let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream.clone());
        let unsubscribe = Unsubscribe {
            subscriber: subscriber.key().clone(),
        };
        async move {
            let outcome = replied(LocalCaller::call(self, &subscribers, unsubscribe)).await;
            outcome.map_err(|error| Undelivered::new((), error))
        }
    }
}

impl<S, I, T, J, R> Subscriptions<T, J, R> for Cx<S, I>
where
    S: Silo + Sync,
    I: GrainInterface,
    T: Topic<Key: Send + Sync>,
    J: Receives<R> + GrainInterface<Key: Send, Placement: Remote>,
    R: Delivery<T, Context: Send>,
    Self: Send
        + Caller<SubscribersApi<T, J, R>, Subscribe<J::Key, R::Context>>
        + Caller<SubscribersApi<T, J, R>, Unsubscribe<J::Key>>,
{
    fn subscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> + Send {
        let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream.clone());
        let subscribe = Subscribe {
            subscriber: subscriber.key().clone(),
            context: context.clone(),
        };
        async move {
            let outcome = replied(Caller::call(self, &subscribers, subscribe)).await;
            outcome.map_err(|error| Undelivered::new(context, error))
        }
    }

    fn unsubscribe(
        &mut self,
        stream: &T::Key,
        subscriber: &GrainId<J>,
    ) -> impl Future<Output = Result<(), Undelivered<()>>> + Send {
        let subscribers = GrainId::<SubscribersApi<T, J, R>>::new(stream.clone());
        let unsubscribe = Unsubscribe {
            subscriber: subscriber.key().clone(),
        };
        async move {
            let outcome = replied(Caller::call(self, &subscribers, unsubscribe)).await;
            outcome.map_err(|error| Undelivered::new((), error))
        }
    }
}

/// The builder of a topic whose `H` is followed by the hosts `X`.
type With<'b, T, S, K, P, H, X> = TopicBuilder<'b, T, S, K, P, <H as Append<X>>::Appended>;

impl<'b, T: Topic, S: Silo, K, P, H> TopicBuilder<'b, T, S, K, P, H> {
    /// Let the fanout know the subscribers of interface `J` that receive
    /// items as message `R`, which `hosts` serve.
    fn hosting<F, J, R, X>(self, hosts: X) -> With<'b, T, S, K, P, H, X>
    where
        F: Flavor<Boxed<()> = K>,
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>: Forwards<T, S, F>,
        H: Append<X>,
    {
        let Self {
            boot,
            stores,
            fanout,
            publisher,
            streams,
            config,
            subscribers,
        } = self;
        TopicBuilder {
            boot,
            stores,
            fanout: fanout.know::<F, J, R>(),
            publisher,
            streams,
            config,
            subscribers: subscribers.append(hosts),
        }
    }

    /// Host the fanout in flavour `F`, and return every host.
    fn finish_in<F>(self) -> H::Prepended
    where
        F: Flavor,
        Fanout<T, S, K>: PinsAll<S, F, Interface = FanoutApi<T>>,
        H: Prepend<TopicHosts<T, S>>,
    {
        let topic = TopicHosts {
            fanout: self
                .fanout
                .pin_all(self.boot, self.config, <FanoutApi<T>>::NAME),
            publisher: self.publisher,
            streams: self.streams,
        };
        self.subscribers.prepend(topic)
    }
}

pub(crate) mod shared {
    use super::*;
    use crate::activation::shared::HostVirtual;
    use crate::activation::shared::PinAll;
    use crate::activation::shared::host_stored;

    /// The hosts of the subscribers of interface `J` to topic `T`, and of
    /// their store.
    type HostsOf<T, S, J, R> =
        Stored<Subscribers<T, J, R>, S, <Subscribers<T, J, R> as HostVirtual<S>>::Mail>;

    /// Host the publisher and the streams of topic `T`, storing the streams
    /// and the subscribers added later in the grains `stores` hands out. Add
    /// each type of subscriber with [`subscriber`](TopicBuilder::subscriber),
    /// then [`finish`](TopicBuilder::finish) to host the fanout.
    pub fn topic<T, S, P>(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, SendTask, P>
    where
        T: Topic,
        S: Silo,
        Publisher<T>: PinAll<S, Interface = TopicApi<T>>,
        Stream<T>: HostVirtual<
                S,
                Interface = StreamApi<T>,
                Mail = <StreamApi<T> as GrainInterface>::Request,
            >,
        P: Stores<Stream<T>, Grain: PinAll<S, Interface = StoreApi<Stream<T>>>>,
    {
        TopicBuilder {
            publisher: Publisher::default().hosted(boot, config.publisher),
            streams: host_stored::<Stream<T>, S, &P>(boot, config.streams, &stores),
            boot,
            stores,
            fanout: Fanout::default(),
            config: config.fanout,
            subscribers: (),
        }
    }

    impl<'b, T: Topic, S: Silo, P, H> TopicBuilder<'b, T, S, SendTask, P, H> {
        /// Host the subscribers of interface `J` that receive items as
        /// message `R`, and let the fanout know them.
        pub fn subscriber<J, R>(
            self,
            config: StoredConfig,
        ) -> With<'b, T, S, SendTask, P, H, HostsOf<T, S, J, R>>
        where
            J: Receives<R>,
            R: Delivery<T>,
            Subscribers<T, J, R>:
                Forwards<T, S, Shared> + HostVirtual<S, Interface = SubscribersApi<T, J, R>>,
            P: Stores<
                    Subscribers<T, J, R>,
                    Grain: PinAll<S, Interface = StoreApi<Subscribers<T, J, R>>>,
                >,
            H: Append<HostsOf<T, S, J, R>>,
        {
            let hosts = host_stored::<Subscribers<T, J, R>, S, &P>(self.boot, config, &self.stores);
            self.hosting::<Shared, J, R, _>(hosts)
        }

        /// Host the fanout, which knows every type of subscriber added, and
        /// return the hosts of the topic followed by those of each type of
        /// subscriber, in the order they were added: the hosts of the topic
        /// alone without subscribers, a pair with one type, and so on.
        pub fn finish(self) -> <H as Prepend<TopicHosts<T, S>>>::Prepended
        where
            Fanout<T, S, SendTask>: PinAll<S, Interface = FanoutApi<T>>,
            H: Prepend<TopicHosts<T, S>>,
        {
            self.finish_in::<Shared>()
        }
    }
}

pub(crate) mod local {
    use super::*;
    use crate::activation::local::HostVirtual;
    use crate::activation::local::PinAll;
    use crate::activation::local::host_stored;

    /// The hosts of the subscribers of interface `J` to topic `T`, and of
    /// their store.
    type HostsOf<T, S, J, R> =
        Stored<Subscribers<T, J, R>, S, <Subscribers<T, J, R> as HostVirtual<S>>::Mail>;

    /// [`shared::topic`](crate::shared::topic), for a topic whose grains stay
    /// on the current thread.
    pub fn topic<T, S, P>(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, LocalTask, P>
    where
        T: Topic,
        S: Silo,
        Publisher<T>: PinAll<S, Interface = TopicApi<T>>,
        Stream<T>: HostVirtual<
                S,
                Interface = StreamApi<T>,
                Mail = <StreamApi<T> as GrainInterface>::Request,
            >,
        P: Stores<Stream<T>, Grain: PinAll<S, Interface = StoreApi<Stream<T>>>>,
    {
        TopicBuilder {
            publisher: Publisher::default().hosted(boot, config.publisher),
            streams: host_stored::<Stream<T>, S, &P>(boot, config.streams, &stores),
            boot,
            stores,
            fanout: Fanout::default(),
            config: config.fanout,
            subscribers: (),
        }
    }

    impl<'b, T: Topic, S: Silo, P, H> TopicBuilder<'b, T, S, LocalTask, P, H> {
        /// Host the subscribers of interface `J` that receive items as
        /// message `R`, and let the fanout know them.
        pub fn subscriber<J, R>(
            self,
            config: StoredConfig,
        ) -> With<'b, T, S, LocalTask, P, H, HostsOf<T, S, J, R>>
        where
            J: Receives<R>,
            R: Delivery<T>,
            Subscribers<T, J, R>:
                Forwards<T, S, Local> + HostVirtual<S, Interface = SubscribersApi<T, J, R>>,
            P: Stores<
                    Subscribers<T, J, R>,
                    Grain: PinAll<S, Interface = StoreApi<Subscribers<T, J, R>>>,
                >,
            H: Append<HostsOf<T, S, J, R>>,
        {
            let hosts = host_stored::<Subscribers<T, J, R>, S, &P>(self.boot, config, &self.stores);
            self.hosting::<Local, J, R, _>(hosts)
        }

        /// Host the fanout, which knows every type of subscriber added, and
        /// return the hosts of the topic followed by those of each type of
        /// subscriber, in the order they were added: the hosts of the topic
        /// alone without subscribers, a pair with one type, and so on.
        pub fn finish(self) -> <H as Prepend<TopicHosts<T, S>>>::Prepended
        where
            Fanout<T, S, LocalTask>: PinAll<S, Interface = FanoutApi<T>>,
            H: Prepend<TopicHosts<T, S>>,
        {
            self.finish_in::<Local>()
        }
    }
}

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
