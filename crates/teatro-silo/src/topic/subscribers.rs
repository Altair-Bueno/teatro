//! The subscribers of one type to a stream: who they are, the tasks that send
//! each of them an item, and how a grain becomes one.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use futures_util::StreamExt as _;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::stream::FuturesUnordered;
use teatro::Activation as _;
use teatro::CallError;
use teatro::Caller;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalCaller;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Receives;
use teatro::Remote;
use teatro::Undelivered;
use teatro::Virtual;
use teatro::system::Delivery;
use teatro::system::Enlist;
use teatro::system::LocalSubscriptions;
use teatro::system::Publish;
use teatro::system::Roster;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Topic;
use teatro::system::Unsubscribe;

use super::offer::Starts;
use super::offer::addressee;
use super::offer::confirmed;
use super::offer::insist;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::Sends;
use crate::context::Cx;
use crate::delivery::Delivery as Sending;
use crate::delivery::until;
use crate::flavor;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::host::ChannelsOf;
use crate::host::Mail;
use crate::host::finished;

/// The mark of [`Subscribers`] of a topic with a [`Stream`](super::Stream):
/// a grain that subscribes enlists its type there first, so that the stream
/// hands the type its items.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Enlists {}

/// The mark of [`Subscribers`] of a topic whose items an outside source
/// keeps, which hands them out itself: they enlist nowhere, as no
/// [`Stream`](super::Stream) serves the topic. See
/// [`shared::sourced`](crate::shared::sourced).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Sourced {}

/// The subscribers of interface `J` to one stream of topic `T` that receive
/// items as message `R`: the state of the virtual grain behind
/// [`SubscribersApi`].
///
/// `E` says what the grain does before it takes a subscriber, and whoever
/// hosts it chooses: [`Enlists`], the default, or [`Sourced`]. Their stored
/// form is the same, so a topic may change from one to the other and keep its
/// subscribers. After a change to [`Enlists`] those of a stream hear nothing
/// until one of them subscribes again, which enlists the type for all of them.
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
pub struct Subscribers<T: Topic, J: GrainInterface, R: Delivery<T>, E = Enlists> {
    subscribers: Vec<(J::Key, R::Context)>,
    #[cfg_attr(feature = "serde", serde(skip))]
    enlisting: PhantomData<fn() -> E>,
}

impl<T: Topic, J: GrainInterface, R: Delivery<T>, E> Subscribers<T, J, R, E> {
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

impl<T: Topic, J: GrainInterface, R: Delivery<T>, E> fmt::Debug for Subscribers<T, J, R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.subscribers.iter().map(|(subscriber, _)| subscriber))
            .finish()
    }
}

impl<T: Topic, J: Receives<R>, R: Delivery<T>, E: 'static> Grain for Subscribers<T, J, R, E> {
    type Interface = SubscribersApi<T, J, R>;
    type Error = NoReply;
}

impl<T: Topic, J: Receives<R>, R: Delivery<T>, E: 'static> Virtual for Subscribers<T, J, R, E> {}

/// The task sending `item` as message `M` to each of `subscribers`, all at
/// once, which says whether all of them took it.
pub(super) struct Delivering<S: Silo, T: Topic, J: GrainInterface, M: Delivery<T>> {
    pub(super) silo: &'static S,
    pub(super) subscribers: Vec<(J::Key, M::Context)>,
    pub(super) item: T::Item,
    #[cfg(feature = "tracing")]
    pub(super) span: tracing::Span,
}

impl<F, S, T, J, M> Job<F> for Delivering<S, T, J, M>
where
    F: Crosses<S> + flavor::Reaches<J, S, Mail<J, S>>,
    S: Route<J>,
    T: Topic<Item: Clone>,
    J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
    M: Delivery<T> + Message<Reply: Send>,
{
    type Output = bool;

    fn run(self) -> impl Future<Output = bool> + 'static {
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
                    let deliveries = subscribers.into_iter().map(deliver_one);
                    let deliveries: FuturesUnordered<_> = deliveries.collect();
                    deliveries.fold(true, |all, took| ready(all && took)).await
                }
            }
        };
        #[cfg(feature = "tracing")]
        let deliveries = tracing::Instrument::instrument(deliveries, span);
        deliveries
    }
}

impl<S, T, J, M> Makes<Delivering<S, T, J, M>, bool> for Shared
where
    S: SharedRoute<J>,
    T: Topic<Item: Clone + Send + Sync>,
    J: Receives<M>
        + GrainInterface<Key: Hash + Send + Sync, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
    M: Delivery<T, Context: Send + Sync> + Message<Reply: Send> + Send,
{
    fn task(job: Delivering<S, T, J, M>) -> Self::Boxed<bool> {
        Box::pin(Job::<Self>::run(job))
    }
}

/// The task that runs `first` and hands `others` to the silo's spawner,
/// running itself those the spawner does not take in time, all at once: none
/// of them waits for another. It ends after all of them, so that a drain that
/// counted it waits also for those handed on since. It says whether all it ran
/// itself were taken; the others tell the spawner.
struct SharingOut<F: Flavor, S: Silo> {
    silo: &'static S,
    first: F::Boxed<bool>,
    others: Vec<F::Boxed<bool>>,
}

impl<F: Starts<S>, S: Silo> Job<F> for SharingOut<F, S> {
    type Output = bool;

    fn run(self) -> impl Future<Output = bool> + 'static {
        let Self {
            silo,
            first,
            others,
        } = self;
        let (ends, ended) = ChannelsOf::<S>::channel(Capacity::ONE);
        let sharing = join_all(others.into_iter().map(|task| {
            let ends = Some(ends.clone());
            async move {
                let timeout = silo.config().spawn_timeout;
                match F::spawn(silo, timeout, task, ends).await {
                    Ok(()) => true,
                    Err(task) => task.await,
                }
            }
        }));
        drop(ends);
        async move {
            let (first, others) = join(first, sharing).await;
            finished::<S>(ended).await;
            first && others.into_iter().all(|took| took)
        }
    }
}

impl<S: SharedRoute<SpawnApi<SendTask>>> Makes<SharingOut<Self, S>, bool> for Shared {
    fn task(job: SharingOut<Self, S>) -> Self::Boxed<bool> {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<T: Topic, J: Receives<M>, M: Delivery<T>, E: 'static> Subscribers<T, J, M, E> {
    /// Hand `item`, for every subscriber, to one task.
    fn publish<F, S>(
        &self,
        item: &T::Item,
        cx: &Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> + use<F, S, T, J, M, E>
    where
        F: Starts<S> + Makes<Delivering<S, T, J, M>, bool> + Makes<SharingOut<F, S>, bool>,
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
        let others: Vec<F::Boxed<bool>> = tasks.collect();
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
            let spawned = F::spawn(silo, Some(patience), task, None).await;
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

impl<T, S, J, M> LocalHandle<Subscribe<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, Sourced>
where
    T: Topic,
    S: Silo,
    J: Receives<M>,
    M: Delivery<T>,
{
    fn handle(
        &mut self,
        Subscribe {
            subscriber,
            context,
        }: Subscribe<J::Key, M::Context>,
        _: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.subscribe(subscriber, context);
        ready(Ok(()))
    }
}

impl<T, S, J, M> Handle<Subscribe<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, Sourced>
where
    T: Topic,
    S: Silo,
    J: Receives<M> + GrainInterface<Key: Send>,
    M: Delivery<T, Context: Send>,
{
    fn handle(
        &mut self,
        Subscribe {
            subscriber,
            context,
        }: Subscribe<J::Key, M::Context>,
        _: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.subscribe(subscriber, context);
        ready(Ok(()))
    }
}

impl<T, S, J, M, E> LocalHandle<Unsubscribe<J::Key>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, E>
where
    T: Topic,
    S: Silo,
    J: Receives<M>,
    M: Delivery<T>,
    E: 'static,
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

impl<T, S, J, M, E> Handle<Unsubscribe<J::Key>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, E>
where
    T: Topic,
    S: Silo,
    J: Receives<M> + GrainInterface<Key: Send>,
    M: Delivery<T, Context: Send>,
    E: 'static,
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

impl<T, S, J, M, E> LocalQuery<Publish<T>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, E>
where
    T: Topic<Item: Clone>,
    S: Route<SpawnApi<LocalTask>>,
    J: Receives<M>,
    M: Delivery<T>,
    Local: Makes<Delivering<S, T, J, M>, bool>,
    E: 'static,
{
    fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.publish::<Local, S>(&item, cx)
    }
}

impl<T, S, J, M, E> Query<Publish<T>, Cx<S, SubscribersApi<T, J, M>>> for Subscribers<T, J, M, E>
where
    T: Topic<Item: Clone>,
    S: SharedRoute<SpawnApi<SendTask>>,
    J: Receives<M> + GrainInterface<Key: Send + Sync>,
    M: Delivery<T, Context: Send + Sync>,
    Shared: Makes<Delivering<S, T, J, M>, bool>,
    E: 'static,
{
    fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.publish::<Shared, S>(&item, cx)
    }
}

impl<T, S, J, M, E> LocalQuery<Roster<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, E>
where
    T: Topic,
    S: Silo,
    J: Receives<M>,
    M: Delivery<T>,
    E: 'static,
{
    fn query(
        &self,
        _: Roster<J::Key, M::Context>,
        _: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<Vec<(J::Key, M::Context)>, NoReply>> {
        ready(Ok(self.subscribers.clone()))
    }
}

impl<T, S, J, M, E> Query<Roster<J::Key, M::Context>, Cx<S, SubscribersApi<T, J, M>>>
    for Subscribers<T, J, M, E>
where
    T: Topic,
    S: Silo,
    J: Receives<M> + GrainInterface<Key: Send + Sync>,
    M: Delivery<T, Context: Send + Sync>,
    E: 'static,
{
    fn query(
        &self,
        _: Roster<J::Key, M::Context>,
        _: &mut Cx<S, SubscribersApi<T, J, M>>,
    ) -> impl Future<Output = Result<Vec<(J::Key, M::Context)>, NoReply>> + Send {
        ready(Ok(self.subscribers.clone()))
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
