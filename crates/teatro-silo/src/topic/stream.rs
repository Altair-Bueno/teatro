//! The grains an item passes on its way to the fanout: the publisher of each
//! silo, and the stream.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Activation as _;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Messenger;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::Query;
use teatro::Virtual;
use teatro::system::Delist;
use teatro::system::Enlist;
use teatro::system::Publish;
use teatro::system::StreamApi;
use teatro::system::SubscriberType;
use teatro::system::Topic;
use teatro::system::TopicApi;

use super::FanoutApi;
use super::Reaches;
use super::Spread;
use crate::binding::Silo;
use crate::context::Cx;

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
