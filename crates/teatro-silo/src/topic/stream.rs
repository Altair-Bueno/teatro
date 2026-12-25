//! The grains an item passes on its way to the fanout: the publisher of each
//! silo, and the stream.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Encode;
use teatro::system::Delist;
use teatro::system::Enlist;
use teatro::system::Publish;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscriberType;
use teatro::system::Topic;
use teatro::system::TopicApi;

use super::FanoutApi;
use super::Reaches;
use super::Spread;
use crate::activation::Activation;
use crate::activation::PinnedLoop;
use crate::backlog::Backlog;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::cluster::CodecOf;
use crate::cluster::Replies;
use crate::cluster::Sends;
use crate::context::Cx;
use crate::context::ask;
use crate::delivery::Delivery;
use crate::flavor;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Moving;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;

/// The silo's client of the cluster's topic backend for publishers: hands
/// every item published on a stream of `T` to that stream's [`Stream`].
/// Pin one on each silo, serving every key.
#[derive_where(Default, Debug)]
#[derive_where(skip_inner(Debug))]
#[derive(LocalDispatch)]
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
#[derive(LocalDispatch)]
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
    T: Topic<Key: Hash>,
    S: Route<StreamApi<T>>,
    S::Flavor: flavor::Reaches<StreamApi<T>, S, Mail<StreamApi<T>, S>>
        + Crosses<S>
        + Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>,
    Anywhere: Sends<S, StreamApi<T>, Publish<T>>,
{
    async fn query(&self, request: Publish<T>, cx: &mut Cx<S, TopicApi<T>>) -> Result<(), NoReply> {
        let (silo, deadline, stream) = (cx.silo(), cx.deadline(), cx.id().key().clone());
        let sent =
            Delivery::<S::Flavor>::send::<S, StreamApi<T>, _>(silo, deadline, stream, request);
        sent.await.map_err(|_undelivered| NoReply)
    }
}

impl<T, S> Makes<PinnedLoop<Publisher<T>, S>> for Shared
where
    T: Topic<Key: Hash + Send + Sync, Item: Send>,
    S: Silo<Flavor = Self> + SharedRoute<StreamApi<T>>,
    Anywhere: Sends<S, StreamApi<T>, Publish<T>> + Replies<S, TopicApi<T>, Publish<T>>,
    Backlog<TopicApi<T>, S, <TopicApi<T> as GrainInterface>::Request>: Send,
{
    fn task(job: PinnedLoop<Publisher<T>, S>) -> SendTask {
        Box::pin(Job::<Local>::run(job))
    }
}

impl<T, S> LocalHandle<Enlist, Cx<S, StreamApi<T>>> for Stream<T>
where
    T: Topic<Key: Hash>,
    S: Route<FanoutApi<T>>,
    S::Flavor: flavor::Reaches<FanoutApi<T>, S, Mail<FanoutApi<T>, S>> + Crosses<S>,
{
    async fn handle(
        &mut self,
        Enlist(subscribers): Enlist,
        cx: &mut Cx<S, StreamApi<T>>,
    ) -> Result<(), NoReply> {
        let (silo, deadline, stream) = (cx.silo(), cx.deadline(), cx.id().key().clone());
        let reaches = Reaches(subscribers);
        let asked =
            Delivery::<S::Flavor>::call::<S, FanoutApi<T>, _>(silo, deadline, stream, reaches);
        if !ask(asked).await? {
            return Err(NoReply);
        }
        self.enlist(subscribers);
        Ok(())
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

impl<T, S> LocalQuery<Publish<T>, Cx<S, StreamApi<T>>> for Stream<T>
where
    T: Topic<Key: Hash>,
    S: Route<FanoutApi<T>>,
    S::Flavor: flavor::Reaches<FanoutApi<T>, S, Mail<FanoutApi<T>, S>> + Crosses<S>,
{
    async fn query(
        &self,
        Publish(item): Publish<T>,
        cx: &mut Cx<S, StreamApi<T>>,
    ) -> Result<(), NoReply> {
        if self.types.is_empty() {
            return Ok(());
        }
        let (silo, deadline, stream) = (cx.silo(), cx.deadline(), cx.id().key().clone());
        let types = self.types.clone();
        let spread = Spread { item, types };
        let asked =
            Delivery::<S::Flavor>::call::<S, FanoutApi<T>, _>(silo, deadline, stream, spread);
        let _fanout_gone = ask(asked).await;
        Ok(())
    }
}

impl<T, S> Makes<Activation<Stream<T>, S>> for Shared
where
    T: Topic<Key: Hash + Send + Sync, Item: Send>,
    S: Silo<Flavor = Self>
        + Route<StreamApi<T>, Mail = <StreamApi<T> as GrainInterface>::Request>
        + SharedRoute<StreamApi<T>>
        + SharedRoute<StoreApi<Stream<T>>>
        + SharedRoute<FanoutApi<T>>,
    CodecOf<S>: Encode<()>,
{
    fn task(job: Activation<Stream<T>, S>) -> SendTask {
        Box::pin(Job::<Moving>::run(job))
    }
}
