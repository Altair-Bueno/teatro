//! Handing out an item that an outside source keeps: once the roster is
//! read, every subscriber on it is offered the item, in the future of whoever
//! hands it out.

use alloc::boxed::Box;
use core::future::Future;
use core::hash::Hash;

use teatro::Anywhere;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::runtime::Encode;
use teatro::system::Delivery;
use teatro::system::Roster;
use teatro::system::SubscribersApi;
use teatro::system::Topic;

use super::Subscribers;
use super::subscribers::Delivering;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::CodecOf;
use crate::cluster::Sends;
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
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Mail;

/// The message asking who the subscribers of one type are.
type RosterOf<T, J, R> = Roster<<J as GrainInterface>::Key, <R as Delivery<T>>::Context>;

/// How handing out an item ended: what
/// [`shared::hand_out`](crate::shared::hand_out) and
/// [`local::hand_out`](crate::local::hand_out) tell whoever keeps the item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[must_use = "an item to hand out again is lost unless its source keeps it"]
pub enum HandedOut {
    /// Every subscriber on the roster answered, or was given up after
    /// [`delivery_attempts`](crate::SiloConfig::delivery_attempts) and
    /// [reported](Silo::undelivered). The source may forget the item.
    Done,
    /// The roster could not be read. Nobody was handed the item and nothing
    /// was reported: the source keeps the item and hands it out again later. A
    /// roster that can never be read, such as one too large for a frame between
    /// silos, ends like this every time, so whoever keeps the item should trace
    /// an item that keeps coming back.
    Again,
}

/// The grain keeping the subscribers of one type, whose roster a silo `S`
/// reads to hand out items of topic `T` in futures of flavour `F`: what
/// [`shared::hand_out`](crate::shared::hand_out) and
/// [`local::hand_out`](crate::local::hand_out) ask of a type.
///
/// Every [`Subscribers<T, J, R>`](Subscribers) is one, when `S` routes both
/// [`SubscribersApi<T, J, R>`](SubscribersApi) and `J`, the key of the topic
/// and that of `J` are [`Hash`], the item is [`Clone`], and the codec of the
/// silo encodes and decodes what crosses silos: the key of the topic, the
/// [`Roster`] and its answer, and `R` and its reply. For
/// [`Shared`](crate::Shared), what the topic, the subscribers and the silo
/// hold must be `Send` too. There is nothing to implement.
pub trait HandsOut<T: Topic, S: Silo, F: Flavor> {
    /// The future handing `item` of `stream` out to its subscribers.
    fn hand_out(silo: &SiloHandle<S>, stream: T::Key, item: T::Item) -> F::Boxed<HandedOut>;
}

impl<F, S, T, J, R> HandsOut<T, S, F> for Subscribers<T, J, R>
where
    F: Makes<HandingOut<S, T, J, R>, HandedOut>,
    S: Silo,
    T: Topic,
    J: Receives<R>,
    R: Delivery<T>,
{
    fn hand_out(silo: &SiloHandle<S>, stream: T::Key, item: T::Item) -> F::Boxed<HandedOut> {
        let subscribers = GrainId::new(stream);
        #[cfg(feature = "tracing")]
        let span = crate::trace::detached::<SubscribersApi<T, J, R>, S>(
            silo,
            subscribers.key(),
            <R as Message>::NAME,
        );
        F::task(HandingOut {
            subscribers,
            item,
            #[cfg(feature = "tracing")]
            span,
            silo: silo.waiting(),
        })
    }
}

/// The future asking `subscribers`, the grain of a stream for one type of
/// subscriber, who they are, and then offering each of them `item`.
struct HandingOut<S: Silo, T: Topic, J: Receives<R>, R: Delivery<T>> {
    subscribers: GrainId<SubscribersApi<T, J, R>>,
    item: T::Item,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
    silo: Waiting<S>,
}

impl<F, S, T, J, R> Job<F> for HandingOut<S, T, J, R>
where
    F: Crosses<S> + flavor::Reaches<SubscribersApi<T, J, R>, S, Mail<SubscribersApi<T, J, R>, S>>,
    S: Route<SubscribersApi<T, J, R>>,
    T: Topic<Key: Hash>,
    J: Receives<R> + GrainInterface<Key: Send>,
    R: Delivery<T, Context: Send>,
    Anywhere: Awaits<S, SubscribersApi<T, J, R>, RosterOf<T, J, R>>,
    CodecOf<S>: Encode<T::Key> + Encode<RosterOf<T, J, R>>,
    Delivering<S, T, J, R>: Job<F, Output = bool>,
{
    type Output = HandedOut;

    fn run(self) -> impl Future<Output = HandedOut> + 'static {
        let Self {
            subscribers,
            item,
            #[cfg(feature = "tracing")]
            span,
            silo,
        } = self;
        async move {
            let Some(silo) = silo.hold() else {
                return HandedOut::Again;
            };
            let silo = &silo;
            let asking = async move {
                let deadline = Some(until::<S>(silo, None));
                let key = subscribers.key().clone();
                let asked = Sending::<F>::attempt::<S, SubscribersApi<T, J, R>, _>(
                    silo,
                    deadline,
                    key,
                    Roster::default(),
                );
                asked.await.ok()?.reply(silo).await.ok()
            };
            #[cfg(feature = "tracing")]
            let asking = tracing::Instrument::instrument(asking, span.clone());
            let Some(subscribers) = asking.await else {
                return HandedOut::Again;
            };
            let delivering = Delivering {
                subscribers,
                item,
                #[cfg(feature = "tracing")]
                span,
                silo: silo.waiting(),
            };
            let _taken_or_reported = Job::<F>::run(delivering).await;
            HandedOut::Done
        }
    }
}

impl<S, T, J, R> Makes<HandingOut<S, T, J, R>, HandedOut> for Shared
where
    S: SharedRoute<SubscribersApi<T, J, R>> + SharedRoute<J>,
    T: Topic<Key: Hash + Send + Sync, Item: Clone + Send + Sync>,
    J: Receives<R>
        + GrainInterface<Key: Hash + Send + Sync, Placement: Sends<S, J, R> + Awaits<S, J, R>>,
    R: Delivery<T, Context: Send + Sync> + Message<Reply: Send> + Send,
    Anywhere: Awaits<S, SubscribersApi<T, J, R>, RosterOf<T, J, R>>,
    CodecOf<S>: Encode<T::Key> + Encode<RosterOf<T, J, R>>,
{
    fn task(job: HandingOut<S, T, J, R>) -> Self::Boxed<HandedOut> {
        Box::pin(Job::<Self>::run(job))
    }
}

pub(super) mod shared {
    use super::Delivery;
    use super::Future;
    use super::HandedOut;
    use super::HandsOut;
    use super::Receives;
    use super::Shared;
    use super::Silo;
    use super::SiloHandle;
    use super::Subscribers;
    use super::Topic;

    /// Hand `item` of `stream` out to the subscribers of interface `J` that
    /// receive it as message `R`, for a source that keeps the item until this
    /// says [`HandedOut::Done`].
    ///
    /// Asks the [`Subscribers`] grain of `stream`, on whichever silo holds it,
    /// who is subscribed, once. Then offers the item to all of them at once,
    /// each up to [`delivery_attempts`](crate::SiloConfig::delivery_attempts)
    /// times, so without a limit there it goes on until the last one answered.
    /// A stream without subscribers is done at once.
    ///
    /// The attempts run in the returned future, which needs no
    /// [spawner](teatro::system::SpawnApi) and ends after the last of them.
    /// Dropping it stops them and reports nothing: some subscribers may have
    /// heard the item. Hand it out again then, as after
    /// [`HandedOut::Again`]. So a subscriber may hear an item more than once.
    ///
    /// A drain of the silo does not wait for this future. Let it end, or drop
    /// it, before the silo drains: attempts that the drain refuses count too,
    /// so an item may be given up that the source could still have handed out
    /// later.
    ///
    /// A silo that does not learn of its fence in time may answer with an
    /// outdated roster, as [what is promised](crate#what-is-promised) says of
    /// any grain. Whoever subscribed since then does not hear the item, though
    /// this says [`HandedOut::Done`].
    pub fn hand_out<T, J, R, S>(
        silo: &SiloHandle<S>,
        stream: T::Key,
        item: T::Item,
    ) -> impl Future<Output = HandedOut> + Send + 'static
    where
        T: Topic,
        J: Receives<R>,
        R: Delivery<T>,
        S: Silo,
        Subscribers<T, J, R>: HandsOut<T, S, Shared>,
    {
        <Subscribers<T, J, R> as HandsOut<T, S, Shared>>::hand_out(silo, stream, item)
    }
}

pub(super) mod local {
    use super::Delivery;
    use super::Future;
    use super::HandedOut;
    use super::HandsOut;
    use super::Local;
    use super::Receives;
    use super::Silo;
    use super::SiloHandle;
    use super::Subscribers;
    use super::Topic;

    /// [`shared::hand_out`](crate::shared::hand_out), for a silo whose grains
    /// stay on the current thread.
    ///
    /// A drain of the silo does not wait for this future either. Let it end, or
    /// drop it, before the silo drains: attempts that the drain refuses count
    /// too, so an item may be given up that the source could still have handed
    /// out later.
    pub fn hand_out<T, J, R, S>(
        silo: &SiloHandle<S>,
        stream: T::Key,
        item: T::Item,
    ) -> impl Future<Output = HandedOut> + 'static
    where
        T: Topic,
        J: Receives<R>,
        R: Delivery<T>,
        S: Silo,
        Subscribers<T, J, R>: HandsOut<T, S, Local>,
    {
        <Subscribers<T, J, R> as HandsOut<T, S, Local>>::hand_out(silo, stream, item)
    }
}
