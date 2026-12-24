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
//! A [`Stream`] keeps a type of subscriber until told to
//! [`Delist`](teatro::system::Delist) it. Until then, every item costs all its
//! attempts, and a report, for a type that no silo serves any more.
//!
//! A backend that keeps the items of a topic outside the cluster needs only
//! the [`Subscribers`], marked [`Sourced`], which
//! [`shared::sourced`](crate::shared::sourced) or
//! [`local::sourced`](crate::local::sourced) hosts beside a grain of its own
//! that serves [`TopicApi`]. It hands each item out with
//! [`shared::hand_out`](crate::shared::hand_out) or
//! [`local::hand_out`](crate::local::hand_out), and keeps it until that says
//! [`HandedOut::Done`].
//!
//! Streams and subscribers are saved through the silo's stores like any other
//! virtual grain, with or without a network, so subscriptions last as long as
//! those stores keep them.
//!
//! Grains subscribe through [`LocalSubscriptions`](teatro::system::LocalSubscriptions)
//! or [`Subscriptions`](teatro::system::Subscriptions) on their context, which
//! message the [`Subscribers`] grain of their type.

mod fanout;
mod hand_out;
mod offer;
mod sourced;
mod stream;
mod subscribers;

use core::fmt;

pub use fanout::Fanout;
pub use fanout::FanoutApi;
pub use fanout::Forwards;
pub use fanout::Reaches;
pub use fanout::Spread;
pub use hand_out::HandedOut;
pub use hand_out::HandsOut;
pub use sourced::SourcedBuilder;
pub use sourced::SourcedHosts;
pub use sourced::given_up;
pub use stream::Publisher;
pub use stream::Stream;
pub use subscribers::Enlists;
pub use subscribers::Sourced;
pub use subscribers::Subscribers;
use teatro::GrainInterface;
use teatro::Receives;
use teatro::system::Delivery;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;

use crate::activation::HostsVirtual;
use crate::activation::PinsAll;
use crate::activation::stored;
use crate::binding::Silo;
use crate::config::HostConfig;
use crate::flavor::Flavor;
use crate::flavor::FlavorTask;
use crate::host::Boot;
use crate::host::Host;
use crate::stored::Stored;
use crate::stored::StoredConfig;
use crate::stored::Stores;
use crate::tuple::Append;
use crate::tuple::Prepend;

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

/// The builder of a topic whose `H` is followed by the hosts of the
/// subscribers of interface `J` that receive items as message `R`.
type With<'b, T, S, K, P, H, J, R> =
    TopicBuilder<'b, T, S, K, P, <H as Append<HostsOf<T, S, K, J, R>>>::Appended>;

/// The hosts of the subscribers of interface `J` to topic `T`, and of their
/// store.
type HostsOf<T, S, K, J, R> = Stored<
    Subscribers<T, J, R>,
    S,
    <Subscribers<T, J, R> as HostsVirtual<S, <K as FlavorTask>::Flavor>>::Mail,
>;

impl<'b, T: Topic, S: Silo, K: FlavorTask, P, H> TopicBuilder<'b, T, S, K, P, H> {
    /// Host the subscribers of interface `J` that receive items as message
    /// `R`, and let the fanout know them.
    pub fn subscriber<J, R>(self, config: StoredConfig) -> With<'b, T, S, K, P, H, J, R>
    where
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>: Forwards<T, S, K::Flavor>
            + HostsVirtual<S, K::Flavor, Interface = SubscribersApi<T, J, R>>,
        P: Stores<
                Subscribers<T, J, R>,
                Grain: PinsAll<S, K::Flavor, Interface = StoreApi<Subscribers<T, J, R>>>,
            >,
        H: Append<HostsOf<T, S, K, J, R>>,
    {
        let hosts =
            stored::<K::Flavor, Subscribers<T, J, R>, S, &P>(self.boot, config, &self.stores);
        TopicBuilder {
            boot: self.boot,
            stores: self.stores,
            fanout: self.fanout.knowing::<J, R>(),
            publisher: self.publisher,
            streams: self.streams,
            config: self.config,
            subscribers: self.subscribers.append(hosts),
        }
    }

    /// Host the fanout, which knows every type of subscriber added, and
    /// return the hosts of the topic followed by those of each type of
    /// subscriber, in the order they were added: the hosts of the topic
    /// alone without subscribers, a pair with one type, and so on.
    pub fn finish(self) -> H::Prepended
    where
        Fanout<T, S, K>: PinsAll<S, K::Flavor, Interface = FanoutApi<T>>,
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

/// A topic that flavour `F` hosts on silo `S` with the stores `P` hands out,
/// as [`shared::topic`](crate::shared::topic) and
/// [`local::topic`](crate::local::topic) do: the bound that lets code generic
/// over the topic or the silo call them.
///
/// Every [`Topic`] is one whose [`Publisher`] and stores `F` pins on `S`, and
/// whose [`Stream`]s it hosts there. There is nothing to implement.
pub trait HostsTopic<S: Silo, F: Flavor, P>: Topic + Sized {
    /// Host the publisher and the streams of the topic.
    fn topic(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, Self, S, F::Boxed<()>, P>;
}

impl<T, S, F, P> HostsTopic<S, F, P> for T
where
    T: Topic,
    S: Silo,
    F: Flavor,
    Publisher<T>: PinsAll<S, F, Interface = TopicApi<T>>,
    Stream<T>: HostsVirtual<
            S,
            F,
            Interface = StreamApi<T>,
            Mail = <StreamApi<T> as GrainInterface>::Request,
        >,
    P: Stores<Stream<T>, Grain: PinsAll<S, F, Interface = StoreApi<Stream<T>>>>,
{
    fn topic(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, F::Boxed<()>, P> {
        TopicBuilder {
            publisher: Publisher::default().pin_all(boot, config.publisher, <TopicApi<T>>::NAME),
            streams: stored::<F, Stream<T>, S, &P>(boot, config.streams, &stores),
            boot,
            stores,
            fanout: Fanout::default(),
            config: config.fanout,
            subscribers: (),
        }
    }
}

pub(crate) mod shared {
    use super::Boot;
    use super::HostsTopic;
    use super::Silo;
    use super::TopicBuilder;
    use super::TopicConfig;
    pub use super::hand_out::shared::hand_out;
    pub use super::sourced::shared::sourced;
    use crate::binding::SendTask;
    use crate::flavor::Shared;

    /// Host the publisher and the streams of topic `T`, storing the streams
    /// and the subscribers added later in the grains `stores` hands out. Add
    /// each type of subscriber with [`subscriber`](TopicBuilder::subscriber),
    /// then [`finish`](TopicBuilder::finish) to host the fanout.
    pub fn topic<T: HostsTopic<S, Shared, P>, S: Silo, P>(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, SendTask, P> {
        T::topic(boot, config, stores)
    }
}

pub(crate) mod local {
    use super::Boot;
    use super::HostsTopic;
    use super::Silo;
    use super::TopicBuilder;
    use super::TopicConfig;
    pub use super::hand_out::local::hand_out;
    pub use super::sourced::local::sourced;
    use crate::binding::LocalTask;
    use crate::flavor::Local;

    /// [`shared::topic`](crate::shared::topic), for a topic whose grains stay
    /// on the current thread.
    pub fn topic<T: HostsTopic<S, Local, P>, S: Silo, P>(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, LocalTask, P> {
        T::topic(boot, config, stores)
    }
}
