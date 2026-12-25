//! Parts that host a topic with its subscribers.

use core::marker::PhantomData;

use derive_where::derive_where;
use duplicate::duplicate;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Receives;
use teatro::system;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::TopicApi;

use super::Keeps;
use super::Part;
use super::Pinned;
use crate::binding::Flavor;
use crate::binding::Silo;
use crate::config::HostConfig;
use crate::host;
use crate::host::Append;
use crate::host::Boot;
use crate::host::Host;
use crate::host::HostsVirtual;
use crate::host::PinsAll;
use crate::stored::StoredConfig;
use crate::topic;
use crate::topic::Fanout;
use crate::topic::FanoutApi;
use crate::topic::Forwards;
use crate::topic::Publisher;
use crate::topic::SourcedBuilder;
use crate::topic::SourcedHosts;
use crate::topic::Stream;
use crate::topic::Subscribers;
use crate::topic::TopicBuilder;
use crate::topic::TopicConfig;
use crate::topic::TopicHosts;
use crate::topic::topic_by;
use crate::tuple::Prepend;

/// Grains of interface `J` that hear a topic as message `R`: what
/// `J with R` in a `topic` or `sourced` field stands for.
#[derive_where(Debug, Clone, Copy, Default)]
pub struct Subscriber<J, R>(PhantomData<fn() -> (J, R)>);

/// A topic, its streams and its subscribers, for a `topic` field: opened as
/// [`topic`](crate::shared::topic) does.
///
/// `L` lists the types of [`Subscriber`], each paired with the rest of the
/// list, and `()` ends it. [`silo!`](crate::silo!) writes it.
#[derive_where(Debug, Clone; P)]
pub struct Topic<T, P, L = ()> {
    stores: P,
    config: TopicConfig,
    subscribers: StoredConfig,
    types: PhantomData<fn() -> (T, L)>,
}

impl<T, P, L> Topic<T, P, L> {
    /// The topic, its streams and subscribers stored where `stores` says.
    pub fn new(stores: P) -> Self {
        Self {
            stores,
            config: TopicConfig::default(),
            subscribers: StoredConfig::default(),
            types: PhantomData,
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub fn with(self, config: TopicConfig) -> Self {
        Self { config, ..self }
    }

    /// The same with the settings of `subscribers` for the hosts of each type
    /// of subscriber.
    #[must_use]
    pub fn subscribers(self, subscribers: StoredConfig) -> Self {
        Self {
            subscribers,
            ..self
        }
    }
}

impl<T, S, F, P, L> Part<S, F> for Topic<T, P, L>
where
    T: system::Topic,
    S: Silo,
    F: Flavor,
    P: Keeps<S, F, Stream<T>>,
    L: Subscribes<T, S, F, P>,
    L::Hosts: Prepend<TopicHosts<T, S>>,
    Publisher<T>: PinsAll<S, F, Interface = TopicApi<T>>,
    Stream<T>: HostsVirtual<
            S,
            F,
            Interface = StreamApi<T>,
            Mail = <StreamApi<T> as GrainInterface>::Request,
        >,
    Fanout<T, S, F>: PinsAll<S, F, Interface = FanoutApi<T>>,
{
    type Grain = ();
    type Hosted = <L::Hosts as Prepend<TopicHosts<T, S>>>::Prepended;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        let keep = <P as Keeps<S, F, Stream<T>>>::keep;
        let builder = topic_by::<T, S, F, P>(boot, &self.config, self.stores, keep);
        L::subscribe(builder, self.subscribers).finish()
    }
}

/// A topic whose items a source outside the cluster keeps, and its
/// subscribers, for a `sourced` field: opened as
/// [`sourced`](crate::shared::sourced) does.
///
/// `G` takes what grains publish and passes it to the source. `L` lists the
/// subscribers as for [`Topic`].
#[derive_where(Debug, Clone; G, P)]
pub struct Sourced<T, G, P, L = ()> {
    publisher: G,
    stores: P,
    config: HostConfig,
    subscribers: StoredConfig,
    types: PhantomData<fn() -> (T, L)>,
}

impl<T, G, P, L> Sourced<T, G, P, L> {
    /// The topic that `publisher` publishes to, its subscribers stored where
    /// `stores` says.
    pub fn new(publisher: G, stores: P) -> Self {
        Self {
            publisher,
            stores,
            config: HostConfig::default(),
            subscribers: StoredConfig::default(),
            types: PhantomData,
        }
    }

    /// The same with the settings of `config` for the publisher.
    #[must_use]
    pub fn with(self, config: HostConfig) -> Self {
        Self { config, ..self }
    }

    /// The same with the settings of `subscribers` for the hosts of each type
    /// of subscriber.
    #[must_use]
    pub fn subscribers(self, subscribers: StoredConfig) -> Self {
        Self {
            subscribers,
            ..self
        }
    }
}

impl<T, S, F, G, P, L> Part<S, F> for Sourced<T, G, P, L>
where
    T: system::Topic,
    S: Silo,
    F: Flavor,
    G: Grain<Interface = TopicApi<T>>,
    Pinned<G>: Part<S, F, Hosted = Host<TopicApi<T>, S>>,
    L: SubscribesSourced<T, S, F, P>,
    L::Hosts: Prepend<SourcedHosts<T, S>>,
{
    type Grain = G;
    type Hosted = <L::Hosts as Prepend<SourcedHosts<T, S>>>::Prepended;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        let publisher = Part::<S, F>::open(Pinned::new(self.publisher).with(self.config), boot);
        let builder = SourcedBuilder::new(boot, publisher, self.stores);
        L::subscribe(builder, self.subscribers).finish()
    }
}

duplicate! {
    [
        Lists               Builder          kept                                    forwards;
        [Subscribes]        [TopicBuilder]   [Subscribers<T, J, R>]                  [Forwards<T, S, F>];
        [SubscribesSourced] [SourcedBuilder] [Subscribers<T, J, R, topic::Sourced>]  [Sized];
    ]
    /// A list of types of [`Subscriber`], which the builder of a topic takes
    /// one after the other. `H` are the hosts of those it took before.
    #[doc(hidden)]
    pub trait Lists<T: system::Topic, S: Silo, F: Flavor, P, H = ()> {
        /// The hosts of all of them, after `H`.
        type Hosts;

        /// Host them.
        fn subscribe(
            builder: Builder<'_, T, S, F, P, H>,
            config: StoredConfig,
        ) -> Builder<'_, T, S, F, P, Self::Hosts>;
    }

    impl<T: system::Topic, S: Silo, F: Flavor, P, H> Lists<T, S, F, P, H> for () {
        type Hosts = H;

        fn subscribe(
            builder: Builder<'_, T, S, F, P, H>,
            _: StoredConfig,
        ) -> Builder<'_, T, S, F, P, H> {
            builder
        }
    }

    impl<T, S, F, P, H, J, R, L> Lists<T, S, F, P, H> for (Subscriber<J, R>, L)
    where
        T: system::Topic,
        S: Silo,
        F: Flavor,
        J: Receives<R>,
        R: system::Delivery<T>,
        kept: forwards + HostsVirtual<S, F, Interface = SubscribersApi<T, J, R>>,
        P: Keeps<S, F, kept>,
        H: Append<host::Stored<kept, S, <kept as HostsVirtual<S, F>>::Mail>>,
        L: Lists<T, S, F, P, H::Appended>,
    {
        type Hosts = L::Hosts;

        fn subscribe(
            builder: Builder<'_, T, S, F, P, H>,
            config: StoredConfig,
        ) -> Builder<'_, T, S, F, P, L::Hosts> {
            let keep = <P as Keeps<S, F, kept>>::keep;
            L::subscribe(builder.subscriber_by::<J, R>(config, keep), config)
        }
    }
}
