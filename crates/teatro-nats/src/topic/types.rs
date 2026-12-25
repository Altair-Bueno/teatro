//! The types of subscriber of a topic, as a list known at compile time:
//! `()` for none, and `(L, (J, R))` for those of `L` followed by the grains of
//! interface `J` that receive items as message `R`.

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;

use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::runtime::Fingerprint;
use teatro::system::Delivery;
use teatro::system::StoreApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_silo::Append;
use teatro_silo::Flavor;
use teatro_silo::HandedOut;
use teatro_silo::HandsOut;
use teatro_silo::HostsVirtual;
use teatro_silo::PinsAll;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::Sourced;
use teatro_silo::SourcedBuilder;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::Stores;
use teatro_silo::Subscribers;

/// One type of subscriber, as its consumer is set up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriberType {
    /// The name of its consumer.
    pub(super) consumer: String,
    /// What an operator reads of it.
    pub(super) description: String,
}

impl SubscriberType {
    /// The grains of interface `J` that receive items of `T` as `R`.
    pub(super) fn of<T, J, R>() -> Self
    where
        T: Topic,
        J: Receives<R>,
        R: Delivery<T>,
    {
        let topic = Fingerprint::interface::<TopicApi<T>>().get();
        let subscribers = Fingerprint::interface::<SubscribersApi<T, J, R>>().get();
        Self {
            consumer: format!("{topic:016x}-{subscribers:016x}"),
            description: format!(
                "{} to {} as {}",
                T::NAMESPACE,
                <J as GrainInterface>::NAME,
                <R as Message>::NAME
            ),
        }
    }
}

/// The types of subscriber added to a [`NatsTopicBuilder`](super::NatsTopicBuilder)
/// of topic `T`. There is nothing to implement.
pub trait SubscriberTypes<T: Topic> {
    /// Each type, in the order they were added.
    fn all() -> Vec<SubscriberType>;
}

impl<T: Topic> SubscriberTypes<T> for () {
    fn all() -> Vec<SubscriberType> {
        Vec::new()
    }
}

impl<T, L, J, R> SubscriberTypes<T> for (L, (J, R))
where
    T: Topic,
    L: SubscriberTypes<T>,
    J: Receives<R>,
    R: Delivery<T>,
{
    fn all() -> Vec<SubscriberType> {
        let mut types = L::all();
        types.push(SubscriberType::of::<T, J, R>());
        types
    }
}

/// What hands one item of topic `T` to the subscribers of one type, on a silo
/// `S` of flavour `F`.
pub type HandOutTo<T, S, F> =
    fn(&SiloHandle<S>, <T as Topic>::Key, <T as Topic>::Item) -> <F as Flavor>::Boxed<HandedOut>;

/// The [`SubscriberTypes`] a silo `S` of flavour `F` can hand items to: each
/// one must be what [`HandsOut`] says. There is nothing to implement.
pub trait HandsOutTypes<T: Topic, S: Silo, F: Flavor>: SubscriberTypes<T> {
    /// What hands an item to each type, in the order of
    /// [`SubscriberTypes::all`].
    fn hand_outs() -> Vec<HandOutTo<T, S, F>>;
}

impl<T: Topic, S: Silo, F: Flavor> HandsOutTypes<T, S, F> for () {
    fn hand_outs() -> Vec<HandOutTo<T, S, F>> {
        Vec::new()
    }
}

impl<T, S, F, L, J, R> HandsOutTypes<T, S, F> for (L, (J, R))
where
    T: Topic,
    S: Silo,
    F: Flavor,
    L: HandsOutTypes<T, S, F>,
    J: Receives<R>,
    R: Delivery<T>,
    Subscribers<T, J, R>: HandsOut<T, S, F>,
{
    fn hand_outs() -> Vec<HandOutTo<T, S, F>> {
        let mut types = L::hand_outs();
        types.push(<Subscribers<T, J, R> as HandsOut<T, S, F>>::hand_out);
        types
    }
}

/// The [`SubscriberTypes`] a silo `S` of flavour `F` can host, each with a
/// store from `P`. There is nothing to implement.
pub trait HostsTypes<T: Topic, S: Silo, F, P>: SubscriberTypes<T> {
    /// The hosts of each type, as a tuple.
    type Hosts;

    /// Add each type to `builder`, with the settings `config`.
    fn host(
        builder: SourcedBuilder<'_, T, S, F, P>,
        config: StoredConfig,
    ) -> SourcedBuilder<'_, T, S, F, P, Self::Hosts>;
}

impl<T: Topic, S: Silo, F, P> HostsTypes<T, S, F, P> for () {
    type Hosts = ();

    fn host(
        builder: SourcedBuilder<'_, T, S, F, P>,
        _config: StoredConfig,
    ) -> SourcedBuilder<'_, T, S, F, P> {
        builder
    }
}

/// The hosts of the subscribers of interface `J` to topic `T`, and of their
/// store.
type HostsOf<T, S, F, J, R> = Stored<
    Subscribers<T, J, R, Sourced>,
    S,
    <Subscribers<T, J, R, Sourced> as HostsVirtual<S, F>>::Mail,
>;

impl<T, S, F, P, L, J, R> HostsTypes<T, S, F, P> for (L, (J, R))
where
    T: Topic,
    S: Silo,
    F: Flavor,
    J: Receives<R>,
    R: Delivery<T>,
    Subscribers<T, J, R, Sourced>: HostsVirtual<S, F, Interface = SubscribersApi<T, J, R>>,
    P: Stores<
            Subscribers<T, J, R, Sourced>,
            Grain: PinsAll<S, F, Interface = StoreApi<Subscribers<T, J, R, Sourced>>>,
        >,
    L: HostsTypes<T, S, F, P>,
    L::Hosts: Append<HostsOf<T, S, F, J, R>>,
{
    type Hosts = <L::Hosts as Append<HostsOf<T, S, F, J, R>>>::Appended;

    fn host(
        builder: SourcedBuilder<'_, T, S, F, P>,
        config: StoredConfig,
    ) -> SourcedBuilder<'_, T, S, F, P, Self::Hosts> {
        L::host(builder, config).subscriber::<J, R>(config)
    }
}
