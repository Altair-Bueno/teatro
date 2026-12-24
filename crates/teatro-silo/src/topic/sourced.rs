//! Hosting the subscribers of a topic whose items an outside source keeps,
//! beside the grain that publishes to that source.

use core::fmt;
use core::marker::PhantomData;

use teatro::Accepts;
use teatro::Message;
use teatro::Receives;
use teatro::system::Delivery;
use teatro::system::StoreApi;
use teatro::system::SubscribersApi;
use teatro::system::Topic;
use teatro::system::TopicApi;

use super::Sourced;
use super::Subscribers;
use super::offer::addressee;
use crate::binding::Silo;
use crate::cluster::Loss;
use crate::delivery::report;
use crate::flavor::Local;
use crate::flavor::Shared;
use crate::host::Boot;
use crate::host::Host;
use crate::stored::Stored;
use crate::stored::StoredConfig;
use crate::stored::Stores;
use crate::tuple::Append;
use crate::tuple::Prepend;

/// Report to [`Silo::undelivered`] that the grain of interface `I` running
/// this turn gave message `M` up for `loss`.
///
/// For a grain that passes a message on to something outside the cluster,
/// such as the one publishing the items of a topic to a stream, when that did
/// not take it. The silo reports a message it never ran, but tells nobody of a
/// one-way message whose turn failed.
///
/// A turn cannot tell a one-way message from a call, so a grain reports both.
/// The caller of a call hears [`NoReply`](teatro::NoReply) as well, once the
/// turn fails.
pub fn given_up<I, M, S>(silo: &'static S, loss: Loss)
where
    I: Accepts<M>,
    M: Message,
    S: Silo,
{
    report(silo, addressee::<I, M>(), loss, None);
}

/// The hosts that serve one topic `T` whose items an outside source keeps,
/// returned by [`SourcedBuilder::finish`] ahead of those of its subscribers.
///
/// A silo holds one as a field, and routes the hosts of the subscribers with
/// the grain they are kept by:
///
/// ```ignore
/// teatro_silo::routes!(Node {
///     sourced Chatter => chatter,
///     stored SubscribersApi<Chatter, ListenerApi, Heard>
///         = Subscribers<Chatter, ListenerApi, Heard, Sourced> => listening,
/// });
/// ```
pub struct SourcedHosts<T: Topic, S: Silo> {
    /// The host of [`TopicApi`], as it was given to
    /// [`shared::sourced`](crate::shared::sourced) or
    /// [`local::sourced`](crate::local::sourced).
    pub publisher: Host<TopicApi<T>, S>,
}

impl<T: Topic, S: Silo> fmt::Debug for SourcedHosts<T, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourcedHosts")
            .field("publisher", &self.publisher)
            .finish()
    }
}

/// A topic whose items an outside source keeps, learning its types of
/// subscriber: see [`shared::sourced`](crate::shared::sourced) and
/// [`local::sourced`](crate::local::sourced).
///
/// Each [`subscriber`](Self::subscriber) hosts one type, with a store from
/// the topic's `P`, in flavour `F`. `H` holds the hosts of the subscribers
/// added so far, as a tuple.
#[must_use = "`finish` returns the hosts to route"]
pub struct SourcedBuilder<'b, T: Topic, S: Silo, F, P, H = ()> {
    boot: &'b mut Boot<S>,
    stores: P,
    publisher: Host<TopicApi<T>, S>,
    subscribers: H,
    flavor: PhantomData<fn() -> F>,
}

impl<T: Topic, S: Silo, F, P, H> fmt::Debug for SourcedBuilder<'_, T, S, F, P, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourcedBuilder")
            .field("publisher", &self.publisher)
            .finish_non_exhaustive()
    }
}

/// The builder of a topic whose `H` is followed by the hosts `X`.
type With<'b, T, S, F, P, H, X> = SourcedBuilder<'b, T, S, F, P, <H as Append<X>>::Appended>;

impl<'b, T: Topic, S: Silo, F, P> SourcedBuilder<'b, T, S, F, P> {
    /// A topic without subscribers yet, published to through `publisher`.
    const fn new(boot: &'b mut Boot<S>, publisher: Host<TopicApi<T>, S>, stores: P) -> Self {
        Self {
            boot,
            stores,
            publisher,
            subscribers: (),
            flavor: PhantomData,
        }
    }
}

impl<'b, T: Topic, S: Silo, F, P, H> SourcedBuilder<'b, T, S, F, P, H> {
    /// Add `hosts`, which serve the subscribers of interface `J` that receive
    /// items as message `R`. The silo does not start if their store ends with
    /// it.
    fn hosting<J, R, X>(self, hosts: X) -> With<'b, T, S, F, P, H, X>
    where
        J: Receives<R>,
        R: Delivery<T>,
        P: Stores<Subscribers<T, J, R, Sourced>>,
        H: Append<X>,
    {
        let Self {
            boot,
            stores,
            publisher,
            subscribers,
            flavor,
        } = self;
        if !stores.outlives_silo() {
            boot.store_ends(J::NAME);
        }
        SourcedBuilder {
            boot,
            stores,
            publisher,
            subscribers: subscribers.append(hosts),
            flavor,
        }
    }

    /// Return the hosts of the topic followed by those of each type of
    /// subscriber, in the order they were added: the hosts of the topic alone
    /// without subscribers, a pair with one type, and so on.
    pub fn finish(self) -> <H as Prepend<SourcedHosts<T, S>>>::Prepended
    where
        H: Prepend<SourcedHosts<T, S>>,
    {
        self.subscribers.prepend(SourcedHosts {
            publisher: self.publisher,
        })
    }
}

pub(super) mod shared {
    use super::Append;
    use super::Boot;
    use super::Delivery;
    use super::Host;
    use super::Receives;
    use super::Shared;
    use super::Silo;
    use super::Sourced;
    use super::SourcedBuilder;
    use super::StoreApi;
    use super::Stored;
    use super::StoredConfig;
    use super::Stores;
    use super::Subscribers;
    use super::SubscribersApi;
    use super::Topic;
    use super::TopicApi;
    use super::With;
    use crate::activation::shared::HostVirtual;
    use crate::activation::shared::PinAll;
    use crate::activation::shared::host_stored;

    /// The hosts of the subscribers of interface `J` to topic `T`, and of
    /// their store.
    type HostsOf<T, S, J, R> = Stored<
        Subscribers<T, J, R, Sourced>,
        S,
        <Subscribers<T, J, R, Sourced> as HostVirtual<S>>::Mail,
    >;

    /// Host the subscribers of topic `T`, whose items a source outside the
    /// cluster keeps, such as a stream of NATS, in the grains `stores` hands
    /// out. Add each type of subscriber with
    /// [`subscriber`](SourcedBuilder::subscriber), then
    /// [`finish`](SourcedBuilder::finish).
    ///
    /// Grains publish and subscribe as with [`topic`](crate::shared::topic).
    /// `publisher` hosts the grain that takes what they publish and passes it
    /// to the source; that grain reports with [`given_up`](crate::given_up)
    /// what the source did not take. No [`Stream`](crate::Stream) keeps the
    /// types of subscriber: whoever reads the source hands each item to each
    /// type with [`hand_out`](crate::shared::hand_out), and lets the source
    /// forget it once that says [`HandedOut::Done`](crate::HandedOut::Done)
    /// for all of them.
    ///
    /// ```ignore
    /// let publisher = shared::pin_all(&mut boot, HostConfig::default(), ToStream::new(&stream));
    /// let (chatter, listening) = shared::sourced(&mut boot, publisher, stores)
    ///     .subscriber::<ListenerApi, Heard>(StoredConfig::default())
    ///     .finish();
    /// ```
    ///
    /// # What the silos must agree on
    ///
    /// All silos of a cluster pick the same backend for a topic. If one hosts
    /// it with [`topic`](crate::shared::topic) and another with this, items
    /// published through one do not come out of the other, and nothing tells.
    ///
    /// All of them use the same store for the subscribers. The source keeps
    /// the items but not who hears them: a list that is lost, or that the
    /// silo holding the grain does not see, has its items forgotten with
    /// nobody having heard them. So a silo whose store
    /// [ends with it](Stores::outlives_silo) does not start:
    /// [`NotStarted::StoreEnds`](crate::NotStarted::StoreEnds). A store in a
    /// file that one silo alone reads outlives that silo and cannot be told
    /// apart: such a silo starts, and loses items once a grain moves.
    ///
    /// # What subscribers hear
    ///
    /// Each item at least once, if the subscriber was on the roster when that
    /// was read, unless the item was given up for it and
    /// [reported](Silo::undelivered). One that subscribes after the roster was
    /// read does not hear that item. Nor does one missing from the outdated
    /// roster of a silo that did not learn of its fence in time, as
    /// [`hand_out`](crate::shared::hand_out) says. When a silo crashes while it
    /// hands an item out, the source has it handed out again, to all
    /// subscribers of the type: those that had it hear it again.
    pub fn sourced<T, S, P>(
        boot: &mut Boot<S>,
        publisher: Host<TopicApi<T>, S>,
        stores: P,
    ) -> SourcedBuilder<'_, T, S, Shared, P>
    where
        T: Topic,
        S: Silo,
    {
        SourcedBuilder::new(boot, publisher, stores)
    }

    impl<'b, T: Topic, S: Silo, P, H> SourcedBuilder<'b, T, S, Shared, P, H> {
        /// Host the subscribers of interface `J` that receive items as
        /// message `R`.
        pub fn subscriber<J, R>(
            self,
            config: StoredConfig,
        ) -> With<'b, T, S, Shared, P, H, HostsOf<T, S, J, R>>
        where
            J: Receives<R>,
            R: Delivery<T>,
            Subscribers<T, J, R, Sourced>: HostVirtual<S, Interface = SubscribersApi<T, J, R>>,
            P: Stores<
                    Subscribers<T, J, R, Sourced>,
                    Grain: PinAll<S, Interface = StoreApi<Subscribers<T, J, R, Sourced>>>,
                >,
            H: Append<HostsOf<T, S, J, R>>,
        {
            let hosts = host_stored::<Subscribers<T, J, R, Sourced>, S, &P>(
                self.boot,
                config,
                &self.stores,
            );
            self.hosting::<J, R, _>(hosts)
        }
    }
}

pub(super) mod local {
    use super::Append;
    use super::Boot;
    use super::Delivery;
    use super::Host;
    use super::Local;
    use super::Receives;
    use super::Silo;
    use super::Sourced;
    use super::SourcedBuilder;
    use super::StoreApi;
    use super::Stored;
    use super::StoredConfig;
    use super::Stores;
    use super::Subscribers;
    use super::SubscribersApi;
    use super::Topic;
    use super::TopicApi;
    use super::With;
    use crate::activation::local::HostVirtual;
    use crate::activation::local::PinAll;
    use crate::activation::local::host_stored;

    /// The hosts of the subscribers of interface `J` to topic `T`, and of
    /// their store.
    type HostsOf<T, S, J, R> = Stored<
        Subscribers<T, J, R, Sourced>,
        S,
        <Subscribers<T, J, R, Sourced> as HostVirtual<S>>::Mail,
    >;

    /// [`shared::sourced`](crate::shared::sourced), for a topic whose grains
    /// stay on the current thread.
    pub fn sourced<T, S, P>(
        boot: &mut Boot<S>,
        publisher: Host<TopicApi<T>, S>,
        stores: P,
    ) -> SourcedBuilder<'_, T, S, Local, P>
    where
        T: Topic,
        S: Silo,
    {
        SourcedBuilder::new(boot, publisher, stores)
    }

    impl<'b, T: Topic, S: Silo, P, H> SourcedBuilder<'b, T, S, Local, P, H> {
        /// Host the subscribers of interface `J` that receive items as
        /// message `R`.
        pub fn subscriber<J, R>(
            self,
            config: StoredConfig,
        ) -> With<'b, T, S, Local, P, H, HostsOf<T, S, J, R>>
        where
            J: Receives<R>,
            R: Delivery<T>,
            Subscribers<T, J, R, Sourced>: HostVirtual<S, Interface = SubscribersApi<T, J, R>>,
            P: Stores<
                    Subscribers<T, J, R, Sourced>,
                    Grain: PinAll<S, Interface = StoreApi<Subscribers<T, J, R, Sourced>>>,
                >,
            H: Append<HostsOf<T, S, J, R>>,
        {
            let hosts = host_stored::<Subscribers<T, J, R, Sourced>, S, &P>(
                self.boot,
                config,
                &self.stores,
            );
            self.hosting::<J, R, _>(hosts)
        }
    }
}
