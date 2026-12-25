//! Hosting the subscribers of a topic whose items an outside source keeps,
//! beside the grain that publishes to that source.

use core::fmt;
use core::marker::PhantomData;

use teatro::Accepts;
use teatro::GrainInterface as _;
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
use crate::activation::HostsVirtual;
use crate::activation::PinsAll;
use crate::activation::stored_by;
use crate::binding::Silo;
use crate::cluster::Loss;
use crate::config::HostConfig;
use crate::delivery::report;
use crate::flavor::Flavor;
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
/// the grain they are kept by, as the example of
/// [`shared::sourced`](crate::shared::sourced) shows.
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

/// The builder of a topic whose `H` is followed by the hosts of the
/// subscribers of interface `J` that receive items as message `R`.
type With<'b, T, S, F, P, H, J, R> =
    SourcedBuilder<'b, T, S, F, P, <H as Append<HostsOf<T, S, F, J, R>>>::Appended>;

/// The hosts of the subscribers of interface `J` to topic `T`, and of their
/// store.
type HostsOf<T, S, F, J, R> = Stored<
    Subscribers<T, J, R, Sourced>,
    S,
    <Subscribers<T, J, R, Sourced> as HostsVirtual<S, F>>::Mail,
>;

impl<'b, T: Topic, S: Silo, F, P> SourcedBuilder<'b, T, S, F, P> {
    /// A topic without subscribers yet, published to through `publisher`.
    pub(crate) const fn new(
        boot: &'b mut Boot<S>,
        publisher: Host<TopicApi<T>, S>,
        stores: P,
    ) -> Self {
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
    /// Host the subscribers of interface `J` that receive items as message
    /// `R`. The silo does not start if their store ends with it.
    pub fn subscriber<J, R>(self, config: StoredConfig) -> With<'b, T, S, F, P, H, J, R>
    where
        F: Flavor,
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R, Sourced>: HostsVirtual<S, F, Interface = SubscribersApi<T, J, R>>,
        P: Stores<
                Subscribers<T, J, R, Sourced>,
                Grain: PinsAll<S, F, Interface = StoreApi<Subscribers<T, J, R, Sourced>>>,
            >,
        H: Append<HostsOf<T, S, F, J, R>>,
    {
        self.subscriber_by::<J, R>(config, |boot, config, store| {
            let name = <StoreApi<Subscribers<T, J, R, Sourced>>>::NAME;
            store.pin_all(boot, config, name)
        })
    }

    /// [`subscriber`](Self::subscriber), whose store `store` hosts.
    pub(crate) fn subscriber_by<J, R>(
        self,
        config: StoredConfig,
        store: impl FnOnce(
            &mut Boot<S>,
            HostConfig,
            <P as Stores<Subscribers<T, J, R, Sourced>>>::Grain,
        ) -> Host<StoreApi<Subscribers<T, J, R, Sourced>>, S>,
    ) -> With<'b, T, S, F, P, H, J, R>
    where
        F: Flavor,
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R, Sourced>: HostsVirtual<S, F, Interface = SubscribersApi<T, J, R>>,
        P: Stores<Subscribers<T, J, R, Sourced>>,
        H: Append<HostsOf<T, S, F, J, R>>,
    {
        let hosts = stored_by(
            self.boot,
            config,
            &self.stores,
            <Subscribers<T, J, R, Sourced> as HostsVirtual<S, F>>::host_virtual,
            store,
        );
        if !self.stores.outlives_silo() {
            self.boot.store_ends(J::NAME);
        }
        SourcedBuilder {
            boot: self.boot,
            stores: self.stores,
            publisher: self.publisher,
            subscribers: self.subscribers.append(hosts),
            flavor: self.flavor,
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
    use super::Boot;
    use super::Host;
    use super::Shared;
    use super::Silo;
    use super::SourcedBuilder;
    use super::Topic;
    use super::TopicApi;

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
    /// The publisher is a pinned grain of your own, `ToSource` here. `Lasting`
    /// stands for a source of stores whose state outlives its silo and that all
    /// silos share, such as the `NatsStore` of teatro-nats:
    ///
    /// ```
    /// # use teatro::LocalDispatch;
    /// # use teatro::grain::{Grain, LocalHandle, LocalQuery, Pinned, Virtual};
    /// # use teatro::messaging::NoReply;
    /// # use teatro::placement::Anywhere;
    /// # use teatro::grain::Activation as _;
    /// # use teatro::system::spawn::SpawnApi;
    /// # use teatro::system::topic::{Delivery, LocalSubscriptions, Publish, SubscribersApi, Topic, TopicApi};
    /// # use teatro_silo::binding::SendTask;
    /// # use teatro_silo::cluster::Standalone;
    /// # use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
    /// # use teatro_silo::lifecycle::Boot;
    /// # use teatro_silo::silo::{Cx, Silo, SiloConfig};
    /// # use teatro_silo::store::{MemoryStore, Stores};
    /// # use teatro_silo::topic::{SourcedHosts, Sourced, Subscribers};
    /// # use teatro_silo::shared;
    /// # use teatro_tokio::Tokio;
    /// # enum Chatter {}
    /// # impl Topic for Chatter {
    /// #     const NAMESPACE: &'static str = "doc.chatter";
    /// #     type Key = u32;
    /// #     type Item = u32;
    /// # }
    /// # #[teatro::interface(name = "doc.listener", version = 1, key = u32, placement = Anywhere,
    /// #     derive(Debug, Clone), mailbox(derive(Debug)))]
    /// # trait ListenerApi {
    /// #     fn listen(stream: u32);
    /// #     #[callback]
    /// #     fn heard(context: u32, item: u32);
    /// # }
    /// # impl From<(u32, u32)> for Heard {
    /// #     fn from((context, item): (u32, u32)) -> Self { Self { context, item } }
    /// # }
    /// # impl Delivery<Chatter> for Heard { type Context = u32; }
    /// # type ListenerCx = Cx<Node, ListenerApi>;
    /// # #[derive(Clone, Default, LocalDispatch)]
    /// # struct Listener;
    /// # impl Grain for Listener { type Interface = ListenerApi; type Error = NoReply; }
    /// # impl Virtual for Listener {}
    /// # impl LocalHandle<Listen, ListenerCx> for Listener {
    /// #     async fn handle(&mut self, Listen { stream }: Listen, cx: &mut ListenerCx) -> Result<(), NoReply> {
    /// #         let me = cx.id().clone();
    /// #         LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, 0)
    /// #             .await
    /// #             .map_err(|_| NoReply)
    /// #     }
    /// # }
    /// # impl LocalHandle<Heard, ListenerCx> for Listener {
    /// #     async fn handle(&mut self, _: Heard, _: &mut ListenerCx) -> Result<(), NoReply> { Ok(()) }
    /// # }
    /// # #[derive(LocalDispatch)]
    /// # struct ToSource;
    /// # impl Grain for ToSource { type Interface = TopicApi<Chatter>; type Error = NoReply; }
    /// # impl Pinned for ToSource {}
    /// # type PublisherCx = Cx<Node, TopicApi<Chatter>>;
    /// # impl LocalQuery<Publish<Chatter>, PublisherCx> for ToSource {
    /// #     async fn query(&self, _: Publish<Chatter>, _: &mut PublisherCx) -> Result<(), NoReply> { Ok(()) }
    /// # }
    /// # /// A store that outlives its silo, as one on a server does.
    /// # struct Lasting;
    /// # impl<G: Virtual> Stores<G> for Lasting where MemoryStore<G>: Default {
    /// #     type Grain = MemoryStore<G>;
    /// #     fn grain(&self) -> MemoryStore<G> { MemoryStore::default() }
    /// # }
    /// struct Node {
    ///     binding: Tokio,
    ///     config: SiloConfig,
    ///     spawner: Host<SpawnApi<SendTask>, Self>,
    ///     listeners: Stored<Listener, Self>,
    ///     chatter: SourcedHosts<Chatter, Self>,
    ///     listening: Stored<Subscribers<Chatter, ListenerApi, Heard, Sourced>, Self>,
    /// }
    /// # impl Silo for Node {
    /// #     type Binding = Tokio;
    /// #     type Flavor = teatro_silo::binding::Shared;
    /// #     type Cluster = Standalone;
    /// #     fn binding(&self) -> &Tokio { &self.binding }
    /// #     fn config(&self) -> &SiloConfig { &self.config }
    /// # }
    ///
    /// teatro_silo::routes!(Node {
    ///     SpawnApi<SendTask> => spawner,
    ///     stored ListenerApi = Listener => listeners,
    ///     sourced Chatter => chatter,
    ///     stored SubscribersApi<Chatter, ListenerApi, Heard>
    ///         = Subscribers<Chatter, ListenerApi, Heard, Sourced> => listening,
    /// });
    /// teatro_silo::tasks!(Node { virtual Listener, pinned ToSource });
    ///
    /// fn node(boot: &mut Boot<Node>, binding: Tokio) -> Node {
    ///     let publisher = shared::pin_all(boot, HostConfig::default(), ToSource);
    ///     let (chatter, listening) = shared::sourced(boot, publisher, Lasting)
    ///         .subscriber::<ListenerApi, Heard>(StoredConfig::default())
    ///         .finish();
    ///     Node {
    ///         binding,
    ///         config: SiloConfig::default(),
    ///         spawner: shared::spawner(boot, HostConfig::default()),
    ///         listeners: shared::host_stored(boot, StoredConfig::default(), Lasting),
    ///         chatter,
    ///         listening,
    ///     }
    /// }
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
    /// [ends with it](crate::Stores::outlives_silo) does not start:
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
}

pub(super) mod local {
    use super::Boot;
    use super::Host;
    use super::Local;
    use super::Silo;
    use super::SourcedBuilder;
    use super::Topic;
    use super::TopicApi;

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
}
