//! Hosting topics: an item published on a stream reaches every grain
//! subscribed to it.
//!
//! This is the cluster's own topic backend, made of ordinary grains, with or
//! without a network. What a [`Topic`] is and how
//! a grain subscribes are on [`teatro::system::topic`].
//!
//! # Host a topic
//!
//! In [`silo!`](crate::silo!), a topic is one field, filled with a
//! [`part::Topic`](crate::part::Topic):
//!
//! ```ignore
//! news: topic News to [ReaderApi with Heard] in MemoryStores,
//! ```
//!
//! It stands for what follows, which you write for a silo of your own.
//!
//! [`shared::topic`] or
//! [`local::topic`] hosts a topic, with one call of
//! [`subscriber`](TopicBuilder::subscriber) for each type of grain that
//! subscribes to it. In [`routes!`](crate::routes), `topic` routes what
//! [`TopicHosts`] holds, and each type of subscriber takes a `stored` route of
//! its own. The silo also hosts a [spawner](teatro::system::spawn::SpawnApi).
//!
//! [`subscriber`](TopicBuilder::subscriber) takes a topic only if its key is
//! [`Hash`](core::hash::Hash), its item is [`Clone`] and the silo's codec
//! encodes both. With [`shared::topic`], what the topic and the silo hold must
//! also be `Send` and `Sync`.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, LocalHandle, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! use teatro::grain::Activation as _;
//! use teatro::system::spawn::SpawnApi;
//! use teatro::system::topic::{Delivery, LocalSubscriptions, Publish, Topic, TopicApi};
//! use teatro::system::topic::SubscribersApi;
//! use teatro_silo::binding::LocalTask;
//! use teatro_silo::cluster::Standalone;
//! use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::local;
//! use teatro_silo::silo::{Client, Cx, Silo, SiloConfig};
//! use teatro_silo::store::MemoryStores;
//! use teatro_silo::topic::{Subscribers, TopicConfig, TopicHosts};
//! use teatro_tokio::TokioLocal;
//!
//! /// Numbers said on streams keyed by number.
//! enum Chatter {}
//!
//! impl Topic for Chatter {
//!     const NAMESPACE: &'static str = "doc.chatter";
//!     type Key = u32;
//!     type Item = u32;
//! }
//!
//! #[teatro::interface(
//!     name = "doc.listener",
//!     version = 1,
//!     key = u32,
//!     placement = Anywhere,
//!     derive(Debug, Clone),
//!     mailbox(derive(Debug)),
//! )]
//! trait ListenerApi {
//!     fn listen(stream: u32);
//!     /// An item of `Chatter`, with the context it was subscribed with.
//!     #[callback]
//!     fn heard(context: u32, item: u32);
//! }
//!
//! impl From<(u32, u32)> for Heard {
//!     fn from((context, item): (u32, u32)) -> Self {
//!         Self { context, item }
//!     }
//! }
//!
//! impl Delivery<Chatter> for Heard {
//!     type Context = u32;
//! }
//!
//! type ListenerCx = Cx<Node, ListenerApi>;
//!
//! #[derive(Clone, Default, LocalDispatch)]
//! struct Listener {
//!     heard: Vec<u32>,
//! }
//!
//! impl Grain for Listener {
//!     type Interface = ListenerApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Listener {}
//!
//! impl LocalHandle<Listen, ListenerCx> for Listener {
//!     async fn handle(&mut self, Listen { stream }: Listen, cx: &mut ListenerCx) -> Result<(), NoReply> {
//!         let me = cx.id().clone();
//!         LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, 0)
//!             .await
//!             .map_err(|_| NoReply)
//!     }
//! }
//!
//! impl LocalHandle<Heard, ListenerCx> for Listener {
//!     async fn handle(&mut self, heard: Heard, _: &mut ListenerCx) -> Result<(), NoReply> {
//!         self.heard.push(heard.item);
//!         Ok(())
//!     }
//! }
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     listeners: Stored<Listener, Self>,
//!     chatter: TopicHosts<Chatter, Self>,
//!     listening: Stored<Subscribers<Chatter, ListenerApi, Heard>, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = TokioLocal;
//!     type Flavor = teatro_silo::binding::Local;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &TokioLocal {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     stored ListenerApi = Listener => listeners,
//!     topic Chatter => chatter,
//!     stored SubscribersApi<Chatter, ListenerApi, Heard>
//!         = Subscribers<Chatter, ListenerApi, Heard> => listening,
//! });
//!
//! fn node(boot: &mut Boot<Node>, binding: TokioLocal) -> Node {
//!     let (chatter, listening) = local::topic(boot, TopicConfig::default(), MemoryStores)
//!         .subscriber::<ListenerApi, Heard>(StoredConfig::default())
//!         .finish();
//!     Node {
//!         binding,
//!         config: SiloConfig::default(),
//!         spawner: local::spawner(boot, HostConfig::default()),
//!         listeners: local::host_stored(boot, StoredConfig::default(), MemoryStores),
//!         chatter,
//!         listening,
//!     }
//! }
//!
//! async fn publish(node: &'static Node) {
//!     let client = Client::new(node);
//!     let _ = client.grain::<TopicApi<Chatter>>(1_u32).request(Publish(7)).await;
//! }
//! ```
//!
//! # What happens to an item
//!
//! - [`Publisher`] serves [`TopicApi`] on each silo that hosts the topic, and
//!   hands each item to the [`Stream`] of its key.
//! - The [`Stream`] keeps which types of subscriber it has, and hands the item
//!   to the [`Fanout`] of its own silo.
//! - The [`Fanout`] passes it on to the [`Subscribers`] of each type, also a
//!   type that its own silo does not know.
//! - [`Subscribers`] keeps the subscribers of one type. It hands the item to
//!   tasks of the spawner, which send it to each of them.
//!
//! The `Ok` of a publish does not say that a subscriber heard the item. A
//! subscriber that does not take an item, or fails it, is offered it again, up
//! to [`delivery_attempts`](crate::silo::SiloConfig::delivery_attempts) times.
//! The silo making the attempts [hears](Silo::undelivered) of an item it gave
//! up on, once for each grain that missed it. The attempts live in its memory:
//! if it crashes, they are lost without a report. A
//! [drain](crate::lifecycle#what-a-drain-does) waits for them, and tells when
//! some were given up or are left.
//!
//! So an item may reach a subscriber more than once, as when the reply to an
//! attempt got lost or came too late, and items may arrive in another order
//! than they were published in.
//!
//! # Subscriptions
//!
//! Streams and subscribers are virtual grains, saved through the stores given
//! to the topic. Subscriptions last as long as those stores keep them.
//!
//! A [`Stream`] keeps a type of subscriber until told to
//! [`Delist`](teatro::system::topic::Delist) it. Until then, every item costs
//! all its attempts, and a report, for a type that no silo serves any more, and
//! a drain meanwhile is not clean.
//!
//! # Keep the items outside the cluster
//!
//! A backend with a store of items of its own, such as a message broker, needs
//! only the [`Subscribers`], marked [`Sourced`].
//! [`shared::sourced`] or [`local::sourced`] hosts them beside a grain of the
//! backend that serves [`TopicApi`]. That backend hands each item out with
//! [`shared::hand_out`] or [`local::hand_out`], and keeps it until they return
//! [`HandedOut::Done`]. A subscriber then hears the item at least once, or the
//! silo hears that it was given up: see [`sourced`](crate::shared::sourced)
//! for the exceptions and for what all silos must agree on.

mod fanout;
mod hand_out;
mod offer;
mod sourced;
mod stream;
mod subscribers;

use core::fmt;

#[doc(hidden)]
pub use fanout::Fanout;
#[doc(hidden)]
pub use fanout::FanoutApi;
#[doc(hidden)]
pub use fanout::Forwards;
#[doc(hidden)]
pub use fanout::Reaches;
#[doc(hidden)]
pub use fanout::Spread;
pub use hand_out::HandedOut;
#[doc(hidden)]
pub use hand_out::HandsOut;
pub use sourced::SourcedBuilder;
pub use sourced::SourcedHosts;
pub use sourced::given_up;
pub use stream::Publisher;
pub use stream::Stream;
#[doc(hidden)]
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
use crate::activation::stored_by;
use crate::binding::Silo;
use crate::config::HostConfig;
use crate::flavor::Flavor;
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
/// A silo holds one as a field and routes each host through a path, as
/// [Host a topic](crate::topic#host-a-topic) shows.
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
/// subscriber: see [`shared::topic`] and
/// [`local::topic`].
///
/// Each [`subscriber`](Self::subscriber) hosts one type, with a store from
/// the topic's `P`, and [`finish`](Self::finish) hosts the fanout. `H` holds
/// the hosts of the subscribers added so far, as a tuple. The example is in
/// [Host a topic](crate::topic#host-a-topic).
#[must_use = "the fanout is only hosted by `finish`"]
pub struct TopicBuilder<'b, T: Topic, S: Silo, F: Flavor, P, H = ()> {
    boot: &'b mut Boot<S>,
    stores: P,
    fanout: Fanout<T, S, F>,
    publisher: Host<TopicApi<T>, S>,
    streams: Stored<Stream<T>, S, <StreamApi<T> as GrainInterface>::Request>,
    config: HostConfig,
    subscribers: H,
}

impl<T: Topic, S: Silo, F: Flavor, P, H> fmt::Debug for TopicBuilder<'_, T, S, F, P, H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopicBuilder")
            .field("fanout", &self.fanout)
            .finish_non_exhaustive()
    }
}

/// The builder of a topic whose `H` is followed by the hosts of the
/// subscribers of interface `J` that receive items as message `R`.
type With<'b, T, S, F, P, H, J, R> =
    TopicBuilder<'b, T, S, F, P, <H as Append<HostsOf<T, S, F, J, R>>>::Appended>;

/// The hosts of the subscribers of interface `J` to topic `T`, and of their
/// store.
type HostsOf<T, S, F, J, R> =
    Stored<Subscribers<T, J, R>, S, <Subscribers<T, J, R> as HostsVirtual<S, F>>::Mail>;

impl<'b, T: Topic, S: Silo, F: Flavor, P, H> TopicBuilder<'b, T, S, F, P, H> {
    /// Host the subscribers of interface `J` that receive items as message
    /// `R`, and let the fanout know them.
    pub fn subscriber<J, R>(self, config: StoredConfig) -> With<'b, T, S, F, P, H, J, R>
    where
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>:
            Forwards<T, S, F> + HostsVirtual<S, F, Interface = SubscribersApi<T, J, R>>,
        P: Stores<
                Subscribers<T, J, R>,
                Grain: PinsAll<S, F, Interface = StoreApi<Subscribers<T, J, R>>>,
            >,
        H: Append<HostsOf<T, S, F, J, R>>,
    {
        self.subscriber_by::<J, R>(config, |boot, config, store| {
            store.pin_all(boot, config, <StoreApi<Subscribers<T, J, R>>>::NAME)
        })
    }

    /// [`subscriber`](Self::subscriber), whose store `store` hosts.
    pub(crate) fn subscriber_by<J, R>(
        self,
        config: StoredConfig,
        store: impl FnOnce(
            &mut Boot<S>,
            HostConfig,
            <P as Stores<Subscribers<T, J, R>>>::Grain,
        ) -> Host<StoreApi<Subscribers<T, J, R>>, S>,
    ) -> With<'b, T, S, F, P, H, J, R>
    where
        J: Receives<R>,
        R: Delivery<T>,
        Subscribers<T, J, R>:
            Forwards<T, S, F> + HostsVirtual<S, F, Interface = SubscribersApi<T, J, R>>,
        P: Stores<Subscribers<T, J, R>>,
        H: Append<HostsOf<T, S, F, J, R>>,
    {
        let hosts = stored_by(
            self.boot,
            config,
            &self.stores,
            <Subscribers<T, J, R> as HostsVirtual<S, F>>::host_virtual,
            store,
        );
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
        Fanout<T, S, F>: PinsAll<S, F, Interface = FanoutApi<T>>,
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
#[doc(hidden)]
pub trait HostsTopic<S: Silo, F: Flavor, P>: Topic + Sized {
    /// Host the publisher and the streams of the topic.
    fn topic(boot: &mut Boot<S>, config: TopicConfig, stores: P)
    -> TopicBuilder<'_, Self, S, F, P>;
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
    fn topic(boot: &mut Boot<S>, config: TopicConfig, stores: P) -> TopicBuilder<'_, T, S, F, P> {
        topic_by(boot, &config, stores, |boot, config, store| {
            store.pin_all(boot, config, <StoreApi<Stream<T>>>::NAME)
        })
    }
}

/// Host a topic whose streams are kept in the store that `store` hosts.
pub(crate) fn topic_by<'boot, T, S, F, P>(
    boot: &'boot mut Boot<S>,
    config: &TopicConfig,
    stores: P,
    store: impl FnOnce(&mut Boot<S>, HostConfig, P::Grain) -> Host<StoreApi<Stream<T>>, S>,
) -> TopicBuilder<'boot, T, S, F, P>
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
    P: Stores<Stream<T>>,
{
    TopicBuilder {
        publisher: Publisher::default().pin_all(boot, config.publisher, <TopicApi<T>>::NAME),
        streams: stored_by(
            boot,
            config.streams,
            &stores,
            <Stream<T> as HostsVirtual<S, F>>::host_virtual,
            store,
        ),
        boot,
        stores,
        fanout: Fanout::default(),
        config: config.fanout,
        subscribers: (),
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
    use crate::flavor::Shared;

    /// Host the publisher and the streams of topic `T`, storing the streams
    /// and the subscribers added later in the grains `stores` hands out. Add
    /// each type of subscriber with [`subscriber`](TopicBuilder::subscriber),
    /// then [`finish`](TopicBuilder::finish) to host the fanout.
    pub fn topic<T: HostsTopic<S, Shared, P>, S: Silo, P>(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, Shared, P> {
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
    use crate::flavor::Local;

    /// [`shared::topic`](crate::shared::topic), for a topic whose grains stay
    /// on the current thread.
    pub fn topic<T: HostsTopic<S, Local, P>, S: Silo, P>(
        boot: &mut Boot<S>,
        config: TopicConfig,
        stores: P,
    ) -> TopicBuilder<'_, T, S, Local, P> {
        T::topic(boot, config, stores)
    }
}
