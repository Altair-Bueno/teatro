//! Several silos serving grains together: what a silo needs to join them,
//! where grains live, and what a message between silos can expect.
//!
//! A silo without a network uses [`Standalone`], with a codec if it keeps
//! messages in a [persistent channel](crate::channel). A silo in a cluster
//! names the types its frames carry in [`Cluster`], and joins with
//! [`shared::network`] or [`local::network`]. Two things connect it to the
//! others, and other crates of teatro provide them: links, which carry frames
//! between silos, and a directory, which says which silos there are and which
//! of them serve each grain.
//!
//! # Join a cluster
//!
//! The crates with links and directories hand out a [`Membership`]: all a silo
//! needs, opened by one call. [`shared::join`](crate::shared::join) or
//! [`local::join`](crate::local::join) takes it and gives back the silo's [`Network`], and the
//! silo's drain then ends the listener too. The first page of `teatro-nats`
//! shows a whole silo, that of `teatro-etcd` one on gRPC and etcd. Any part can
//! be your own, and [`Enters`] is there for a backend of another shape.
//!
//! What follows joins with the parts one by one, for a silo that wants to start
//! its listener or handle its failures itself.
//!
//! The silo declares its [`Network`] and returns it from
//! [`Silo::network`]. It also hosts a
//! [spawner](teatro::system::spawn::SpawnApi), or it does not start:
//! [`NotStarted::NoSpawner`](crate::lifecycle::NotStarted::NoSpawner). Every
//! start of a silo needs a fresh [`Seed`](crate::seed::Seed). The codec must
//! decode what other silos may send to the grains the silo hosts, and encode
//! what it sends to theirs.
//!
//! ```
//! use teatro::grain::{Grain, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::system::directory::DirectoryApi;
//! use teatro::system::link::LinkApi;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_silo::binding::LocalTask;
//! use teatro_silo::cluster::{Cluster, ClusterConfig, Joining, Network};
//! use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::local;
//! use teatro_silo::seed::Seed;
//! use teatro_silo::silo::{Silo, SiloConfig};
//! use teatro_silo::store::MemoryStores;
//! use teatro_tokio::TokioLocal;
//!
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere)]
//! # trait LampApi {
//! #     fn switch(on: bool);
//! # }
//! # #[derive(Clone, Default, teatro::Dispatch)]
//! # struct Lamp;
//! # impl Grain for Lamp {
//! #     type Interface = LampApi;
//! #     type Error = NoReply;
//! # }
//! # impl Virtual for Lamp {}
//! # impl<C> teatro::grain::Handle<Switch, C> for Lamp {
//! #     async fn handle(&mut self, _: Switch, _: &mut C) -> Result<(), NoReply> {
//! #         Ok(())
//! #     }
//! # }
//! # use teatro::runtime::{Codec, Decode, Encode};
//! # struct Wire;
//! # impl Codec for Wire {
//! #     type Error = ();
//! # }
//! # impl<T: ?Sized> Encode<T> for Wire {
//! #     fn encode(&self, _: &T, _: &mut [u8]) -> Result<usize, ()> {
//! #         Err(())
//! #     }
//! # }
//! # impl Decode<u8> for Wire {
//! #     fn decode(&self, _: &[u8]) -> Result<u8, ()> {
//! #         Err(())
//! #     }
//! # }
//! # impl Decode<Switch> for Wire {
//! #     fn decode(&self, _: &[u8]) -> Result<Switch, ()> {
//! #         Err(())
//! #     }
//! # }
//! // `Wire` is the codec of the application.
//! struct Lan;
//!
//! impl Cluster for Lan {
//!     type Codec = Wire;
//!     type Buffer = Vec<u8>;
//!     // The address of a silo, as the links understand it.
//!     type Peer = u8;
//! }
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     network: Network<Self>,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     lamps: Stored<Lamp, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = TokioLocal;
//!     type Flavor = teatro_silo::binding::Local;
//!     type Cluster = Lan;
//!
//!     fn binding(&self) -> &TokioLocal {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//!
//!     fn network(&self) -> Option<&Network<Self>> {
//!         Some(&self.network)
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     stored LampApi = Lamp => lamps,
//! });
//!
//! fn node(
//!     boot: &mut Boot<Node>,
//!     binding: TokioLocal,
//!     me: u8,
//!     seed: Seed,
//!     links: Host<LinkApi<Vec<u8>, u8>, Node>,
//!     directory: Host<DirectoryApi<Vec<u8>, u8>, Node>,
//! ) -> Node {
//!     let joining = Joining {
//!         me,
//!         codec: Wire,
//!         seed,
//!         config: ClusterConfig::default(),
//!         links,
//!         directory,
//!     };
//!     Node {
//!         binding,
//!         config: SiloConfig::default(),
//!         network: local::network(boot, joining),
//!         spawner: local::spawner(boot, HostConfig::default()),
//!         lamps: local::host_stored(boot, StoredConfig::default(), MemoryStores),
//!     }
//! }
//! ```
//!
//! # Membership and leases
//!
//! A silo keeps its place in the directory with a lease, which it renews.
//! [`Boot::start`](crate::lifecycle::Boot::start) returns before the directory
//! has answered, so other silos may not know a silo yet when it returns. A silo
//! whose lease goes unconfirmed for its whole length is fenced: it gives up its
//! grains, so that another silo can have them. A confirmed renewal lifts that
//! fence. A silo that joins under the
//! [`name`](ClusterConfig::name) of another supersedes it, and the older one is
//! fenced while the newer one lives. [`ClusterConfig`] sets the times; see
//! [what a fence promises](crate::lifecycle#after-a-fence).
//!
//! # Where a grain lives
//!
//! The directory holds which silo claimed each virtual grain. A silo that
//! sends to an unclaimed grain it hosts itself claims it, unless
//! [`prefer_own_silo`](crate::host::HostConfig::prefer_own_silo) says
//! otherwise. Else the directory names a silo that hosts it. It chooses among
//! those whose version of the interface is at least the sender's, or among the
//! older ones when there are none. A silo that joins moves no claim.
//!
//! A stateless grain, or the key of a pool, needs no claim: each silo that
//! hosts it serves it by itself. While such a silo does not drain, it serves
//! its own messages. Each message of another silo goes to one of them, drawn
//! for that message. A silo that passes one on does not draw the silo it came
//! from while another serves the grain, though one that kept it for an
//! activation of its own may. A key pinned without a pool is not drawn for
//! each message: a sender stays with the silo it was named until it asks the
//! directory again, and silos that pin the same key each keep a state of their
//! own.
//! [`Locate`](teatro::system::directory::Locate) says what the directory
//! answers during a rolling update that changes the kind of a grain.
//!
//! A sender remembers an answer for the `location_ttl` of
//! [`HostConfig`](crate::host::HostConfig::location_ttl) or
//! [`PoolConfig`](crate::host::PoolConfig::location_ttl). Once a link refused a
//! message, or did not confirm it, the sender sends nothing more of that key to
//! that silo until it asks the directory again. Where it knows several silos,
//! the others go on getting the messages.
//!
//! # Finding grains by name
//!
//! Over a transport where receivers subscribe to names, a message can go to
//! whichever silo listens for its grain, without asking the directory first.
//! Choose that per interface, by returning the host of such a link from
//! [`Route::grain_link`](crate::silo::Route::grain_link), as `over` in
//! [`silo!`](crate::silo!) and [`routes!`](crate::routes) does, when these
//! lookups were measured to cost too much, as with many grains that each get
//! few messages. The silo still needs its directory and its links. What it
//! costs is on the page of [`grain_link`](teatro::system::grain_link#what-choosing-one-costs).
//!
//! A silo sends a message this way when it neither runs the grain nor remembers
//! where it lives. One that hosts the interface's virtual grains does not while
//! it is fenced or draining. If nobody listens, or as many one-way messages of
//! the interface are on their way by name as
//! [`in_flight`](ClusterConfig::in_flight) allows, it asks the directory at
//! once.
//!
//! If nobody knows whether the message arrived, it is not sent again, and the
//! silo asks the directory for that grain until `location_ttl` has passed. Such
//! a grain takes up room among the `locations` a silo remembers. A doubt that
//! comes while the silo knows a location of the grain, or is asking for one, is
//! not kept, so another message may end in doubt before `location_ttl` has
//! passed.
//!
//! Only virtual grains are found this way. Pools and stateless grains
//! [gain nothing from it](teatro::system::grain_link#which-grains-are-listened-for).
//! The silo that holds a grain has its link listen for it
//! from when its claim is granted until just before it gives the claim back.
//!
//! # Messages between silos
//!
//! For a grain on another silo, the `Ok` of a one-way message says that the
//! link took it, not that the grain ran it. A frame whose link did not answer
//! is never sent again, as it may have arrived, and a call then fails with
//! [`CallError::NoReply`](teatro::messaging::CallError::NoReply). The sender
//! of a one-way message is told that it was not confirmed only while its own
//! silo is still sending it. Once the sender heard `Ok`, as when another silo
//! passes the message on, the silo that gives it up hears of it through
//! [`Silo::undelivered`]. A
//! [persistent channel](crate::channel) sends a message it keeps again, in a
//! new frame.
//!
//! A message to a grain whose silo cannot be reached, is fenced or is draining
//! waits and is tried again, until its deadline, or the response timeout if it
//! has none, and is then given up. It is given up sooner once the directory
//! names no silo for the grain, unless a drain is the reason. A sender cannot
//! count on its messages arriving in the order it sent them. A one-way message
//! that must take effect goes through a persistent channel.
//!
//! # Leaving
//!
//! A silo leaves the directory at the end of a
//! [drain](crate::lifecycle#what-a-drain-does). One that
//! [did not drain in time](crate::lifecycle#after-any-other-drain), or
//! [crashed](crate::lifecycle#after-a-crash), is gone once its lease lapsed,
//! and its grains are then claimed again.

#[cfg(test)]
pub(crate) use calls::tests::Probe;

mod calls;
pub(crate) mod companion;
mod ingress;
mod lookup;
pub(crate) mod membership;

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::hash::Hash;
use core::marker::PhantomData;

#[doc(hidden)]
pub use calls::Abandoned;
#[doc(hidden)]
pub use calls::Answer;
pub(crate) use calls::Berth;
#[doc(hidden)]
pub use calls::Board;
#[doc(hidden)]
pub use calls::Callee;
#[doc(hidden)]
pub use calls::Calls;
#[doc(hidden)]
pub use calls::CallsApi;
pub(crate) use calls::Departure;
#[doc(hidden)]
pub use calls::Expect;
#[doc(hidden)]
pub use calls::Forget;
#[doc(hidden)]
pub use calls::GivenBack;
pub(crate) use calls::InLine;
#[doc(hidden)]
pub use calls::InterfaceKey;
#[doc(hidden)]
pub use calls::Landed;
pub(crate) use calls::Landing;
#[doc(hidden)]
pub use calls::Load;
pub(crate) use calls::Queues;
pub(crate) use calls::Rider;
#[doc(hidden)]
pub use calls::Sort;
#[doc(hidden)]
pub use calls::Sound;
#[doc(hidden)]
pub use calls::TimeOut;
pub use calls::Toward;
pub(crate) use calls::Waits;
pub use companion::Accompanied;
#[doc(hidden)]
pub use companion::Accompanies;
pub use companion::Companion;
pub use companion::CompanionResult;
pub(crate) use companion::Escort;
pub(crate) use companion::part;
use derive_where::derive_where;
#[doc(hidden)]
pub use ingress::Connects;
pub(crate) use ingress::Counted;
#[doc(hidden)]
pub use ingress::Ingress;
#[doc(hidden)]
pub use ingress::Seeks;
pub(crate) use ingress::Served;
#[doc(hidden)]
pub use ingress::Serves;
pub(crate) use ingress::local;
pub(crate) use ingress::lose;
pub(crate) use ingress::lose_returned;
pub(crate) use ingress::need_of;
pub(crate) use ingress::outcome_frame;
pub(crate) use ingress::route;
pub(crate) use ingress::sender;
pub(crate) use ingress::shared;
pub(crate) use ingress::turn_of;
pub(crate) use ingress::undelivered;
pub(crate) use lookup::Found;
pub(crate) use lookup::found;
pub use lookup::pick_advertiser;
pub use membership::Backend;
pub use membership::DirectoryJob;
pub use membership::Enters;
pub use membership::Framed;
pub use membership::Joined;
pub use membership::Linked;
pub use membership::LinksJob;
pub use membership::Membership;
use teatro::Anywhere;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NextTo;
use teatro::Remote;
use teatro::SameAs;
use teatro::SiloOnly;
use teatro::Worker;
use teatro::runtime::Codec;
use teatro::runtime::Crosses;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::GrainLinkApi;
use teatro::system::IngressApi;
use teatro::system::LinkApi;
pub(crate) use teatro::system::Loss;
pub(crate) use teatro::system::Undeliverable;

use crate::binding::Channels as _;
use crate::binding::Silo;
pub use crate::config::ClusterConfig;
use crate::config::SiloConfig;
pub use crate::growing::encode_growing;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Host;
use crate::host::Reply;

/// The types a silo's frames carry across its links.
///
/// A silo without peers uses [`Standalone`]. Any codec but [`Unencoded`]
/// decodes the key and every message that may cross silos of the grains the
/// silo serves to others, or would if it had any, as [`Serves`] tells. See
/// [join a cluster](crate::cluster#join-a-cluster).
///
/// ```
/// use teatro::runtime::{Codec, Decode, Encode};
/// use teatro::system::spawn::SpawnApi;
/// use teatro::system::store::StoreApi;
/// use teatro_silo::binding::LocalTask;
/// use teatro_silo::cluster::Cluster;
/// use teatro_silo::host::{Host, HostConfig};
/// use teatro_silo::lifecycle::Boot;
/// use teatro_silo::local;
/// use teatro_silo::silo::{Silo, SiloConfig};
/// use teatro_tokio::TokioLocal;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
/// }
///
/// #[derive(Default, teatro::Dispatch)]
/// struct Lamp;
///
/// impl teatro::grain::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::messaging::NoReply;
/// }
///
/// impl teatro::grain::Virtual for Lamp {}
///
/// impl<C> teatro::grain::Handle<Switch, C> for Lamp {
///     async fn handle(&mut self, _: Switch, _: &mut C) -> Result<(), teatro::messaging::NoReply> {
///         Ok(())
///     }
/// }
///
/// struct Wire;
///
/// impl Codec for Wire {
///     type Error = ();
/// }
///
/// impl<T: ?Sized> Encode<T> for Wire {
///     fn encode(&self, _: &T, _: &mut [u8]) -> Result<usize, ()> {
///         Err(())
///     }
/// }
///
/// impl Decode<u8> for Wire {
///     fn decode(&self, _: &[u8]) -> Result<u8, ()> {
///         Err(())
///     }
/// }
///
/// impl Decode<Switch> for Wire {
///     fn decode(&self, _: &[u8]) -> Result<Switch, ()> {
///         Err(())
///     }
/// }
///
/// struct Lan;
///
/// impl Cluster for Lan {
///     type Codec = Wire;
///     type Buffer = Vec<u8>;
///     type Peer = u8;
/// }
///
/// struct Node {
///     binding: TokioLocal,
///     config: SiloConfig,
///     spawner: Host<SpawnApi<LocalTask>, Self>,
///     lamps: Host<LampApi, Self>,
///     lamp_store: Host<StoreApi<Lamp>, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = TokioLocal;
///     type Flavor = teatro_silo::binding::Local;
///     type Cluster = Lan;
///
///     fn binding(&self) -> &TokioLocal {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node {
///     SpawnApi<LocalTask> => spawner,
///     LampApi => lamps,
///     StoreApi<Lamp> => lamp_store,
/// });
///
/// fn lamps(boot: &mut Boot<Node>) {
///     let _ = local::host_virtual::<Lamp, Node>(boot, HostConfig::default());
/// }
/// ```
///
/// A codec that cannot decode a message of the grain's interface cannot
/// host it:
///
/// ```compile_fail,E0277
/// use teatro::runtime::{Codec, Decode, Encode};
/// use teatro::system::spawn::SpawnApi;
/// use teatro::system::store::StoreApi;
/// use teatro_silo::binding::LocalTask;
/// use teatro_silo::cluster::Cluster;
/// use teatro_silo::host::{Host, HostConfig};
/// use teatro_silo::lifecycle::Boot;
/// use teatro_silo::local;
/// use teatro_silo::silo::{Silo, SiloConfig};
/// use teatro_tokio::TokioLocal;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
/// }
///
/// #[derive(Default, teatro::Dispatch)]
/// struct Lamp;
///
/// impl teatro::grain::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::messaging::NoReply;
/// }
///
/// impl teatro::grain::Virtual for Lamp {}
///
/// impl<C> teatro::grain::Handle<Switch, C> for Lamp {
///     async fn handle(&mut self, _: Switch, _: &mut C) -> Result<(), teatro::messaging::NoReply> {
///         Ok(())
///     }
/// }
///
/// struct Wire;
///
/// impl Codec for Wire {
///     type Error = ();
/// }
///
/// impl<T: ?Sized> Encode<T> for Wire {
///     fn encode(&self, _: &T, _: &mut [u8]) -> Result<usize, ()> {
///         Err(())
///     }
/// }
///
/// impl Decode<u8> for Wire {
///     fn decode(&self, _: &[u8]) -> Result<u8, ()> {
///         Err(())
///     }
/// }
///
/// struct Lan;
///
/// impl Cluster for Lan {
///     type Codec = Wire;
///     type Buffer = Vec<u8>;
///     type Peer = u8;
/// }
///
/// struct Node {
///     binding: TokioLocal,
///     config: SiloConfig,
///     spawner: Host<SpawnApi<LocalTask>, Self>,
///     lamps: Host<LampApi, Self>,
///     lamp_store: Host<StoreApi<Lamp>, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = TokioLocal;
///     type Flavor = teatro_silo::binding::Local;
///     type Cluster = Lan;
///
///     fn binding(&self) -> &TokioLocal {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node {
///     SpawnApi<LocalTask> => spawner,
///     LampApi => lamps,
///     StoreApi<Lamp> => lamp_store,
/// });
///
/// fn lamps(boot: &mut Boot<Node>) {
///     let _ = local::host_virtual::<Lamp, Node>(boot, HostConfig::default());
/// }
/// ```
pub trait Cluster: 'static {
    /// Encoding of keys, messages and replies on the wire. A clustered
    /// silo can only host grains whose messages from other silos it can
    /// decode, and send messages to grains on other silos it can encode.
    type Codec: Codec + Send + Sync + 'static;
    /// Owned bytes of a frame: a `Vec<u8>`, or shared bytes.
    type Buffer: AsRef<[u8]> + From<Vec<u8>> + Clone + fmt::Debug + Send + Sync + 'static;
    /// Address of a peer silo.
    type Peer: Clone + Eq + Hash + fmt::Debug + Send + Sync + 'static;
}

/// The cluster of a silo that has no peers.
///
/// Such a silo encodes nothing unless it keeps messages in a
/// [persistent channel](crate::channel). Without one, `Standalone` is all it
/// names, and asks its grains' messages for no encoding. With one, `C` is the
/// codec of what the channel's log holds, which the silo returns from
/// [`Silo::codec`]. It is asked for the messages of all grains that could live
/// on another silo, as [`Cluster`] tells, and not only for those the channel
/// keeps:
///
/// ```
/// # use teatro::runtime::Codec;
/// # struct Wire;
/// # impl Codec for Wire {
/// #     type Error = ();
/// # }
/// use teatro_silo::cluster::{CodecOf, Standalone};
/// use teatro_silo::silo::{Silo, SiloConfig};
/// use teatro_tokio::TokioLocal;
///
/// struct Node {
///     binding: TokioLocal,
///     config: SiloConfig,
///     codec: Wire,
/// }
///
/// impl Silo for Node {
///     type Binding = TokioLocal;
///     type Flavor = teatro_silo::binding::Local;
///     type Cluster = Standalone<Wire>;
///
///     fn binding(&self) -> &TokioLocal {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
///
///     fn codec(&self) -> Option<&CodecOf<Self>> {
///         Some(&self.codec)
///     }
/// }
/// ```
#[derive_where(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Standalone<C = Unencoded>(PhantomData<fn() -> C>);

/// The codec of a [`Standalone`] silo that names none: it claims every type
/// and encodes none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Unencoded;

/// [`Unencoded`] was asked to encode or decode a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[doc(hidden)]
pub struct Unencodable;

impl fmt::Display for Unencodable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a standalone silo without a codec encodes nothing")
    }
}

impl core::error::Error for Unencodable {}

impl Codec for Unencoded {
    type Error = Unencodable;
}

impl<T: ?Sized> Encode<T> for Unencoded {
    fn encode(&self, _: &T, _: &mut [u8]) -> Result<usize, Unencodable> {
        Err(Unencodable)
    }
}

impl<T> Decode<T> for Unencoded {
    fn decode(&self, _: &[u8]) -> Result<T, Unencodable> {
        Err(Unencodable)
    }
}

impl<C: Codec + Send + Sync + 'static> Cluster for Standalone<C> {
    type Codec = C;
    type Buffer = Vec<u8>;
    type Peer = Infallible;
}

/// Codec of silo `S`.
pub type CodecOf<S> = <<S as Silo>::Cluster as Cluster>::Codec;

/// Frame buffer of silo `S`.
pub type BufferOf<S> = <<S as Silo>::Cluster as Cluster>::Buffer;

/// Peer address of silo `S`.
pub type PeerOf<S> = <<S as Silo>::Cluster as Cluster>::Peer;

/// The host of a silo's links to its peers.
#[doc(hidden)]
pub type Links<S> = Host<LinkApi<BufferOf<S>, PeerOf<S>>, S>;

/// The host of a silo's link that [finds grains by
/// name](crate::cluster#finding-grains-by-name).
pub type GrainLinks<S> = Host<GrainLinkApi<BufferOf<S>, PeerOf<S>>, S>;

/// `link`, for messages for grains of `I`. Grains that never leave their silo
/// have none:
///
/// ```compile_fail,E0277
/// use teatro_silo::cluster::{GrainLinks, over};
/// use teatro_silo::silo::Silo;
///
/// #[teatro::interface(name = "doc.order", version = 1, key = u8, placement = teatro::placement::SiloOnly)]
/// trait OrderApi {}
///
/// fn orders<S: Silo>(link: &GrainLinks<S>) -> &GrainLinks<S> {
///     over::<OrderApi, S>(link)
/// }
/// ```
#[doc(hidden)]
#[must_use]
pub const fn over<I, S>(link: &GrainLinks<S>) -> &GrainLinks<S>
where
    I: GrainInterface<Placement: Remote>,
    S: Silo,
{
    link
}

/// The host of a silo's view of the directory.
#[doc(hidden)]
pub type Directory<S> = Host<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>;

/// The host of a silo's ingress grain.
#[doc(hidden)]
pub type Ingresses<S> = Host<IngressApi<BufferOf<S>, PeerOf<S>>, S>;

/// How large an encoding may be, and how large its first attempt is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSize {
    /// Size of the first buffer tried, doubled until the value fits.
    pub first: usize,
    /// Largest encoded value.
    pub limit: usize,
}

impl From<&SiloConfig> for FrameSize {
    fn from(config: &SiloConfig) -> Self {
        Self {
            first: config.encode_buffer_len,
            limit: config.frame_limit,
        }
    }
}

/// Encode `value` with `codec` into a buffer of at most `size.limit` bytes,
/// trying small buffers first so small values stay cheap.
pub(crate) fn encode<B, D, T>(codec: &D, value: &T, size: FrameSize) -> Option<B>
where
    B: From<Vec<u8>>,
    D: Encode<T>,
    T: ?Sized,
{
    encode_with(size, |buf| codec.encode(value, buf).ok())
}

/// [`encode`] with `write`, which writes into a buffer and tells how many
/// bytes it wrote, or `None` when they do not fit.
pub(crate) fn encode_with<B>(
    size: FrameSize,
    mut write: impl FnMut(&mut [u8]) -> Option<usize>,
) -> Option<B>
where
    B: From<Vec<u8>>,
{
    encode_growing(size.first, size.limit, |buf| write(buf).ok_or(()))
        .map(B::from)
        .ok()
}

/// The message in `mail`, a request of one of the interfaces of `T`, and
/// its encoding; `None` when `silo` has no network, or the message is never
/// decoded from a frame or cannot be encoded.
pub(crate) fn encode_mail<S, T>(silo: &S, mail: &T::Mail) -> Option<(Fingerprint, BufferOf<S>)>
where
    S: Silo,
    T: EncodeMail<CodecOf<S>>,
{
    let network = silo.network()?;
    let (message, _) = T::encode_mail(&network.codec, mail, &mut [])?;
    let payload = encode_with(silo.config().into(), |buf| {
        T::encode_mail(&network.codec, mail, buf)?.1.ok()
    })?;
    Some((message, payload))
}

/// A request crossing to another silo, encoded: the fingerprint of its
/// message, its grain's key and its payload.
pub(crate) type Crossing<S> = (Fingerprint, BufferOf<S>, BufferOf<S>);

/// Encodes a request `R` for the grain under a key of `I`, which this silo
/// took and must hand on to the silo holding the grain now: it hands the
/// request back, with its encoding, or `None` when it never crosses silos.
pub(crate) type Handover<I, S, R> =
    fn(&SiloHandle<S>, &<I as GrainInterface>::Key, R) -> (R, Option<Crossing<S>>);

/// The [`Handover`] of grains of `I` hosted on `S`, which encodes a request
/// of any interface the grain implements.
pub(crate) fn hand_over<I, S>(
    silo: &SiloHandle<S>,
    key: &I::Key,
    mail: crate::host::Mail<I, S>,
) -> (crate::host::Mail<I, S>, Option<Crossing<S>>)
where
    I: GrainInterface,
    S: crate::binding::Route<I, Implements: EncodeMail<CodecOf<S>>>,
    CodecOf<S>: Encode<I::Key>,
{
    let implemented = <S as crate::binding::Route<I>>::unmail(mail);
    let crossing = silo.network().and_then(|network| {
        let key = encode(&network.codec, key, silo.config().into())?;
        let implements = encode_mail::<S, <S as crate::binding::Route<I>>::Implements>;
        let (message, payload) = implements(silo, &implemented)?;
        Some((message, key, payload))
    });
    (<S as crate::binding::Route<I>>::mail(implemented), crossing)
}

/// How a caller on silo `S` sends message `M` to grains of interface `I` on
/// another silo, as the interface's placement decides.
///
/// A `#[silo_only]` message cannot be sent to a grain that may live on another
/// silo, not even by a [`Standalone`] silo without a codec, which meets every
/// other requirement. So such a send does not compile, rather than fail once
/// the grain lives elsewhere. See
/// [messages between silos](crate::cluster#messages-between-silos).
///
/// ```
/// use teatro::grain::GrainId;
/// use teatro::runtime::Encode;
/// use teatro_silo::cluster::CodecOf;
/// use teatro_silo::silo::{Client, Route, Silo};
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[silo_only]
///     fn blink();
/// }
///
/// async fn switch<S>(client: Client<S>)
/// where
///     S: Silo + Route<LampApi>,
///     CodecOf<S>: Encode<u8> + Encode<Switch> + Encode<Blink>,
/// {
///     let _ = client.post_local(&GrainId::<LampApi>::new(1), Switch { on: true }).await;
/// }
/// ```
///
/// The `#[silo_only]` message does not compile, whatever the codec:
///
/// ```compile_fail,E0277
/// use teatro::grain::GrainId;
/// use teatro::runtime::Encode;
/// use teatro_silo::cluster::CodecOf;
/// use teatro_silo::silo::{Client, Route, Silo};
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[silo_only]
///     fn blink();
/// }
///
/// async fn blink<S>(client: Client<S>)
/// where
///     S: Silo + Route<LampApi>,
///     CodecOf<S>: Encode<u8> + Encode<Switch> + Encode<Blink>,
/// {
///     let _ = client.post_local(&GrainId::<LampApi>::new(1), Blink).await;
/// }
/// ```
pub trait Sends<S: Silo, I: GrainInterface, M: Message> {
    /// The encoded key and message, or `None` when they cannot cross a
    /// link.
    fn request(
        codec: &CodecOf<S>,
        key: &I::Key,
        msg: &M,
        size: FrameSize,
    ) -> Option<(BufferOf<S>, BufferOf<S>)>;
}

/// How a caller on silo `S` reads the reply to message `M` from grains of
/// interface `I` on another silo.
pub trait Awaits<S: Silo, I: GrainInterface, M: Message> {
    /// The reply read back from `bytes`, or `None` when it cannot be read.
    fn decode_reply(codec: &CodecOf<S>, bytes: &[u8]) -> Option<M::Reply>;
}

/// How a grain of interface `I` on silo `S` answers message `M` from a
/// caller on another silo.
#[doc(hidden)]
pub trait Replies<S: Silo, I: GrainInterface, M: Message> {
    /// The encoded reply, or `None` when it cannot cross a link.
    fn reply(codec: &CodecOf<S>, reply: &M::Reply, size: FrameSize) -> Option<BufferOf<S>>;
}

impl<S: Silo, I: GrainInterface, M: Message> Sends<S, I, M> for SiloOnly {
    fn request(
        _: &CodecOf<S>,
        _: &I::Key,
        _: &M,
        _: FrameSize,
    ) -> Option<(BufferOf<S>, BufferOf<S>)> {
        None
    }
}

impl<S: Silo, I: GrainInterface, M: Message> Awaits<S, I, M> for SiloOnly {
    fn decode_reply(_: &CodecOf<S>, _: &[u8]) -> Option<M::Reply> {
        None
    }
}

impl<S: Silo, I: GrainInterface, M: Message> Replies<S, I, M> for SiloOnly {
    fn reply(_: &CodecOf<S>, _: &M::Reply, _: FrameSize) -> Option<BufferOf<S>> {
        None
    }
}

macro_rules! remote_wire {
    ($placement:ty $(, $param:ident)?) => {
        impl<S, I, M $(, $param)?> Sends<S, I, M> for $placement
        where
            S: Silo,
            I: GrainInterface,
            M: Crosses<I>,
            CodecOf<S>: Encode<I::Key> + Encode<M>,
        {
            fn request(
                codec: &CodecOf<S>,
                key: &I::Key,
                msg: &M,
                size: FrameSize,
            ) -> Option<(BufferOf<S>, BufferOf<S>)> {
                Some((encode(codec, key, size)?, encode(codec, msg, size)?))
            }
        }

        impl<S, I, M $(, $param)?> Awaits<S, I, M> for $placement
        where
            S: Silo,
            I: GrainInterface,
            M: Message,
            CodecOf<S>: Decode<M::Reply>,
        {
            fn decode_reply(codec: &CodecOf<S>, bytes: &[u8]) -> Option<M::Reply> {
                codec.decode(bytes).ok()
            }
        }

        impl<S, I, M $(, $param)?> Replies<S, I, M> for $placement
        where
            S: Silo,
            I: GrainInterface,
            M: Message,
            CodecOf<S>: Encode<M::Reply>,
        {
            fn reply(codec: &CodecOf<S>, reply: &M::Reply, size: FrameSize) -> Option<BufferOf<S>> {
                encode(codec, reply, size)
            }
        }
    };
}

remote_wire!(Anywhere);
remote_wire!(Worker);
remote_wire!(NextTo<C>, C);
remote_wire!(SameAs<J>, J);

/// A reply encoded for the wire, travelling in a [`Reply`] back to the
/// sink that sends it to the caller's silo.
pub(crate) struct Encoded<B>(pub(crate) B);

/// Decodes the reply of one awaited call.
#[doc(hidden)]
pub type Decoder<S> = fn(&CodecOf<S>, &[u8]) -> Option<Reply>;

/// The [`Decoder`] for replies to message `M` sent to grains of `I`.
pub(crate) fn decoder<S, I, M>() -> Decoder<S>
where
    S: Silo,
    I: GrainInterface<Placement: Awaits<S, I, M>>,
    M: Message<Reply: Send>,
{
    |codec, bytes| {
        <I::Placement as Awaits<S, I, M>>::decode_reply(codec, bytes)
            .map(|reply| Reply(Box::new(reply)))
    }
}

/// A silo's part in its cluster: who it is, how it encodes, and the grains
/// that reach its peers. Built by [`local::network`]
/// or [`shared::network`] and returned by
/// [`Silo::network`]. See [join a cluster](crate::cluster#join-a-cluster).
pub struct Network<S: Silo> {
    pub(crate) me: PeerOf<S>,
    pub(crate) codec: CodecOf<S>,
    pub(crate) seed: crate::seed::Seed,
    pub(crate) max_forwards: u8,
    pub(crate) fence_margin: core::time::Duration,
    pub(crate) fenced_retry: core::time::Duration,
    pub(crate) refusal_margin: core::time::Duration,
    /// Where the silo's membership hears when the silo was fenced, so that
    /// it lifts the fence once it renewed the lease after that.
    pub(crate) alarm: crate::host::Done<S>,
    /// Where the silo's membership hears that activations still ran as the
    /// window of a drain passed, so that it does not free their claims.
    pub(crate) outlasted: crate::host::Done<S>,
    /// Whose other end the ingress drops once a drain of the silo began: how
    /// its tasks tell that the silo [drains](Self::drains).
    pub(crate) serving: crate::host::Done<S>,
    pub(crate) links: Links<S>,
    pub(crate) directory: Directory<S>,
    pub(crate) calls: Host<CallsApi<S>, S>,
    /// Where places and the turns of queues come back.
    pub(crate) landing: Landing<S>,
    pub(crate) ingress: Ingresses<S>,
    /// Where the silo queues what it hands to its ingress itself, which must
    /// not meet a queue that peers may fill. The ingress reads its mailbox,
    /// this, `overflow`, and what the calls grain [allows](teatro::system::Allow)
    /// in turn, and a drain waits for what any of them holds.
    pub(crate) aside: crate::host::Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
    /// Where the frames of peers that found the ingress's mailbox full go,
    /// all but calls, while their senders wait to hear of them.
    pub(crate) overflow: crate::host::Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
}

impl<S: Silo> fmt::Debug for Network<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Network")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Network<S> {
    /// Whether a drain of the silo began, as far as its ingress heard.
    pub(crate) fn drains(&self) -> bool {
        ChannelsOf::<S>::room(&self.serving).is_none()
    }

    /// The address of this silo among its peers.
    pub const fn me(&self) -> &PeerOf<S> {
        &self.me
    }

    /// The host of the silo's ingress grain, where links deliver the frames
    /// they read through [`Client::receive`](crate::Client::receive).
    pub const fn ingress(&self) -> &Ingresses<S> {
        &self.ingress
    }
}

/// Finds the host of `J` on silo `S`, if the silo has one, so futures that
/// move between threads hold a function rather than a reference.
pub(crate) type Reach<J, S, R = <J as GrainInterface>::Request> =
    fn(&SiloHandle<S>) -> Option<&Host<J, S, R>>;

/// The host the silo routes `J` to.
#[expect(
    clippy::unnecessary_wraps,
    reason = "it is a `Reach`, whose other implementations may find no host"
)]
pub(crate) fn routed<J: GrainInterface, S: crate::binding::Route<J>>(
    silo: &SiloHandle<S>,
) -> Option<&Host<J, S, crate::host::Mail<J, S>>> {
    Some(<S as crate::binding::Route<J>>::host(silo))
}

/// The link that finds grains of `J` by their names, if the silo routes `J`
/// over one.
pub(crate) fn named<J: GrainInterface, S: crate::binding::Route<J>>(
    silo: &SiloHandle<S>,
) -> Option<&GrainLinks<S>> {
    <S as crate::binding::Route<J>>::grain_link(silo)
}

/// As what `frame`, which `silo` sends without a turn, takes a place among
/// those on their way to its peer, if it does: one-way messages, outcomes, and
/// the calls whose [`Frame::peer`](teatro::system::Frame::peer) names their caller,
/// as they are sent on, since a drain waits for their places. A call that this
/// silo makes takes none as it first leaves, and one like any other sent on if
/// it came back and is sent again: whoever awaits it hears of it, and a drain
/// waits for the turn that does. Neither do replies, as no silo sends one
/// again. What is offered on a turn takes none, as a drain waits for the turn.
/// Whoever hands `frame` to a link and whoever settles it both ask here.
pub(crate) fn boards<S: Silo>(
    silo: &S,
    frame: &teatro::system::Frame<BufferOf<S>, PeerOf<S>>,
) -> Option<Rider> {
    use teatro::system::Kind;
    silo.network()?;
    match frame.header.kind {
        Kind::Send => Some(Rider::Request),
        Kind::Outcome | Kind::NoOutcome(_) => Some(Rider::Outcome),
        Kind::Call(_) if frame.peer.is_some() => Some(Rider::SentOn),
        Kind::Call(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => None,
    }
}

/// Whether a frame of `kind` is for a grain, rather than an answer to the
/// silo or a notice.
pub(crate) const fn for_grain(kind: teatro::system::Kind) -> bool {
    use teatro::system::Kind;
    matches!(
        kind,
        Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome(_)
    )
}

/// The silo's links.
pub(crate) fn links<S: Silo>(silo: &SiloHandle<S>) -> Option<&Links<S>> {
    silo.network().map(|network| &network.links)
}

/// The silo's view of the directory.
pub(crate) fn directory<S: Silo>(silo: &SiloHandle<S>) -> Option<&Directory<S>> {
    silo.network().map(|network| &network.directory)
}

/// The silo's calls grain.
pub(crate) fn calls<S: Silo>(silo: &SiloHandle<S>) -> Option<&Host<CallsApi<S>, S>> {
    silo.network().map(|network| &network.calls)
}

/// What a silo needs to join a cluster, given to
/// [`local::network`] or
/// [`shared::network`]. The silo also needs a
/// [spawner](teatro::system::spawn::SpawnApi) of that flavour to start. See
/// [join a cluster](crate::cluster#join-a-cluster).
pub struct Joining<S: Silo> {
    /// The address of this silo among its peers.
    pub me: PeerOf<S>,
    /// The codec of its frames.
    pub codec: CodecOf<S>,
    /// The secret the silo spreads its retries with: drawn by the
    /// application for this start of this silo alone, as
    /// [`Seed`](crate::Seed) tells.
    pub seed: crate::seed::Seed,
    /// Settings of the silo's part in the cluster.
    pub config: ClusterConfig,
    /// Links to its peers, keyed by peer.
    pub links: Links<S>,
    /// The silo's view of the cluster's directory.
    pub directory: Directory<S>,
}

impl<S: Silo> fmt::Debug for Joining<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Joining")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

/// Which grains of an interface a silo advertises it may host, given the
/// capabilities it hosts.
pub(crate) type Eligibility<S> =
    fn(&SiloHandle<S>, &CodecOf<S>, FrameSize) -> Vec<teatro::system::Eligible<BufferOf<S>>>;

pub use crate::flavor::SharedRoute;
pub use crate::flavor::SharedSilo;
