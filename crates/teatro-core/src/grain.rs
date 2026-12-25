//! Grains: the actors of teatro, and the messages they take.
//!
//! A grain is a value that takes messages in turns. You address it by its
//! interface and a key ([`GrainId`]), never by where it runs. What runs it is a
//! silo, one in each process or device; several can form a cluster. There are
//! three kinds. They share the traits of this module, and differ in who creates
//! them and whether they are stored:
//!
//! | Kind                           | Created                   | Stored | Use it for                   |
//! | ------------------------------ | ------------------------- | ------ | ---------------------------- |
//! | [virtual](#virtual-grains)     | when first addressed      | yes    | state with a key             |
//! | [stateless](#stateless-grains) | for each request          | no     | entry points that ask others |
//! | [pinned](#pinned-grains)       | by you, or by its pool    | no     | hardware, sockets, secrets   |
//!
//! # Writing a grain
//!
//! 1. Declare what callers may ask with `#[teatro::interface]`. It makes a
//!    struct of every method: `fn switch(on: bool)` becomes the message `Switch
//!    { on }`.
//! 2. Write the grain, a type that derives `teatro::LocalDispatch`. Implement
//!    [`Grain`] and the trait of its kind.
//! 3. Write one handler per message: [`LocalHandle`] for those that change the
//!    grain, and [`LocalQuery`] for those marked `#[query]`, which only read
//!    it.
//!
//! A handler that returns `Ok` answers its caller. One that returns `Err`
//! leaves the caller without a reply. A handler reaches the world through its
//! context `C`, and bounds on `C` say what it needs, such as calling another
//! grain. Hosting the grain on a silo that cannot offer it does not compile.
//!
//! [`Handle`], [`Query`] and the derive `teatro::Dispatch` are the same for
//! grains whose futures are `Send`. Take those for an executor of several
//! threads, and the `Local` ones for a single thread.
//!
//! # Virtual grains
//!
//! A [`Virtual`] grain exists for every key. Its first message activates it: a
//! silo loads it from its store, or makes it from [`Default`] if it was never
//! stored. The value is its state, and is saved after each write turn. It stays
//! in memory until its silo stops or loses its claim to it, until a save fails,
//! or until it was idle for as long as `HostConfig::idle` allows, which has no
//! limit by default. The next message activates it again.
//!
//! ```
//! use teatro::LocalDispatch;
//! use teatro::grain::{Grain, LocalHandle, LocalQuery, Virtual};
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//!
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! #[derive(Clone, Default, LocalDispatch)]
//! pub struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Lamp {}
//!
//! impl<C> LocalHandle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> LocalQuery<Lit, C> for Lamp {
//!     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//!         Ok(self.0)
//!     }
//! }
//! ```
//!
//! Its interface needs a placement that allows one activation per key, such as
//! [`Anywhere`](crate::placement::Anywhere). The state is saved even when a
//! write turn fails: change it only once you know the outcome. To skip or delay
//! a save, see [`persistence`](crate::persistence).
//!
//! Every virtual grain has a store. teatro-silo hosts the two together with
//! `host_stored`. With `host_virtual` you host and route the store yourself,
//! for example to share it. The state follows a grain to another silo only if
//! both use the same stored data. `MemoryStores` keeps it in the memory of one
//! silo, so there it ends with the silo.
//!
//! # Stateless grains
//!
//! A [`Stateless`] grain is made for one request and dropped after it, and many
//! can run at once. It runs on the silo of its caller if that one hosts it, and
//! on another that does otherwise. Its interface is placed
//! [`Worker`], and it only answers queries: any other message to it is
//! [refused](crate::messaging::CallError::Refused).
//!
//! ```
//! # use teatro::placement::Anywhere;
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {
//! #     #[query]
//! #     fn lit() -> bool;
//! # }
//! use teatro::LocalDispatch;
//! use teatro::grain::{Grain, GrainId, LocalQuery, Stateless};
//! use teatro::interface;
//! use teatro::messaging::{LocalCaller, NoReply};
//! use teatro::placement::Worker;
//!
//! #[interface(name = "doc.desk", version = 1, key = (), placement = Worker)]
//! pub trait DeskApi {
//!     #[query]
//!     fn is_lit(lamp: u8) -> bool;
//! }
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Desk;
//!
//! impl Grain for Desk {
//!     type Interface = DeskApi;
//!     type Error = NoReply;
//! }
//!
//! impl Stateless for Desk {}
//!
//! impl<C: LocalCaller<LampApi, Lit>> LocalQuery<IsLit, C> for Desk {
//!     async fn query(&self, IsLit { lamp }: IsLit, cx: &mut C) -> Result<bool, NoReply> {
//!         let reply = cx.call(&GrainId::new(lamp), Lit).await;
//!         Ok(reply.map_err(|_undelivered| NoReply)?.await?)
//!     }
//! }
//! ```
//!
//! This is the place to wait for other grains. A virtual grain that waits in a
//! write turn holds up its key, and waits for the whole timeout if the call
//! comes back to it: see [`messaging`](crate::messaging#waiting-for-a-reply).
//!
//! # Pinned grains
//!
//! A [`Pinned`] grain comes with what it owns: a bus, a socket, a key. You
//! build it and hand it to the silo. It is never stored nor moved, and lives as
//! long as its silo. Placed [`SiloOnly`](crate::placement::SiloOnly) it is a
//! capability, which only grains of its own silo can ask for: see
//! [`placement`](crate::placement#capabilities).
//!
//! ```
//! use teatro::LocalDispatch;
//! use teatro::grain::{Grain, LocalHandle, Pinned};
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::SiloOnly;
//!
//! #[interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
//! pub trait BusApi {
//!     #[silo_only]
//!     fn write(level: u8);
//! }
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Bus {
//!     written: Vec<u8>,
//! }
//!
//! impl Grain for Bus {
//!     type Interface = BusApi;
//!     type Error = NoReply;
//! }
//!
//! impl Pinned for Bus {}
//!
//! impl<C> LocalHandle<Write, C> for Bus {
//!     async fn handle(&mut self, Write { level }: Write, _: &mut C) -> Result<(), NoReply> {
//!         self.written.push(level);
//!         Ok(())
//!     }
//! }
//! ```
//!
//! You choose how many there are as you host it:
//!
//! - `pin` takes one grain per key, such as one per bus.
//! - `pin_all` takes one grain that serves every key, such as a database.
//! - `pool` runs up to `PoolConfig::members` of them per key, for work that
//!   takes long. It builds them with [`Default`]. Each serves one request at a
//!   time, and an idle one takes the next, so two requests need not reach the
//!   same member.
//!
//! # Hosting them
//!
//! With teatro-silo, a silo has one field per interface and names it in
//! `routes!`. The functions of `teatro_silo::local` host grains that stay on
//! one thread, and those of `teatro_silo::shared` the others.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Pinned, Stateless, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::{Anywhere, SiloOnly, Worker};
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {}
//! # #[teatro::interface(name = "doc.desk", version = 1, key = (), placement = Worker)]
//! # pub trait DeskApi {}
//! # #[teatro::interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
//! # pub trait BusApi {}
//! # #[teatro::interface(name = "doc.signer", version = 1, key = (), placement = SiloOnly)]
//! # pub trait SignerApi {}
//! # #[derive(Clone, Default, LocalDispatch)]
//! # pub struct Lamp;
//! # #[derive(Default, LocalDispatch)]
//! # pub struct Desk;
//! # #[derive(Default, LocalDispatch)]
//! # pub struct Bus;
//! # #[derive(Default, LocalDispatch)]
//! # pub struct Signer;
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Grain for Desk { type Interface = DeskApi; type Error = NoReply; }
//! # impl Grain for Bus { type Interface = BusApi; type Error = NoReply; }
//! # impl Grain for Signer { type Interface = SignerApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//! # impl Stateless for Desk {}
//! # impl Pinned for Bus {}
//! # impl Pinned for Signer {}
//! use std::num::NonZeroUsize;
//!
//! use teatro::system::spawn::SpawnApi;
//! use teatro_silo::{Boot, Host, HostConfig, LocalTask, MemoryStores, PoolConfig};
//! use teatro_silo::{Silo, SiloConfig, Standalone, Stored, StoredConfig, local};
//! use teatro_tokio::TokioLocal;
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     lamps: Stored<Lamp, Self>,
//!     desks: Host<DeskApi, Self>,
//!     buses: Host<BusApi, Self>,
//!     signers: Host<SignerApi, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = TokioLocal;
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
//!     stored LampApi = Lamp => lamps,
//!     DeskApi => desks,
//!     BusApi => buses,
//!     SignerApi => signers,
//! });
//!
//! fn node(boot: &mut Boot<Node>, binding: TokioLocal) -> Node {
//!     let config = HostConfig::default;
//!     let four = PoolConfig::builder().members(NonZeroUsize::new(4).unwrap()).build();
//!     Node {
//!         binding,
//!         config: SiloConfig::default(),
//!         // Starts the activations of the virtual and stateless grains.
//!         spawner: local::spawner(boot, config()),
//!         // `MemoryStores` needs a grain that is `Clone`.
//!         lamps: local::host_stored(boot, StoredConfig::default(), MemoryStores),
//!         desks: local::host_stateless::<Desk, _>(boot, config()),
//!         buses: local::pin(boot, config(), [(1, Bus::default()), (2, Bus::default())]),
//!         signers: local::pool::<Signer, _>(boot, four, [()]),
//!     }
//! }
//! ```
//!
//! The crate page of teatro-tokio starts a silo and calls its grains.
//!
//! # The first turn of an activation
//!
//! A grain that has work to do before its first message, such as switching the
//! hardware to its stored state, handles [`Activated`]. It implements
//! [`LifecycleApi`] besides its own interface:
//!
//! ```
//! # use teatro::grain::{Grain, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::{NextTo, SiloOnly};
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = NextTo<BusApi>)]
//! # pub trait LampApi {}
//! # #[teatro::interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
//! # pub trait BusApi {
//! #     #[silo_only]
//! #     fn write(level: u8);
//! # }
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//! use teatro::grain::{Activated, LifecycleApi, LocalHandle};
//! use teatro::placement::LocalForKey;
//! use teatro::{Interfaces, LocalDispatch};
//!
//! #[derive(Default, LocalDispatch, Interfaces)]
//! #[interfaces(LifecycleApi)]
//! pub struct Lamp(bool);
//!
//! impl<C: LocalForKey<BusApi, Write>> LocalHandle<Activated, C> for Lamp {
//!     async fn handle(&mut self, _: Activated, cx: &mut C) -> Result<(), NoReply> {
//!         let level = if self.0 { 255 } else { 0 };
//!         Ok(cx.call_colocated(Write { level }).await?)
//!     }
//! }
//! ```
//!
//! The route of a grain that derives [`Interfaces`] names it with `as`, such as
//! `stored LampApi as Lamp => lamps`. Virtual grains, those hosted with `pin`
//! and the members of a pool get `Activated`. Stateless grains and those hosted
//! with `pin_all` do not.
//!
//! It is a write turn like any other, so a virtual grain is saved after it. If
//! it fails, a virtual grain, or one hosted with `pin`, takes its messages all
//! the same. A member of a pool is dropped, and the request it was started for
//! is refused. It does not wake a grain: one that must act after its silo
//! restarts sets a reminder, whose delivery activates it.
//!
//! # Rules all grains share
//!
//! - A panic in a grain ends the process, as the grain may be left half
//!   changed. Return an error instead.
//! - A write turn runs alone. Queries of one activation run side by side,
//!   except in a pool.
//! - A grain may take messages that are not in its interface, such as its own
//!   reminders: see [`Interfaces`].
//! - A message is one operation. To change its shape, add a new message, and
//!   keep taking the old one until no caller sends it.
//!
//! # Messages that expire
//!
//! A command to an actuator is worth nothing a minute later. Give it a time to
//! live ([`Message::TTL`]) with `#[message(ttl = ..)]` on its method. A message
//! whose time is over before its turn starts is never handled, and a call with
//! it is [refused](crate::messaging::CallError::Refused). A caller that stopped
//! waiting before that hears
//! [`NoReply`](crate::messaging::CallError::NoReply).
//!
//! - The time left travels with the message, and each silo counts it down on
//!   its own clock. So the clocks of silos need not agree.
//! - Time on the way between two silos is not counted, though a message that is
//!   on the way for longer than its time left is dropped. So it can be handled
//!   late by at most one more time to live for each hop. A link that cannot
//!   bound that time takes no message that expires.
//! - Whatever a turn sends or calls expires no later than the request which
//!   that turn handles.
//! - For a message that a reminder delivers, the time starts when the reminder
//!   was due.

use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::time::Duration;

use derive_where::derive_where;

use crate::dispatch::Embed;
use crate::dispatch::Mailboxes;
use crate::dispatch::Pick;
use crate::persistence::Settled;
use crate::placement::Placement;
use crate::placement::SingleActivation;
use crate::placement::Worker;
use crate::wire::InterfaceId;

/// A message: one operation of a [`GrainInterface`].
///
/// `#[teatro::interface]` makes one of each method, and the derive
/// `teatro::Message` makes one of a struct. To change its shape, see
/// [the rules all grains share](crate::grain#rules-all-grains-share).
pub trait Message: 'static {
    /// The name on the wire, which must stay the same across releases.
    const NAME: &'static str;
    /// How long after it was sent the message is still worth handling. `None`,
    /// the default, never expires. See
    /// [messages that expire](crate::grain#messages-that-expire).
    const TTL: Option<Duration> = None;
    /// What a caller gets from a turn that succeeds.
    type Reply: 'static;
}

/// What a grain takes, and where it may run: all that a caller needs to know.
///
/// Declare one with `#[teatro::interface]`. Every silo that calls the grain
/// shares it, and only those that host the grain link its implementation, a
/// [`Grain`].
pub trait GrainInterface: Sized + 'static {
    /// The name on the wire, which must stay the same across releases.
    const NAME: &'static str;
    /// The version of the interface. Silos advertise it. During a rolling
    /// deployment the directory prefers a silo with the version of the caller
    /// or a later one.
    const VERSION: u16;
    /// The interfaces this one is generic over, so that for example the
    /// reminders of two interfaces differ on the wire. Empty by default.
    const PARAMS: &'static [InterfaceId] = &[];
    /// Whether each pinned grain has an unbounded lane beside its mailbox, for
    /// what the runtime alone hands it. `false` by default: only the interface
    /// that runs a silo's tasks needs it, and it does nothing on any other.
    const LANE: bool = false;
    /// What tells the grains of this interface apart.
    type Key: Clone + Eq + fmt::Debug + 'static;
    /// The mailbox: one variant per message, built with `From`.
    type Request;
    /// Where the grains may run: see
    /// [choosing a placement](crate::placement#choosing-a-placement).
    type Placement: Placement<Self>;
}

/// Interface `Self` takes message `M` from callers.
///
/// `#[teatro::interface]` implements it for each method, except those marked
/// `#[outcome(..)]` or `#[callback]`.
pub trait Accepts<M: Message>: GrainInterface<Request: From<M>> {}

/// The mailbox of interface `Self` takes message `M`, from callers or from the
/// runtime alone.
///
/// It holds for all it [`Accepts`], and for what callers cannot send: the
/// [`Outcome`](crate::messaging::Outcome) of a call and the items of a topic.
pub trait Receives<M: Message>: GrainInterface<Request: From<M>> {}

impl<I: Accepts<M>, M: Message> Receives<M> for I {}

/// The address of a grain: its interface and its key.
///
/// Making one does nothing to the grain: it neither activates nor looks for it.
#[derive_where(Clone, PartialEq, Eq)]
#[derive_where(Hash; I::Key)]
pub struct GrainId<I: GrainInterface> {
    key: I::Key,
}

impl<I: GrainInterface> GrainId<I> {
    /// The grain of interface `I` with this key.
    pub const fn new(key: I::Key) -> Self {
        Self { key }
    }

    /// The key of the grain.
    pub const fn key(&self) -> &I::Key {
        &self.key
    }
}

impl<I: GrainInterface> fmt::Debug for GrainId<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple(I::NAME).field(&self.key).finish()
    }
}

/// A type that implements an interface.
///
/// Implement it together with the trait of its kind, [`Virtual`],
/// [`Stateless`] or [`Pinned`]: see
/// [writing a grain](crate::grain#writing-a-grain).
pub trait Grain: 'static {
    /// The interface this grain implements.
    type Interface: GrainInterface;
    /// What a handler that fails returns. The caller does not see it, only
    /// [`CallError::NoReply`](crate::messaging::CallError::NoReply). Often
    /// [`NoReply`](crate::messaging::NoReply).
    type Error;
}

/// A grain that exists for every key, and whose value is its stored state.
///
/// It is activated by its first message, from [`Default`] if it was never
/// stored, and saved after every write turn. Its interface needs a placement
/// that allows one activation per key, a [`SingleActivation`].
///
/// See [virtual grains](crate::grain#virtual-grains) for an example.
pub trait Virtual: Grain<Interface: GrainInterface<Placement: SingleActivation>> + Default {
    /// Where the grain keeps which messages of persistent channels it
    /// settled. `None`, the default, means that it takes none.
    ///
    /// Hand out the same field in every state, and leave it to the runtime:
    /// see [persistent channels](crate::persistence#persistent-channels).
    fn settled(&mut self) -> Option<&mut Settled> {
        None
    }
}

/// A grain without state, made for one request and dropped after it.
///
/// It is made from [`Default`]. Its interface is placed [`Worker`], and it
/// takes queries only.
///
/// See [stateless grains](crate::grain#stateless-grains) for an example.
pub trait Stateless: Grain<Interface: GrainInterface<Placement = Worker>> + Default {}

/// A grain that its silo creates with what it owns, such as a bus or a socket.
///
/// It is never stored nor moved. If its interface is a
/// [`Capability`](crate::placement::Capability), hosting it gives the silo that
/// capability.
///
/// See [pinned grains](crate::grain#pinned-grains) for an example.
pub trait Pinned: Grain {}

/// Handles message `M` in a write turn.
///
/// `C` is the context: bound it by what the handler needs, such as
/// [`LocalCaller`](crate::messaging::LocalCaller). A query takes [`LocalQuery`]
/// instead. A silo written with `silo!` of teatro-silo runs it on several
/// threads too; the functions of `teatro_silo::shared` need [`Handle`].
pub trait LocalHandle<M: Message, C>: Grain {
    /// Handle one message, alone. `Err` leaves the caller without a reply. A
    /// virtual grain is saved after either, unless an `Ok` turn chose otherwise
    /// with [`Persist`](crate::persistence::Persist).
    fn handle(&mut self, msg: M, cx: &mut C)
    -> impl Future<Output = Result<M::Reply, Self::Error>>;
}

/// [`LocalHandle`] with `Send` futures, for an executor of several threads.
///
/// An executor of one thread can run it too.
pub trait Handle<M: Message, C>: Grain + Send {
    /// Handle one message, as [`LocalHandle::handle`].
    fn handle(
        &mut self,
        msg: M,
        cx: &mut C,
    ) -> impl Future<Output = Result<M::Reply, Self::Error>> + Send;
}

/// Answers message `M` in a query turn.
///
/// A query leaves the grain as it is and never saves it. It can run beside
/// other queries of the same activation. The functions of `teatro_silo::shared`
/// need [`Query`].
pub trait LocalQuery<M: Message, C>: Grain {
    /// Answer one message. `Err` leaves the caller without a reply.
    fn query(&self, msg: M, cx: &mut C) -> impl Future<Output = Result<M::Reply, Self::Error>>;
}

/// [`LocalQuery`] with `Send` futures, for an executor of several threads.
pub trait Query<M: Message, C>: Grain + Sync {
    /// Answer one message, as [`LocalQuery::query`].
    fn query(
        &self,
        msg: M,
        cx: &mut C,
    ) -> impl Future<Output = Result<M::Reply, Self::Error>> + Send;
}

/// The message a grain gets first in each activation, if it asks for it.
///
/// Only the runtime sends it. See
/// [the first turn of an activation](crate::grain#the-first-turn-of-an-activation).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Activated(());

impl Activated {
    pub(crate) const fn new() -> Self {
        Self(())
    }
}

impl Message for Activated {
    const NAME: &'static str = "_teatro.activated";
    type Reply = ();
}

/// The interface a grain implements besides its own to get [`Activated`].
///
/// No caller can address it. See
/// [the first turn of an activation](crate::grain#the-first-turn-of-an-activation).
#[derive(Debug)]
pub enum LifecycleApi {}

impl GrainInterface for LifecycleApi {
    const NAME: &'static str = "_teatro.lifecycle";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = Activated;
    type Placement = crate::SiloOnly;
}

impl Accepts<Activated> for LifecycleApi {}

/// The interfaces a grain implements besides its own.
///
/// Derive it with `teatro::Interfaces` and name them in `#[interfaces(..)]`.
/// The grain then takes the messages of all of them, such as [`Activated`], or
/// those its own reminders deliver, which callers need not see.
pub trait Interfaces: Grain {
    /// The mailbox of the grain: the mailboxes of its interface and then of the
    /// others, as an [`Also`](crate::runtime::Also) list.
    type Mailbox: From<<Self::Interface as GrainInterface>::Request> + 'static;

    /// The interface of the grain and then the others, as an
    /// [`Also`](crate::runtime::Also) list in the order of
    /// [`Mailbox`](Self::Mailbox).
    type Implements: Mailboxes<Mail = Self::Mailbox>;

    /// Put `msg` in the mailbox of the grain, whichever of its interfaces
    /// accepts it.
    fn mail<M, N>(msg: M) -> Self::Mailbox
    where
        Self::Implements: Pick<M, N>,
        Self::Mailbox: Embed<<Self::Implements as Pick<M, N>>::Request, N>,
    {
        Self::Mailbox::embed(<Self::Implements as Pick<M, N>>::request(msg))
    }
}

/// Context: which grain is running.
///
/// Bound `C` by it to learn your own key, or to have an answer sent to
/// yourself. The context of a client does not have it, as it runs no grain.
pub trait Activation {
    /// The interface of the running grain.
    type Interface: GrainInterface;
    /// The address of the running grain.
    fn id(&self) -> &GrainId<Self::Interface>;
}
