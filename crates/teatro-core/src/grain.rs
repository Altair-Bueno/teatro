//! Grains, their interfaces and the messages they take.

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

/// A typed message.
///
/// One message type is one operation of a [`GrainInterface`]. Changing its
/// shape means a new message type; keep the old one accepted and convert it
/// with `From` until no caller sends it.
pub trait Message: 'static {
    /// Stable name on the wire.
    const NAME: &'static str;
    /// How long the message stays worth delivering after it is sent, such
    /// as a few seconds for a command to an actuator. `None` never expires.
    ///
    /// The time left travels with the message: each silo subtracts the time
    /// the message spent with it on its own monotonic clock, so silos need
    /// not agree on the time. Time in transit is bounded by the TTL but not
    /// subtracted: the receiving silo restarts the countdown with the time
    /// left when the frame left, so a request may be handled up to its transit
    /// time late, at most one extra TTL per hop. An expired request is never
    /// handled; its caller sees
    /// [`CallError::NoReply`](crate::CallError::NoReply). A call made during
    /// a turn expires no later than the request that turn is handling.
    ///
    /// The time of a message a reminder delivers counts from when the
    /// reminder was due by its schedule, not from when it was set, first sent
    /// or sent again, and not from the request of the turn that set it. What
    /// becomes of a reminder whose message expired, and how far the clocks of
    /// silos matter, is told with the reminders of teatro-system.
    const TTL: Option<Duration> = None;
    /// Value returned to a caller by a successful turn.
    type Reply: 'static;
}

/// The public face of a grain, shared by every silo that may call it.
///
/// Implementations live in a separate type ([`Grain`]) linked only into silos
/// that host the grain.
pub trait GrainInterface: Sized + 'static {
    /// Stable name on the wire.
    const NAME: &'static str;
    /// Interface version, advertised by silos during rolling deployments.
    const VERSION: u16;
    /// Interfaces this one is generic over, so that for example the reminders
    /// of two different interfaces have different identities on the wire.
    const PARAMS: &'static [InterfaceId] = &[];
    /// Whether each pinned grain of this interface has, beside its bounded
    /// mailbox, a lane without a bound, for what the runtime hands it that
    /// nobody could be told to send again. What anyone else sends it meets
    /// the mailbox, and its backpressure.
    ///
    /// It costs a channel for each grain, and the runtime uses it only for
    /// the interface that runs a silo's tasks: on any other it does nothing.
    const LANE: bool = false;
    /// Identity of one grain of this interface.
    type Key: Clone + Eq + fmt::Debug + 'static;
    /// Mailbox type: one variant per accepted message, built with `From`.
    type Request;
    /// Where grains of this interface run: [`Anywhere`](crate::Anywhere),
    /// [`NextTo`](crate::NextTo) a capability, where another interface's may,
    /// as [`SameAs`](crate::SameAs), or [`SiloOnly`](crate::SiloOnly) for
    /// capabilities themselves.
    type Placement: Placement<Self>;
}

/// Declares that interface `Self` accepts message `M`.
pub trait Accepts<M: Message>: GrainInterface<Request: From<M>> {}

/// Declares that the mailbox of interface `Self` takes message `M`: every
/// message it [`Accepts`], and the callbacks only the runtime delivers, such
/// as the outcome of a call made with [`LocalCallInto`](crate::LocalCallInto)
/// or a topic item, which callers cannot send.
pub trait Receives<M: Message>: GrainInterface<Request: From<M>> {}

impl<I: Accepts<M>, M: Message> Receives<M> for I {}

/// Typed reference to one grain.
///
/// Holding an id costs nothing: it neither activates nor locates the grain.
#[derive_where(Clone, PartialEq, Eq)]
#[derive_where(Hash; I::Key)]
pub struct GrainId<I: GrainInterface> {
    key: I::Key,
}

impl<I: GrainInterface> GrainId<I> {
    /// Reference the grain of interface `I` with this key.
    pub const fn new(key: I::Key) -> Self {
        Self { key }
    }

    /// The grain key.
    pub const fn key(&self) -> &I::Key {
        &self.key
    }
}

impl<I: GrainInterface> fmt::Debug for GrainId<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple(I::NAME).field(&self.key).finish()
    }
}

/// A grain implementation: the only building block of teatro.
///
/// Grains come in three kinds, [`Virtual`], [`Stateless`] and [`Pinned`],
/// which share every trait in this module and differ only in how they are
/// activated and whether they are stored.
///
/// A panic in a grain, in a turn or outside of one, ends the process its silo
/// runs in, as the grain may be left half changed: a turn that cannot go on
/// returns an error instead.
pub trait Grain: 'static {
    /// The interface this grain implements.
    type Interface: GrainInterface;
    /// Failure of a turn, reported to callers as
    /// [`CallError::NoReply`](crate::CallError::NoReply).
    type Error;
}

/// A grain activated on demand and resumable on another silo.
///
/// The grain value is its persisted state: there is no other in-memory state.
/// A grain never stored before starts from [`Default`]. After every
/// [`LocalHandle`] turn, `Ok` or `Err`, the runtime saves the value: a
/// handler that must not change state on failure leaves it untouched until
/// it knows the outcome. A turn that succeeds may skip or defer its save
/// through [`Persist`](crate::Persist). [`LocalQuery`] turns never save.
///
/// A silo can host the grain only if its context provides every capability
/// the handlers ask for, which is checked when the silo registers the grain.
///
/// Its interface must be placed with a [`SingleActivation`] placement, so a
/// stored grain is never activated twice:
///
/// ```compile_fail,E0277
/// use teatro_core::{Grain, GrainInterface, Virtual, Worker};
///
/// enum Counter {}
/// impl GrainInterface for Counter {
///     const NAME: &'static str = "counter";
///     const VERSION: u16 = 1;
///     type Key = u8;
///     type Request = ();
///     type Placement = Worker;
/// }
///
/// #[derive(Default)]
/// struct Count(u64);
/// impl Grain for Count {
///     type Interface = Counter;
///     type Error = ();
/// }
/// // Workers run many activations at once: their counts would diverge.
/// impl Virtual for Count {}
/// ```
pub trait Virtual: Grain<Interface: GrainInterface<Placement: SingleActivation>> + Default {
    /// Where the grain keeps which messages of persistent channels it
    /// settled: `None`, the default, when it keeps that nowhere and so runs
    /// none.
    ///
    /// A grain that hands out a [`Settled`] does so in every state, its
    /// [`Default`] included, and stores it with the rest of its value. The
    /// runtime alone changes it, and takes it out before every write turn, so
    /// a handler finds it empty and what it leaves there is dropped: one that
    /// sets the whole grain back to its [`Default`] does not lose it. A turn
    /// that asks for [`Persistence::Clear`](crate::Persistence::Clear) does not
    /// either, as described there.
    ///
    /// So each message takes effect once in the grain's state. What a turn did
    /// outside its grain, such as the messages it sent, is repeated when its
    /// save failed or its silo crashed: a receiver that must not count it twice
    /// needs an id of its own in the message, even behind a persistent channel,
    /// which stores the repeat as a new message.
    fn settled(&mut self) -> Option<&mut Settled> {
        None
    }
}

/// A grain without state: never loaded or stored, activated as many times as
/// needed on any silo that registered it, and dropped between turns.
///
/// Its interface is placed [`Worker`], so callers know to activate it on
/// their own silo without asking the directory. It implements only
/// [`LocalQuery`] and [`Query`]: changes made by a write turn would be lost,
/// so the runtime only runs its requests through the dispatch traits' `query`
/// and answers any write request with
/// [`CallError::NoReply`](crate::CallError::NoReply). It never receives
/// [`Activated`]. Because it never blocks a call cycle, it is where turns
/// that await replies with [`Caller`](crate::Caller) belong, such as an API
/// entry point.
pub trait Stateless: Grain<Interface: GrainInterface<Placement = Worker>> + Default {}

/// A grain created by its silo, together with resources such as a bus, a
/// socket or a key, and never stored or moved.
///
/// Hosting a pinned grain whose interface is a
/// [`Capability`](crate::Capability) is what gives a silo that capability.
pub trait Pinned: Grain {}

/// Mutating handler for message `M`, given capabilities through context `C`.
///
/// Runs on single-threaded or thread-per-core executors.
pub trait LocalHandle<M: Message, C>: Grain {
    /// Handle one message. The state is saved either way, unless an `Ok`
    /// turn chose otherwise through [`Persist`](crate::Persist); `Err`
    /// means the caller gets no reply.
    fn handle(&mut self, msg: M, cx: &mut C)
    -> impl Future<Output = Result<M::Reply, Self::Error>>;
}

/// [`LocalHandle`] for work-stealing executors.
///
/// A local executor can run it too, provided its context implements the
/// `Send` variants of the capabilities the grain asks for.
pub trait Handle<M: Message, C>: Grain + Send {
    /// Handle one message. The state is saved either way, unless an `Ok`
    /// turn chose otherwise through [`Persist`](crate::Persist); `Err`
    /// means the caller gets no reply.
    fn handle(
        &mut self,
        msg: M,
        cx: &mut C,
    ) -> impl Future<Output = Result<M::Reply, Self::Error>> + Send;
}

/// Read-only handler for message `M`. Never saves; may interleave with other
/// queries on the same activation.
pub trait LocalQuery<M: Message, C>: Grain {
    /// Answer one message without changing state.
    fn query(&self, msg: M, cx: &mut C) -> impl Future<Output = Result<M::Reply, Self::Error>>;
}

/// [`LocalQuery`] for work-stealing executors.
pub trait Query<M: Message, C>: Grain + Sync {
    /// Answer one message without changing state.
    fn query(
        &self,
        msg: M,
        cx: &mut C,
    ) -> impl Future<Output = Result<M::Reply, Self::Error>> + Send;
}

/// Delivered by the runtime as the first turn of every activation of a grain
/// whose interface accepts it, before any queued request.
///
/// It is an ordinary write turn with the grain's usual context, saved like
/// any other: a device grain can re-apply its stored state to the hardware.
/// Only runtimes send it: it has no wire encoding, and runtimes build it
/// with [`runtime::activated`](crate::runtime::activated) and find out
/// whether a grain wants it through `LocalDispatch::activated`. A grain that
/// must wake up after its silo restarts registers a reminder: the reminder's
/// delivery activates it, and `Activated` runs first.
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

/// The interface of the activation lifecycle, which a grain implements
/// besides its own to receive [`Activated`] as the first turn of every
/// activation. Only runtimes send it, so it is never decoded from a frame
/// and grains reach it through no reference.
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

/// The interfaces a grain implements besides its own, which make its
/// mailbox the union of theirs. Derived with `#[derive(Interfaces)]`.
pub trait Interfaces: Grain {
    /// The grain's mailbox: an [`Also`](crate::runtime::Also) list of the mailboxes of its
    /// interface and then of every other interface it implements.
    type Mailbox: From<<Self::Interface as GrainInterface>::Request> + 'static;

    /// The grain's interface and then every other interface it implements,
    /// as an [`Also`](crate::runtime::Also) list in the order of [`Mailbox`](Self::Mailbox).
    type Implements: Mailboxes<Mail = Self::Mailbox>;

    /// Message `msg`, of whichever of the grain's interfaces accepts it, in
    /// the grain's mailbox.
    fn mail<M, N>(msg: M) -> Self::Mailbox
    where
        Self::Implements: Pick<M, N>,
        Self::Mailbox: Embed<<Self::Implements as Pick<M, N>>::Request, N>,
    {
        Self::Mailbox::embed(<Self::Implements as Pick<M, N>>::request(msg))
    }
}

/// Capability: the identity of the running activation.
pub trait Activation {
    /// Interface of the running grain.
    type Interface: GrainInterface;
    /// Id of the running grain.
    fn id(&self) -> &GrainId<Self::Interface>;
}
