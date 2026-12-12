use core::fmt;
use core::future::Future;
use core::hash::{Hash, Hasher};

use crate::{InterfaceId, Placement};

/// A typed message.
///
/// One message type is one operation of a [`GrainInterface`]. Changing its
/// shape means a new message type; keep the old one accepted and convert it
/// with `From` until no caller sends it.
pub trait Message: 'static {
    /// Stable name on the wire.
    const NAME: &'static str;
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
    /// Interfaces this one is generic over, so that for example the timers
    /// of two different interfaces have different identities on the wire.
    const PARAMS: &'static [InterfaceId] = &[];
    /// Identity of one grain of this interface.
    type Key: Clone + Eq + fmt::Debug + 'static;
    /// Mailbox type: one variant per accepted message, built with `From`.
    type Request;
    /// Where grains of this interface run: [`Anywhere`](crate::Anywhere),
    /// [`NextTo`](crate::NextTo) a capability, or [`SiloOnly`](crate::SiloOnly)
    /// for capabilities themselves.
    type Placement: Placement<Self>;
}

/// Declares that interface `Self` accepts message `M`.
pub trait Accepts<M: Message>: GrainInterface<Request: From<M>> {}

/// Typed reference to one grain.
///
/// Holding an id costs nothing: it neither activates nor locates the grain.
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

impl<I: GrainInterface> Clone for GrainId<I> {
    fn clone(&self) -> Self {
        Self::new(self.key.clone())
    }
}

impl<I: GrainInterface> PartialEq for GrainId<I> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl<I: GrainInterface> Eq for GrainId<I> {}

impl<I: GrainInterface<Key: Hash>> Hash for GrainId<I> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
    }
}

impl<I: GrainInterface> fmt::Debug for GrainId<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple(I::NAME).field(&self.key).finish()
    }
}

/// A grain implementation: the only building block of teatro.
///
/// Grains come in two kinds, [`Virtual`] and [`Pinned`], which share every
/// trait in this module and differ only in how they are activated.
pub trait Grain: 'static {
    /// The interface this grain implements.
    type Interface: GrainInterface;
    /// Failure of a turn, reported to callers as [`NoReply`](crate::NoReply).
    type Error;
}

/// A grain activated on demand and resumable on another silo.
///
/// The grain value is its persisted state: there is no other in-memory state.
/// A grain never stored before starts from [`Default`]. After every
/// [`LocalHandle`] turn, `Ok` or `Err`, the runtime saves the value: a
/// handler that must not change state on failure leaves it untouched until
/// it knows the outcome. [`LocalQuery`] turns never save.
///
/// A silo can host the grain only if its context provides every capability
/// the handlers ask for, which is checked when the silo registers the grain.
pub trait Virtual: Grain + Default {}

/// A grain created by its silo, together with resources such as a bus, a
/// socket or a key, and never stored or moved.
///
/// Hosting a pinned grain whose interface is a
/// [`Capability`](crate::Capability) is what gives a silo that capability.
pub trait Pinned: Grain {}

/// Mutating handler for message `M`, given capabilities through context `C`.
///
/// Runs on single-threaded or thread-per-core executors.
pub trait LocalHandle<M: Message, C>: Grain<Interface: Accepts<M>> {
    /// Handle one message. The state is saved either way; `Err` means the
    /// caller gets no reply.
    fn handle(&mut self, msg: M, cx: &mut C)
    -> impl Future<Output = Result<M::Reply, Self::Error>>;
}

/// [`LocalHandle`] for work-stealing executors.
///
/// A local executor can run it too, provided its context implements the
/// `Send` variants of the capabilities the grain asks for.
pub trait Handle<M: Message, C>: Grain<Interface: Accepts<M>> + Send {
    /// Handle one message. The state is saved either way; `Err` means the
    /// caller gets no reply.
    fn handle(
        &mut self,
        msg: M,
        cx: &mut C,
    ) -> impl Future<Output = Result<M::Reply, Self::Error>> + Send;
}

/// Read-only handler for message `M`. Never saves; may interleave with other
/// queries on the same activation.
pub trait LocalQuery<M: Message, C>: Grain<Interface: Accepts<M>> {
    /// Answer one message without changing state.
    fn query(&self, msg: M, cx: &mut C) -> impl Future<Output = Result<M::Reply, Self::Error>>;
}

/// [`LocalQuery`] for work-stealing executors.
pub trait Query<M: Message, C>: Grain<Interface: Accepts<M>> + Sync {
    /// Answer one message without changing state.
    fn query(
        &self,
        msg: M,
        cx: &mut C,
    ) -> impl Future<Output = Result<M::Reply, Self::Error>> + Send;
}

/// Whether a request runs as a [`LocalHandle`] or a [`LocalQuery`] turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    /// Query turn: never saved.
    Read,
    /// Handle turn: saved after it ends, whatever its outcome.
    Write,
}

/// Runtime-side sink for the reply to message `M`.
///
/// The runtime picks the representation: a local responder moves the reply
/// into the caller's slot, a wire responder encodes it with its codec. Either
/// way it holds the reply until the turn is saved; if the save fails the
/// caller sees [`NoReply`](crate::NoReply).
pub trait Respond<M: Message> {
    /// Hand over the reply of a successful handler.
    fn respond(&mut self, reply: M::Reply);
}

/// Routes the mailbox enum of the grain's interface to its handlers.
///
/// This is what the runtime calls; grain authors implement
/// [`LocalHandle`] and [`LocalQuery`] and let a derive generate this trait.
pub trait LocalDispatch<C, R>: Grain {
    /// Whether `request` needs a write turn.
    fn access(request: &<Self::Interface as GrainInterface>::Request) -> Access;

    /// Run the handler for `request` and send its reply to `responder`.
    fn dispatch(
        &mut self,
        request: <Self::Interface as GrainInterface>::Request,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>>;
}

/// [`LocalDispatch`] for work-stealing executors.
pub trait Dispatch<C, R>: Grain + Send {
    /// Whether `request` needs a write turn.
    fn access(request: &<Self::Interface as GrainInterface>::Request) -> Access;

    /// Run the handler for `request` and send its reply to `responder`.
    fn dispatch(
        &mut self,
        request: <Self::Interface as GrainInterface>::Request,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Capability: the identity of the running activation.
pub trait Activation {
    /// Interface of the running grain.
    type Interface: GrainInterface;
    /// Id of the running grain.
    fn id(&self) -> &GrainId<Self::Interface>;
}
