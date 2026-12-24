use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;

use crate::InterfaceId;
use crate::Placement;
use crate::Settled;
use crate::SingleActivation;
use crate::Worker;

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

/// Whether a request runs as a [`LocalHandle`] or a [`LocalQuery`] turn.
///
/// Query turns of one activation run alongside each other; a write turn runs
/// alone. A write turn holds the grain across its awaits, so a call that
/// cycles back to a grain in a write turn waits until the response timeout
/// ends the cycle with [`CallError::NoReply`](crate::CallError::NoReply).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    /// Query turn: leaves the grain's own value unchanged, whatever messages
    /// it sends. Never saved.
    Read,
    /// Handle turn: saved after it ends, whatever its outcome, unless it
    /// succeeded and chose otherwise through [`Persist`](crate::Persist).
    Write,
}

/// Runtime-side sink for the reply to message `M`.
///
/// The runtime picks the representation: a responder on the silo moves the
/// reply into the caller's slot, a wire responder encodes it with its codec.
/// Either way it holds the reply until the turn is saved, or released, when the
/// turn skipped or deferred its save; if the save fails the caller sees
/// [`CallError::NoReply`](crate::CallError::NoReply).
pub trait Respond<M: Message> {
    /// Hand over the reply of a successful handler.
    fn respond(&mut self, reply: M::Reply);
}

/// Routes the mailbox enum of the grain's interface to its handlers.
///
/// This is what the runtime calls; grain authors implement
/// [`LocalHandle`] and [`LocalQuery`] and let a derive generate this trait.
///
/// The runtime runs read requests through [`query`](Self::query), so several
/// can share the activation, and write requests through
/// [`dispatch`](Self::dispatch), alone.
pub trait LocalDispatch<C, R>: Grain {
    /// The requests the grain takes: its interface's mailbox, or the union
    /// of the mailboxes of every interface it implements.
    type Mailbox: From<<Self::Interface as GrainInterface>::Request>;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// The request delivered as the first turn of every activation: the
    /// [`Activated`] message, when the interface accepts it. The derive
    /// overrides it for such interfaces.
    #[must_use]
    fn activated() -> Option<Self::Mailbox> {
        None
    }

    /// Run the handler for `request` and send its reply to `responder`.
    fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Run the query handler for a read `request` and send its reply to
    /// `responder`. A write request is handed back as `Err`, unhandled.
    fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, Self::Mailbox>>;
}

/// [`LocalDispatch`] for work-stealing executors.
pub trait Dispatch<C, R>: Grain + Send + Sync {
    /// The requests the grain takes: its interface's mailbox, or the union
    /// of the mailboxes of every interface it implements.
    type Mailbox: From<<Self::Interface as GrainInterface>::Request> + Send;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// The request delivered as the first turn of every activation: the
    /// [`Activated`] message, when the interface accepts it. The derive
    /// overrides it for such interfaces.
    #[must_use]
    fn activated() -> Option<Self::Mailbox> {
        None
    }

    /// Run the handler for `request` and send its reply to `responder`.
    fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Run the query handler for a read `request` and send its reply to
    /// `responder`. A write request is handed back as `Err`, unhandled.
    fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, Self::Mailbox>> + Send;
}

/// Which turns a grain takes an interface's messages in, as the interface
/// declares them: its queries as reads, through [`LocalQuery`] or
/// [`Query`], and the rest as writes, through [`LocalHandle`] or
/// [`Handle`].
#[derive(Debug)]
pub enum Declared {}

/// Every message of the interface in a read turn, through [`LocalQuery`] or
/// [`Query`], whatever the interface declares: for grains that serve
/// requests side by side, such as a store over a remote database.
#[derive(Debug)]
pub enum Reads {}

/// Every message of the interface in a write turn, through [`LocalHandle`]
/// or [`Handle`], whatever the interface declares.
#[derive(Debug)]
pub enum Writes {}

/// A mailbox that may hold message `M`, which a grain's dispatch picks out
/// to take in a read turn when its interface serves it in a write turn.
///
/// Generated with the interface, for each of its messages.
pub trait Holds<M>: Sized {
    /// Whether this request is an `M`.
    fn holds(&self) -> bool;

    /// The `M` this request is, or the request itself.
    ///
    /// # Errors
    ///
    /// The request, when it is another message.
    fn take(self) -> Result<M, Self>;
}

/// Routes the mailbox of interface `Self` to the handlers of grain `G`, in
/// the turns `T` says: [`Declared`], [`Reads`] or [`Writes`].
///
/// Generated with the interface, next to its mailbox, so that whoever
/// implements it only writes handlers; a grain forwards its
/// [`LocalDispatch`] here.
pub trait LocalServe<G: Grain, C, R, T = Declared>: GrainInterface {
    /// Whether `request` needs a write turn.
    fn access(request: &Self::Request) -> Access;

    /// The request delivered as the first turn of every activation.
    #[must_use]
    fn activated() -> Option<Self::Request> {
        None
    }

    /// Run the handler of `grain` for `request` and send its reply to
    /// `responder`.
    fn dispatch(
        grain: &mut G,
        request: Self::Request,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), G::Error>>;

    /// Run the query handler of `grain` for a read `request` and send its
    /// reply to `responder`. A write request is handed back as `Err`.
    fn query(
        grain: &G,
        request: Self::Request,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Self::Request>>;
}

/// [`LocalServe`] for work-stealing executors.
pub trait Serve<G: Grain, C, R, T = Declared>: GrainInterface {
    /// Whether `request` needs a write turn.
    fn access(request: &Self::Request) -> Access;

    /// The request delivered as the first turn of every activation.
    #[must_use]
    fn activated() -> Option<Self::Request> {
        None
    }

    /// Run the handler of `grain` for `request` and send its reply to
    /// `responder`.
    fn dispatch(
        grain: &mut G,
        request: Self::Request,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), G::Error>> + Send;

    /// Run the query handler of `grain` for a read `request` and send its
    /// reply to `responder`. A write request is handed back as `Err`.
    fn query(
        grain: &G,
        request: Self::Request,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Self::Request>> + Send;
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

impl<G, C, R> LocalServe<G, C, R> for LifecycleApi
where
    G: LocalHandle<Activated, C>,
    R: Respond<Activated>,
{
    fn access(_: &Activated) -> Access {
        Access::Write
    }

    fn activated() -> Option<Activated> {
        Some(Activated::new())
    }

    async fn dispatch(
        grain: &mut G,
        request: Activated,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), G::Error> {
        grain.handle(request, cx).await?;
        responder.respond(());
        Ok(())
    }

    fn query(
        _: &G,
        request: Activated,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Activated>> {
        core::future::ready(Err(request))
    }
}

impl<G, C, R> Serve<G, C, R> for LifecycleApi
where
    G: Handle<Activated, C> + Sync,
    G::Error: Send,
    C: Send,
    R: Respond<Activated> + Send,
{
    fn access(_: &Activated) -> Access {
        Access::Write
    }

    fn activated() -> Option<Activated> {
        Some(Activated::new())
    }

    async fn dispatch(
        grain: &mut G,
        request: Activated,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), G::Error> {
        grain.handle(request, cx).await?;
        responder.respond(());
        Ok(())
    }

    fn query(
        _: &G,
        request: Activated,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Activated>> + Send {
        core::future::ready(Err(request))
    }
}

/// The mailbox of a grain that implements several interfaces: a request
/// of the first interface, `Here`, or of one of the rest, `There`. The
/// list ends with [`Infallible`](core::convert::Infallible).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Also<H, T> {
    /// A request of the first interface.
    Here(H),
    /// A request of one of the other interfaces.
    There(T),
}

impl<H, T> From<H> for Also<H, T> {
    fn from(request: H) -> Self {
        Self::Here(request)
    }
}

/// Where a request sits in an [`Also`] list: first.
#[derive(Debug)]
pub enum First {}

/// Where a request sits in an [`Also`] list: after the first, at `N`.
#[derive(Debug)]
pub struct After<N>(PhantomData<N>);

/// Puts a request of one of the interfaces of an [`Also`] list into it.
/// `N` says where that interface sits, and is always inferred.
pub trait Embed<R, N> {
    /// `request` in the list.
    fn embed(request: R) -> Self;
}

impl<R, T> Embed<R, First> for Also<R, T> {
    fn embed(request: R) -> Self {
        Self::Here(request)
    }
}

impl<H, T: Embed<R, N>, R, N> Embed<R, After<N>> for Also<H, T> {
    fn embed(request: R) -> Self {
        Self::There(T::embed(request))
    }
}

/// Picks, from an [`Also`] list of interfaces, the one that accepts message
/// `M`, and builds its request. `N` says where that interface sits, and is
/// always inferred.
pub trait Pick<M, N> {
    /// The interface that accepts `M`.
    type Interface: GrainInterface;
    /// Mailbox of the interface that accepts `M`.
    type Request;
    /// `msg` as a request of that interface.
    fn request(msg: M) -> Self::Request;
}

impl<J: Accepts<M>, T, M: Message> Pick<M, First> for Also<J, T> {
    type Interface = J;
    type Request = J::Request;

    fn request(msg: M) -> J::Request {
        J::Request::from(msg)
    }
}

impl<J, T: Pick<M, N>, M, N> Pick<M, After<N>> for Also<J, T> {
    type Interface = T::Interface;
    type Request = T::Request;

    fn request(msg: M) -> T::Request {
        T::request(msg)
    }
}

/// An [`Also`] list of interfaces, and the union of their mailboxes.
pub trait Mailboxes {
    /// An [`Also`] list of the mailboxes of the interfaces, in their order.
    type Mail;
}

impl<J: GrainInterface, T: Mailboxes> Mailboxes for Also<J, T> {
    type Mail = Also<J::Request, T::Mail>;
}

impl Mailboxes for Infallible {
    type Mail = Self;
}

/// The interfaces a grain implements besides its own, which make its
/// mailbox the union of theirs. Derived with `#[derive(Interfaces)]`.
pub trait Interfaces: Grain {
    /// The grain's mailbox: an [`Also`] list of the mailboxes of its
    /// interface and then of every other interface it implements.
    type Mailbox: From<<Self::Interface as GrainInterface>::Request> + 'static;

    /// The grain's interface and then every other interface it implements,
    /// as an [`Also`] list in the order of [`Mailbox`](Self::Mailbox).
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
