//! The machinery behind the dispatch of requests, shown in [`runtime`](crate::runtime).

use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;

use crate::grain::Accepts;
use crate::grain::Activated;
use crate::grain::Grain;
use crate::grain::GrainInterface;
use crate::grain::Handle;
use crate::grain::LifecycleApi;
use crate::grain::LocalHandle;
use crate::grain::Message;

/// How a request runs: next to others, or alone.
///
/// A write turn holds its grain while it awaits. A call that comes back to the
/// grain waits for that turn, until the response timeout ends it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    /// Next to the other queries of the activation, through
    /// [`LocalQuery`](crate::grain::LocalQuery). Never saved.
    Read,
    /// Alone, through [`LocalHandle`]. A virtual grain is saved afterwards,
    /// unless the turn succeeded and [chose otherwise](crate::persistence).
    Write,
}

/// Takes the reply to a message `M`, to pass it to the caller.
///
/// A runtime implements it, for example to encode the reply. It holds the reply
/// until the turn is saved, unless the turn skipped or deferred its save. If
/// the save fails, the caller gets
/// [`CallError::NoReply`](crate::messaging::CallError::NoReply) instead.
pub trait Respond<M: Message> {
    /// Hand over the reply of a handler that succeeded.
    fn respond(&mut self, reply: M::Reply);
}

/// Runs the requests of a grain with its handlers.
///
/// The derive `teatro::LocalDispatch` writes it from the handlers of the grain,
/// and a runtime calls it: [`query`](Self::query) for requests that
/// [`access`](Self::access) says are reads, several at once if it likes, and
/// [`dispatch`](Self::dispatch) for the others, alone. [`Dispatch`] is the same
/// with `Send` futures.
pub trait LocalDispatch<C, R>: Grain {
    /// The requests the grain takes: those of its interface, and of the others
    /// it [implements](crate::grain::Interfaces).
    type Mailbox: From<<Self::Interface as GrainInterface>::Request>;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// The first request of every activation, if the grain takes
    /// [`Activated`].
    #[must_use]
    fn activated() -> Option<Self::Mailbox> {
        None
    }

    /// Run the handler for `request` and send its reply to `responder`, if it
    /// succeeds.
    ///
    /// # Errors
    ///
    /// The error of the handler.
    fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Run the query handler for `request` and send its reply to `responder`.
    ///
    /// # Errors
    ///
    /// The request itself, not handled, if it needs a write turn. The inner
    /// error is that of the handler.
    fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, Self::Mailbox>>;
}

/// [`LocalDispatch`] with `Send` futures, for an executor of several threads.
///
/// The derive `teatro::Dispatch` writes it.
pub trait Dispatch<C, R>: Grain + Send + Sync {
    /// The requests the grain takes: those of its interface, and of the others
    /// it [implements](crate::grain::Interfaces).
    type Mailbox: From<<Self::Interface as GrainInterface>::Request> + Send;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// The first request of every activation, if the grain takes
    /// [`Activated`].
    #[must_use]
    fn activated() -> Option<Self::Mailbox> {
        None
    }

    /// Run the handler for `request` and send its reply to `responder`, if it
    /// succeeds.
    ///
    /// # Errors
    ///
    /// The error of the handler.
    fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Run the query handler for `request` and send its reply to `responder`.
    ///
    /// # Errors
    ///
    /// The request itself, not handled, if it needs a write turn. The inner
    /// error is that of the handler.
    fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, Self::Mailbox>> + Send;
}

/// Which turns a grain takes an interface's messages in, as the interface
/// declares them: its queries as reads, through [`LocalQuery`](crate::grain::LocalQuery) or
/// [`Query`](crate::grain::Query), and the rest as writes, through [`LocalHandle`] or
/// [`Handle`].
#[derive(Debug)]
pub enum Declared {}

/// Every message of the interface in a read turn, through [`LocalQuery`](crate::grain::LocalQuery) or
/// [`Query`](crate::grain::Query), whatever the interface declares: for grains that serve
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

/// [`LocalServe`] with `Send` futures, for an executor of several threads.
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

/// The interfaces of a grain, as a list whose mailboxes make one.
///
/// The macros build the list. It is the bound of
/// [`Interfaces::Implements`](crate::grain::Interfaces::Implements).
pub trait Mailboxes {
    /// The mailboxes of the interfaces, in the same order.
    type Mail;
}

impl<J: GrainInterface, T: Mailboxes> Mailboxes for Also<J, T> {
    type Mail = Also<J::Request, T::Mail>;
}

impl Mailboxes for Infallible {
    type Mail = Self;
}
