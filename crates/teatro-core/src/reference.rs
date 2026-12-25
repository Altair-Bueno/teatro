//! References to grains: what [`messaging`](crate::messaging) shows of them,
//! and what `#[interface]` builds on.

use core::fmt;
use core::future::Future;

use crate::grain::Accepts;
use crate::grain::GrainId;
use crate::grain::GrainInterface;
use crate::grain::Message;
use crate::grain::Receives;
use crate::messaging::CallError;
use crate::messaging::LocalCallInto;
use crate::messaging::LocalCaller;
use crate::messaging::LocalMessenger;
use crate::messaging::Outcome;
use crate::messaging::Undelivered;
use crate::placement::Capability;
use crate::placement::LocalOnSilo;
use crate::placement::Remote;
use crate::placement::SiloOnly;

/// A grain and the context to reach it from.
///
/// `cx.grain::<HelloApi>("Alice")` gives the `HelloRef` that
/// `#[interface]` writes, with a method for each message a caller may send. It
/// dereferences to this type, which has what is the same for every interface.
/// The context `C` is `&mut` that of the turn, or a client outside any grain.
///
/// The futures of its methods borrow it, so one made in the same statement has
/// to be awaited there. To spawn the call, make the reference within an
/// `async move` block. Whether that future is `Send` is up to the context: it
/// is for the client of a shared silo whose type is named, but code generic
/// over the silo can't rely on it.
pub struct Reference<I: GrainInterface, C> {
    id: GrainId<I>,
    context: C,
}

impl<I: GrainInterface, C> fmt::Debug for Reference<I, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Reference").field(&self.id).finish()
    }
}

impl<I: GrainInterface, C> Reference<I, C> {
    /// The grain `id`, reached from `context`. `grain` on a context calls this;
    /// an interface written by hand can use it directly.
    pub const fn new(id: GrainId<I>, context: C) -> Self {
        Self { id, context }
    }

    /// The grain it refers to.
    pub const fn id(&self) -> &GrainId<I> {
        &self.id
    }

    /// Send `msg`, and get a future of its reply once teatro has taken charge
    /// of it, as [`LocalCaller::call`].
    ///
    /// # Errors
    ///
    /// [`Undelivered`] hands `msg` back when teatro could not take charge of
    /// it.
    pub async fn request<M: Message>(&mut self, msg: M) -> Result<C::Pending, Undelivered<M>>
    where
        I: Accepts<M> + GrainInterface<Placement: Remote>,
        C: LocalCaller<I, M>,
    {
        self.context.call(&self.id, msg).await
    }

    /// Send `msg` one way, as [`LocalMessenger::send`].
    ///
    /// # Errors
    ///
    /// [`Undelivered`] hands `msg` back when teatro could not take charge of
    /// it.
    pub async fn post<M: Message>(&mut self, msg: M) -> Result<(), Undelivered<M>>
    where
        I: Accepts<M> + GrainInterface<Placement: Remote>,
        C: LocalMessenger<I, M>,
    {
        self.context.send(&self.id, msg).await
    }
}

/// An interface that has a type for references to its grains.
///
/// `#[interface]` implements it. Written by hand, it can say that the
/// reference is the [`Reference`] itself.
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no type for references to its grains",
    note = "`#[interface]` writes one unless the interface is `private`"
)]
pub trait Referable: GrainInterface {
    /// The type of a reference used from the context `C`.
    type Ref<C>;

    /// Wrap `reference` into it.
    fn refer<C>(reference: Reference<Self, C>) -> Self::Ref<C>;
}

/// Context: refer to a grain, to call it.
///
/// Every context has it, through [`LocalCaller`], [`LocalMessenger`] and
/// [`LocalOnSilo`], so a handler needs no import. What the reference can do
/// depends on which of those the context implements.
pub trait GrainContext {
    /// The grain `key` of the interface `I`.
    ///
    /// Anything that converts into the key will do, such as a `&str` for a
    /// `String`. An integer literal needs its suffix, as in `1_u8`: without one
    /// it is an `i32`.
    #[must_use = "a reference sends nothing by itself"]
    fn grain<I: Referable>(&mut self, key: impl Into<I::Key>) -> I::Ref<&mut Self> {
        I::refer(Reference::new(GrainId::new(key.into()), self))
    }
}

impl<C: ?Sized> GrainContext for C {}

/// How grains of a placement are called from the context `C`: those that may
/// live on another silo through [`LocalCaller`], those of this silo through
/// [`LocalOnSilo`].
///
/// The placement implements it, so an alias or a placement of the user is
/// called the right way.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{C}` cannot call a grain of `{I}` with `{M}`",
    label = "needs `LocalOnSilo<{I}, {M}>`",
    note = "grains of `{I}` are reached on their own silo only, by its grains: bound the context of the handler by `LocalOnSilo<{I}, {M}>`"
)]
pub trait Asks<C, I: Accepts<M>, M: Message> {
    fn ask(
        context: &mut C,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>>;
}

impl<P, C, I, M> Asks<C, I, M> for P
where
    P: Remote,
    I: Accepts<M> + GrainInterface<Placement = P>,
    M: Message,
    C: LocalCaller<I, M>,
{
    async fn ask(context: &mut C, to: &GrainId<I>, msg: M) -> Result<M::Reply, CallError> {
        let called = context.call(to, msg).await;
        called.map_err(|undelivered| undelivered.error())?.await
    }
}

impl<C, I, M> Asks<C, I, M> for SiloOnly
where
    I: Capability + Accepts<M>,
    M: Message,
    C: LocalOnSilo<I, M>,
{
    fn ask(
        context: &mut C,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> {
        context.call_on_silo(to.key(), msg)
    }
}

/// Call the grain of `reference` with `msg`, for the methods that
/// `#[interface]` writes.
#[doc(hidden)]
pub fn ask<I, M, C>(
    reference: &mut Reference<I, C>,
    msg: M,
) -> impl Future<Output = Result<M::Reply, CallError>>
where
    I: Accepts<M>,
    M: Message,
    I::Placement: Asks<C, I, M>,
{
    I::Placement::ask(&mut reference.context, &reference.id, msg)
}

impl<I, M, C> LocalMessenger<I, M> for &mut C
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    C: LocalMessenger<I, M>,
{
    fn send(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> {
        C::send(self, to, msg)
    }
}

impl<I, M, C> LocalCaller<I, M> for &mut C
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    C: LocalCaller<I, M>,
{
    type Pending = C::Pending;

    fn call(
        &mut self,
        to: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> {
        C::call(self, to, msg)
    }
}

impl<I, M, J, R, C> LocalCallInto<I, M, J, R> for &mut C
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
    J: Receives<R> + GrainInterface<Placement: Remote>,
    R: Outcome<M>,
    C: LocalCallInto<I, M, J, R>,
{
    fn call_into(
        &mut self,
        to: &GrainId<I>,
        msg: M,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> {
        C::call_into(self, to, msg, reply_to, context)
    }
}

impl<I, M, C> LocalOnSilo<I, M> for &mut C
where
    I: Capability + Accepts<M>,
    M: Message,
    C: LocalOnSilo<I, M>,
{
    fn call_on_silo(
        &mut self,
        key: &I::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> {
        C::call_on_silo(self, key, msg)
    }
}
