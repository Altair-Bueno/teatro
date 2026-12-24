use core::future::Future;
use core::marker::PhantomData;

use derive_where::derive_where;

use crate::Accepts;
use crate::Activation;
use crate::CallError;
use crate::GrainId;
use crate::GrainInterface;
use crate::Message;

/// Where grains of an interface may run, declared by the interface so that
/// any silo can place them knowing only the interface.
///
/// Implemented by [`Anywhere`], [`NextTo`], [`SameAs`], [`Worker`] and
/// [`SiloOnly`].
///
/// Each silo evaluates it against its own [`Capabilities`] when it registers
/// a grain, and advertises the result to the directory. Choosing among the
/// silos that allow a grain is the directory's policy.
pub trait Placement<I: GrainInterface> {
    /// Whether `silo` may host `grain`, beyond having registered its type.
    fn allows<S: Capabilities + ?Sized>(silo: &S, grain: &GrainId<I>) -> bool;
}

/// What a silo hosts, as seen by placement.
pub trait Capabilities {
    /// Whether the silo hosts the capability grain `id`.
    fn hosts<C: Capability>(&self, id: &GrainId<C>) -> bool;

    /// Whether the grain `id` may live on the silo: it hosts the interface,
    /// rather than only reaching grains of it on other silos, and the
    /// placement of the interface allows `id` there.
    fn may_host<J: GrainInterface>(&self, id: &GrainId<J>) -> bool;
}

/// Placement of interfaces reachable from any silo, which [`Messenger`] and
/// [`Caller`] may target.
///
/// [`Messenger`]: crate::Messenger
/// [`Caller`]: crate::Caller
pub trait Remote {}

/// Virtual grains placed on any silo able to host them.
///
/// Pinned grains of such an interface live on the silo that pins their key,
/// and are reached from any silo of the cluster, one that pins other keys of
/// the interface included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Anywhere;

/// Virtual grains placed on the silo that hosts capability `C` for the same
/// key, such as a device grain next to that device's bus driver.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct NextTo<C>(PhantomData<fn() -> C>);

/// Virtual grains placed on any silo where the grain of `J` with the same key
/// may live, such as one that keeps something for that grain and needs what
/// its silo knows of `J`.
///
/// The two need not share a silo: the grain only stays off the silos that
/// `J`'s cannot live on, for lack of a host or because `J`'s own placement
/// forbids it there.
///
/// Two interfaces must not be placed as each other, nor one as itself: the
/// question where their grains may live then never ends.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct SameAs<J>(PhantomData<fn() -> J>);

/// Capabilities: pinned grains reachable only from their own silo, through
/// [`LocalOnSilo`] and [`LocalForKey`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SiloOnly;

/// [`Stateless`](crate::Stateless) grains: activated on the caller's silo
/// when it registered the grain, without asking the directory, and as many
/// times as needed. A silo that did not register it routes the message to
/// one that did; if it knows none, the sender gets
/// [`Undelivered`](crate::Undelivered).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Worker;

/// Placements whose grains have a single activation in the cluster,
/// recorded in the directory: the placements of [`Virtual`](crate::Virtual)
/// grains. [`Worker`] is not one, so a stored grain cannot be placed there.
pub trait SingleActivation {}

impl SingleActivation for Anywhere {}

impl<C> SingleActivation for NextTo<C> {}

impl<J> SingleActivation for SameAs<J> {}

impl Remote for Anywhere {}

impl<C> Remote for NextTo<C> {}

impl<J> Remote for SameAs<J> {}

impl Remote for Worker {}

impl<I: GrainInterface> Placement<I> for Worker {
    fn allows<S: Capabilities + ?Sized>(_: &S, _: &GrainId<I>) -> bool {
        true
    }
}

impl<I: GrainInterface> Placement<I> for Anywhere {
    fn allows<S: Capabilities + ?Sized>(_: &S, _: &GrainId<I>) -> bool {
        true
    }
}

impl<I: GrainInterface, C: Capability<Key = I::Key>> Placement<I> for NextTo<C> {
    fn allows<S: Capabilities + ?Sized>(silo: &S, grain: &GrainId<I>) -> bool {
        silo.hosts(&GrainId::<C>::new(grain.key().clone()))
    }
}

impl<I: GrainInterface, J: GrainInterface<Key = I::Key>> Placement<I> for SameAs<J> {
    fn allows<S: Capabilities + ?Sized>(silo: &S, grain: &GrainId<I>) -> bool {
        silo.may_host(&GrainId::<J>::new(grain.key().clone()))
    }
}

impl<I: GrainInterface> Placement<I> for SiloOnly {
    fn allows<S: Capabilities + ?Sized>(_: &S, _: &GrainId<I>) -> bool {
        false
    }
}

/// An interface whose implementation runs next to its users: reminders, stores,
/// hardware drivers, task spawners. A silo has the capability when it hosts a
/// [`Pinned`](crate::Pinned) grain implementing it.
pub trait Capability: GrainInterface<Placement = SiloOnly> {}

impl<I: GrainInterface<Placement = SiloOnly>> Capability for I {}

/// Context capability: call capability `C` on this silo.
///
/// A silo whose context does not implement it for a capability cannot host
/// grains that need it.
pub trait LocalOnSilo<C: Capability + Accepts<M>, M: Message> {
    /// Ask the capability grain `key` to handle `msg`.
    fn call_on_silo(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>>;
}

/// [`LocalOnSilo`] for work-stealing executors.
pub trait OnSilo<C: Capability + Accepts<M>, M: Message> {
    /// Ask the capability grain `key` to handle `msg`.
    fn call_on_silo(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send;
}

/// Context capability: call the capability grain `C` that shares this
/// grain's key. Only available to grains whose interface is placed
/// [`NextTo<C>`], so the bound and the placement cannot drift apart: no
/// context of a grain placed elsewhere can provide it.
///
/// ```compile_fail,E0271
/// use teatro_core::{Accepts, Activation, Anywhere, GrainId, GrainInterface};
/// use teatro_core::{CallError, LocalForKey, Message, SiloOnly};
///
/// enum Bus {}
/// impl GrainInterface for Bus {
///     const NAME: &'static str = "bus";
///     const VERSION: u16 = 1;
///     type Key = u8;
///     type Request = Ping;
///     type Placement = SiloOnly;
/// }
/// struct Ping;
/// impl Message for Ping {
///     const NAME: &'static str = "ping";
///     type Reply = ();
/// }
/// impl Accepts<Ping> for Bus {}
///
/// enum Roaming {}
/// impl GrainInterface for Roaming {
///     const NAME: &'static str = "roaming";
///     const VERSION: u16 = 1;
///     type Key = u8;
///     type Request = ();
///     type Placement = Anywhere;
/// }
///
/// struct Cx(GrainId<Roaming>);
/// impl Activation for Cx {
///     type Interface = Roaming;
///     fn id(&self) -> &GrainId<Roaming> {
///         &self.0
///     }
/// }
/// // A grain placed `Anywhere` cannot reach a bus keyed like itself.
/// impl LocalForKey<Bus, Ping> for Cx {
///     async fn call_colocated(&mut self, _: Ping) -> Result<(), CallError> {
///         Ok(())
///     }
/// }
/// ```
pub trait LocalForKey<C, M>: Activation<Interface: GrainInterface<Placement = NextTo<C>>>
where
    C: Capability + Accepts<M>,
    M: Message,
{
    /// Ask the colocated capability grain to handle `msg`.
    fn call_colocated(&mut self, msg: M) -> impl Future<Output = Result<M::Reply, CallError>>;
}

/// [`LocalForKey`] for work-stealing executors.
pub trait ForKey<C, M>: Activation<Interface: GrainInterface<Placement = NextTo<C>>>
where
    C: Capability + Accepts<M>,
    M: Message,
{
    /// Ask the colocated capability grain to handle `msg`.
    fn call_colocated(
        &mut self,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send;
}
