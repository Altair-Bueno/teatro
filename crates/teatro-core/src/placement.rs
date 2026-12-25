//! Where grains run, and how they reach what only their own silo has.
//!
//! An interface says where its grains may run, as its `placement`. A caller
//! never does: it only names the interface and the key.
//!
//! # Choosing a placement
//!
//! | Placement                    | The grain runs                                    | For             |
//! | ---------------------------- | ------------------------------------------------- | --------------- |
//! | [`Anywhere`]                 | on any silo that hosts it                         | virtual, pinned |
//! | [`NextTo<C>`](NextTo)        | on the silo with the capability `C` of its key    | virtual         |
//! | [`SameAs<J>`](SameAs)        | on any silo where `J` with the same key may       | virtual         |
//! | [`Worker`]                   | on the silo of its caller, if that one hosts it   | stateless       |
//! | [`SiloOnly`]                 | on its own silo, for the grains of that silo only | pinned          |
//!
//! Start with [`Anywhere`] for grains that have state. The placement says which
//! silos are allowed. Which of them gets a virtual grain is up to the directory
//! of the cluster.
//!
//! A virtual grain takes one of the first three. They give each key one
//! activation at a time in the cluster, which the directory records: see
//! [`SingleActivation`]. Only one that outlasts its silo's claims, as in a
//! process that stalled, can run beside the next.
//!
//! # Capabilities
//!
//! Hardware, sockets, secrets and stores belong to one silo. Put each in a
//! pinned grain whose interface is placed [`SiloOnly`]. That interface is then
//! a [`Capability`]: grains on the same silo ask for it with a bound on their
//! context, and other silos cannot reach it.
//!
//! Here a lamp lives on the silo that has the bus with its key:
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::Virtual;
//! use teatro::grain::{Grain, LocalHandle};
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::{LocalForKey, NextTo, SiloOnly};
//!
//! #[interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
//! pub trait BusApi {
//!     #[silo_only]
//!     fn write(level: u8);
//! }
//!
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = NextTo<BusApi>)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//! }
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Lamp(bool);
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//!
//! impl<C: LocalForKey<BusApi, Write>> LocalHandle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, cx: &mut C) -> Result<(), NoReply> {
//!         let level = if on { 255 } else { 0 };
//!         cx.call_colocated(Write { level }).await?;
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//! ```
//!
//! There are two ways to ask:
//!
//! - [`LocalForKey`] asks the one with the key of the grain. Only a grain
//!   placed [`NextTo`] the capability has it.
//! - [`LocalOnSilo`] asks the one with the key you give, from a grain with any
//!   placement. The silo may not host that key: the call is then
//!   [refused](crate::messaging::CallError::Refused).
//!
//! With the second bound, a grain asks through a
//! [reference](crate::messaging), as it asks any grain:
//! `cx.grain::<BusApi>(1_u8).write(255).await?`. Such a reference has no
//! `request` or `post`. [`LocalForKey`] has no counterpart on a reference.
//!
//! A silo that hosts no grain of the capability's interface cannot host the
//! grain: that does not compile. A missing key shows at run time: if no silo
//! has the bus 3, messages to the lamp 3 come back as
//! [`Undelivered`](crate::messaging::Undelivered).
//!
//! These calls wait like any other, up to the response timeout. A capability
//! must therefore never wait for the grains it serves, or the two could wait
//! for each other. It may [send](crate::messaging#sending-one-way) to them.

use core::future::Future;
use core::marker::PhantomData;

use derive_where::derive_where;

use crate::grain::Accepts;
use crate::grain::Activation;
use crate::grain::GrainId;
use crate::grain::GrainInterface;
use crate::grain::Message;
use crate::messaging::CallError;
use crate::messaging::GrainContext;
use crate::runtime::Capabilities;

/// Where the grains of an interface may run.
///
/// You name one of the types of this module in `#[teatro::interface]`. See
/// [choosing a placement](crate::placement#choosing-a-placement).
///
/// Each silo asks it about itself, and the directory chooses among those that
/// allow the grain.
pub trait Placement<I: GrainInterface> {
    /// Whether `silo` may host `grain`, provided it hosts the interface.
    fn allows<S: Capabilities + ?Sized>(silo: &S, grain: &GrainId<I>) -> bool;
}

/// A placement whose grains can be reached from any silo.
///
/// Sending messages needs it: see [`messaging`](crate::messaging). All
/// placements but [`SiloOnly`] have it.
pub trait Remote {}

/// On any silo that hosts the grain.
///
/// A pinned grain with this placement stays on the silo that pinned its key,
/// and is reached from all the others. Several silos can pin different keys of
/// one interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Anywhere;

/// On the silo that hosts the capability `C` with the same key, such as a lamp
/// next to its bus.
///
/// The grain asks it with [`LocalForKey`]. See
/// [capabilities](crate::placement#capabilities).
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct NextTo<C>(PhantomData<fn() -> C>);

/// On any silo where the grain of `J` with the same key may live.
///
/// For a grain that serves that one and needs what its silos have. The two need
/// not share a silo: this only rules out the silos that do not host `J`, or
/// that the placement of `J` forbids.
///
/// Do not place an interface as itself, nor two as each other: asking where
/// their grains may live then never ends.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct SameAs<J>(PhantomData<fn() -> J>);

/// Only for grains of the same silo: the placement of a [`Capability`].
///
/// They ask with [`LocalForKey`] or [`LocalOnSilo`]. See
/// [capabilities](crate::placement#capabilities).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SiloOnly;

/// On the silo of the caller, with as many activations as needed: for
/// [`Stateless`](crate::grain::Stateless) grains.
///
/// If the silo of the caller does not host the grain, another that does takes
/// the message. If the silo knows of none, the sender gets
/// [`Undelivered`](crate::messaging::Undelivered).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Worker;

/// A placement that gives each key one activation at a time in the cluster,
/// which the directory records.
///
/// [`Virtual`](crate::grain::Virtual) grains need one. [`Worker`] is none, as
/// the copies of a stored grain would diverge:
///
/// ```compile_fail,E0277
/// use teatro::grain::{Grain, Virtual};
/// use teatro::placement::Worker;
///
/// #[teatro::interface(name = "doc.counter", version = 1, key = u8, placement = Worker)]
/// pub trait CounterApi {}
///
/// #[derive(Default)]
/// pub struct Counter(u64);
///
/// impl Grain for Counter {
///     type Interface = CounterApi;
///     type Error = ();
/// }
///
/// impl Virtual for Counter {}
/// ```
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

/// An interface placed [`SiloOnly`], whose [`Pinned`](crate::grain::Pinned)
/// grains serve their own silo: a bus, a store, a spawner of tasks.
///
/// Every such interface has it. See
/// [capabilities](crate::placement#capabilities).
pub trait Capability: GrainInterface<Placement = SiloOnly> {}

impl<I: GrainInterface<Placement = SiloOnly>> Capability for I {}

/// Context: ask a capability of this silo, by its key.
///
/// See [capabilities](crate::placement#capabilities). [`OnSilo`] is the same
/// with `Send` futures.
pub trait LocalOnSilo<C: Capability + Accepts<M>, M: Message>: GrainContext {
    /// Ask the grain `key` of the capability to handle `msg`, and wait for its
    /// reply.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] if it did not run and will not, as when the silo
    /// does not host `key`. [`CallError::NoReply`] if it may have run.
    fn call_on_silo(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>>;
}

/// [`LocalOnSilo`] with `Send` futures, for an executor of several threads.
pub trait OnSilo<C: Capability + Accepts<M>, M: Message> {
    /// Ask the grain `key` of the capability, as [`LocalOnSilo::call_on_silo`].
    ///
    /// # Errors
    ///
    /// The same.
    fn call_on_silo(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send;
}

/// Context: ask the capability that has the key of this grain.
///
/// See [capabilities](crate::placement#capabilities). [`ForKey`] is the same
/// with `Send` futures. Only the context of a grain placed [`NextTo<C>`](NextTo)
/// can have it:
///
/// ```compile_fail,E0271
/// use teatro::grain::{Activation, GrainId};
/// use teatro::messaging::CallError;
/// use teatro::placement::{Anywhere, LocalForKey, SiloOnly};
///
/// #[teatro::interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
/// pub trait BusApi {
///     fn reset();
/// }
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
/// pub trait LampApi {}
///
/// struct Context(GrainId<LampApi>);
///
/// impl Activation for Context {
///     type Interface = LampApi;
///
///     fn id(&self) -> &GrainId<LampApi> {
///         &self.0
///     }
/// }
///
/// impl LocalForKey<BusApi, Reset> for Context {
///     async fn call_colocated(&mut self, _: Reset) -> Result<(), CallError> {
///         Ok(())
///     }
/// }
/// ```
pub trait LocalForKey<C, M>: Activation<Interface: GrainInterface<Placement = NextTo<C>>>
where
    C: Capability + Accepts<M>,
    M: Message,
{
    /// Ask the capability to handle `msg`, and wait for its reply.
    ///
    /// # Errors
    ///
    /// As [`LocalOnSilo::call_on_silo`].
    fn call_colocated(&mut self, msg: M) -> impl Future<Output = Result<M::Reply, CallError>>;
}

/// [`LocalForKey`] with `Send` futures, for an executor of several threads.
pub trait ForKey<C, M>: Activation<Interface: GrainInterface<Placement = NextTo<C>>>
where
    C: Capability + Accepts<M>,
    M: Message,
{
    /// Ask the capability, as [`LocalForKey::call_colocated`].
    ///
    /// # Errors
    ///
    /// The same.
    fn call_colocated(
        &mut self,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send;
}
