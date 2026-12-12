//! The grain model of teatro: virtual actors from the cloud to the things.
//!
//! Grains are the only building block. Timers, reminders, persistence and
//! task spawning are grain interfaces too, defined in `teatro-system` and
//! implemented by grains placed wherever a deployment wants them. This crate
//! holds only traits and the small types they exchange: it does not allocate,
//! spawn or encode anything.
//!
//! # Virtual and pinned grains
//!
//! - **Virtual grains** ([`Virtual`]) are addressed by interface and key
//!   ([`GrainId`]), activated on demand, and resumable on another silo
//!   because the grain value *is* its persisted state.
//! - **Pinned grains** ([`Pinned`]) are created by their silo with resources
//!   such as a bus, a socket or a key, and never stored or moved.
//!
//! # Capabilities and placement
//!
//! A [`Capability`] is an interface placed [`SiloOnly`]: its pinned grains
//! serve only their own silo. A grain asks for capabilities as bounds on its
//! context: [`LocalOnSilo`] for any capability grain on the silo,
//! [`LocalForKey`] for the one sharing the grain's key. A silo whose context
//! cannot provide them cannot register the grain, so a silo without
//! reminders never hosts a grain that needs them.
//!
//! Callers place grains knowing only their interface, so the interface
//! declares its [`Placement`]: [`Anywhere`], or [`NextTo`] a capability, as a
//! device grain next to its own bus driver. `LocalForKey<C, _>` is only
//! available to grains placed `NextTo<C>`, so the two cannot drift apart.
//!
//! # Send and local variants
//!
//! Every async trait comes in two flavours: `LocalX` returns plain futures
//! and suits single-threaded or thread-per-core executors; `X` returns `Send`
//! futures for work-stealing executors. There is no blanket impl between
//! them, because one would conflict with every implementation generic over a
//! context or message. A runtime's context implements both variants of each
//! capability it offers.
//!
//! # Failures
//!
//! Framework failures never reach business code. Where business logic can
//! branch it gets the outcome without the reason: [`Undelivered`] hands a
//! message back, [`NoReply`] says a call produced no reply. A virtual grain
//! is saved after every write turn, whatever its outcome, and replies leave
//! only after that save.
//!
//! The crate root is the API for application code. Traits that only
//! runtimes implement or call live in [`runtime`].
#![no_std]

mod capability;
mod grain;
mod identity;
mod messaging;
pub mod runtime;
mod time;
mod wire;

pub use capability::{
    Anywhere, Capability, ForKey, LocalForKey, LocalOnSilo, NextTo, OnSilo, Placement, Remote,
    SiloOnly,
};
pub use grain::{
    Accepts, Activation, Grain, GrainId, GrainInterface, Handle, LocalHandle, LocalQuery, Message,
    Pinned, Query, Virtual,
};
pub use identity::InterfaceId;
pub use messaging::{
    CallInto, Caller, LocalCallInto, LocalCaller, LocalMessenger, Messenger, NoReply, Outcome,
    Undelivered,
};
pub use time::Clock;
