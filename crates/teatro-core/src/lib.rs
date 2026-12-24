//! The grain model of teatro: virtual actors from the cloud to the things.
//!
//! Grains are the only building block. Reminders, persistence and
//! task spawning are grain interfaces too, defined in `teatro-system` and
//! implemented by grains placed wherever a deployment wants them. This crate
//! holds only traits and the small types they exchange: it does not spawn or
//! encode anything, and allocates only for a grain that keeps what it
//! [`Settled`].
//!
//! # Virtual, stateless and pinned grains
//!
//! - **Virtual grains** ([`Virtual`]) are addressed by interface and key
//!   ([`GrainId`]), activated on demand, and resumable on another silo because
//!   the grain value *is* its persisted state.
//! - **Stateless grains** ([`Stateless`]) are never stored and run as many
//!   activations as needed on the caller's silo; their interfaces are placed
//!   [`Worker`].
//! - **Pinned grains** ([`Pinned`]) are created by their silo with resources
//!   such as a bus, a socket or a key, and never stored or moved.
//!
//! A grain whose interface accepts [`Activated`] gets it as the first turn
//! of every activation.
//!
//! # Clients
//!
//! A context that implements the messaging traits but not [`Activation`] is
//! a client: code outside any grain, such as an HTTP handler, calling into
//! the cluster. A client that must receive pushes hosts a grain and
//! subscribes it to a topic.
//!
//! # Turns, interleaving and call cycles
//!
//! Query turns of one activation run alongside each other; a write turn runs
//! alone and holds the grain across its awaits. A call that cycles back to a
//! grain in a write turn therefore cannot be let in: it waits until the
//! runtime's response timeout answers [`CallError::NoReply`]. Stateful grains
//! talk to other grains with [`Messenger`] and [`CallInto`], which never wait
//! inside the turn; awaiting a reply with [`Caller`] belongs in stateless
//! grains and clients, which never block a cycle. Capabilities are leaves: they
//! never await the grains they serve.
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
//! declares its [`Placement`]: [`Anywhere`], [`Worker`], [`NextTo`] a
//! capability, as a device grain next to its own bus driver, or [`SameAs`]
//! another interface, on the silos where that one's grains may live.
//! `LocalForKey<C, _>` is only available to grains placed `NextTo<C>`, so the
//! two cannot drift apart.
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
//! message back, and [`CallError`] says whether a call was refused, so that
//! it never ran, or got no reply. A virtual grain is saved after every write
//! turn, whatever its outcome, and replies leave only after that save; a
//! turn that succeeds may skip its save, or defer it and reply first,
//! through [`Persist`]. A deferred turn whose save later fails is lost,
//! although its caller saw it succeed.
//!
//! The crate root is the API for application code. Traits that only
//! runtimes implement or call live in [`runtime`].
#![no_std]

extern crate alloc;

mod dispatch;
pub mod grain;
mod identity;
mod mail;
pub mod messaging;
pub mod persistence;
pub mod placement;
pub mod runtime;
pub mod time;
pub mod wire;

#[doc(hidden)]
pub use grain::Accepts;
#[doc(hidden)]
pub use grain::Activated;
#[doc(hidden)]
pub use grain::Activation;
#[doc(hidden)]
pub use grain::Grain;
#[doc(hidden)]
pub use grain::GrainId;
#[doc(hidden)]
pub use grain::GrainInterface;
#[doc(hidden)]
pub use grain::Handle;
#[doc(hidden)]
pub use grain::Interfaces;
#[doc(hidden)]
pub use grain::LifecycleApi;
#[doc(hidden)]
pub use grain::LocalHandle;
#[doc(hidden)]
pub use grain::LocalQuery;
#[doc(hidden)]
pub use grain::Message;
#[doc(hidden)]
pub use grain::Pinned;
#[doc(hidden)]
pub use grain::Query;
#[doc(hidden)]
pub use grain::Receives;
#[doc(hidden)]
pub use grain::Stateless;
#[doc(hidden)]
pub use grain::Virtual;
#[doc(hidden)]
pub use messaging::CallError;
#[doc(hidden)]
pub use messaging::CallInto;
#[doc(hidden)]
pub use messaging::Caller;
#[doc(hidden)]
pub use messaging::LocalCallInto;
#[doc(hidden)]
pub use messaging::LocalCaller;
#[doc(hidden)]
pub use messaging::LocalMessenger;
#[doc(hidden)]
pub use messaging::Messenger;
#[doc(hidden)]
pub use messaging::NoReply;
#[doc(hidden)]
pub use messaging::Outcome;
#[doc(hidden)]
pub use messaging::Undelivered;
#[doc(hidden)]
pub use persistence::ChannelId;
#[doc(hidden)]
pub use persistence::Persist;
#[doc(hidden)]
pub use persistence::Persistence;
#[doc(hidden)]
pub use persistence::Settled;
#[doc(hidden)]
pub use placement::Anywhere;
#[doc(hidden)]
pub use placement::Capability;
#[doc(hidden)]
pub use placement::ForKey;
#[doc(hidden)]
pub use placement::LocalForKey;
#[doc(hidden)]
pub use placement::LocalOnSilo;
#[doc(hidden)]
pub use placement::NextTo;
#[doc(hidden)]
pub use placement::OnSilo;
#[doc(hidden)]
pub use placement::Placement;
#[doc(hidden)]
pub use placement::Remote;
#[doc(hidden)]
pub use placement::SameAs;
#[doc(hidden)]
pub use placement::SiloOnly;
#[doc(hidden)]
pub use placement::SingleActivation;
#[doc(hidden)]
pub use placement::Worker;
#[doc(hidden)]
pub use time::Clock;
#[doc(hidden)]
pub use wire::InterfaceId;
