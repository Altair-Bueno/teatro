//! The grain model of teatro: virtual actors from the cloud to the things.
//!
//! Grains are the only building block. Timers, reminders, persistence and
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

mod capability;
mod grain;
mod identity;
mod messaging;
mod persistence;
#[cfg(feature = "postcard")]
mod postcard;
pub mod runtime;
mod settled;
mod time;
mod wire;

pub use capability::Anywhere;
pub use capability::Capability;
pub use capability::ForKey;
pub use capability::LocalForKey;
pub use capability::LocalOnSilo;
pub use capability::NextTo;
pub use capability::OnSilo;
pub use capability::Placement;
pub use capability::Remote;
pub use capability::SameAs;
pub use capability::SiloOnly;
pub use capability::SingleActivation;
pub use capability::Worker;
pub use grain::Accepts;
pub use grain::Activated;
pub use grain::Activation;
pub use grain::Grain;
pub use grain::GrainId;
pub use grain::GrainInterface;
pub use grain::Handle;
pub use grain::Interfaces;
pub use grain::LifecycleApi;
pub use grain::LocalHandle;
pub use grain::LocalQuery;
pub use grain::Message;
pub use grain::Pinned;
pub use grain::Query;
pub use grain::Receives;
pub use grain::Stateless;
pub use grain::Virtual;
pub use identity::InterfaceId;
pub use messaging::CallError;
pub use messaging::CallInto;
pub use messaging::Caller;
pub use messaging::LocalCallInto;
pub use messaging::LocalCaller;
pub use messaging::LocalMessenger;
pub use messaging::Messenger;
pub use messaging::NoReply;
pub use messaging::Outcome;
pub use messaging::Undelivered;
pub use persistence::Persist;
pub use persistence::Persistence;
pub use settled::ChannelId;
pub use settled::Settled;
pub use time::Clock;
