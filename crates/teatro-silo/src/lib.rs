//! The executor-agnostic silo engine of teatro.
//!
//! A silo hosts grains: it starts their activations, runs their turns and
//! routes the messages they send. This crate implements the rules every
//! runtime follows, as laid down in [`teatro::runtime`], and leaves locks,
//! channels, timers and task spawning to a [`Binding`] for each executor.
//!
//! # Declaring a silo
//!
//! A silo is a type implementing [`Silo`] that holds one [`Host`] for each
//! interface it serves, and implements [`Route`] for each. A grain context
//! ([`Cx`]) offers a capability or messaging trait only for interfaces its
//! silo routes, so a silo that lacks a capability a grain asks for cannot
//! register that grain.
//!
//! Grains are registered with [`local`] functions for grains implementing
//! [`LocalDispatch`](teatro::runtime::LocalDispatch), and [`shared`] ones for
//! grains implementing [`Dispatch`](teatro::runtime::Dispatch).
//!
//! # Turns
//!
//! - A virtual grain is loaded from its store when first addressed. It is
//!   activated from [`Default`] only when the store answers that it was
//!   never stored; when the load produces no reply, everything queued for
//!   it is answered with [`NoReply`](teatro::NoReply).
//! - Read requests run alongside each other; a write request runs alone,
//!   and the grain is saved after it, whatever its outcome. Its reply leaves
//!   only once the save succeeded. A failed or conflicting save ends the
//!   activation, so the next request reloads the stored value.
//! - Expired requests are answered with [`NoReply`](teatro::NoReply)
//!   without running, and awaited replies resolve to it after the silo's
//!   response timeout.
//!
//! Messages, replies and virtual grains must be `Send`, so that the same
//! queues serve both kinds of executor.
#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod activation;
mod activator;
mod binding;
mod config;
#[cfg(feature = "conformance")]
pub mod conformance;
mod context;
mod delivery;
mod driver;
mod host;
mod placement;
mod spawner;

pub use activation::{local, shared};
pub use activator::{Activator, ActivatorApi, ActivatorRequest, Deliver, Drained, Retire};
pub use binding::{
    Binding, Capacity, Channels, LocalTask, Route, SendChannels, SendTask, Silo, Spawn, SpawnLocal,
};
pub use config::{
    HostConfig, HostConfigWith, HostSettings, SiloConfig, SiloConfigWith, SiloSettings,
};
pub use context::{Awaiting, Client, Cx, LocalPending, Responder, SendPending};
pub use driver::{LocalDriver, LocalTasks};
pub use host::{Boot, Envelope, Host, Inbox, Mailbox, Reply, ReplyReceiver, ReplySender};
pub use placement::Placed;
pub use spawner::{Refused, Spawner};
pub use teatro::runtime::activated;
