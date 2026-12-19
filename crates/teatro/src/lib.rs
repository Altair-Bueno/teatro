//! Teatro: virtual actors from the cloud to the things.
//!
//! This crate re-exports the grain model from `teatro-core` at its root and
//! the system grain interfaces (timers, reminders, persistence, spawning,
//! topics, links and the directory) from `teatro-system` under [`system`].
#![no_std]

pub use teatro_core::*;
#[cfg(feature = "macros")]
pub use teatro_macros::Dispatch;
#[cfg(feature = "macros")]
pub use teatro_macros::GrainInterface;
#[cfg(feature = "macros")]
pub use teatro_macros::Interfaces;
#[cfg(feature = "macros")]
pub use teatro_macros::LocalDispatch;
#[cfg(feature = "macros")]
pub use teatro_macros::Mailbox;
#[cfg(feature = "macros")]
pub use teatro_macros::Message;
#[cfg(feature = "macros")]
pub use teatro_macros::interface;
pub use teatro_system as system;
