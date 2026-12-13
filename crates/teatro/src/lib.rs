//! Teatro: virtual actors from the cloud to the things.
//!
//! This crate re-exports the grain model from `teatro-core` at its root and
//! the system grain interfaces (timers, reminders, persistence, spawning,
//! topics, links and the directory) from `teatro-system` under [`system`].
#![no_std]

pub use teatro_core::*;
pub use teatro_system as system;
