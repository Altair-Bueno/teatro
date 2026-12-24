//! Teatro: virtual actors from the cloud to the things.
//!
//! This crate re-exports the modules of `teatro-core`, which hold the grain
//! model, the system grain interfaces of `teatro-system` as [`system`], and
//! the macros.
#![no_std]

#[doc(inline)]
pub use teatro_core::grain;
#[doc(inline)]
pub use teatro_core::messaging;
#[doc(inline)]
pub use teatro_core::persistence;
#[doc(inline)]
pub use teatro_core::placement;
#[doc(inline)]
pub use teatro_core::runtime;
#[doc(inline)]
pub use teatro_core::time;
#[doc(inline)]
pub use teatro_core::wire;
#[doc(hidden)]
pub use teatro_core::*;
pub use teatro_macros::Dispatch;
pub use teatro_macros::Interfaces;
pub use teatro_macros::LocalDispatch;
pub use teatro_macros::Message;
pub use teatro_macros::interface;
#[doc(inline)]
pub use teatro_system as system;
