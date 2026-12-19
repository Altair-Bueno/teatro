//! The cloud side of turning an HVAC unit on or off from a cloud API,
//! written against the `teatro` traits only. Every dependency is a grain.
//!
//! 1. [`Gateway`](installation::Gateway) (virtual, `Send`) receives the API
//!    request and calls the installation, waiting for the reply.
//! 2. [`Installation`](installation::Installation) (virtual, `Send`) sends
//!    one-way to the device, which lives on an edge silo. It records the new
//!    power only when the framework took the message; otherwise it publishes a
//!    dead letter and fails the turn.
//!
//! Around that path, other grains show the rest of the model:
//!
//! - [`Climate`](climate::Climate) (virtual, `Send`) subscribes to the
//!   [`Telemetry`](api::Telemetry) topic the edge's sensors publish on, and
//!   defers its saves.
//! - [`Support`](support::Support) (virtual, `Send`) subscribes to the dead
//!   letters.
//!
//! With the `silo` feature, the `silo` module runs all of them on a cloud
//! silo of a normal computer.
#![no_std]

extern crate alloc;
#[cfg(feature = "silo")]
extern crate std;

pub use cloud_to_things_api as api;
pub mod climate;
pub mod installation;
#[cfg(feature = "silo")]
pub mod silo;
pub mod support;
