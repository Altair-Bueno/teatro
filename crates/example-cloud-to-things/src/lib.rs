//! Turning an HVAC unit on or off from a cloud API, written against the
//! `teatro` traits only. Every dependency is a grain.
//!
//! 1. [`Gateway`](cloud::Gateway) (virtual, `Send`) receives the API request
//!    and calls the installation, waiting for the reply.
//! 2. [`Installation`](cloud::Installation) (virtual, `Send`) sends one-way to
//!    the device. It records the new power only when the framework took the
//!    message; otherwise it publishes a dead letter and fails the turn.
//! 3. [`Device`](edge::Device) (virtual, local) is placed next to its own bus
//!    ([`DeviceApi`](api::DeviceApi) declares `NextTo<HvacBusApi>`) and asks
//!    its context for that bus and for a timer. Only a silo whose context
//!    provides both can host it.
//! 4. [`HvacBus`](edge::HvacBus) (pinned) drives the unit over any
//!    `embedded-hal-async` I2C bus. Hosting it is what gives the edge silo the
//!    bus capability for that device.
//!
//! Around that path, other grains show the rest of the model:
//!
//! - [`Sensor`](sensor::Sensor) (virtual, local) samples the temperature on a
//!   periodic timer and publishes changes on the
//!   [`Telemetry`](telemetry::Telemetry) topic, skipping the save of turns that
//!   changed nothing.
//! - [`Climate`](climate::Climate) (virtual, `Send`) subscribes to that topic
//!   and defers its saves.
//! - [`Support`](support::Support) (virtual, `Send`) subscribes to the dead
//!   letters.
//!
//! With the `silos` feature, the [`silos`] module runs all of them as one
//! cluster of cloud and edge silos on a normal computer.
#![no_std]

extern crate alloc;
#[cfg(feature = "silos")]
extern crate std;

pub use example_cloud_to_things_api as api;
pub mod climate;
pub mod cloud;
pub mod edge;
pub mod sensor;
#[cfg(feature = "silos")]
pub mod silos;
pub mod support;
pub mod telemetry;
