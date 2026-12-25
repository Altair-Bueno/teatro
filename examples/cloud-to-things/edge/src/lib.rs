//! The edge side of turning an HVAC unit on or off from a cloud API,
//! written against the `teatro` traits only. Every dependency is a grain.
//!
//! - [`Device`](device::Device) (virtual, local) is placed next to its own bus
//!   ([`DeviceApi`](api::DeviceApi) declares `NextTo<HvacBusApi>`) and asks its
//!   context for that bus and for a reminder. Only a silo whose context
//!   provides both can host it.
//! - [`HvacBus`](device::HvacBus) (pinned) drives the unit over any
//!   `embedded-hal-async` I2C bus. Hosting it is what gives the edge silo the
//!   bus capability for that device.
//! - [`Sensor`](sensor::Sensor) (virtual, local) samples the temperature on a
//!   periodic reminder and publishes changes on the
//!   [`Telemetry`](api::Telemetry) topic, skipping the save of turns that
//!   changed nothing.
//!
//! The `cloud-to-things-edge-silo` crate runs all of them on an edge silo of a
//! normal computer, wired to simulated units.
#![no_std]
#![allow(
    clippy::unused_async_trait_impl,
    reason = "teaching code: every handler is a plain `async fn`"
)]

extern crate alloc;

pub use cloud_to_things_api as api;
pub mod device;
pub mod sensor;
