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
#![no_std]

extern crate alloc;

pub mod api;
pub mod cloud;
pub mod edge;
