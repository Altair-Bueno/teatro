//! Durable reminders and silo links for teatro, on NATS.
//!
//! The two halves are independent, and share nothing but the
//! [`async_nats::Client`] a deployment connects, with whatever credentials
//! and TLS its servers ask for.
//!
//! Both work on any binding whose silo runs inside a Tokio runtime, which
//! [`async_nats`] needs.
//!
//! # Reminders
//!
//! [`reminders`] opens the reminders of one grain interface: a
//! [`NatsReminders`] grain, which the silo pins for all keys, and the
//! [`Firings`] that deliver them, which it runs once started. `JetStream`
//! keeps the schedules, so nothing in the cluster polls or holds them. They
//! need nats-server 2.14 or later.
//!
//! # Links
//!
//! A silo binds a [`NatsListener`] first, which tells its own address as a
//! [`Peer`], pins a [`NatsLink`] as its links, and once started serves
//! frames with [`NatsListener::serve`], or [`NatsListener::serve_local`] when
//! its grains stay on one thread. Silos need no address of their own:
//! each only dials the NATS server. Frames travel over core NATS, without
//! `JetStream`.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod config;
mod firings;
mod link;
mod listener;
mod reminders;
mod wire;

pub use config::LinkConfig;
pub use config::LinkConfigWith;
pub use config::LinkSettings;
pub use config::ReminderConfig;
pub use config::ReminderConfigWith;
pub use config::ReminderSettings;
pub use firings::Firings;
pub use link::NatsLink;
pub use listener::ListenError;
pub use listener::NatsListener;
pub use reminders::Known;
pub use reminders::LocalDelivery;
pub use reminders::NatsReminders;
pub use reminders::OpenError;
pub use reminders::SendDelivery;
pub use reminders::reminders;
pub use wire::Parcel;
pub use wire::Peer;
