//! Durable reminders, grain state and silo links for teatro, on NATS.
//!
//! The parts are independent, and share nothing but the
//! [`async_nats::Client`] a deployment connects, with whatever credentials
//! and TLS its servers ask for.
//!
//! They work on any binding whose silo runs inside a Tokio runtime, which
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
//! # Grain state
//!
//! A [`NatsStore`] keeps grains in a `JetStream` key-value bucket that all
//! silos share. It hands out one store grain per stored type, which the silo
//! pins for all keys.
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
mod store;
mod wire;

pub use config::LinkConfig;
pub use config::LinkConfigWith;
pub use config::LinkSettings;
pub use config::ReminderConfig;
pub use config::ReminderConfigWith;
pub use config::ReminderSettings;
pub use config::StoreConfig;
pub use config::StoreConfigWith;
pub use config::StoreSettings;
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
pub use store::BucketError;
pub use store::NatsStore;
pub use store::StoreError;
pub use store::StoreGrain;
pub use wire::Parcel;
pub use wire::Peer;
