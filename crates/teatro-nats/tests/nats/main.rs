//! Silos on a multi-thread runtime, linked and reminded over a private
//! nats-server.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::print_stderr,
    reason = "test fixtures fail loudly and say why they skip"
)]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod backpressure;
mod bundles;
mod clock;
mod contract;
mod crashes;
mod directory;
mod etcd;
mod failover;
mod gate;
mod link;
mod local;
mod members;
mod presence;
mod reminders;
mod senders;
mod server;
mod sessions;
mod silo;
mod store;
mod tally;
mod timers;
#[cfg(feature = "tracing")]
mod told;
