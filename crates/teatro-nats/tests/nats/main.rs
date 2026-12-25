//! Silos on a multi-thread runtime, linked over a private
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

mod answers;
mod backpressure;
mod bundles;
mod clock;
mod contract;
mod counter;
mod crashes;
mod directory;
mod etcd;
mod failover;
mod frames;
mod gate;
mod grain_link;
mod link;
mod local;
mod log;
mod members;
mod membership;
mod presence;
mod reminders;
mod senders;
mod server;
mod sessions;
mod silo;
mod store;
mod tally;
#[cfg(feature = "tracing")]
mod told;
mod topics;
