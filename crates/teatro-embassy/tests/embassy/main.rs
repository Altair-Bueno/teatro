//! The integration tests of teatro-embassy, in one binary.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod capacity;
mod channels;
mod clock;
mod conformance;
mod conformance_executor;
mod primitives;
mod sleeps;
mod waiting;
mod waiting_model;
