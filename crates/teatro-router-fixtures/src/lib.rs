//! What the tests of `teatro-router` and of its protocol crates share: a
//! border silo with counters inside its domain ([`silo`]), plugs the tests
//! steer ([`plugs`]), a silo outside over `teatro-tonic` ([`far`]) and peers
//! known by their certificates ([`peers`]).
//!
//! It depends on no protocol crate: what needs a plug of one takes it as an
//! argument.

#![expect(
    missing_docs,
    missing_debug_implementations,
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    clippy::unwrap_used,
    reason = "fixtures for tests, which fail loudly"
)]

extern crate alloc;

pub mod far;
pub mod peers;
pub mod plugs;
pub mod silo;
