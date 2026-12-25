//! The integration tests of teatro-tonic, in one binary.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(super) on what the files share"
)]

extern crate alloc;

mod accepted;
mod alike;
mod answered;
mod cluster;
mod crash;
mod gated;
mod incarnation;
mod local;
mod panics;
mod streams;
