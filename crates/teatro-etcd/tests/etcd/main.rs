//! The integration tests of teatro-etcd, in one binary.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

mod cluster;
mod crashes;
mod directory;
mod gate;
mod hang;
mod lapses;
mod members;
mod security;
mod tokens;
mod tonic;
mod topics;
