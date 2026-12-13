//! Cluster directory for teatro silos, kept in etcd.
//!
//! [`EtcdDirectory`] is the pinned grain a silo hands to
//! [`Joining::directory`](teatro_silo::Joining). Every silo holds one etcd
//! lease; claims, advertisements and its presence key hang from it, so a
//! silo that stops keeping it alive leaves the cluster with its grains.
//!
//! Keys live under `/{prefix}/{cluster}`: `advertise/{interface}/{silo}/
//! {eligible}`, `claims/{interface}/{key}` and `silos/{silo}`, with
//! interfaces, keys and silo addresses written in hex.

extern crate alloc;

mod config;
mod directory;

#[cfg(feature = "tls")]
pub use config::EtcdTls;
pub use config::{Credentials, EtcdConfig, EtcdConfigWith, EtcdSettings};
pub use directory::{Error, EtcdDirectory, LeaseWatch, Presences, Publisher, Revoker};
