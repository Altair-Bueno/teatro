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

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod config;
mod directory;
mod members;
mod timer;

#[cfg(feature = "tls")]
pub use config::ClientIdentity;
pub use config::Credentials;
pub use config::EtcdConfig;
#[cfg(feature = "tls")]
pub use config::EtcdTls;
pub use directory::Error;
pub use directory::EtcdDirectory;
pub use directory::LeaseWatch;
pub use directory::Presences;
pub use directory::Publisher;
pub use directory::Revoker;
