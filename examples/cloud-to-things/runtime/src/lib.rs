//! The plumbing every silo of the example shares, whether it hosts the
//! cloud's grains or an edge's.
//!
//! The cluster mixes two kinds of silo:
//!
//! - A cloud silo runs `Send` grains on a work-stealing runtime.
//! - An edge silo keeps its grains on one thread, next to the units wired to
//!   it, which need not be `Send`.
//!
//! They host different grains and reach each other's the same way: frames over
//! gRPC, and a directory in etcd that knows where every grain lives. Cloud
//! silos store their grains in that etcd too, so that each can take over from
//! the others; an edge silo stores its own in a `SQLite` file.
//!
//! Each silo runs in a process of its own, as the `cloud` and `edge`
//! binaries do, with a [shell] to command the cluster from,
//! and can [show what it does](trace) in an OpenTelemetry viewer.

extern crate alloc;

pub mod access;
pub mod args;
pub mod certificates;
pub mod edges;
pub mod fleet;
pub mod shell;
pub mod trace;
pub mod wire;

use core::error::Error;
use core::fmt;
use core::net::Ipv4Addr;
use core::net::SocketAddr;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use cloud_to_things_api::Timestamp;
use teatro_etcd::EtcdConfig;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use teatro_tonic::TonicConfig;

/// How one silo runs, and the settings its cluster agrees on.
#[derive(Debug, Clone, bon::Builder)]
pub struct Deployment {
    /// The etcd holding the cluster's directory.
    pub etcd: EtcdConfig,
    /// Leases and limits of the cluster.
    pub cluster: ClusterConfig,
    /// How long replies may take.
    #[builder(default)]
    pub silo: SiloConfig,
    /// Where each silo listens; any free port of this computer by default.
    #[builder(default = TonicConfig::builder().bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).build())]
    pub tonic: TonicConfig,
    /// How virtual grains are activated, located and saved.
    #[builder(default)]
    pub grains: HostConfig,
}

/// How an edge silo runs. It joins no cluster: it is a domain of its own.
#[derive(Debug, Clone, Default, bon::Builder)]
pub struct EdgeDeployment {
    /// The name of the silo, and how it waits and retries.
    #[builder(default)]
    pub cluster: ClusterConfig,
    /// How long replies may take.
    #[builder(default)]
    pub silo: SiloConfig,
    /// How virtual grains are activated, located and saved.
    #[builder(default)]
    pub grains: HostConfig,
}

/// How a silo ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// Its grains are saved and it leaves the cluster.
    ShutDown,
    /// It stops at once and closes its socket, as when its process is
    /// killed: the cluster finds out when its lease ends.
    Crash,
}

/// Why a silo did not start.
#[derive(Debug)]
pub enum StartError {
    /// The operating system gave it no random seed.
    Seed(getrandom::Error),
    /// Its thread, runtime or socket failed.
    Io(std::io::Error),
    /// It could not join the directory.
    Directory(teatro_etcd::Error),
    /// Its database did not open.
    Database(turso::Error),
    /// Its executor refused one of its grains, or its silo is put together
    /// wrong.
    NotStarted(teatro_silo::NotStarted),
    /// The edges it was given contradict each other.
    Edges(String),
    /// It ended before it was ready.
    Ended,
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Edges(why) => why,
            Self::Seed(_) => "the operating system gave the silo no random seed",
            Self::Io(_) => "the silo's thread, runtime or socket failed",
            Self::Directory(_) => "the silo could not join the directory",
            Self::Database(_) => "the silo's database did not open",
            Self::NotStarted(_) => "the silo did not start",
            Self::Ended => "the silo ended before it was ready",
        })
    }
}

impl Error for StartError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Seed(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Directory(error) => Some(error),
            Self::Database(error) => Some(error),
            Self::NotStarted(error) => Some(error),
            Self::Edges(_) | Self::Ended => None,
        }
    }
}

impl From<getrandom::Error> for StartError {
    fn from(error: getrandom::Error) -> Self {
        Self::Seed(error)
    }
}

impl From<std::io::Error> for StartError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<teatro_etcd::Error> for StartError {
    fn from(error: teatro_etcd::Error) -> Self {
        Self::Directory(error)
    }
}

impl From<turso::Error> for StartError {
    fn from(error: turso::Error) -> Self {
        Self::Database(error)
    }
}

impl From<teatro_silo::NotStarted> for StartError {
    fn from(error: teatro_silo::NotStarted) -> Self {
        Self::NotStarted(error)
    }
}

/// The time since the Unix epoch, as this host tells it.
#[must_use]
pub fn wall_clock() -> Timestamp {
    let since_the_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    Timestamp(since_the_epoch.unwrap_or_default())
}
