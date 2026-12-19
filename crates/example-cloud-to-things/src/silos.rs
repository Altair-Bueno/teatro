//! Silos hosting the example's grains as one cluster on a normal computer.
//!
//! The cluster mixes two kinds of silo:
//!
//! - [`Cloud`](cloud::Cloud) runs `Send` grains on a work-stealing runtime.
//! - [`Edge`](edge::Edge) keeps its grains on one thread, next to the units
//!   wired to it, which need not be `Send`.
//!
//! They host different grains and reach each other's the same way: frames over
//! gRPC, and a directory in etcd that knows where every grain lives. Cloud
//! silos store their grains in that etcd too, so that each can take over from
//! the others; an edge silo stores its own in a `SQLite` file.
//!
//! Each silo can run in a process of its own, as the `cloud` and `edge`
//! binaries do, with a [`shell`](shell::shell) to command the cluster from,
//! and can [show what it does](trace) in an OpenTelemetry viewer.

pub mod args;
pub mod cloud;
pub mod edge;

pub mod fleet;
pub mod shell;
pub mod store;
pub mod trace;
pub mod unit;
pub mod wire;

use core::error::Error;
use core::fmt;
use core::hash::Hash;
use core::net::Ipv4Addr;
use core::net::SocketAddr;

use teatro::Accepts;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro_etcd::EtcdConfig;
use teatro_silo::Awaits;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::Sends;
use teatro_silo::SiloConfig;
use teatro_tonic::TonicConfig;

use crate::edge::DeviceConfig;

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
    /// How edge silos drive their devices.
    #[builder(default)]
    pub devices: DeviceConfig,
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
    /// Its thread, runtime or socket failed.
    Io(std::io::Error),
    /// It could not join the directory.
    Directory(teatro_etcd::Error),
    /// Its database did not open.
    Database(turso::Error),
    /// Its executor refused one of its grains.
    Refused,
    /// It ended before it was ready.
    Ended,
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Io(_) => "the silo's thread, runtime or socket failed",
            Self::Directory(_) => "the silo could not join the directory",
            Self::Database(_) => "the silo's database did not open",
            Self::Refused => "the silo's executor refused a grain",
            Self::Ended => "the silo ended before it was ready",
        })
    }
}

impl Error for StartError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Directory(error) => Some(error),
            Self::Database(error) => Some(error),
            Self::Refused | Self::Ended => None,
        }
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

impl From<teatro_silo::Refused> for StartError {
    fn from(_: teatro_silo::Refused) -> Self {
        Self::Refused
    }
}

/// Ask the grain `key` of `I`, wherever it lives, as a client of a silo.
///
/// # Errors
///
/// When no silo took the message, or no reply came.
pub async fn ask<I, M, S>(client: Client<S>, key: I::Key, msg: M) -> Result<M::Reply, NoReply>
where
    S: Route<I>,
    I: Accepts<M> + GrainInterface<Key: Hash, Placement: Sends<S, I, M> + Awaits<S, I, M>>,
    M: Message<Reply: Send>,
{
    client
        .request_local(&GrainId::<I>::new(key), msg)
        .await
        .map_err(|_undelivered| NoReply)?
        .reply()
        .await
}

/// Declares a silo: its struct, with one host per interface besides its
/// `binding`, `config` and `network`, and the routes to those hosts.
/// `as Grain` after an interface names the grain hosted there when it
/// implements other interfaces too.
macro_rules! silo {
    (@host $interface:ty) => {
        teatro_silo::Host<$interface, Self>
    };
    (@host $interface:ty as $grain:ty) => {
        teatro_silo::Host<$interface, Self, <$grain as teatro::Interfaces>::Mailbox>
    };
    (
        $(#[$meta:meta])*
        $name:ident on $binding:ty { $($field:ident: $interface:ty $(as $grain:ty)?),+ $(,)? }
    ) => {
        $(#[$meta])*
        pub struct $name {
            binding: $binding,
            config: teatro_silo::SiloConfig,
            network: teatro_silo::Network<Self>,
            undelivered: tokio::sync::mpsc::UnboundedSender<
                teatro_silo::Undeliverable<teatro_tonic::Peer>,
            >,
            $($field: crate::silos::silo!(@host $interface $(as $grain)?),)+
        }

        impl core::fmt::Debug for $name {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("network", &self.network)
                    .finish_non_exhaustive()
            }
        }

        impl teatro_silo::Silo for $name {
            type Binding = $binding;
            type Cluster = crate::silos::wire::Hvac;

            fn binding(&self) -> &$binding {
                &self.binding
            }

            fn config(&self) -> &teatro_silo::SiloConfig {
                &self.config
            }

            fn network(&self) -> Option<&teatro_silo::Network<Self>> {
                Some(&self.network)
            }

            fn trace_context(
                &self,
                span: &tracing::Span,
            ) -> Option<teatro::system::TraceContext> {
                crate::silos::trace::context(span)
            }

            fn continue_trace(
                &self,
                span: &tracing::Span,
                sender: teatro::system::TraceContext,
            ) {
                crate::silos::trace::adopt(span, sender);
            }
        }

        impl $name {
            /// Tell whoever started the silo of a frame that reached no
            /// grain.
            fn report(
                silo: &'static Self,
                lost: &teatro_silo::Undeliverable<teatro_tonic::Peer>,
            ) {
                let _nobody_listens = silo.undelivered.send(lost.clone());
            }
        }

        teatro_silo::routes!($name { $($interface => $field $(as $grain)?),+ });
    };
}

pub(crate) use silo;
