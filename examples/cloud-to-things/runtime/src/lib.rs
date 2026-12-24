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

#[doc(hidden)]
pub mod reexports {
    pub use cloud_to_things_api::Timestamp;
    pub use teatro;
    pub use teatro_silo;
    pub use teatro_tonic;
    pub use tokio;
}

use core::error::Error;
use core::fmt;
use core::hash::Hash;
use core::net::Ipv4Addr;
use core::net::SocketAddr;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use cloud_to_things_api::Timestamp;
use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro_etcd::EtcdConfig;
use teatro_silo::Awaits;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::Sends;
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

/// Ask the grain `key` of `I`, wherever it lives, as a client of a silo.
///
/// # Errors
///
/// When no silo took the message, or no reply came.
pub async fn ask<I, M, S>(client: Client<S>, key: I::Key, msg: M) -> Result<M::Reply, CallError>
where
    S: Route<I>,
    I: Accepts<M> + GrainInterface<Key: Hash, Placement: Sends<S, I, M> + Awaits<S, I, M>>,
    M: Message<Reply: Send>,
{
    client
        .request_local(&GrainId::<I>::new(key), msg)
        .await
        .map_err(|undelivered| undelivered.error())?
        .reply()
        .await
}

/// The time since the Unix epoch, as this host tells it.
#[must_use]
pub fn wall_clock() -> Timestamp {
    let since_the_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    Timestamp(since_the_epoch.unwrap_or_default())
}

/// Declares a silo: its struct, with one host per interface besides its
/// `binding`, `config` and `network`, and the routes to those hosts.
/// `as Grain` after an interface names the grain hosted there when it
/// implements other interfaces too. `stored I = G` hosts a virtual grain `G`
/// of interface `I` with its store, or `stored I as G` one that implements
/// other interfaces too, and `topic T` the publisher, streams and fanout of a
/// topic, each in one field of the silo.
///
/// The silo tells the time by [`wall_clock`], for the grains that need it,
/// such as the ones that read the dates of a certificate.
#[macro_export]
macro_rules! silo {
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: SetReminderApi<$target:ty> $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::ReminderHosts<
                $target,
                Self,
                <$target as $crate::reexports::teatro::GrainInterface>::Request,
            >,]
            [$($routes)* SetReminderApi<$target> => $field,]
            $($($rest)*)?
        );
    };
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: SetReminderApi<$target:ty, _> $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::ReminderHosts<$target, Self>,]
            [$($routes)* SetReminderApi<$target, _> => $field,]
            $($($rest)*)?
        );
    };
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: $interface:ty as $grain:ty $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::Host<
                $interface,
                Self,
                <$grain as $crate::reexports::teatro::Interfaces>::Mailbox,
            >,]
            [$($routes)* $interface => $field as $grain,]
            $($($rest)*)?
        );
    };
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: $interface:ty $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::Host<$interface, Self>,]
            [$($routes)* $interface => $field,]
            $($($rest)*)?
        );
    };
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: stored $interface:ty = $grain:ty $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::Stored<$grain, Self>,]
            [$($routes)* stored $interface = $grain => $field,]
            $($($rest)*)?
        );
    };
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: stored $interface:ty as $grain:ty $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::Stored<$grain, Self>,]
            [$($routes)* stored $interface as $grain => $field,]
            $($($rest)*)?
        );
    };
    (
        @fields $head:tt [$($hosts:tt)*] [$($routes:tt)*]
        $field:ident: topic $topic:ty $(, $($rest:tt)*)?
    ) => {
        $crate::silo!(
            @fields $head
            [$($hosts)* $field: $crate::reexports::teatro_silo::TopicHosts<$topic, Self>,]
            [$($routes)* topic $topic => $field,]
            $($($rest)*)?
        );
    };
    (
        $(#[$meta:meta])*
        $name:ident on $binding:ty { $($fields:tt)+ }
    ) => {
        $crate::silo!(@fields [$(#[$meta])* $name $binding] [] [] $($fields)+);
    };
    (@fields [$(#[$meta:meta])* $name:ident $binding:ty] [$($hosts:tt)*] [$($routes:tt)*]) => {
        $(#[$meta])*
        pub struct $name {
            binding: $binding,
            config: $crate::reexports::teatro_silo::SiloConfig,
            network: $crate::reexports::teatro_silo::Network<Self>,
            undelivered: $crate::reexports::tokio::sync::mpsc::UnboundedSender<
                $crate::reexports::teatro_silo::Undeliverable<$crate::reexports::teatro_tonic::Peer>,
            >,
            $($hosts)*
        }

        impl core::fmt::Debug for $name {
            fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("network", &self.network)
                    .finish_non_exhaustive()
            }
        }

        impl $crate::reexports::teatro_silo::Silo for $name {
            type Binding = $binding;
            type Cluster = $crate::wire::Hvac;

            fn binding(&self) -> &$binding {
                &self.binding
            }

            fn config(&self) -> &$crate::reexports::teatro_silo::SiloConfig {
                &self.config
            }

            fn network(&self) -> Option<&$crate::reexports::teatro_silo::Network<Self>> {
                Some(&self.network)
            }

            /// Tell whoever started the silo of a message it gave up.
            fn undelivered(
                &'static self,
                lost: &$crate::reexports::teatro_silo::Undeliverable<$crate::reexports::teatro_tonic::Peer>,
            ) {
                let _nobody_listens = self.undelivered.send(lost.clone());
            }
        }

        impl $crate::reexports::teatro::Clock for $name {
            type Instant = $crate::reexports::Timestamp;

            fn now(&self) -> $crate::reexports::Timestamp {
                $crate::wall_clock()
            }
        }

        $crate::reexports::teatro_silo::routes!($name { $($routes)* });
    };
}
