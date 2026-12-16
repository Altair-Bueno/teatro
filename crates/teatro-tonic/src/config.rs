use core::net::SocketAddr;
use core::time::Duration;

#[cfg(feature = "tls")]
use tonic::transport::ClientTlsConfig;
#[cfg(feature = "tls")]
use tonic::transport::ServerTlsConfig;

/// Settings of a silo's gRPC links, with the default compile-time defaults.
pub type TonicConfig = TonicConfigWith;

/// TLS for the server and the links of a silo: give the server a client CA
/// and the links an identity for mutual TLS.
#[cfg(feature = "tls")]
#[derive(Debug, Clone)]
pub struct Tls {
    /// What the silo's server presents, and which clients it trusts.
    pub server: ServerTlsConfig,
    /// What the silo's links trust, and the identity they present.
    pub client: ClientTlsConfig,
}

/// Settings of a silo's gRPC links: where the silo listens, how it is
/// reached and how much it sends at once.
///
/// `IN_FLIGHT` uses `0` for no bound; `CONNECT_TIMEOUT_MS` and
/// `KEEPALIVE_MS` use `0` for none.
#[derive(Debug, Clone, bon::Builder)]
pub struct TonicConfigWith<
    const IN_FLIGHT: usize = 64,
    const MAX_MESSAGE: usize = 4_194_304,
    const CONNECT_TIMEOUT_MS: u64 = 5_000,
    const KEEPALIVE_MS: u64 = 20_000,
    const RETRY_AFTER_MS: u64 = 1_000,
> {
    /// Address the silo's server listens on.
    bind: SocketAddr,
    /// URI other silos reach this one at, such as the pod's address in
    /// Kubernetes; by default, `http://` (or `https://` with TLS) followed
    /// by the address the server listens on.
    advertise: Option<String>,
    /// How many frames may be on their way to one peer at once; frames
    /// beyond it are refused.
    #[builder(default = IN_FLIGHT)]
    in_flight: usize,
    /// The largest message the silo sends or accepts, in bytes.
    #[builder(default = MAX_MESSAGE)]
    max_message: usize,
    /// How long connecting to a peer may take.
    #[builder(default = Duration::from_millis(CONNECT_TIMEOUT_MS))]
    connect_timeout: Duration,
    /// How often idle connections are probed with HTTP/2 pings.
    #[builder(default = Duration::from_millis(KEEPALIVE_MS))]
    keepalive: Duration,
    /// How long frames to a peer that could not be reached are refused
    /// before the link tries it again.
    #[builder(default = Duration::from_millis(RETRY_AFTER_MS))]
    retry_after: Duration,
    /// TLS for the server and the links; none by default.
    #[cfg(feature = "tls")]
    tls: Option<Tls>,
}

/// The settings of gRPC links, whatever the compile-time defaults of the
/// [`TonicConfigWith`] they came from.
pub trait TonicSettings {
    /// Address the silo's server listens on.
    fn bind(&self) -> SocketAddr;
    /// URI other silos reach this one at, when not derived from
    /// [`bind`](Self::bind).
    fn advertise(&self) -> Option<&str>;
    /// How many frames may be on their way to one peer at once; `0` for no
    /// bound.
    fn in_flight(&self) -> usize;
    /// The largest message the silo sends or accepts, in bytes.
    fn max_message(&self) -> usize;
    /// How long connecting to a peer may take; zero for no bound.
    fn connect_timeout(&self) -> Duration;
    /// How often idle connections are probed; zero for never.
    fn keepalive(&self) -> Duration;
    /// How long frames to an unreachable peer are refused.
    fn retry_after(&self) -> Duration;
    /// TLS for the server and the links.
    #[cfg(feature = "tls")]
    fn tls(&self) -> Option<&Tls>;
}

impl<const I: usize, const M: usize, const C: u64, const K: u64, const R: u64> TonicSettings
    for TonicConfigWith<I, M, C, K, R>
{
    fn bind(&self) -> SocketAddr {
        self.bind
    }

    fn advertise(&self) -> Option<&str> {
        self.advertise.as_deref()
    }

    fn in_flight(&self) -> usize {
        self.in_flight
    }

    fn max_message(&self) -> usize {
        self.max_message
    }

    fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    fn keepalive(&self) -> Duration {
        self.keepalive
    }

    fn retry_after(&self) -> Duration {
        self.retry_after
    }

    #[cfg(feature = "tls")]
    fn tls(&self) -> Option<&Tls> {
        self.tls.as_ref()
    }
}
