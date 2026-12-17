use core::net::SocketAddr;
use core::time::Duration;

use teatro_silo::Capacity;
#[cfg(feature = "tls")]
use tonic::transport::ClientTlsConfig;
#[cfg(feature = "tls")]
use tonic::transport::ServerTlsConfig;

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
#[derive(Debug, Clone, bon::Builder)]
pub struct TonicConfig {
    /// Address the silo's server listens on.
    pub bind: SocketAddr,
    /// URI other silos reach this one at, such as the pod's address in
    /// Kubernetes; by default, `http://` (or `https://` with TLS) followed
    /// by the address the server listens on.
    pub advertise: Option<String>,
    /// How many frames may be on their way to one peer at once; frames
    /// beyond it are refused.
    #[builder(default = Capacity::from_const(64))]
    pub in_flight: Capacity,
    /// The largest message the silo sends or accepts, in bytes.
    #[builder(default = 4_194_304)]
    pub max_message: usize,
    /// How long connecting to a peer may take; `None` for no bound.
    #[builder(required, default = Some(Duration::from_secs(5)))]
    pub connect_timeout: Option<Duration>,
    /// How often idle connections are probed with HTTP/2 pings; `None`
    /// for never.
    #[builder(required, default = Some(Duration::from_secs(20)))]
    pub keepalive: Option<Duration>,
    /// How long frames to a peer that could not be reached are refused
    /// before the link tries it again.
    #[builder(default = Duration::from_secs(1))]
    pub retry_after: Duration,
    /// TLS for the server and the links; none by default.
    #[cfg(feature = "tls")]
    pub tls: Option<Tls>,
}
