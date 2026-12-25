use core::net::SocketAddr;
use core::time::Duration;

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

/// How a silo's server with TLS tells which silo sent a frame.
#[cfg(feature = "tls")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Senders {
    /// A frame counts as sent by the silo it names only when the client
    /// certificate of its connection is valid for the host of that silo's
    /// endpoint: a DNS name or an IP address among the certificate's
    /// subject alternative names. Other frames are refused, and so are
    /// frames over connections whose client presented no certificate.
    ///
    /// The certificate binds the host only: silos sharing a host, or a
    /// name, can still send as each other.
    Certified,
    /// A frame counts as sent by the silo it names, as without TLS: for
    /// servers whose clients present no certificate.
    Named,
}

/// Settings of a silo's gRPC links: where the silo listens and how it is
/// reached. How many requests may be on their way to a peer at once is a
/// setting of the silo's cluster,
/// [`ClusterConfig::in_flight`](teatro_silo::ClusterConfig::in_flight).
#[derive(Debug, Clone, bon::Builder)]
pub struct TonicConfig {
    /// Address the silo's server listens on.
    pub bind: SocketAddr,
    /// URI other silos reach this one at, such as the pod's address in
    /// Kubernetes; by default, `http://` (or `https://` with TLS) followed
    /// by the address the server listens on.
    pub advertise: Option<String>,
    /// How long the server holds back the answer to a call to send its reply
    /// with it, so that a quick call costs one request instead of two; `None`
    /// to answer as soon as the call is taken. For a call with a time to live
    /// it waits at most half of that, counted from when the silo took the
    /// call. A peer hears that a call whose reply takes longer was taken later
    /// by at most this, and only then gives the
    /// [turn](teatro_silo::ClusterConfig::offers) or place the call held, if
    /// any, to the next one. Keep it well below the response timeout of the
    /// peers, which is how long they wait for the answer to a call without a
    /// time to live: one that stops waiting cannot tell whether its call was
    /// taken.
    #[builder(required, default = Some(Duration::from_millis(5)))]
    pub answer_within: Option<Duration>,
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
    /// How the server tells which silo sent a frame when it has TLS;
    /// [`Senders::Certified`] by default.
    #[cfg(feature = "tls")]
    #[builder(default = Senders::Certified)]
    pub senders: Senders,
}
