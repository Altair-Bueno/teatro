use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

use etcd_client::ConnectOptions;

/// Where the directory finds etcd and how it keeps the silo's lease there.
///
/// The [crate page](crate#time-settings) tells what the times cost and how
/// they limit each other.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct EtcdConfig {
    /// etcd endpoints, such as `http://etcd.teatro.svc:2379`, or
    /// `https://…` with `tls`.
    #[builder(into)]
    pub endpoints: Vec<String>,
    /// First segment of every key the directory writes; `teatro` by
    /// default.
    #[builder(into, default = String::from("teatro"))]
    pub prefix: String,
    /// Name of the cluster, so several share one etcd; `default` by
    /// default.
    #[builder(into, default = String::from("default"))]
    pub cluster: String,
    /// User and password for etcd; none by default. The directory logs in
    /// again when etcd refuses its token.
    pub credentials: Option<Credentials>,
    /// TLS for `https://` endpoints; none by default.
    #[cfg(feature = "tls")]
    pub tls: Option<EtcdTls>,
    /// How long opening a TCP connection to an endpoint may take, and then
    /// again the TLS handshake on it; 2 s by default. Looking up the name
    /// does not count.
    ///
    /// [`request_timeout`](Self::request_timeout) includes the connecting
    /// and may run out first. A connect goes on after its request gave up,
    /// so a later request may fail with it before this time passed.
    #[builder(default = Duration::from_secs(2))]
    pub connect_timeout: Duration,
    /// How long one etcd request may take, all its tries together, on the
    /// clock of the silo's binding; 5 s by default. A method then fails with
    /// [`Error::Timeout`](crate::Error::Timeout), and a message gets no
    /// reply. See [several endpoints](crate#with-several-endpoints) for what
    /// is tried again.
    #[builder(default = Duration::from_secs(5))]
    pub request_timeout: Duration,
    /// How long a connection with requests or watches open may be quiet
    /// before the directory sends an HTTP/2 PING over it; 5 s by default.
    ///
    /// Do not set it below the `--grpc-keepalive-min-time` of etcd (5 s by
    /// default), or etcd closes the connection. Watches have connections of
    /// their own: one that hangs is given up after this and
    /// [`keep_alive_timeout`](Self::keep_alive_timeout). Other requests find
    /// out only when they are sent, or by the PING while they are open.
    #[builder(default = Duration::from_secs(5))]
    pub keep_alive_interval: Duration,
    /// How long etcd may take to answer a PING before the directory gives the
    /// connection up; 2 s by default. It has to cover the slowest round trip
    /// to an etcd that still counts as alive.
    #[builder(default = Duration::from_secs(2))]
    pub keep_alive_timeout: Duration,
    /// How much longer than the silo's lease and renewal period the etcd
    /// lease lasts; 10 s by default. It covers the clocks of the silo and of
    /// etcd running apart.
    #[builder(default = Duration::from_secs(10))]
    pub ttl_margin: Duration,
    /// How long the directory waits before it tries again, after etcd failed
    /// a watch or a topic did not take a presence event; also how often a
    /// standby publisher looks for the leader. 1 s by default. Each further
    /// failure in a row doubles the wait, up to
    /// [`retry_max`](Self::retry_max).
    #[builder(default = Duration::from_secs(1))]
    pub retry_every: Duration,
    /// The longest wait before trying again; 30 s by default.
    #[builder(default = Duration::from_secs(30))]
    pub retry_max: Duration,
    /// Whether each wait is stretched by a random share of itself, so silos
    /// that failed together do not retry together; yes by default. The first
    /// wait then lasts between [`retry_every`](Self::retry_every) and twice
    /// that.
    #[builder(default = true)]
    pub retry_jitter: bool,
    /// How many times [connecting](crate::EtcdDirectory::connect) tries to
    /// take the lease and presence key; 3 by default, at least once.
    #[builder(default = 3)]
    pub connect_attempts: u32,
    /// Longest encoded address of a silo; 64 KiB by default.
    #[builder(default = teatro::system::DEFAULT_FRAME_LIMIT)]
    pub max_peer_len: usize,
}

impl EtcdConfig {
    /// The options the directory connects to etcd with, for a client an
    /// application opens itself on [`endpoints`](Self::endpoints), such as
    /// that of a store in the same etcd.
    ///
    /// They cover [`connect_timeout`](Self::connect_timeout),
    /// [`keep_alive_interval`](Self::keep_alive_interval),
    /// [`keep_alive_timeout`](Self::keep_alive_timeout),
    /// [`credentials`](Self::credentials) and, with the `tls` feature,
    /// `tls`. As with the directory, a connection with no request or watch
    /// open is not pinged.
    ///
    /// With credentials the client logs in again and repeats a request that
    /// etcd refused because the token expired or its member restarted. etcd
    /// does not refuse a watch asked for with such a token, but opens and at
    /// once [cancels](etcd_client::WatchResponse::canceled) it: send a
    /// request before opening a watch.
    ///
    /// [`request_timeout`](Self::request_timeout) is not among them: the
    /// application limits its own requests.
    #[must_use]
    pub fn connect_options(&self) -> ConnectOptions {
        crate::directory::connect_options(self)
    }
}

/// A user and password etcd authenticates the directory with.
#[derive(Clone, PartialEq, Eq, bon::Builder)]
pub struct Credentials {
    /// etcd user.
    #[builder(into)]
    user: String,
    /// The user's password.
    #[builder(into)]
    password: String,
}

impl Credentials {
    /// The etcd user.
    #[must_use]
    pub fn user(&self) -> &str {
        &self.user
    }

    /// The user's password.
    #[must_use]
    pub fn password(&self) -> &str {
        &self.password
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// TLS towards etcd: the authority to trust and, for etcd started with
/// `--client-cert-auth`, the silo's own identity. All in PEM.
#[cfg(feature = "tls")]
#[derive(Clone, PartialEq, Eq, bon::Builder)]
pub struct EtcdTls {
    /// Certificate authority etcd's certificate is checked against; the
    /// platform's roots are not used.
    #[builder(into)]
    ca: Option<String>,
    /// The silo's client certificate and its private key.
    identity: Option<ClientIdentity>,
    /// Name etcd's certificate must carry, when it differs from the
    /// endpoint's host.
    #[builder(into)]
    domain: Option<String>,
}

#[cfg(feature = "tls")]
impl EtcdTls {
    /// Certificate authority, in PEM.
    #[must_use]
    pub fn ca(&self) -> Option<&str> {
        self.ca.as_deref()
    }

    /// The silo's client certificate and its private key.
    #[must_use]
    pub const fn identity(&self) -> Option<&ClientIdentity> {
        self.identity.as_ref()
    }

    /// Name etcd's certificate must carry.
    #[must_use]
    pub fn domain(&self) -> Option<&str> {
        self.domain.as_deref()
    }
}

/// A client certificate and its private key, in PEM, that the silo shows
/// etcd started with `--client-cert-auth`.
#[cfg(feature = "tls")]
#[derive(Clone, PartialEq, Eq, bon::Builder)]
pub struct ClientIdentity {
    /// The silo's client certificate.
    #[builder(into)]
    certificate: String,
    /// The private key of the client certificate.
    #[builder(into)]
    key: String,
}

#[cfg(feature = "tls")]
impl ClientIdentity {
    /// Client certificate, in PEM.
    #[must_use]
    pub fn certificate(&self) -> &str {
        &self.certificate
    }

    /// Private key of the client certificate, in PEM.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }
}

#[cfg(feature = "tls")]
impl fmt::Debug for ClientIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientIdentity").finish_non_exhaustive()
    }
}

#[cfg(feature = "tls")]
impl fmt::Debug for EtcdTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EtcdTls")
            .field("ca", &self.ca.is_some())
            .field("identity", &self.identity)
            .field("domain", &self.domain)
            .finish()
    }
}
