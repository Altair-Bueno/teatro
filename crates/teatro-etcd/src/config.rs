use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

/// Where the directory finds etcd and how it keeps the silo's lease there.
///
/// The etcd lease outlives the silo's own lease from
/// [`ClusterSettings::lease`](teatro_silo::ClusterSettings::lease) by
/// [`renew_every`](teatro_silo::ClusterSettings::renew_every) plus
/// `ttl_margin`, so a silo cut off from etcd fences its activations before
/// etcd drops its claims and another silo takes them.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct EtcdConfigWith<
    const CONNECT_TIMEOUT_MS: u64 = 5_000,
    const REQUEST_TIMEOUT_MS: u64 = 5_000,
    const TTL_MARGIN_MS: u64 = 10_000,
    const KEEPALIVE_MS: u64 = 5_000,
    const RETRY_MS: u64 = 1_000,
> {
    /// etcd endpoints, such as `http://etcd.teatro.svc:2379`, or
    /// `https://…` with [`tls`](Self::tls).
    #[builder(into)]
    endpoints: Vec<String>,
    /// First segment of every key the directory writes; `teatro` by
    /// default.
    #[builder(into, default = String::from("teatro"))]
    prefix: String,
    /// Name of the cluster, so several share one etcd; `default` by
    /// default.
    #[builder(into, default = String::from("default"))]
    cluster: String,
    /// Stable name of the silo across restarts, such as the pod name of a
    /// `StatefulSet` from the downward API (`POD_NAME`); none by default.
    ///
    /// A silo starting under a name that a previous incarnation still
    /// holds in etcd revokes that incarnation's lease, so its claims and
    /// advertisements go at once instead of when the lease runs out.
    /// Without a name, a silo is known by its address alone.
    #[builder(into)]
    name: Option<String>,
    /// User and password the directory authenticates to etcd with; none by
    /// default.
    credentials: Option<Credentials>,
    /// TLS for `https://` endpoints; none by default.
    #[cfg(feature = "tls")]
    tls: Option<EtcdTls>,
    /// How long connecting to etcd may take.
    #[builder(default = Duration::from_millis(CONNECT_TIMEOUT_MS))]
    connect_timeout: Duration,
    /// How long one etcd request may take before the directory gives up on
    /// it and its caller gets no reply.
    #[builder(default = Duration::from_millis(REQUEST_TIMEOUT_MS))]
    request_timeout: Duration,
    /// How much longer than the silo's lease and renewal period the etcd
    /// lease lasts. It must exceed the time a round of advertisements may
    /// take twice, so the silo fences before its claims expire.
    #[builder(default = Duration::from_millis(TTL_MARGIN_MS))]
    ttl_margin: Duration,
    /// How often the lease is kept alive between advertisements, for silos
    /// that claim grains without advertising any.
    #[builder(default = Duration::from_millis(KEEPALIVE_MS))]
    keepalive_every: Duration,
    /// How long the watches of the silo's lease and of silo presence wait
    /// before trying again when etcd failed them, how long the publishing
    /// silo waits before publishing a presence event again that its topic
    /// did not take, and how often a silo standing by to publish presence
    /// checks for the publishing silo's place.
    #[builder(default = Duration::from_millis(RETRY_MS))]
    retry_every: Duration,
}

/// [`EtcdConfigWith`] with the default defaults.
pub type EtcdConfig = EtcdConfigWith;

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
/// `--client-cert-auth`, the silo's own certificate. All in PEM.
#[cfg(feature = "tls")]
#[derive(Clone, PartialEq, Eq, bon::Builder)]
pub struct EtcdTls {
    /// Certificate authority etcd's certificate is checked against; the
    /// platform's roots are not used.
    #[builder(into)]
    ca: Option<String>,
    /// The silo's client certificate.
    #[builder(into)]
    certificate: Option<String>,
    /// The private key of the client certificate.
    #[builder(into)]
    key: Option<String>,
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

    /// Client certificate, in PEM.
    #[must_use]
    pub fn certificate(&self) -> Option<&str> {
        self.certificate.as_deref()
    }

    /// Private key of the client certificate, in PEM.
    #[must_use]
    pub fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }

    /// Name etcd's certificate must carry.
    #[must_use]
    pub fn domain(&self) -> Option<&str> {
        self.domain.as_deref()
    }
}

#[cfg(feature = "tls")]
impl fmt::Debug for EtcdTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EtcdTls")
            .field("ca", &self.ca.is_some())
            .field("certificate", &self.certificate.is_some())
            .field("key", &self.key.as_ref().map(|_| "<redacted>"))
            .field("domain", &self.domain)
            .finish()
    }
}

/// What the etcd directory reads from its configuration.
pub trait EtcdSettings {
    /// etcd endpoints.
    fn endpoints(&self) -> &[String];
    /// First segment of every key.
    fn prefix(&self) -> &str;
    /// Name of the cluster.
    fn cluster(&self) -> &str;
    /// Stable name of the silo across restarts.
    fn name(&self) -> Option<&str>;
    /// User and password etcd authenticates the directory with.
    fn credentials(&self) -> Option<&Credentials>;
    /// TLS towards etcd.
    #[cfg(feature = "tls")]
    fn tls(&self) -> Option<&EtcdTls>;
    /// How long connecting may take.
    fn connect_timeout(&self) -> Duration;
    /// How long one request may take.
    fn request_timeout(&self) -> Duration;
    /// How much longer than the silo's lease the etcd lease lasts.
    fn ttl_margin(&self) -> Duration;
    /// How often the lease is kept alive.
    fn keepalive_every(&self) -> Duration;
    /// How long watches and presence publishing wait before trying again.
    fn retry_every(&self) -> Duration;
}

impl<const C: u64, const R: u64, const T: u64, const K: u64, const W: u64> EtcdSettings
    for EtcdConfigWith<C, R, T, K, W>
{
    fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    fn prefix(&self) -> &str {
        &self.prefix
    }

    fn cluster(&self) -> &str {
        &self.cluster
    }

    fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    fn credentials(&self) -> Option<&Credentials> {
        self.credentials.as_ref()
    }

    #[cfg(feature = "tls")]
    fn tls(&self) -> Option<&EtcdTls> {
        self.tls.as_ref()
    }

    fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    fn ttl_margin(&self) -> Duration {
        self.ttl_margin
    }

    fn keepalive_every(&self) -> Duration {
        self.keepalive_every
    }

    fn retry_every(&self) -> Duration {
        self.retry_every
    }
}
