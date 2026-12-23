use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

use etcd_client::ConnectOptions;

/// Where the directory finds etcd and how it keeps the silo's lease there.
///
/// The etcd lease outlives the silo's own lease from
/// [`ClusterConfig::lease`](teatro_silo::ClusterConfig::lease) by
/// [`renew_every`](teatro_silo::ClusterConfig::renew_every) plus
/// `ttl_margin`, so a silo cut off from etcd fences its activations before
/// etcd drops its claims and another silo takes them.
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
    /// User and password the directory authenticates to etcd with; none by
    /// default. It logs in again when etcd refuses its token, because it
    /// expired or the member restarted.
    pub credentials: Option<Credentials>,
    /// TLS for `https://` endpoints; none by default.
    #[cfg(feature = "tls")]
    pub tls: Option<EtcdTls>,
    /// How long opening a TCP connection to an etcd endpoint may take, and
    /// then again how long the TLS handshake on it may take, before a
    /// request that waits for it fails with
    /// [`Error::Etcd`](crate::Error::Etcd) and the connection is given up.
    /// With TLS, connecting may so take twice this long. Looking up the
    /// endpoint's name does not count; only
    /// [`request_timeout`](Self::request_timeout) limits how long a request
    /// waits for that. A single request reaches this timeout only when
    /// `request_timeout`, which includes the connecting, does not run out
    /// first. But a connect outlives the request that began it and gave up:
    /// a later request goes on with it, and may then fail before either time
    /// has passed for that request. The request after that connects anew.
    /// With several endpoints, a request that would fail this way is sent to
    /// another one instead, as [`request_timeout`](Self::request_timeout)
    /// says.
    #[builder(default = Duration::from_secs(2))]
    pub connect_timeout: Duration,
    /// How long one etcd request may take, on the clock of the silo's
    /// binding, before the directory gives up on it: a method then fails
    /// with [`Error::Timeout`](crate::Error::Timeout), and a message gets no
    /// reply. A request that has to connect first does so within this time.
    ///
    /// Watches, and only they, require a member that has a leader, so one cut
    /// off from most of its cluster refuses to open them and ends those it
    /// has. Opening is then tried on another endpoint. Other requests wait
    /// for a leader, as during an election, until this timeout.
    ///
    /// With several endpoints, this limits all tries of a request together.
    /// One that was never sent, because connecting failed, is tried again,
    /// whatever it is, a limited number of times. One that was sent but got
    /// no answer may have been carried out, and is tried again only when
    /// doing it twice, or late, does no harm: lookups, renewals of the lease
    /// and of advertisements etcd still holds, opening watches, taking
    /// or giving up the lease as the silo joins or leaves, and revoking that
    /// of an earlier incarnation of the same name. The last harms one that
    /// still runs: a late copy lapses it once more. When none has
    /// answered for this time divided by one more than the number of
    /// endpoints, 1.25 seconds with three, such a request also goes to the
    /// next endpoint, over a new connection, and the first answer counts. So
    /// that share must suffice to connect to an endpoint and hear from it.
    ///
    /// Claims, releases, and advertisements that are new or withdrawn are
    /// not sent twice. One that meets a member that hangs fails although
    /// another would have answered.
    #[builder(default = Duration::from_secs(5))]
    pub request_timeout: Duration,
    /// How long a connection to etcd on which requests or watches are open
    /// may be quiet before the directory sends an HTTP/2 PING over it. When
    /// no answer comes within
    /// [`keep_alive_timeout`](Self::keep_alive_timeout), it gives the
    /// connection up: what was open on it fails, and the next request
    /// connects anew. A watch may be quiet for as long as it likes while
    /// etcd answers the PINGs.
    ///
    /// This must be no shorter than the `--grpc-keepalive-min-time` etcd
    /// runs with, whose default is 5 seconds too: etcd closes connections
    /// that ping it more often than that a few times in a row.
    ///
    /// A connection that hangs under an open watch, such as that of
    /// [`LeaseWatch`](crate::LeaseWatch), is given up after this interval
    /// and `keep_alive_timeout`, 7 seconds by default. Other requests go over
    /// connections of their own, which carry no watch: there only a request
    /// finds out, usually one of the silo's next renewal.
    ///
    /// For a silo that met such a connection to renew before its lease ends,
    /// its [`lease`](teatro_silo::ClusterConfig::lease) must be longer than
    /// twice [`renew_every`](teatro_silo::ClusterConfig::renew_every), this
    /// interval and `keep_alive_timeout` together, 27 seconds by default,
    /// with room to connect. Count `renew_every` three times if a renewal
    /// may end before the PING is due: it asks etcd for the lease and the
    /// presence key at once, and gives up after
    /// [`request_timeout`](Self::request_timeout). A silo with a much
    /// shorter lease needs an etcd with a shorter
    /// `--grpc-keepalive-min-time`, and a shorter interval here.
    ///
    /// Watches have connections of their own, apart from those of other
    /// requests. With several endpoints, the directory keeps both to each,
    /// and each request goes out on any of them. When they all hang at once, as
    /// when a firewall forgets them, renewals still get through over new
    /// connections, as [`request_timeout`](Self::request_timeout) says, so
    /// they do not wait for the PINGs. What is not sent twice, such as a
    /// claim, may fail until the PINGs found out about each connection.
    #[builder(default = Duration::from_secs(5))]
    pub keep_alive_interval: Duration,
    /// How long etcd may take to answer a PING before the directory gives
    /// the connection up; see
    /// [`keep_alive_interval`](Self::keep_alive_interval). It has to cover
    /// the slowest round trip to an etcd that still counts as alive.
    #[builder(default = Duration::from_secs(2))]
    pub keep_alive_timeout: Duration,
    /// How much longer than the silo's lease and renewal period the etcd
    /// lease lasts. The silo fences once its lease went unconfirmed for
    /// that lease, even while a renewal hangs, and etcd counts the lease
    /// from when it kept it alive, later still; the margin covers the
    /// silo's and etcd's clocks running apart.
    #[builder(default = Duration::from_secs(10))]
    pub ttl_margin: Duration,
    /// How long the watches of the silo's lease and of silo presence wait
    /// before trying again when etcd failed them, how long the publishing
    /// silo waits before publishing a presence event again that its topic
    /// did not take, and how often a silo standing by to publish presence
    /// checks for the publishing silo's place. Each further failure in a row
    /// doubles the wait before trying again, up to
    /// [`retry_max`](Self::retry_max).
    #[builder(default = Duration::from_secs(1))]
    pub retry_every: Duration,
    /// The longest the watches and the publishing silo wait before trying
    /// again.
    #[builder(default = Duration::from_secs(30))]
    pub retry_max: Duration,
    /// Whether the waits before trying again are stretched by a random share
    /// of themselves, so silos that failed together do not retry together.
    /// The first wait then lasts between [`retry_every`](Self::retry_every),
    /// the shortest wait, and twice that.
    #[builder(default = true)]
    pub retry_jitter: bool,
    /// How many times connecting tries to take the silo's lease and
    /// presence key, each try with a lease of its own, before it gives
    /// up; at least once.
    #[builder(default = 3)]
    pub connect_attempts: u32,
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
