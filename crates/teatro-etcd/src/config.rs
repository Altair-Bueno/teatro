use alloc::string::String;
use alloc::vec::Vec;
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
> {
    /// etcd endpoints, such as `http://etcd.teatro.svc:2379`.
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
}

/// [`EtcdConfigWith`] with the default defaults.
pub type EtcdConfig = EtcdConfigWith;

/// What the etcd directory reads from its configuration.
pub trait EtcdSettings {
    /// etcd endpoints.
    fn endpoints(&self) -> &[String];
    /// First segment of every key.
    fn prefix(&self) -> &str;
    /// Name of the cluster.
    fn cluster(&self) -> &str;
    /// How long connecting may take.
    fn connect_timeout(&self) -> Duration;
    /// How long one request may take.
    fn request_timeout(&self) -> Duration;
    /// How much longer than the silo's lease the etcd lease lasts.
    fn ttl_margin(&self) -> Duration;
    /// How often the lease is kept alive.
    fn keepalive_every(&self) -> Duration;
}

impl<const C: u64, const R: u64, const T: u64, const K: u64> EtcdSettings
    for EtcdConfigWith<C, R, T, K>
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
}
