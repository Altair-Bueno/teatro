//! The command line the silos share.

use alloc::string::String;
use alloc::vec;
use core::net::SocketAddr;
use core::time::Duration;

use clap::Args;
use teatro_etcd::EtcdConfig;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use teatro_tonic::TonicConfig;

use super::Deployment;
use crate::edge::DeviceConfig;

/// How a silo joins its cluster.
#[derive(Debug, Args)]
pub struct ClusterArgs {
    /// The etcd where the silos of the cluster meet.
    #[arg(long, env = "HVAC_ETCD", default_value = "http://127.0.0.1:2379")]
    etcd: String,
    /// Name of the cluster; silos of other clusters may share the etcd.
    #[arg(long, default_value = "hvac")]
    pub cluster: String,
    /// Address to listen on for other silos; any free port by default.
    #[arg(long, default_value = "127.0.0.1:0")]
    listen: SocketAddr,
    /// URI other silos reach this one at, when it is not the address it
    /// listens on.
    #[arg(long)]
    advertise: Option<String>,
    /// How long the cluster trusts a silo that went silent, in
    /// milliseconds. Every silo must use the same.
    #[arg(long, default_value_t = 2_000)]
    lease_ms: u64,
    /// How often the silo renews its lease, in milliseconds.
    #[arg(long, default_value_t = 200)]
    renew_ms: u64,
    /// How much longer etcd holds the lease, in milliseconds, so that a
    /// silo cut off from it stops its grains before others start them.
    #[arg(long, default_value_t = 3_000)]
    margin_ms: u64,
    /// How long a reply may take, in milliseconds.
    #[arg(long, default_value_t = 2_000)]
    reply_ms: u64,
    /// How long a silo remembers where grains live, in milliseconds.
    #[arg(long, default_value_t = 500)]
    location_ms: u64,
    /// How long deferred changes wait to be saved, in milliseconds.
    #[arg(long, default_value_t = 1_000)]
    defer_ms: u64,
    /// Run without a shell, until interrupted.
    #[arg(long)]
    pub no_shell: bool,
}

impl ClusterArgs {
    /// How the silo called `name` runs, with its devices as `devices` say.
    #[must_use]
    pub fn deployment(&self, name: Option<&str>, devices: DeviceConfig) -> Deployment {
        Deployment::builder()
            .etcd(
                EtcdConfig::builder()
                    .endpoints(vec![self.etcd.clone()])
                    .cluster(self.cluster.as_str())
                    .maybe_name(name)
                    .ttl_margin(Duration::from_millis(self.margin_ms))
                    .build(),
            )
            .cluster(
                ClusterConfig::builder()
                    .lease(Duration::from_millis(self.lease_ms))
                    .renew_every(Duration::from_millis(self.renew_ms))
                    .build(),
            )
            .silo(
                SiloConfig::builder()
                    .response_timeout(Duration::from_millis(self.reply_ms))
                    .build(),
            )
            .tonic(
                TonicConfig::builder()
                    .bind(self.listen)
                    .maybe_advertise(self.advertise.clone())
                    .build(),
            )
            .grains(
                HostConfig::builder()
                    .defer_for(Some(Duration::from_millis(self.defer_ms)))
                    .location_ttl(Some(Duration::from_millis(self.location_ms)))
                    .build(),
            )
            .devices(devices)
            .build()
    }
}
