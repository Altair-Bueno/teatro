//! The command line the silos share.

use alloc::borrow::ToOwned as _;
use alloc::string::String;
use alloc::vec;
use core::net::SocketAddr;
use core::time::Duration;
use std::path::PathBuf;

use clap::Args;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use teatro_tonic::TonicConfig;

use crate::Deployment;
use crate::EdgeDeployment;

/// What every silo takes, whether of the cloud or of an edge.
#[derive(Debug, Args)]
pub struct NodeArgs {
    /// Directory of the certificates that `provision` made.
    #[arg(long, env = "HVAC_CERTIFICATES", default_value = ".data/certificates")]
    pub certificates: PathBuf,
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

impl NodeArgs {
    fn silo(&self) -> SiloConfig {
        SiloConfig::builder()
            .response_timeout(Duration::from_millis(self.reply_ms))
            .build()
    }

    fn grains(&self) -> HostConfig {
        HostConfig::builder()
            .defer_for(Some(Duration::from_millis(self.defer_ms)))
            .location_ttl(Some(Duration::from_millis(self.location_ms)))
            .build()
    }

    /// How the edge silo called `name` runs.
    #[must_use]
    pub fn edge(&self, name: &str) -> EdgeDeployment {
        EdgeDeployment::builder()
            .cluster(ClusterConfig::builder().name(name).build())
            .silo(self.silo())
            .grains(self.grains())
            .build()
    }
}

/// How a server listens at `bind` and is reached at `advertise`, before TLS.
#[must_use]
pub fn server(bind: SocketAddr, advertise: Option<&str>) -> TonicConfig {
    TonicConfig::builder()
        .bind(bind)
        .maybe_advertise(advertise.map(str::to_owned))
        .build()
}

/// How a cloud silo joins its cluster.
#[derive(Debug, Args)]
pub struct ClusterArgs {
    /// The etcd where the cloud silos of the cluster meet.
    #[arg(long, env = "HVAC_ETCD", default_value = "http://127.0.0.1:2379")]
    etcd: String,
    /// Name of the cluster; silos of other clusters may share the etcd.
    #[arg(long, default_value = "hvac")]
    pub cluster: String,
    /// Address to listen on for the other cloud silos; any free port by
    /// default. These links have no TLS: keep the address off every network
    /// an edge is on.
    #[arg(long, default_value = "127.0.0.1:0")]
    listen: SocketAddr,
    /// URI the other cloud silos reach this one at, when it is not the address
    /// it listens on.
    #[arg(long)]
    advertise: Option<String>,
    /// URI edges reach this silo at, when it is not the address its border
    /// listens on.
    #[arg(long)]
    edge_advertise: Option<String>,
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
    /// What it shares with the edges.
    #[command(flatten)]
    pub node: NodeArgs,
}

/// The etcd user of a cloud silo, from the environment of its process.
#[derive(Debug, Args)]
pub struct CloudLogin {
    /// The etcd user of the cloud silos; none when etcd needs no login.
    #[arg(
        long = "etcd-user",
        env = "HVAC_CLOUD_ETCD_USER",
        requires = "etcd_password"
    )]
    etcd_user: Option<String>,
    /// The password of the etcd user.
    #[arg(
        long = "etcd-password",
        env = "HVAC_CLOUD_ETCD_PASSWORD",
        hide_env_values = true,
        requires = "etcd_user"
    )]
    etcd_password: Option<String>,
}

impl CloudLogin {
    /// The credentials to log in to etcd with, if any were given.
    #[must_use]
    pub fn credentials(&self) -> Option<Credentials> {
        login(self.etcd_user.as_deref(), self.etcd_password.as_deref())
    }
}

fn login(user: Option<&str>, password: Option<&str>) -> Option<Credentials> {
    Some(
        Credentials::builder()
            .user(user?)
            .password(password?)
            .build(),
    )
}

impl ClusterArgs {
    /// How the border of this silo's edges listens at `bind`, before TLS.
    #[must_use]
    pub fn edges_server(&self, bind: SocketAddr) -> TonicConfig {
        server(bind, self.edge_advertise.as_deref())
    }

    /// How the silo called `name` runs, logged in to etcd as `credentials`.
    #[must_use]
    pub fn deployment(&self, name: Option<&str>, credentials: Option<Credentials>) -> Deployment {
        Deployment::builder()
            .etcd(
                EtcdConfig::builder()
                    .endpoints(vec![self.etcd.clone()])
                    .maybe_credentials(credentials)
                    .cluster(self.cluster.as_str())
                    .ttl_margin(Duration::from_millis(self.margin_ms))
                    .build(),
            )
            .cluster(
                ClusterConfig::builder()
                    .maybe_name(name)
                    .lease(Duration::from_millis(self.lease_ms))
                    .renew_every(Duration::from_millis(self.renew_ms))
                    .build(),
            )
            .silo(self.node.silo())
            .tonic(server(self.listen, self.advertise.as_deref()))
            .grains(self.node.grains())
            .build()
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, reason = "tests fail loudly")]

    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct Cloud {
        #[command(flatten)]
        cluster: ClusterArgs,
    }

    #[test]
    fn each_listener_of_a_cloud_silo_is_advertised_by_a_flag_of_its_own() {
        let line = [
            "cloud",
            "--advertise",
            "http://peers:1",
            "--edge-advertise",
            "https://edges:2",
        ];
        let cluster = Cloud::try_parse_from(line).unwrap().cluster;
        let peers = cluster.deployment(None, None).tonic.advertise;
        assert_eq!(peers.as_deref(), Some("http://peers:1"));
        let edges = cluster
            .edges_server("127.0.0.1:0".parse().unwrap())
            .advertise;
        assert_eq!(edges.as_deref(), Some("https://edges:2"));
    }
}
