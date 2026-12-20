//! Gives the cloud silos and the edge silos of a cluster etcd users of their
//! own, and makes etcd require them:
//!
//! ```sh
//! HVAC_ROOT_PASSWORD=… HVAC_CLOUD_ETCD_USER=… HVAC_CLOUD_ETCD_PASSWORD=… \
//! HVAC_EDGE_ETCD_USER=… HVAC_EDGE_ETCD_PASSWORD=… \
//!     cargo run -p cloud-to-things-runtime --bin provision
//! ```

use core::error::Error;

use clap::Parser;
use cloud_to_things_runtime::access::Access;
use etcd_client::Client;
use etcd_client::ConnectOptions;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;

/// Provision the etcd users of a cluster. Run it again to change passwords.
#[derive(Debug, Parser)]
struct Provision {
    /// The etcd to provision.
    #[arg(long, env = "HVAC_ETCD", default_value = "http://127.0.0.1:2379")]
    etcd: String,
    /// Name of the cluster the users may reach.
    #[arg(long, default_value = "hvac")]
    cluster: String,
    /// The password of etcd's root user, created if etcd has none yet.
    #[arg(long, env = "HVAC_ROOT_PASSWORD", hide_env_values = true)]
    root_password: String,
    /// The etcd user of the cloud silos.
    #[arg(long, env = "HVAC_CLOUD_ETCD_USER")]
    cloud_user: String,
    /// Its password.
    #[arg(long, env = "HVAC_CLOUD_ETCD_PASSWORD", hide_env_values = true)]
    cloud_password: String,
    /// The etcd user of the edge silos.
    #[arg(long, env = "HVAC_EDGE_ETCD_USER")]
    edge_user: String,
    /// Its password.
    #[arg(long, env = "HVAC_EDGE_ETCD_PASSWORD", hide_env_values = true)]
    edge_password: String,
    /// What the names of edge silos start with.
    #[arg(long)]
    edge_silos: Option<String>,
}

fn credentials(user: &str, password: &str) -> Credentials {
    Credentials::builder().user(user).password(password).build()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let provision = Provision::parse();
    let access = Access::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![provision.etcd.clone()])
                .cluster(provision.cluster.as_str())
                .build(),
        )
        .root(credentials("root", &provision.root_password))
        .cloud(credentials(
            &provision.cloud_user,
            &provision.cloud_password,
        ))
        .edge(credentials(&provision.edge_user, &provision.edge_password))
        .maybe_edge_silos(provision.edge_silos)
        .build();
    let login = ConnectOptions::new().with_user("root", &provision.root_password);
    let mut client = match Client::connect([&provision.etcd], Some(login)).await {
        Ok(client) => client,
        Err(_not_authenticating) => Client::connect([&provision.etcd], None).await?,
    };
    access.provision(&mut client).await?;
    Ok(())
}
