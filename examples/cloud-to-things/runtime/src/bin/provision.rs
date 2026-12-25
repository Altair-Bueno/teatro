//! Makes the certificates by which the cloud and its edges know each other,
//! and gives the cloud silos an etcd user of their own:
//!
//! ```sh
//! HVAC_ROOT_PASSWORD=… HVAC_CLOUD_ETCD_USER=… HVAC_CLOUD_ETCD_PASSWORD=… \
//!     cargo run -p cloud-to-things-runtime --bin provision -- \
//!     --edge edge-1=127.0.0.1 --edge edge-2=127.0.0.1
//! ```

use core::error::Error;
use core::time::Duration;
use std::path::Path;
use std::path::PathBuf;

use clap::Parser;
use cloud_to_things_runtime::access::Access;
use cloud_to_things_runtime::certificates::Authority;
use cloud_to_things_runtime::certificates::CLOUD_IDENTITY;
use cloud_to_things_runtime::certificates::Provided;
use cloud_to_things_runtime::certificates::Validity;
use cloud_to_things_runtime::certificates::edge_identity;
use cloud_to_things_runtime::edges::check_name;
use etcd_client::Client;
use etcd_client::ConnectOptions;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use tracing::info;

/// Make certificates, and the etcd user of a cluster when its passwords are
/// given. Run it again to add an edge or change a password: the authority
/// and the certificates it was not told of stay.
#[derive(Debug, Parser)]
struct Provision {
    /// Where the certificates go, with their keys.
    #[arg(long, env = "HVAC_CERTIFICATES", default_value = ".data/certificates")]
    certificates: PathBuf,
    /// The host edges reach the cloud silos at, a DNS name or an IP address,
    /// for a certificate of the cloud made now.
    #[arg(long, default_value = "127.0.0.1")]
    cloud_host: String,
    /// Make the cloud a new certificate in place of the one it has.
    #[arg(long)]
    renew_cloud: bool,
    /// An edge to certify, as `NAME=HOST`: the host the cloud reaches it at.
    /// One that has a certificate gets a new one. Repeat it for more.
    #[arg(long = "edge", value_parser = edge)]
    edges: Vec<(String, String)>,
    /// How many days the certificates made now are good for.
    #[arg(long, default_value_t = 365)]
    days: u64,
    /// The etcd to provision.
    #[arg(long, env = "HVAC_ETCD", default_value = "http://127.0.0.1:2379")]
    etcd: String,
    /// Name of the cluster the users may reach.
    #[arg(long, default_value = "hvac")]
    cluster: String,
    /// The password of etcd's root user, created if etcd has none yet.
    #[arg(
        long,
        env = "HVAC_ROOT_PASSWORD",
        hide_env_values = true,
        requires_all = ["cloud_user", "cloud_password"]
    )]
    root_password: Option<String>,
    /// The etcd user of the cloud silos.
    #[arg(long, env = "HVAC_CLOUD_ETCD_USER")]
    cloud_user: Option<String>,
    /// Its password.
    #[arg(long, env = "HVAC_CLOUD_ETCD_PASSWORD", hide_env_values = true)]
    cloud_password: Option<String>,
}

fn edge(written: &str) -> Result<(String, String), String> {
    let (name, host) = written
        .split_once('=')
        .ok_or_else(|| "an edge is written NAME=HOST".to_owned())?;
    check_name(name)?;
    Ok((name.to_owned(), host.to_owned()))
}

/// Say what became of the certificate called `name`.
fn tell(directory: &Path, name: &str, provided: Provided) {
    let files = directory.join(name);
    let certificate = format!("{}.pem", files.display());
    let key = format!("{}.key", files.display());
    match provided {
        Provided::Written => info!(%certificate, %key, "wrote"),
        Provided::Kept => info!(%certificate, %key, "kept"),
    }
}

fn credentials(user: &str, password: &str) -> Credentials {
    Credentials::builder().user(user).password(password).build()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let provision = Provision::parse();
    let directory = &provision.certificates;
    let authority = Authority::open(directory)?;
    let made = if authority.is_new() {
        Provided::Written
    } else {
        Provided::Kept
    };
    tell(directory, "ca", made);
    let validity = Validity::builder()
        .lifetime(Duration::from_hours(provision.days.saturating_mul(24)))
        .build();
    let cloud = authority.provide(
        directory,
        "cloud",
        (CLOUD_IDENTITY, &provision.cloud_host),
        &validity,
        provision.renew_cloud,
    )?;
    tell(directory, "cloud", cloud);
    for (name, host) in &provision.edges {
        let identity = edge_identity(name);
        let edge = authority.provide(directory, name, (&identity, host), &validity, true)?;
        tell(directory, name, edge);
    }
    let (Some(root), Some(user), Some(password)) = (
        &provision.root_password,
        &provision.cloud_user,
        &provision.cloud_password,
    ) else {
        return Ok(());
    };
    let access = Access::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![provision.etcd.clone()])
                .cluster(provision.cluster.as_str())
                .build(),
        )
        .root(credentials("root", root))
        .cloud(credentials(user, password))
        .build();
    let login = ConnectOptions::new().with_user("root", root);
    let mut client = match Client::connect([&provision.etcd], Some(login)).await {
        Ok(client) => client,
        Err(_not_authenticating) => Client::connect([&provision.etcd], None).await?,
    };
    access.provision(&mut client).await?;
    Ok(())
}
