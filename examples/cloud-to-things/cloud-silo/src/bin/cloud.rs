//! A cloud silo with a shell. Start as many as you like, each with the edges
//! and an address of its own for them:
//!
//! ```sh
//! etcd --data-dir /tmp/hvac-etcd
//! cargo run -p cloud-to-things-runtime --bin provision -- --edge edge-1=127.0.0.1
//! cargo run -p cloud-to-things-cloud-silo --bin cloud -- \
//!     --edge-listen 127.0.0.1:7001 --edge edge-1,https://127.0.0.1:7101,1
//! ```
//!
//! Add `--trace http://127.0.0.1:4317` to follow its messages in an
//! OpenTelemetry viewer listening there.

use core::error::Error;
use core::net::SocketAddr;

use clap::Parser;
use cloud_to_things_cloud_silo::Border;
use cloud_to_things_cloud_silo::CloudSilo;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::args::CloudLogin;
use cloud_to_things_runtime::args::ClusterArgs;
use cloud_to_things_runtime::certificates::Certified;
use cloud_to_things_runtime::edges::EdgeSpec;
use cloud_to_things_runtime::shell::cloud_shell;
use cloud_to_things_runtime::trace::TraceArgs;
use teatro_silo::Drained;
use teatro_tonic::Listener;
use tokio::sync::mpsc::unbounded_channel;
use tracing::info;

/// Run a cloud silo: it hosts the API, the installations and everything that
/// follows their devices, sharing them with the other cloud silos.
#[derive(Debug, Parser)]
struct Cloud {
    /// Name of the silo, kept across restarts: starting another silo of the
    /// same name takes its place.
    #[arg(long)]
    name: Option<String>,
    /// Address edges reach the silo at; any free port by default.
    #[arg(long, default_value = "127.0.0.1:0")]
    edge_listen: SocketAddr,
    /// An edge, as `NAME,URI,DEVICE...`, such as
    /// `edge-1,https://127.0.0.1:7101,1`: a device as `NUMBER` or
    /// `NUMBER@INSTALLATION`. Repeat it for more.
    #[arg(long = "edge")]
    edges: Vec<EdgeSpec>,
    #[command(flatten)]
    cluster: ClusterArgs,
    #[command(flatten)]
    login: CloudLogin,
    #[command(flatten)]
    trace: TraceArgs,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let Cloud {
        name,
        edge_listen,
        edges,
        cluster,
        login,
        trace,
    } = Cloud::parse();
    let tracing = trace.start(name.as_deref().unwrap_or("cloud"))?;
    let deployment = cluster.deployment(name.as_deref(), login.credentials());
    let certified = Certified::read(&cluster.node.certificates, "cloud")?;
    let settings = certified.settings(cluster.edges_server(edge_listen));
    let border = Border::builder()
        .listener(Listener::bind(&settings, teatro_tokio::seed()?)?)
        .settings(settings)
        .edges(edges)
        .build();
    let mut silo = CloudSilo::start(&deployment, border).await?;
    info!(
        endpoint = %silo.me.endpoint,
        cluster = %cluster.cluster,
        edges = %silo.border.endpoint,
        "cloud silo started"
    );
    let name = name.as_deref().unwrap_or("cloud");
    let ran = run(&mut silo, name, cluster.node.no_shell).await;

    // A silo whose shell failed ends as one that was told to shut down.
    let exit = *ran.as_ref().unwrap_or(&Exit::ShutDown);
    let drained = if exit == Exit::ShutDown {
        silo.shut_down().await
    } else {
        Drained::default()
    };
    tracing.finish().await?;
    ran?;
    if !drained.is_clean() {
        return Err(format!("the silo's drain ended {drained:?}").into());
    }
    Ok(())
}

/// Run the shell of `silo`, or wait for Ctrl-C without one, until told how the
/// silo ends.
async fn run(silo: &mut CloudSilo, name: &str, no_shell: bool) -> Result<Exit, Box<dyn Error>> {
    let (tell, events) = unbounded_channel();
    let mut undelivered = silo.undelivered.take().ok_or("already taken")?;
    tokio::spawn(async move {
        while let Some(lost) = undelivered.recv().await {
            let _shell_gone = tell.send(format!("a message was lost: {:?}", lost.loss));
        }
    });
    if no_shell {
        tokio::signal::ctrl_c().await?;
        return Ok(Exit::ShutDown);
    }
    let (client, me) = (silo.client(), silo.me.clone());
    Ok(cloud_shell(client, &me, silo, format!("{name}> "), events).await?)
}
