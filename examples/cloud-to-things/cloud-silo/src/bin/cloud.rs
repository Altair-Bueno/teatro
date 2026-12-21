//! A cloud silo with a shell. Start as many as you like:
//!
//! ```sh
//! etcd --data-dir /tmp/hvac-etcd
//! cargo run -p cloud-to-things-cloud-silo --bin cloud
//! ```
//!
//! Add `--trace http://127.0.0.1:4317` to follow its messages in an
//! OpenTelemetry viewer listening there.

use core::error::Error;
use std::io::Write as _;
use std::io::stdout;

use clap::Parser;
use cloud_to_things_cloud_silo::CloudSilo;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::args::CloudLogin;
use cloud_to_things_runtime::args::ClusterArgs;
use cloud_to_things_runtime::shell::shell;
use cloud_to_things_runtime::trace::TraceArgs;
use teatro_silo::Drained;
use tokio::sync::mpsc::unbounded_channel;

/// Run a cloud silo: it hosts the API, the installations and everything that
/// follows their devices, sharing them with the other cloud silos.
#[derive(Debug, Parser)]
struct Cloud {
    /// Name of the silo, kept across restarts: starting another silo of the
    /// same name takes its place.
    #[arg(long)]
    name: Option<String>,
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
        cluster,
        login,
        trace,
    } = Cloud::parse();
    let tracing = trace.start(name.as_deref().unwrap_or("cloud"))?;
    let deployment = cluster.deployment(name.as_deref(), login.credentials());
    let mut silo = CloudSilo::start(&deployment).await?;
    writeln!(
        stdout(),
        "cloud silo at {} in cluster {}",
        silo.me.endpoint,
        cluster.cluster
    )?;
    let (tell, events) = unbounded_channel();
    let mut undelivered = silo.undelivered.take().ok_or("already taken")?;
    tokio::spawn(async move {
        while let Some(lost) = undelivered.recv().await {
            let _shell_gone = tell.send(format!("a message was lost: {:?}", lost.loss));
        }
    });
    let exit = if cluster.no_shell {
        tokio::signal::ctrl_c().await?;
        Exit::ShutDown
    } else {
        let name = name.as_deref().unwrap_or("cloud");
        shell(silo.client(), &silo.me, format!("{name}> "), events).await?
    };
    let drained = if exit == Exit::ShutDown {
        silo.shut_down().await
    } else {
        Drained::default()
    };
    tracing.finish().await?;
    if drained.is_clean() {
        Ok(())
    } else {
        Err(format!("the silo's drain ended {drained:?}").into())
    }
}
