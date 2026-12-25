//! An edge silo with a shell, wired to simulated HVAC units. Start as many
//! as you like, each with devices and a certificate of its own, and tell the
//! cloud silos of each:
//!
//! ```sh
//! cargo run -p cloud-to-things-edge-silo --bin edge -- --device 1 \
//!     --listen 127.0.0.1:7101 --cloud https://127.0.0.1:7001
//! ```
//!
//! Add `--trace http://127.0.0.1:4317` to follow its messages in an
//! OpenTelemetry viewer listening there.

use core::error::Error;
use core::net::SocketAddr;
use core::time::Duration;
use std::env::temp_dir;
use std::fs::create_dir_all;
use std::path::PathBuf;

use clap::Parser;
use cloud_to_things_api::DeviceId;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge_silo::Border;
use cloud_to_things_edge_silo::EdgeSilo;
use cloud_to_things_edge_silo::unit::SimulatedUnit;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::args::NodeArgs;
use cloud_to_things_runtime::args::server;
use cloud_to_things_runtime::certificates::Certified;
use cloud_to_things_runtime::shell::edge_shell;
use cloud_to_things_runtime::trace::TraceArgs;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tracing::info;

/// Run an edge silo: it keeps the grains of the devices wired to it on one
/// thread, stores them in a file of its own and is a domain of its own.
#[derive(Debug, Parser)]
struct Edge {
    /// Number of a device wired to the silo; repeat it for more. No two
    /// silos may be wired to the same device.
    #[arg(long = "device", required = true)]
    devices: Vec<u64>,
    /// Name of the silo, and of its certificate. Named after its first
    /// device by default.
    #[arg(long)]
    name: Option<String>,
    /// Address the cloud reaches the silo at, which it has to be told.
    #[arg(long)]
    listen: SocketAddr,
    /// URI the cloud reaches the silo at, when it is not the address it
    /// listens on.
    #[arg(long)]
    advertise: Option<String>,
    /// Address of a cloud silo's border, such as `https://127.0.0.1:7001`.
    /// Repeat it for more.
    #[arg(long = "cloud", required = true)]
    clouds: Vec<String>,
    /// Directory of the silo's databases; one among the temporary files by
    /// default.
    #[arg(long)]
    data: Option<PathBuf>,
    /// Milliseconds between two samples of a temperature.
    #[arg(long, default_value_t = 1_000)]
    sample_ms: u64,
    /// Milliseconds between switching a unit and reading it back.
    #[arg(long, default_value_t = 5_000)]
    verify_ms: u64,
    /// Temperature of the rooms with their units off, in degrees Celsius.
    #[arg(long, default_value_t = 18, allow_negative_numbers = true)]
    coldest: i8,
    /// Temperature of the rooms with their units on, in degrees Celsius.
    #[arg(long, default_value_t = 24, allow_negative_numbers = true)]
    warmest: i8,
    #[command(flatten)]
    node: NodeArgs,
    #[command(flatten)]
    trace: TraceArgs,
}

/// A simulated unit that tells `events` of every switch.
fn unit(
    device: u64,
    coldest: i8,
    warmest: i8,
    events: UnboundedSender<String>,
) -> (DeviceId, SimulatedUnit) {
    let (switch, mut switched) = unbounded_channel();
    tokio::spawn(async move {
        while let Some(power) = switched.recv().await {
            let _shell_gone = events.send(format!("the unit of device {device} is now {power:?}"));
        }
    });
    let unit = SimulatedUnit::new(coldest, warmest, switch);
    (DeviceId(device), unit)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let binding = TokioLocal::current()?;
    let running = Box::pin(run(&binding, Edge::parse()));
    binding.run_until(running).await
}

async fn run(binding: &TokioLocal, edge: Edge) -> Result<(), Box<dyn Error>> {
    if edge.coldest > edge.warmest {
        return Err("--coldest must not exceed --warmest".into());
    }
    let first = edge.devices.first().ok_or("no device")?;
    let name = edge.name.unwrap_or_else(|| format!("edge-{first}"));
    let tracing = edge.trace.start(&name)?;
    let data = edge
        .data
        .unwrap_or_else(|| temp_dir().join("cloud-to-things").join("edges"));
    create_dir_all(&data)?;
    let database = data.join(format!("{name}.db"));
    let devices = DeviceConfig::builder()
        .sample_every(Duration::from_millis(edge.sample_ms.max(1)))
        .verify_after(Duration::from_millis(edge.verify_ms))
        .build();
    let deployment = edge.node.edge(&name);
    let certified = Certified::read(&edge.node.certificates, &name)?;
    let settings = certified.settings(server(edge.listen, edge.advertise.as_deref()));
    let border = Border {
        listener: Listener::bind(&settings, teatro_tokio::seed()?)?,
        settings,
        clouds: edge.clouds,
    };
    let (tell, events) = unbounded_channel();
    let units = edge
        .devices
        .iter()
        .map(|&device| unit(device, edge.coldest, edge.warmest, tell.clone()))
        .collect();
    let mut silo = EdgeSilo::start(
        binding,
        &deployment,
        border,
        devices,
        &database.to_string_lossy(),
        units,
    )
    .await?;
    info!(
        %name,
        endpoint = %silo.me.endpoint,
        database = %database.display(),
        "edge silo started"
    );
    let ran = shell(&mut silo, &name, edge.node.no_shell, tell, events).await;

    // A silo whose shell failed ends as one that was told to shut down.
    let exit = *ran.as_ref().unwrap_or(&Exit::ShutDown);
    let drained = silo.end(exit).await;
    tracing.finish().await?;
    ran?;
    if !drained.is_clean() {
        return Err(format!("the silo's drain ended {drained:?}").into());
    }
    Ok(())
}

/// Run the shell of `silo`, or wait for Ctrl-C without one, until told how the
/// silo ends. `events`, which `tell` feeds, are printed as they happen.
async fn shell(
    silo: &mut EdgeSilo,
    name: &str,
    no_shell: bool,
    tell: UnboundedSender<String>,
    events: UnboundedReceiver<String>,
) -> Result<Exit, Box<dyn Error>> {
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
    Ok(edge_shell(silo.client(), format!("{name}> "), events).await?)
}
