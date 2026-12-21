//! An edge silo with a shell, wired to simulated HVAC units. Start as many
//! as you like, each with devices of its own:
//!
//! ```sh
//! cargo run -p cloud-to-things-edge-silo --bin edge -- --device 1
//! cargo run -p cloud-to-things-edge-silo --bin edge -- --device 2 --device 3
//! ```
//!
//! Add `--trace http://127.0.0.1:4317` to follow its messages in an
//! OpenTelemetry viewer listening there.

use core::error::Error;
use core::time::Duration;
use std::env::temp_dir;
use std::fs::create_dir_all;
use std::io::Write as _;
use std::io::stdout;
use std::path::PathBuf;

use clap::Parser;
use cloud_to_things_api::Attend;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::Follow;
use cloud_to_things_api::InstallationId;
use cloud_to_things_api::SupportApi;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge_silo::EdgeSilo;
use cloud_to_things_edge_silo::unit::SimulatedUnit;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::args::ClusterArgs;
use cloud_to_things_runtime::args::EdgeLogin;
use cloud_to_things_runtime::ask;
use cloud_to_things_runtime::shell::shell;
use cloud_to_things_runtime::trace::TraceArgs;
use teatro_tokio::TokioLocal;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::sleep;

/// Run an edge silo: it keeps the grains of the devices wired to it on one
/// thread, and stores them in a file of its own.
#[derive(Debug, Parser)]
struct Edge {
    /// Number of a device wired to the silo; repeat it for more. No two
    /// silos may be wired to the same device.
    #[arg(long = "device", required = true)]
    devices: Vec<u64>,
    /// Name of the silo, kept across restarts: starting another silo of the
    /// same name takes its place. Named after its first device by default;
    /// when etcd is provisioned, the name must start with `edge-`.
    #[arg(long)]
    name: Option<String>,
    /// Number of the installation the devices belong to.
    #[arg(long, default_value_t = 1)]
    installation: u64,
    /// Directory of the silo's databases; one for the cluster among the
    /// temporary files by default.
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
    /// Milliseconds before asking the cloud again to follow the devices,
    /// while no cloud silo answers.
    #[arg(long, default_value_t = 1_000)]
    retry_ms: u64,
    #[command(flatten)]
    cluster: ClusterArgs,
    #[command(flatten)]
    login: EdgeLogin,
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
    let data = edge.data.unwrap_or_else(|| {
        temp_dir()
            .join("cloud-to-things")
            .join(&edge.cluster.cluster)
    });
    create_dir_all(&data)?;
    let database = data.join(format!("{name}.db"));
    let reminders = data.join(format!("{name}-reminders.db"));
    let devices = DeviceConfig::builder()
        .sample_every(Duration::from_millis(edge.sample_ms.max(1)))
        .verify_after(Duration::from_millis(edge.verify_ms))
        .build();
    let deployment = edge
        .cluster
        .deployment(Some(&name), edge.login.credentials());
    let (tell, events) = unbounded_channel();
    let units = edge
        .devices
        .iter()
        .map(|&device| unit(device, edge.coldest, edge.warmest, tell.clone()))
        .collect();
    let mut silo = EdgeSilo::start(
        binding,
        &deployment,
        devices,
        &database.to_string_lossy(),
        &reminders.to_string_lossy(),
        units,
    )
    .await?;
    writeln!(
        stdout(),
        "edge silo {name} at {} in cluster {}, storing in {}",
        silo.me.endpoint,
        edge.cluster.cluster,
        database.display()
    )?;
    let mut undelivered = silo.undelivered.take().ok_or("already taken")?;
    tokio::spawn(async move {
        while let Some(lost) = undelivered.recv().await {
            let _shell_gone = tell.send(format!("a message was lost: {:?}", lost.loss));
        }
    });
    let client = silo.client();
    let home = InstallationId(edge.installation);
    let retry = Duration::from_millis(edge.retry_ms);
    for &device in &edge.devices {
        let device = DeviceId(device);
        let _detached = binding.spawn_local(async move {
            while ask::<ClimateApi, _, _>(client, home, Follow { device })
                .await
                .is_err()
                || ask::<SupportApi, _, _>(client, (), Attend { device })
                    .await
                    .is_err()
            {
                sleep(retry).await;
            }
        });
    }
    let exit = if edge.cluster.no_shell {
        tokio::signal::ctrl_c().await?;
        Exit::ShutDown
    } else {
        shell(client, &silo.me, format!("{name}> "), events).await?
    };
    let drained = silo.end(exit).await;
    tracing.finish().await?;
    if drained.is_clean() {
        Ok(())
    } else {
        Err(format!("the silo's drain ended {drained:?}").into())
    }
}
