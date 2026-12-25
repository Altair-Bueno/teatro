//! The shell of a silo: what its commands reach. A cloud silo's shell reaches
//! every grain, an edge silo's only the devices wired to it.

use alloc::borrow::ToOwned as _;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use alloc::vec::Vec;
use core::ops::ControlFlow;
use core::time::Duration;
use std::io;

use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::InstallationId;
use cloud_to_things_api::Power;
use cloud_to_things_api::Reading;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::SupportApi;
use teatro::CallError;
use teatro::Refusal;
use teatro_silo::Client;
use teatro_silo::Route;
use teatro_silo::Silo;
use teatro_tonic::Peer;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::Exit;
use crate::edges::EdgeSpec;
use crate::edges::Edges;
use crate::fleet::FleetApi;
use crate::wire::Hvac;

/// A silo that reaches the grains of its devices.
pub trait Wired: Silo<Cluster = Hvac> + Route<DeviceApi> + Route<SensorApi> {}

impl<S> Wired for S where S: Silo<Cluster = Hvac> + Route<DeviceApi> + Route<SensorApi> {}

/// A silo that reaches every grain the shell of a cloud asks, whether it
/// hosts them or not.
pub trait Operated:
    Wired
    + Route<GatewayApi>
    + Route<InstallationApi>
    + Route<ClimateApi>
    + Route<SupportApi>
    + Route<FleetApi>
{
}

impl<S> Operated for S where
    S: Wired
        + Route<GatewayApi>
        + Route<InstallationApi>
        + Route<ClimateApi>
        + Route<SupportApi>
        + Route<FleetApi>
{
}

/// One line typed into the shell of a cloud silo.
#[derive(Debug, Parser)]
#[command(
    multicall = true,
    about = "Commands reach grains on any silo of the cluster and on its edges."
)]
struct CloudLine {
    #[command(subcommand)]
    command: CloudCommand,
}

/// One line typed into the shell of an edge silo.
#[derive(Debug, Parser)]
#[command(
    multicall = true,
    about = "Commands reach the devices wired to this silo."
)]
struct EdgeLine {
    #[command(subcommand)]
    command: DeviceCommand,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Switch {
    On,
    Off,
}

impl From<Switch> for Power {
    fn from(switch: Switch) -> Self {
        match switch {
            Switch::On => Self::On,
            Switch::Off => Self::Off,
        }
    }
}

/// What any shell does.
#[derive(Debug, Subcommand)]
enum DeviceCommand {
    /// Ask a device for its power.
    Power {
        /// Number of the device.
        device: u64,
    },
    /// Show the last temperature a device published.
    Reading {
        /// Number of the device.
        device: u64,
    },
    /// Sample the temperature of a device periodically.
    Sample {
        /// Number of the device.
        device: u64,
        /// Milliseconds between two samples.
        every: u64,
    },
    /// Stop sampling a device.
    Stop {
        /// Number of the device.
        device: u64,
    },
    /// Hand this silo's grains over and leave.
    Quit,
    /// Stop this silo at once, without telling anyone.
    Crash,
}

/// What a cloud's shell does.
#[derive(Debug, Subcommand)]
enum CloudCommand {
    #[command(flatten)]
    Device(DeviceCommand),
    /// Switch a device, through its installation.
    Switch {
        /// Number of the device.
        device: u64,
        /// What to switch it to.
        power: Switch,
        /// Number of the installation.
        #[arg(short, long, default_value_t = 1)]
        installation: u64,
    },
    /// Show the power an installation last knew of a device.
    Known {
        /// Number of the device.
        device: u64,
        /// Number of the installation.
        #[arg(short, long, default_value_t = 1)]
        installation: u64,
    },
    /// Have an installation ask a device for its power; `known` shows the
    /// answer once it came.
    Refresh {
        /// Number of the device.
        device: u64,
        /// Number of the installation.
        #[arg(short, long, default_value_t = 1)]
        installation: u64,
    },
    /// Show the temperatures an installation follows.
    Climate {
        /// Number of the installation.
        #[arg(default_value_t = 1)]
        installation: u64,
    },
    /// Have an installation follow the temperature of a device.
    Follow {
        /// Number of the device.
        device: u64,
        /// Number of the installation.
        #[arg(short, long, default_value_t = 1)]
        installation: u64,
    },
    /// Have an installation no longer follow a device.
    Unfollow {
        /// Number of the device.
        device: u64,
        /// Number of the installation.
        #[arg(short, long, default_value_t = 1)]
        installation: u64,
    },
    /// Keep the commands a device does not receive from now on.
    Attend {
        /// Number of the device.
        device: u64,
    },
    /// Show the commands kept for devices that did not receive them.
    Lost,
    /// Add an edge, or move the one of its name, on this silo only: tell
    /// each cloud silo by itself.
    Edge {
        /// `NAME,URI,DEVICE...`, such as `edge-3,https://127.0.0.1:7103,3`.
        edge: EdgeSpec,
    },
    /// Remove an edge and let its certificate in no more, on this silo
    /// only: tell each cloud silo by itself.
    RemoveEdge {
        /// The edge's name.
        name: String,
    },
    /// List the silos of the cloud.
    Silos,
}

/// What the shells print first.
const GREETING: &str = "type `help` for the commands";

/// What a command leads to: what it says, or how the silo ends.
type Next = ControlFlow<Exit, String>;

fn listed<T>(items: impl IntoIterator<Item = T>, line: impl Fn(T) -> String) -> String {
    let lines: Vec<String> = items.into_iter().map(line).collect();
    if lines.is_empty() {
        "none".to_owned()
    } else {
        lines.join("\n")
    }
}

fn known<T>(value: Option<T>, show: impl Fn(T) -> String) -> String {
    value.map_or_else(|| "unknown".to_owned(), show)
}

fn celsius(reading: Reading) -> String {
    format!("{} C (reading {})", reading.celsius, reading.revision)
}

/// What a grain's answer without a value shows.
fn acknowledged((): ()) -> String {
    "done".to_owned()
}

/// What became of a change of the edges.
fn done(change: Result<String, String>) -> String {
    change.unwrap_or_else(|failed| failed)
}

async fn run_device<S: Wired>(
    client: &Client<S>,
    command: DeviceCommand,
) -> Result<Next, CallError> {
    Ok(Next::Continue(match command {
        DeviceCommand::Power { device } => known(
            client
                .grain::<DeviceApi>(DeviceId(device))
                .get_power()
                .await?,
            |power| format!("{power:?}"),
        ),
        DeviceCommand::Reading { device } => known(
            client
                .grain::<SensorApi>(DeviceId(device))
                .get_reading()
                .await?,
            celsius,
        ),
        DeviceCommand::Sample { device, every } => client
            .grain::<SensorApi>(DeviceId(device))
            .start_sampling(Duration::from_millis(every.max(1)))
            .await
            .map(acknowledged)?,
        DeviceCommand::Stop { device } => client
            .grain::<SensorApi>(DeviceId(device))
            .stop_sampling()
            .await
            .map(acknowledged)?,
        DeviceCommand::Quit => return Ok(Next::Break(Exit::ShutDown)),
        DeviceCommand::Crash => return Ok(Next::Break(Exit::Crash)),
    }))
}

async fn run_cloud<S: Operated>(
    client: &Client<S>,
    me: &Peer,
    edges: &mut impl Edges,
    command: CloudCommand,
) -> Result<Next, CallError> {
    Ok(Next::Continue(match command {
        CloudCommand::Device(command) => return run_device(client, command).await,
        CloudCommand::Switch {
            device,
            power,
            installation,
        } => client
            .grain::<GatewayApi>(InstallationId(installation))
            .post_power(DeviceId(device), power.into())
            .await
            .map(acknowledged)?,
        CloudCommand::Known {
            device,
            installation,
        } => known(
            client
                .grain::<InstallationApi>(InstallationId(installation))
                .get_device_power(DeviceId(device))
                .await?,
            |power| format!("{power:?}"),
        ),
        CloudCommand::Refresh {
            device,
            installation,
        } => client
            .grain::<InstallationApi>(InstallationId(installation))
            .refresh_power(DeviceId(device))
            .await
            .map(acknowledged)?,
        CloudCommand::Climate { installation } => listed(
            client
                .grain::<ClimateApi>(InstallationId(installation))
                .get_climate()
                .await?,
            |(DeviceId(device), reading)| format!("device {device}: {}", celsius(reading)),
        ),
        CloudCommand::Follow {
            device,
            installation,
        } => client
            .grain::<ClimateApi>(InstallationId(installation))
            .follow(DeviceId(device))
            .await
            .map(acknowledged)?,
        CloudCommand::Unfollow {
            device,
            installation,
        } => client
            .grain::<ClimateApi>(InstallationId(installation))
            .unfollow(DeviceId(device))
            .await
            .map(acknowledged)?,
        CloudCommand::Attend { device } => client
            .grain::<SupportApi>(())
            .attend(DeviceId(device))
            .await
            .map(acknowledged)?,
        CloudCommand::Lost => listed(
            client.grain::<SupportApi>(()).get_lost_commands().await?,
            |letter| {
                format!(
                    "device {} did not receive {:?} from installation {}",
                    letter.device.0, letter.message.power, letter.installation.0
                )
            },
        ),
        CloudCommand::Edge { edge } => done(edges.set_edge(edge).await),
        CloudCommand::RemoveEdge { name } => done(edges.remove_edge(&name).await),
        CloudCommand::Silos => listed(client.grain::<FleetApi>(()).get_silos().await?, |silo| {
            let here = if silo == *me { " (this silo)" } else { "" };
            format!("{}{here}", silo.endpoint)
        }),
    }))
}

/// What a line whose command ran leads to.
fn said(outcome: Result<Next, CallError>) -> Next {
    outcome.unwrap_or_else(|error| {
        let why = match error {
            CallError::Refused(Refusal::Full) => {
                "refused: no room, so it did not run; wait and try again"
            }
            CallError::Refused(Refusal::Other) => "refused: no silo took it, so it did not run",
            CallError::NoReply => "no reply: it failed, or may still run",
        };
        Next::Continue(why.to_owned())
    })
}

/// What a line that is no command leads to.
fn usage(error: &clap::Error) -> Next {
    Next::Continue(error.to_string().trim_end().to_owned())
}

/// Run the shell of the cloud silo `me` behind `client`, which `edges` tells
/// of new edges, until told how the silo ends. It prints `events` as they
/// happen. The end of the input quits.
///
/// # Errors
///
/// When the terminal fails.
pub async fn cloud_shell<S: Operated>(
    client: Client<S>,
    me: &Peer,
    edges: &mut impl Edges,
    prompt: String,
    mut events: UnboundedReceiver<String>,
) -> io::Result<Exit> {
    let exit = example_prompt::run(prompt, GREETING, &mut events, async |line: &str| {
        match CloudLine::try_parse_from(line.split_whitespace()) {
            Ok(CloudLine { command }) => said(run_cloud(&client, me, edges, command).await),
            Err(error) => usage(&error),
        }
    })
    .await?;
    Ok(exit.unwrap_or(Exit::ShutDown))
}

/// Run the shell of the edge silo behind `client`, as [`cloud_shell`] does.
///
/// # Errors
///
/// When the terminal fails.
pub async fn edge_shell<S: Wired>(
    client: Client<S>,
    prompt: String,
    mut events: UnboundedReceiver<String>,
) -> io::Result<Exit> {
    let exit = example_prompt::run(prompt, GREETING, &mut events, async |line: &str| {
        match EdgeLine::try_parse_from(line.split_whitespace()) {
            Ok(EdgeLine { command }) => said(run_device(&client, command).await),
            Err(error) => usage(&error),
        }
    })
    .await?;
    Ok(exit.unwrap_or(Exit::ShutDown))
}
