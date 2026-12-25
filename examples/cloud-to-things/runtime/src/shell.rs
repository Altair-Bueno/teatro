//! The shell of a silo: what its commands reach. A cloud silo's shell reaches
//! every grain, an edge silo's only the devices wired to it.

use alloc::borrow::ToOwned as _;
use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use alloc::vec::Vec;
use core::fmt::Display;
use core::hash::Hash;
use core::time::Duration;
use std::io;
use std::io::Write as _;
use std::thread;

use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use cloud_to_things_api::Attend;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::Follow;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::GetClimate;
use cloud_to_things_api::GetDevicePower;
use cloud_to_things_api::GetLostCommands;
use cloud_to_things_api::GetPower;
use cloud_to_things_api::GetReading;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::InstallationId;
use cloud_to_things_api::PostPower;
use cloud_to_things_api::Power;
use cloud_to_things_api::Reading;
use cloud_to_things_api::RefreshPower;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::StartSampling;
use cloud_to_things_api::StopSampling;
use cloud_to_things_api::SupportApi;
use cloud_to_things_api::Unfollow;
use rustyline::DefaultEditor;
use rustyline::ExternalPrinter;
use rustyline::error::ReadlineError;
use teatro::Accepts;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Refusal;
use teatro_silo::Awaits;
use teatro_silo::Client;
use teatro_silo::Route;
use teatro_silo::Sends;
use teatro_silo::Silo;
use teatro_tonic::Peer;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::oneshot;

use crate::Exit;
use crate::ask;
use crate::edges::EdgeSpec;
use crate::edges::Edges;
use crate::fleet::FleetApi;
use crate::fleet::GetSilos;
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

/// What a command leads to.
enum Next {
    Say(String),
    End(Exit),
}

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

/// Ask a grain for something it answers without a value.
async fn tell<I, M, S>(client: Client<S>, key: I::Key, msg: M) -> Result<String, CallError>
where
    S: Route<I>,
    I: Accepts<M> + GrainInterface<Key: Hash, Placement: Sends<S, I, M> + Awaits<S, I, M>>,
    M: Message<Reply = ()>,
{
    ask(client, key, msg).await.map(|()| "done".to_owned())
}

/// What became of a change of the edges.
fn done(change: Result<String, String>) -> String {
    change.unwrap_or_else(|failed| failed)
}

async fn run_device<S: Wired>(
    client: Client<S>,
    command: DeviceCommand,
) -> Result<Next, CallError> {
    Ok(Next::Say(match command {
        DeviceCommand::Power { device } => known(
            ask::<DeviceApi, _, _>(client, DeviceId(device), GetPower).await?,
            |power| format!("{power:?}"),
        ),
        DeviceCommand::Reading { device } => known(
            ask::<SensorApi, _, _>(client, DeviceId(device), GetReading).await?,
            celsius,
        ),
        DeviceCommand::Sample { device, every } => {
            let start = StartSampling {
                every: Duration::from_millis(every.max(1)),
            };
            tell::<SensorApi, _, _>(client, DeviceId(device), start).await?
        }
        DeviceCommand::Stop { device } => {
            tell::<SensorApi, _, _>(client, DeviceId(device), StopSampling).await?
        }
        DeviceCommand::Quit => return Ok(Next::End(Exit::ShutDown)),
        DeviceCommand::Crash => return Ok(Next::End(Exit::Crash)),
    }))
}

async fn run_cloud<S: Operated>(
    client: Client<S>,
    me: &Peer,
    edges: &mut impl Edges,
    command: CloudCommand,
) -> Result<Next, CallError> {
    Ok(Next::Say(match command {
        CloudCommand::Device(command) => return run_device(client, command).await,
        CloudCommand::Switch {
            device,
            power,
            installation,
        } => {
            let post = PostPower {
                device: DeviceId(device),
                power: power.into(),
            };
            tell::<GatewayApi, _, _>(client, InstallationId(installation), post).await?
        }
        CloudCommand::Known {
            device,
            installation,
        } => {
            let get = GetDevicePower {
                device: DeviceId(device),
            };
            known(
                ask::<InstallationApi, _, _>(client, InstallationId(installation), get).await?,
                |power| format!("{power:?}"),
            )
        }
        CloudCommand::Refresh {
            device,
            installation,
        } => {
            let refresh = RefreshPower {
                device: DeviceId(device),
            };
            tell::<InstallationApi, _, _>(client, InstallationId(installation), refresh).await?
        }
        CloudCommand::Climate { installation } => listed(
            ask::<ClimateApi, _, _>(client, InstallationId(installation), GetClimate).await?,
            |(DeviceId(device), reading)| format!("device {device}: {}", celsius(reading)),
        ),
        CloudCommand::Follow {
            device,
            installation,
        } => {
            let follow = Follow {
                device: DeviceId(device),
            };
            tell::<ClimateApi, _, _>(client, InstallationId(installation), follow).await?
        }
        CloudCommand::Unfollow {
            device,
            installation,
        } => {
            let unfollow = Unfollow {
                device: DeviceId(device),
            };
            tell::<ClimateApi, _, _>(client, InstallationId(installation), unfollow).await?
        }
        CloudCommand::Attend { device } => {
            let attend = Attend {
                device: DeviceId(device),
            };
            tell::<SupportApi, _, _>(client, (), attend).await?
        }
        CloudCommand::Lost => listed(
            ask::<SupportApi, _, _>(client, (), GetLostCommands).await?,
            |letter| {
                format!(
                    "device {} did not receive {:?} from installation {}",
                    letter.device.0, letter.message.power, letter.installation.0
                )
            },
        ),
        CloudCommand::Edge { edge } => done(edges.set_edge(edge).await),
        CloudCommand::RemoveEdge { name } => done(edges.remove_edge(&name).await),
        CloudCommand::Silos => listed(ask::<FleetApi, _, _>(client, (), GetSilos).await?, |silo| {
            let here = if silo == *me { " (this silo)" } else { "" };
            format!("{}{here}", silo.endpoint)
        }),
    }))
}

/// A line typed, and where to tell that its answer was printed.
type Typed = (String, oneshot::Sender<()>);

/// Read lines on a thread of their own until the input ends, waiting for
/// each to be answered before reading the next.
fn read(mut editor: DefaultEditor, prompt: &str, lines: &mpsc::UnboundedSender<Typed>) {
    loop {
        let line = match editor.readline(prompt) {
            Ok(line) => line,
            Err(ReadlineError::Interrupted) => continue,
            Err(_input_ended) => return,
        };
        if line.trim().is_empty() {
            continue;
        }
        let _without_history = editor.add_history_entry(&line);
        let (answered, answer) = oneshot::channel();
        if lines.send((line, answered)).is_err() || answer.blocking_recv().is_err() {
            return;
        }
    }
}

/// Where the shell prints: above the prompt on a terminal.
struct Screen(Option<Box<dyn ExternalPrinter + Send>>);

impl Screen {
    fn print(&mut self, message: &impl Display) -> io::Result<()> {
        match &mut self.0 {
            Some(printer) => printer
                .print(format!("{message}\n"))
                .map_err(io::Error::other),
            None => writeln!(io::stdout(), "{message}"),
        }
    }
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
    events: UnboundedReceiver<String>,
) -> io::Result<Exit> {
    lines(
        prompt,
        events,
        async |line: &str| match CloudLine::try_parse_from(line.split_whitespace()) {
            Ok(CloudLine { command }) => Ok(run_cloud(client, me, edges, command).await),
            Err(usage) => Err(usage.to_string()),
        },
    )
    .await
}

/// Run the shell of the edge silo behind `client`, as [`cloud_shell`] does.
///
/// # Errors
///
/// When the terminal fails.
pub async fn edge_shell<S: Wired>(
    client: Client<S>,
    prompt: String,
    events: UnboundedReceiver<String>,
) -> io::Result<Exit> {
    lines(
        prompt,
        events,
        async |line: &str| match EdgeLine::try_parse_from(line.split_whitespace()) {
            Ok(EdgeLine { command }) => Ok(run_device(client, command).await),
            Err(usage) => Err(usage.to_string()),
        },
    )
    .await
}

/// Read lines of the standard input and have `run` do each, printing what it
/// answers, or the usage it gives when a line is no command.
async fn lines(
    prompt: String,
    mut events: UnboundedReceiver<String>,
    mut run: impl AsyncFnMut(&str) -> Result<Result<Next, CallError>, String>,
) -> io::Result<Exit> {
    let mut editor = DefaultEditor::new().map_err(io::Error::other)?;
    let mut screen = Screen(
        editor
            .create_external_printer()
            .ok()
            .map(|printer| -> Box<dyn ExternalPrinter + Send> { Box::new(printer) }),
    );
    screen.print(&"type `help` for the commands")?;
    let (lines, mut typed) = mpsc::unbounded_channel();
    let _detached = thread::Builder::new()
        .name("shell".into())
        .spawn(move || read(editor, &prompt, &lines))?;
    loop {
        tokio::select! {
            Some(event) = events.recv() => screen.print(&event)?,
            line = typed.recv() => {
                let Some((line, answered)) = line else {
                    return Ok(Exit::ShutDown);
                };
                match run(&line).await {
                    Ok(Ok(Next::Say(answer))) => screen.print(&answer)?,
                    Ok(Ok(Next::End(exit))) => return Ok(exit),
                    Ok(Err(CallError::Refused(Refusal::Full))) => screen.print(&"refused: no room, so it did not run; wait and try again")?,
                    Ok(Err(CallError::Refused(Refusal::Other))) => screen.print(&"refused: no silo took it, so it did not run")?,
                    Ok(Err(CallError::NoReply)) => screen.print(&"no reply: it failed, or may still run")?,
                    Err(usage) => screen.print(&usage.trim_end())?,
                }
                let _reader_gone = answered.send(());
            }
        }
    }
}
