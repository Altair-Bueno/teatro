//! The shell of a silo: commands typed into any silo reach grains wherever
//! they live in the cluster.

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
use crate::fleet::FleetApi;
use crate::fleet::GetSilos;
use crate::wire::Hvac;

/// A silo that reaches every grain the shell asks, whether it hosts them or
/// not.
pub trait Operated:
    Silo<Cluster = Hvac>
    + Route<GatewayApi>
    + Route<InstallationApi>
    + Route<DeviceApi>
    + Route<SensorApi>
    + Route<ClimateApi>
    + Route<SupportApi>
    + Route<FleetApi>
{
}

impl<S> Operated for S where
    S: Silo<Cluster = Hvac>
        + Route<GatewayApi>
        + Route<InstallationApi>
        + Route<DeviceApi>
        + Route<SensorApi>
        + Route<ClimateApi>
        + Route<SupportApi>
        + Route<FleetApi>
{
}

/// One line typed into the shell.
#[derive(Debug, Parser)]
#[command(
    multicall = true,
    about = "Commands reach grains on any silo of the cluster."
)]
struct Line {
    #[command(subcommand)]
    command: Command,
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

#[derive(Debug, Subcommand)]
enum Command {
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
    /// Ask a device for its power.
    Power {
        /// Number of the device.
        device: u64,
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
    /// List the silos of the cluster.
    Silos,
    /// Hand this silo's grains over and leave the cluster.
    Quit,
    /// Stop this silo at once, without telling the cluster.
    Crash,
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

async fn run<S: Operated>(
    client: Client<S>,
    me: &Peer,
    command: Command,
) -> Result<Next, CallError> {
    Ok(Next::Say(match command {
        Command::Switch {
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
        Command::Power { device } => known(
            ask::<DeviceApi, _, _>(client, DeviceId(device), GetPower).await?,
            |power| format!("{power:?}"),
        ),
        Command::Known {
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
        Command::Refresh {
            device,
            installation,
        } => {
            let refresh = RefreshPower {
                device: DeviceId(device),
            };
            tell::<InstallationApi, _, _>(client, InstallationId(installation), refresh).await?
        }
        Command::Reading { device } => known(
            ask::<SensorApi, _, _>(client, DeviceId(device), GetReading).await?,
            celsius,
        ),
        Command::Sample { device, every } => {
            let start = StartSampling {
                every: Duration::from_millis(every.max(1)),
            };
            tell::<SensorApi, _, _>(client, DeviceId(device), start).await?
        }
        Command::Stop { device } => {
            tell::<SensorApi, _, _>(client, DeviceId(device), StopSampling).await?
        }
        Command::Climate { installation } => listed(
            ask::<ClimateApi, _, _>(client, InstallationId(installation), GetClimate).await?,
            |(DeviceId(device), reading)| format!("device {device}: {}", celsius(reading)),
        ),
        Command::Follow {
            device,
            installation,
        } => {
            let follow = Follow {
                device: DeviceId(device),
            };
            tell::<ClimateApi, _, _>(client, InstallationId(installation), follow).await?
        }
        Command::Unfollow {
            device,
            installation,
        } => {
            let unfollow = Unfollow {
                device: DeviceId(device),
            };
            tell::<ClimateApi, _, _>(client, InstallationId(installation), unfollow).await?
        }
        Command::Attend { device } => {
            let attend = Attend {
                device: DeviceId(device),
            };
            tell::<SupportApi, _, _>(client, (), attend).await?
        }
        Command::Lost => listed(
            ask::<SupportApi, _, _>(client, (), GetLostCommands).await?,
            |letter| {
                format!(
                    "device {} did not receive {:?} from installation {}",
                    letter.device.0, letter.message.power, letter.installation.0
                )
            },
        ),
        Command::Silos => listed(ask::<FleetApi, _, _>(client, (), GetSilos).await?, |silo| {
            let here = if silo == *me { " (this silo)" } else { "" };
            format!("{}{here}", silo.endpoint)
        }),
        Command::Quit => return Ok(Next::End(Exit::ShutDown)),
        Command::Crash => return Ok(Next::End(Exit::Crash)),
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

/// Run the shell of the silo `me` behind `client` on the standard input,
/// printing `events` as they happen, until told how the silo ends. The end
/// of the input quits.
///
/// # Errors
///
/// When the terminal fails.
pub async fn shell<S: Operated>(
    client: Client<S>,
    me: &Peer,
    prompt: String,
    mut events: UnboundedReceiver<String>,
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
                match Line::try_parse_from(line.split_whitespace()) {
                    Ok(Line { command }) => match run(client, me, command).await {
                        Ok(Next::Say(answer)) => screen.print(&answer)?,
                        Ok(Next::End(exit)) => return Ok(exit),
                        Err(CallError::Refused) => screen.print(&"refused: no silo took it, so it did not run")?,
                        Err(CallError::NoReply) => screen.print(&"no reply: it failed, or may still run")?,
                    },
                    Err(usage) => screen.print(&usage.to_string().trim_end())?,
                }
                let _reader_gone = answered.send(());
            }
        }
    }
}
