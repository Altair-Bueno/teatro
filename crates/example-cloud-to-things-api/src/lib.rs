//! Interfaces and messages shared by the cloud and edge silos.
#![no_std]

extern crate alloc;

use alloc::vec::Vec;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::GrainInterface;
use teatro::Mailbox;
use teatro::Message;
use teatro::NextTo;
use teatro::NoReply;
use teatro::Outcome;
use teatro::SiloOnly;
use teatro::Worker;
use teatro::system::Delivery;
use teatro::system::Topic;

/// How long a power command stays worth applying: a command stuck in a
/// queue for longer is dropped rather than switching a unit unexpectedly.
pub const COMMAND_TTL: Duration = Duration::from_secs(30);

/// Wall-clock time as reported by cloud silos: time since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Timestamp(pub Duration);

/// Identity of an installation: a building or home with several devices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct InstallationId(pub u64);

/// Identity of an edge device driving one HVAC unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DeviceId(pub u64);

/// Power state of an HVAC unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Power {
    /// Unit stopped.
    Off,
    /// Unit running.
    On,
}

/// `POST /api/{installation}/power`: a stateless entry point, activated on
/// whichever silo receives the HTTP request.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.api",
    version = 1,
    key = InstallationId,
    request = GatewayRequest,
    placement = Worker,
)]
pub enum GatewayApi {}

/// Mailbox of [`GatewayApi`].
#[derive(Debug, Mailbox)]
#[mailbox(interface = GatewayApi)]
pub enum GatewayRequest {
    /// See [`PostPower`].
    PostPower(PostPower),
}

/// Ask an installation to switch one of its devices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.api.post_power", reply = ())]
pub struct PostPower {
    /// Device to switch.
    pub device: DeviceId,
    /// Requested state.
    pub power: Power,
}

/// An installation and the last power it commanded to each device.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.installation",
    version = 1,
    key = InstallationId,
    request = InstallationRequest,
    placement = Anywhere,
)]
pub enum InstallationApi {}

/// Mailbox of [`InstallationApi`].
#[derive(Debug, Mailbox)]
#[mailbox(interface = InstallationApi)]
pub enum InstallationRequest {
    /// See [`SetDevicePower`].
    SetDevicePower(SetDevicePower),
    /// See [`GetDevicePower`].
    GetDevicePower(GetDevicePower),
    /// See [`RefreshPower`].
    RefreshPower(RefreshPower),
    /// See [`PowerReported`].
    #[mailbox(outcome = GetPower)]
    PowerReported(PowerReported),
}

/// Switch one device of the installation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.installation.set_device_power", reply = (), ttl = COMMAND_TTL)]
pub struct SetDevicePower {
    /// Device to switch.
    pub device: DeviceId,
    /// Requested state.
    pub power: Power,
}

/// Last power the installation commanded to a device, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.installation.get_device_power", reply = Option<Power>)]
pub struct GetDevicePower {
    /// Device to look up.
    pub device: DeviceId,
}

/// Ask a device for its actual power. The answer arrives later as
/// [`PowerReported`]; nothing waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.installation.refresh_power", reply = ())]
pub struct RefreshPower {
    /// Device to ask.
    pub device: DeviceId,
}

/// The outcome of the [`GetPower`] call made by [`RefreshPower`], naming the
/// device it asked even when the device did not answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.installation.power_reported", reply = ())]
pub struct PowerReported {
    /// The device asked.
    pub device: DeviceId,
    /// Its last applied power, or why there is no answer.
    pub power: Result<Option<Power>, NoReply>,
}

impl Outcome<GetPower> for PowerReported {
    type Context = DeviceId;
}

impl From<(DeviceId, Result<Option<Power>, NoReply>)> for PowerReported {
    fn from((device, power): (DeviceId, Result<Option<Power>, NoReply>)) -> Self {
        Self { device, power }
    }
}

/// An edge device in front of one HVAC unit.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.device",
    version = 1,
    key = DeviceId,
    request = DeviceRequest,
    placement = NextTo<HvacBusApi>,
)]
pub enum DeviceApi {}

/// Mailbox of [`DeviceApi`].
#[derive(Debug, Clone, Mailbox)]
#[mailbox(interface = DeviceApi)]
pub enum DeviceRequest {
    /// See [`SetPower`].
    SetPower(SetPower),
    /// See [`GetPower`].
    GetPower(GetPower),
    /// See [`VerifyPower`].
    VerifyPower(VerifyPower),
    /// The device was activated: re-apply its stored power to the unit.
    #[mailbox(local)]
    Activated(Activated),
}

/// Switch the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.device.set_power", reply = (), ttl = COMMAND_TTL)]
pub struct SetPower(pub Power);

/// Last power the device applied, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.device.get_power", reply = Option<Power>)]
pub struct GetPower;

/// Timer tick: read the unit back and re-apply the expected power on drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.device.verify_power", reply = ())]
pub struct VerifyPower;

/// The link to one HVAC unit, keyed by the device it belongs to. A
/// capability: it only exists on the edge silo wired to that unit, and
/// [`DeviceApi`] grains are placed next to it.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.bus",
    version = 1,
    key = DeviceId,
    request = HvacBusRequest,
    placement = SiloOnly,
)]
pub enum HvacBusApi {}

/// The HVAC unit did not accept or report its power state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitFault {
    /// The unit did not answer on its link.
    NotResponding,
    /// The unit answered with a value that is not a power state.
    InvalidReading,
}

/// Mailbox of [`HvacBusApi`].
#[derive(Debug, Mailbox)]
#[mailbox(interface = HvacBusApi, local)]
pub enum HvacBusRequest {
    /// See [`WritePower`].
    WritePower(WritePower),
    /// See [`ReadPower`].
    ReadPower(ReadPower),
    /// See [`ReadTemperature`].
    ReadTemperature(ReadTemperature),
}

/// Apply a power state to the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.bus.write_power", reply = Result<(), UnitFault>)]
pub struct WritePower(pub Power);

/// Read the unit's power state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.bus.read_power", reply = Result<Power, UnitFault>)]
pub struct ReadPower;

/// Read the temperature the unit measures, in degrees Celsius.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.bus.read_temperature", reply = Result<i8, UnitFault>)]
pub struct ReadTemperature;

/// The settings of the devices on a silo: a capability of every silo hosting
/// [`DeviceApi`] grains, which are created by the framework and so cannot
/// be given settings directly.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.device.settings",
    version = 1,
    key = (),
    request = GetVerifyAfter,
    placement = SiloOnly,
)]
pub enum DeviceSettingsApi {}

/// How long after switching its unit a device reads it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.device.settings.get_verify_after", reply = Duration)]
pub struct GetVerifyAfter;

impl Accepts<GetVerifyAfter> for DeviceSettingsApi {}

/// Commands that never reached their device, keyed by device.
#[derive(Debug)]
pub enum DeadLetters {}

impl Topic for DeadLetters {
    const NAMESPACE: &'static str = "devices/dead-letters";
    type Key = DeviceId;
    type Item = DeviceDisconnected;
}

/// A command the installation could not hand to its device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceDisconnected {
    /// Installation that sent the command.
    pub installation: InstallationId,
    /// Device that did not receive it.
    pub device: DeviceId,
    /// The undelivered command.
    pub message: SetPower,
    /// When delivery failed.
    pub at: Timestamp,
}

/// The commands lost across every installation.
#[teatro::interface(name = "hvac.support", version = 1, key = (), placement = Anywhere)]
#[derive(Debug)]
pub enum SupportApi {
    Attend,
    CommandLost,
    #[query]
    GetLostCommands,
}

/// Keep the commands a device does not receive from now on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.support.attend", reply = ())]
pub struct Attend {
    /// Device to attend.
    pub device: DeviceId,
}

/// Every command lost so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.support.get_lost_commands", reply = Vec<DeviceDisconnected>)]
pub struct GetLostCommands;

/// An item of [`DeadLetters`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.support.command_lost", reply = ())]
pub struct CommandLost(pub DeviceDisconnected);

impl From<((), DeviceDisconnected)> for CommandLost {
    fn from(((), letter): ((), DeviceDisconnected)) -> Self {
        Self(letter)
    }
}

impl Delivery<DeadLetters> for CommandLost {
    type Context = ();
}
