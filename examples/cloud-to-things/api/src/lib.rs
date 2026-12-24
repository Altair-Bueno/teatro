//! Interfaces and messages shared by the cloud and edge silos and their shell.
#![no_std]

extern crate alloc;

use alloc::vec::Vec;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Message;
use teatro::NextTo;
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

/// So that a cloud silo's clock can tell whether a certificate expired.
impl From<Timestamp> for Duration {
    fn from(Timestamp(since_the_epoch): Timestamp) -> Self {
        since_the_epoch
    }
}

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
#[teatro::interface(
    name = "hvac.api",
    version = 1,
    key = InstallationId,
    placement = Worker,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
pub trait GatewayApi {
    /// Ask an installation to switch one of its devices.
    #[query]
    fn post_power(device: DeviceId, power: Power);
}

/// An installation and the last power it commanded to each device.
#[teatro::interface(
    name = "hvac.installation",
    version = 1,
    key = InstallationId,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
pub trait InstallationApi {
    /// Switch one device of the installation.
    #[message(ttl = COMMAND_TTL)]
    fn set_device_power(device: DeviceId, power: Power);
    /// Last power the installation commanded to a device, if any.
    #[query]
    fn get_device_power(device: DeviceId) -> Option<Power>;
    /// Ask a device for its actual power. The answer arrives later as
    /// [`PowerReported`]; nothing waits for it.
    fn refresh_power(device: DeviceId);
    #[accepts]
    #[outcome(GetPower)]
    fn power_reported(_: PowerReported);
}

/// The outcome of the [`GetPower`] call made by [`RefreshPower`], naming the
/// device it asked even when the device did not answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.installation.power_reported", reply = ())]
pub struct PowerReported {
    /// The device asked.
    pub device: DeviceId,
    /// Its last applied power, or why there is no answer.
    pub power: Result<Option<Power>, CallError>,
}

impl Outcome<GetPower> for PowerReported {
    type Context = DeviceId;
}

impl From<(DeviceId, Result<Option<Power>, CallError>)> for PowerReported {
    fn from((device, power): (DeviceId, Result<Option<Power>, CallError>)) -> Self {
        Self { device, power }
    }
}

/// An edge device in front of one HVAC unit.
#[teatro::interface(
    name = "hvac.device",
    version = 1,
    key = DeviceId,
    placement = NextTo<HvacBusApi>,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
pub trait DeviceApi {
    /// Switch the unit.
    #[message(ttl = COMMAND_TTL)]
    fn set_power(power: Power);
    /// Last power the device applied, if any.
    #[query]
    fn get_power() -> Option<Power>;
}

/// The link to one HVAC unit, keyed by the device it belongs to. A
/// capability: it only exists on the edge silo wired to that unit, and
/// [`DeviceApi`] grains are placed next to it.
#[teatro::interface(
    name = "hvac.bus",
    version = 1,
    key = DeviceId,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait HvacBusApi {
    /// Apply a power state to the unit.
    #[silo_only]
    fn write_power(power: Power) -> Result<(), UnitFault>;
    /// Read the unit's power state.
    #[silo_only]
    fn read_power() -> Result<Power, UnitFault>;
    /// Read the temperature the unit measures, in degrees Celsius.
    #[silo_only]
    fn read_temperature() -> Result<i8, UnitFault>;
}

/// The HVAC unit did not accept or report its power state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitFault {
    /// The unit did not answer on its link.
    NotResponding,
    /// The unit answered with a value that is not a power state.
    InvalidReading,
}

/// The settings of the devices on a silo: a capability of every silo hosting
/// [`DeviceApi`] grains, which are created by the framework and so cannot
/// be given settings directly.
#[teatro::interface(
    name = "hvac.device.settings",
    version = 1,
    key = (),
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
pub trait DeviceSettingsApi {
    /// How long after switching its unit a device reads it back.
    #[query]
    #[silo_only]
    fn get_verify_after() -> Duration;
}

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
    /// Device that did not receive it, as far as anyone knows.
    pub device: DeviceId,
    /// The undelivered command.
    pub message: SetPower,
    /// When delivery failed.
    pub at: Timestamp,
}

/// The commands lost across every installation.
#[teatro::interface(
    name = "hvac.support",
    version = 1,
    key = (),
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
pub trait SupportApi {
    /// Keep the commands a device does not receive from now on.
    fn attend(device: DeviceId);
    /// An item of [`DeadLetters`].
    #[callback]
    fn command_lost(letter: DeviceDisconnected);
    /// Every command lost so far.
    #[query]
    fn get_lost_commands() -> Vec<DeviceDisconnected>;
}

impl From<((), DeviceDisconnected)> for CommandLost {
    fn from(((), letter): ((), DeviceDisconnected)) -> Self {
        Self { letter }
    }
}

impl Delivery<DeadLetters> for CommandLost {
    type Context = ();
}

/// A temperature measured by a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reading {
    /// Grows with every reading of the device. Topics do not keep the order
    /// of their items, so subscribers compare it to tell the latest one.
    pub revision: u64,
    /// The temperature, in degrees Celsius.
    pub celsius: i8,
}

/// Readings of every device, one stream per device.
#[derive(Debug)]
pub enum Telemetry {}

impl Topic for Telemetry {
    const NAMESPACE: &'static str = "devices/telemetry";
    type Key = DeviceId;
    type Item = Reading;
}

/// The temperature sensor of one device, placed next to its bus.
#[teatro::interface(
    name = "hvac.sensor",
    version = 1,
    key = DeviceId,
    placement = NextTo<HvacBusApi>,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
pub trait SensorApi {
    /// Measure the temperature now and then every `every`.
    fn start_sampling(every: Duration);
    /// Measure nothing more.
    fn stop_sampling();
    /// The last reading published, if any.
    #[query]
    fn get_reading() -> Option<Reading>;
    /// Reminder tick: measure, and publish the temperature if it changed. Not
    /// `#[silo_only]`, so that the reminder sending it can be stored.
    fn sample();
}

/// The temperatures of one installation.
#[teatro::interface(
    name = "hvac.climate",
    version = 1,
    key = InstallationId,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
pub trait ClimateApi {
    /// Follow the temperature of a device.
    fn follow(device: DeviceId);
    /// Stop following a device and forget its temperature.
    fn unfollow(device: DeviceId);
    /// The latest reading of every device followed that sent one.
    #[query]
    fn get_climate() -> Vec<(DeviceId, Reading)>;
    /// An item of [`Telemetry`]: the subscription's context names the device.
    #[callback]
    fn temperature_read(device: DeviceId, reading: Reading);
}

impl From<(DeviceId, Reading)> for TemperatureRead {
    fn from((device, reading): (DeviceId, Reading)) -> Self {
        Self { device, reading }
    }
}

impl Delivery<Telemetry> for TemperatureRead {
    type Context = DeviceId;
}
