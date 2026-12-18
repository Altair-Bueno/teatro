//! Interfaces and messages shared by the cloud and edge silos.
//!
//! The request enums, their `From` impls and the `DecodeRequest` impls are
//! the boilerplate an optional `teatro-macros` derive would generate.

use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Accepts;
use teatro::Activated;
use teatro::Anywhere;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NextTo;
use teatro::NoReply;
use teatro::Outcome;
use teatro::SiloOnly;
use teatro::Worker;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Fingerprint;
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
#[derive(Debug)]
pub enum GatewayApi {}

impl GrainInterface for GatewayApi {
    const NAME: &'static str = "hvac.api";
    const VERSION: u16 = 1;
    type Key = InstallationId;
    type Request = GatewayRequest;
    type Placement = Worker;
}

/// Mailbox of [`GatewayApi`].
#[derive(Debug)]
pub enum GatewayRequest {
    /// See [`PostPower`].
    PostPower(PostPower),
}

/// Ask an installation to switch one of its devices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostPower {
    /// Device to switch.
    pub device: DeviceId,
    /// Requested state.
    pub power: Power,
}

impl Message for PostPower {
    const NAME: &'static str = "hvac.api.post_power";
    type Reply = ();
}

impl From<PostPower> for GatewayRequest {
    fn from(msg: PostPower) -> Self {
        Self::PostPower(msg)
    }
}

impl Accepts<PostPower> for GatewayApi {}

/// An installation and the last power it commanded to each device.
#[derive(Debug)]
pub enum InstallationApi {}

impl GrainInterface for InstallationApi {
    const NAME: &'static str = "hvac.installation";
    const VERSION: u16 = 1;
    type Key = InstallationId;
    type Request = InstallationRequest;
    type Placement = Anywhere;
}

/// Mailbox of [`InstallationApi`].
#[derive(Debug)]
pub enum InstallationRequest {
    /// See [`SetDevicePower`].
    SetDevicePower(SetDevicePower),
    /// See [`GetDevicePower`].
    GetDevicePower(GetDevicePower),
    /// See [`RefreshPower`].
    RefreshPower(RefreshPower),
    /// See [`PowerReported`].
    PowerReported(PowerReported),
}

/// Switch one device of the installation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetDevicePower {
    /// Device to switch.
    pub device: DeviceId,
    /// Requested state.
    pub power: Power,
}

impl Message for SetDevicePower {
    const NAME: &'static str = "hvac.installation.set_device_power";
    const TTL: Option<Duration> = Some(COMMAND_TTL);
    type Reply = ();
}

impl From<SetDevicePower> for InstallationRequest {
    fn from(msg: SetDevicePower) -> Self {
        Self::SetDevicePower(msg)
    }
}

impl Accepts<SetDevicePower> for InstallationApi {}

/// Last power the installation commanded to a device, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetDevicePower {
    /// Device to look up.
    pub device: DeviceId,
}

impl Message for GetDevicePower {
    const NAME: &'static str = "hvac.installation.get_device_power";
    type Reply = Option<Power>;
}

impl From<GetDevicePower> for InstallationRequest {
    fn from(msg: GetDevicePower) -> Self {
        Self::GetDevicePower(msg)
    }
}

impl Accepts<GetDevicePower> for InstallationApi {}

/// Ask a device for its actual power. The answer arrives later as
/// [`PowerReported`]; nothing waits for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefreshPower {
    /// Device to ask.
    pub device: DeviceId,
}

impl Message for RefreshPower {
    const NAME: &'static str = "hvac.installation.refresh_power";
    type Reply = ();
}

impl From<RefreshPower> for InstallationRequest {
    fn from(msg: RefreshPower) -> Self {
        Self::RefreshPower(msg)
    }
}

impl Accepts<RefreshPower> for InstallationApi {}

/// The outcome of the [`GetPower`] call made by [`RefreshPower`], naming the
/// device it asked even when the device did not answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PowerReported {
    /// The device asked.
    pub device: DeviceId,
    /// Its last applied power, or why there is no answer.
    pub power: Result<Option<Power>, NoReply>,
}

impl Message for PowerReported {
    const NAME: &'static str = "hvac.installation.power_reported";
    type Reply = ();
}

impl Outcome<GetPower> for PowerReported {
    type Context = DeviceId;
}

impl From<(DeviceId, Result<Option<Power>, NoReply>)> for PowerReported {
    fn from((device, power): (DeviceId, Result<Option<Power>, NoReply>)) -> Self {
        Self { device, power }
    }
}

impl From<PowerReported> for InstallationRequest {
    fn from(msg: PowerReported) -> Self {
        Self::PowerReported(msg)
    }
}

impl Accepts<PowerReported> for InstallationApi {}

/// An edge device in front of one HVAC unit.
#[derive(Debug)]
pub enum DeviceApi {}

impl GrainInterface for DeviceApi {
    const NAME: &'static str = "hvac.device";
    const VERSION: u16 = 1;
    type Key = DeviceId;
    type Request = DeviceRequest;
    type Placement = NextTo<HvacBusApi>;
}

/// Mailbox of [`DeviceApi`].
#[derive(Debug, Clone)]
pub enum DeviceRequest {
    /// See [`SetPower`].
    SetPower(SetPower),
    /// See [`GetPower`].
    GetPower(GetPower),
    /// See [`VerifyPower`].
    VerifyPower(VerifyPower),
    /// The device was activated: re-apply its stored power to the unit.
    Activated(Activated),
}

impl From<Activated> for DeviceRequest {
    fn from(msg: Activated) -> Self {
        Self::Activated(msg)
    }
}

impl Accepts<Activated> for DeviceApi {}

/// Switch the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetPower(pub Power);

impl Message for SetPower {
    const NAME: &'static str = "hvac.device.set_power";
    const TTL: Option<Duration> = Some(COMMAND_TTL);
    type Reply = ();
}

impl From<SetPower> for DeviceRequest {
    fn from(msg: SetPower) -> Self {
        Self::SetPower(msg)
    }
}

impl Accepts<SetPower> for DeviceApi {}

/// Last power the device applied, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetPower;

impl Message for GetPower {
    const NAME: &'static str = "hvac.device.get_power";
    type Reply = Option<Power>;
}

impl From<GetPower> for DeviceRequest {
    fn from(msg: GetPower) -> Self {
        Self::GetPower(msg)
    }
}

impl Accepts<GetPower> for DeviceApi {}

/// Timer tick: read the unit back and re-apply the expected power on drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyPower;

impl Message for VerifyPower {
    const NAME: &'static str = "hvac.device.verify_power";
    type Reply = ();
}

impl From<VerifyPower> for DeviceRequest {
    fn from(msg: VerifyPower) -> Self {
        Self::VerifyPower(msg)
    }
}

impl Accepts<VerifyPower> for DeviceApi {}

/// The link to one HVAC unit, keyed by the device it belongs to. A
/// capability: it only exists on the edge silo wired to that unit, and
/// [`DeviceApi`] grains are placed next to it.
#[derive(Debug)]
pub enum HvacBusApi {}

impl GrainInterface for HvacBusApi {
    const NAME: &'static str = "hvac.bus";
    const VERSION: u16 = 1;
    type Key = DeviceId;
    type Request = HvacBusRequest;
    type Placement = SiloOnly;
}

/// The HVAC unit did not accept or report its power state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitFault {
    /// The unit did not answer on its link.
    NotResponding,
    /// The unit answered with a value that is not a power state.
    InvalidReading,
}

/// Mailbox of [`HvacBusApi`].
#[derive(Debug)]
pub enum HvacBusRequest {
    /// See [`WritePower`].
    WritePower(WritePower),
    /// See [`ReadPower`].
    ReadPower(ReadPower),
    /// See [`ReadTemperature`].
    ReadTemperature(ReadTemperature),
}

/// Apply a power state to the unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WritePower(pub Power);

impl Message for WritePower {
    const NAME: &'static str = "hvac.bus.write_power";
    type Reply = Result<(), UnitFault>;
}

impl From<WritePower> for HvacBusRequest {
    fn from(msg: WritePower) -> Self {
        Self::WritePower(msg)
    }
}

impl Accepts<WritePower> for HvacBusApi {}

/// Read the unit's power state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadPower;

impl Message for ReadPower {
    const NAME: &'static str = "hvac.bus.read_power";
    type Reply = Result<Power, UnitFault>;
}

impl From<ReadPower> for HvacBusRequest {
    fn from(msg: ReadPower) -> Self {
        Self::ReadPower(msg)
    }
}

impl Accepts<ReadPower> for HvacBusApi {}

/// Read the temperature the unit measures, in degrees Celsius.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadTemperature;

impl Message for ReadTemperature {
    const NAME: &'static str = "hvac.bus.read_temperature";
    type Reply = Result<i8, UnitFault>;
}

impl From<ReadTemperature> for HvacBusRequest {
    fn from(msg: ReadTemperature) -> Self {
        Self::ReadTemperature(msg)
    }
}

impl Accepts<ReadTemperature> for HvacBusApi {}

/// The settings of the devices on a silo: a capability of every silo hosting
/// [`DeviceApi`] grains, which are created by the framework and so cannot
/// be given settings directly.
#[derive(Debug)]
pub enum DeviceSettingsApi {}

impl GrainInterface for DeviceSettingsApi {
    const NAME: &'static str = "hvac.device.settings";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = GetVerifyAfter;
    type Placement = SiloOnly;
}

/// How long after switching its unit a device reads it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GetVerifyAfter;

impl Message for GetVerifyAfter {
    const NAME: &'static str = "hvac.device.settings.get_verify_after";
    type Reply = Duration;
}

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

const SET_DEVICE_POWER: Fingerprint = Fingerprint::message::<SetDevicePower>();
const GET_DEVICE_POWER: Fingerprint = Fingerprint::message::<GetDevicePower>();
const REFRESH_POWER: Fingerprint = Fingerprint::message::<RefreshPower>();
const POWER_REPORTED: Fingerprint = Fingerprint::message::<PowerReported>();

impl<D> DecodeRequest<D> for InstallationApi
where
    D: Decode<SetDevicePower>
        + Decode<GetDevicePower>
        + Decode<RefreshPower>
        + Decode<DeviceId>
        + Decode<Option<Power>>,
{
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<InstallationRequest, DecodeError<D::Error>> {
        match message {
            SET_DEVICE_POWER => Decode::<SetDevicePower>::decode(codec, payload).map(Into::into),
            GET_DEVICE_POWER => Decode::<GetDevicePower>::decode(codec, payload).map(Into::into),
            REFRESH_POWER => Decode::<RefreshPower>::decode(codec, payload).map(Into::into),
            _ => return Err(DecodeError::UnknownMessage),
        }
        .map_err(DecodeError::Codec)
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        message
            .name_of::<SetDevicePower>()
            .or_else(|| message.name_of::<GetDevicePower>())
            .or_else(|| message.name_of::<RefreshPower>())
            .or_else(|| message.name_of::<PowerReported>())
    }

    fn decode_outcome(
        codec: &D,
        message: Fingerprint,
        context: &[u8],
        reply: Option<&[u8]>,
    ) -> Result<InstallationRequest, DecodeError<D::Error>> {
        if message != POWER_REPORTED {
            return Err(DecodeError::UnknownMessage);
        }
        let device = Decode::<DeviceId>::decode(codec, context).map_err(DecodeError::Codec)?;
        let power = match reply {
            Some(reply) => {
                Ok(Decode::<Option<Power>>::decode(codec, reply).map_err(DecodeError::Codec)?)
            }
            None => Err(NoReply),
        };
        Ok(PowerReported::from((device, power)).into())
    }
}

const SET_POWER: Fingerprint = Fingerprint::message::<SetPower>();
const GET_POWER: Fingerprint = Fingerprint::message::<GetPower>();
const VERIFY_POWER: Fingerprint = Fingerprint::message::<VerifyPower>();

impl<D> DecodeRequest<D> for DeviceApi
where
    D: Decode<SetPower> + Decode<GetPower> + Decode<VerifyPower>,
{
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<DeviceRequest, DecodeError<D::Error>> {
        match message {
            SET_POWER => Decode::<SetPower>::decode(codec, payload).map(Into::into),
            GET_POWER => Decode::<GetPower>::decode(codec, payload).map(Into::into),
            VERIFY_POWER => Decode::<VerifyPower>::decode(codec, payload).map(Into::into),
            _ => return Err(DecodeError::UnknownMessage),
        }
        .map_err(DecodeError::Codec)
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        message
            .name_of::<SetPower>()
            .or_else(|| message.name_of::<GetPower>())
            .or_else(|| message.name_of::<VerifyPower>())
    }
}

const POST_POWER: Fingerprint = Fingerprint::message::<PostPower>();

impl<D: Decode<PostPower>> DecodeRequest<D> for GatewayApi {
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<GatewayRequest, DecodeError<D::Error>> {
        match message {
            POST_POWER => codec
                .decode(payload)
                .map(GatewayRequest::PostPower)
                .map_err(DecodeError::Codec),
            _ => Err(DecodeError::UnknownMessage),
        }
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        message.name_of::<PostPower>()
    }
}
