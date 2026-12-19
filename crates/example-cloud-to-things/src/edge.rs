//! Grains hosted by the edge silo of one device.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use embedded_hal_async::i2c::I2c;
use serde::Deserialize;
use serde::Serialize;
use teatro::Accepts;
use teatro::Activated;
use teatro::Activation;
use teatro::Grain;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalDispatch;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Start;
use teatro::system::TimerApi;

use crate::api::DeviceApi;
use crate::api::DeviceId;
use crate::api::DeviceSettingsApi;
use crate::api::GetPower;
use crate::api::GetVerifyAfter;
use crate::api::HvacBusApi;
use crate::api::Power;
use crate::api::ReadPower;
use crate::api::ReadTemperature;
use crate::api::SetPower;
use crate::api::UnitFault;
use crate::api::WritePower;

/// Settings of the devices on a silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct DeviceConfig {
    /// How long after switching its unit a device reads it back.
    #[builder(default = Duration::from_secs(5))]
    pub verify_after: Duration,
    /// How often the temperature of a unit is sampled.
    #[builder(default = Duration::from_secs(1))]
    pub sample_every: Duration,
}

impl Default for DeviceConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The pinned grain telling the devices of its silo their settings.
#[derive(Debug)]
pub struct ConfiguredDevices(pub DeviceConfig);

impl Grain for ConfiguredDevices {
    type Interface = DeviceSettingsApi;
    type Error = Infallible;
}

impl Pinned for ConfiguredDevices {}

impl<C, R> LocalDispatch<C, R> for ConfiguredDevices
where
    R: Respond<GetVerifyAfter>,
{
    type Mailbox = GetVerifyAfter;

    fn access(_: &GetVerifyAfter) -> Access {
        Access::Read
    }

    fn dispatch(
        &mut self,
        _: GetVerifyAfter,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        responder.respond(self.0.verify_after);
        ready(Ok(()))
    }

    fn query(
        &self,
        _: GetVerifyAfter,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, GetVerifyAfter>> {
        responder.respond(self.0.verify_after);
        ready(Ok(Ok(())))
    }
}

/// Name of the read-back timer.
pub const VERIFY_TIMER: &str = "verify-power";

/// Register holding the unit's power state.
pub const POWER_REGISTER: u8 = 0x10;

/// Register holding the temperature the unit measures, as a signed number
/// of degrees Celsius.
pub const TEMPERATURE_REGISTER: u8 = 0x11;

/// What only a device sends itself, through its timers: not part of
/// [`DeviceApi`], so no other grain can send it.
#[teatro::interface(
    name = "hvac.device.timers",
    version = 1,
    key = DeviceId,
    placement = SiloOnly,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
pub trait DeviceTimers {
    /// Timer tick: read the unit back and re-apply the expected power on drift.
    #[local]
    #[message(name = "hvac.device.verify_power")]
    fn verify_power();
}

/// What a device takes: the requests of [`DeviceApi`], [`Activated`] and
/// those of [`DeviceTimers`].
pub type DeviceMail = <Device as Interfaces>::Mailbox;

/// Power last applied to the unit. This is the persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi, DeviceTimers)]
pub struct Device {
    power: Option<Power>,
}

/// Why a device turn failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceError {
    /// The HVAC unit did not accept or report its power state.
    Unit(UnitFault),
    /// The bus or the timer did not answer.
    Unavailable,
}

impl Grain for Device {
    type Interface = DeviceApi;
    type Error = DeviceError;
}

impl Virtual for Device {}

/// Ask the bus grain wired to this device.
pub(crate) async fn on_bus<C, M, T>(cx: &mut C, msg: M) -> Result<T, DeviceError>
where
    C: LocalForKey<HvacBusApi, M>,
    M: Message<Reply = Result<T, UnitFault>>,
    HvacBusApi: Accepts<M>,
{
    cx.call_colocated(msg)
        .await
        .map_err(|NoReply| DeviceError::Unavailable)?
        .map_err(DeviceError::Unit)
}

impl<C> LocalHandle<SetPower, C> for Device
where
    C: Activation<Interface = DeviceApi>
        + LocalForKey<HvacBusApi, WritePower>
        + LocalOnSilo<DeviceSettingsApi, GetVerifyAfter>
        + LocalOnSilo<TimerApi<DeviceApi, DeviceMail>, Start<DeviceApi, DeviceMail>>,
{
    async fn handle(
        &mut self,
        SetPower { power }: SetPower,
        cx: &mut C,
    ) -> Result<(), DeviceError> {
        on_bus(cx, WritePower { power }).await?;
        self.power = Some(power);
        let due = LocalOnSilo::<DeviceSettingsApi, _>::call_local(cx, &(), GetVerifyAfter)
            .await
            .map_err(|NoReply| DeviceError::Unavailable)?;
        let timer = (cx.id().clone(), VERIFY_TIMER);
        let verify = Start::new(due, None, Self::mail::<DeviceTimers, _, _>(VerifyPower));
        LocalOnSilo::<TimerApi<DeviceApi, DeviceMail>, _>::call_local(cx, &timer, verify)
            .await
            .map_err(|NoReply| DeviceError::Unavailable)
    }
}

impl<C> LocalHandle<VerifyPower, C> for Device
where
    C: LocalForKey<HvacBusApi, ReadPower> + LocalForKey<HvacBusApi, WritePower>,
{
    async fn handle(&mut self, _: VerifyPower, cx: &mut C) -> Result<(), DeviceError> {
        let Some(expected) = self.power else {
            return Ok(());
        };
        if on_bus(cx, ReadPower).await? != expected {
            on_bus(cx, WritePower { power: expected }).await?;
        }
        Ok(())
    }
}

/// On activation, after a reboot or a move, the unit may not match the
/// stored power: apply it again before serving anything else.
impl<C> LocalHandle<Activated, C> for Device
where
    C: LocalForKey<HvacBusApi, WritePower>,
{
    async fn handle(&mut self, _: Activated, cx: &mut C) -> Result<(), DeviceError> {
        match self.power {
            Some(power) => on_bus(cx, WritePower { power }).await,
            None => Ok(()),
        }
    }
}

impl<C> LocalQuery<GetPower, C> for Device {
    fn query(
        &self,
        _: GetPower,
        _cx: &mut C,
    ) -> impl Future<Output = Result<Option<Power>, DeviceError>> {
        ready(Ok(self.power))
    }
}

/// The value of `power` in [`POWER_REGISTER`].
pub(crate) const fn register(power: Power) -> u8 {
    match power {
        Power::Off => 0,
        Power::On => 1,
    }
}

/// The power a value of [`POWER_REGISTER`] stands for.
pub(crate) const fn power(value: u8) -> Result<Power, UnitFault> {
    match value {
        0 => Ok(Power::Off),
        1 => Ok(Power::On),
        _ => Err(UnitFault::InvalidReading),
    }
}

/// The HVAC unit behind an I2C bus: a pinned grain the edge silo creates with
/// its bus. Hosting it gives the silo the [`HvacBusApi`] capability for one
/// device. The bus need not be `Send`.
#[derive(Debug, LocalDispatch)]
pub struct HvacBus<B> {
    bus: B,
    address: u8,
}

impl<B> HvacBus<B> {
    /// Drive the unit at `address` on `bus`.
    pub const fn new(bus: B, address: u8) -> Self {
        Self { bus, address }
    }
}

impl<B: I2c + 'static> Grain for HvacBus<B> {
    type Interface = HvacBusApi;
    type Error = Infallible;
}

impl<B: I2c + 'static> Pinned for HvacBus<B> {}

impl<B: I2c + 'static, C> LocalHandle<WritePower, C> for HvacBus<B> {
    async fn handle(
        &mut self,
        WritePower { power }: WritePower,
        _cx: &mut C,
    ) -> Result<Result<(), UnitFault>, Infallible> {
        let written = self
            .bus
            .write(self.address, &[POWER_REGISTER, register(power)])
            .await;
        Ok(written.map_err(|_| UnitFault::NotResponding))
    }
}

impl<B: I2c> HvacBus<B> {
    async fn read(&mut self, register: u8) -> Result<u8, UnitFault> {
        let mut value = [0];
        self.bus
            .write_read(self.address, &[register], &mut value)
            .await
            .map_err(|_| UnitFault::NotResponding)?;
        let [value] = value;
        Ok(value)
    }
}

impl<B: I2c + 'static, C> LocalHandle<ReadPower, C> for HvacBus<B> {
    async fn handle(
        &mut self,
        _: ReadPower,
        _cx: &mut C,
    ) -> Result<Result<Power, UnitFault>, Infallible> {
        Ok(self.read(POWER_REGISTER).await.and_then(power))
    }
}

impl<B: I2c + 'static, C> LocalHandle<ReadTemperature, C> for HvacBus<B> {
    async fn handle(
        &mut self,
        _: ReadTemperature,
        _cx: &mut C,
    ) -> Result<Result<i8, UnitFault>, Infallible> {
        Ok(self.read(TEMPERATURE_REGISTER).await.map(u8::cast_signed))
    }
}
