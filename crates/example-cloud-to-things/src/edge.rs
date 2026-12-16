//! Grains hosted by the edge silo of one device.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use embedded_hal_async::i2c::ErrorKind;
use embedded_hal_async::i2c::I2c;
use serde::Deserialize;
use serde::Serialize;
use teatro::Accepts;
use teatro::Activated;
use teatro::Activation;
use teatro::Grain;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::runtime::{self};
use teatro::system::Start;
use teatro::system::TimerApi;

use crate::api::DeviceApi;
use crate::api::DeviceRequest;
use crate::api::GetPower;
use crate::api::HvacBusApi;
use crate::api::HvacBusRequest;
use crate::api::Power;
use crate::api::ReadPower;
use crate::api::SetPower;
use crate::api::UnitFault;
use crate::api::VerifyPower;
use crate::api::WritePower;

/// How long after switching the device reads the unit back.
pub const VERIFY_AFTER: Duration = Duration::from_secs(5);

/// Name of the read-back timer.
pub const VERIFY_TIMER: &str = "verify-power";

/// Register holding the unit's power state.
pub const POWER_REGISTER: u8 = 0x10;

/// Power last applied to the unit. This is the persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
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
async fn on_bus<C, M, T>(cx: &mut C, msg: M) -> Result<T, DeviceError>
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
        + LocalOnSilo<TimerApi<DeviceApi>, Start<DeviceApi>>,
{
    async fn handle(&mut self, SetPower(power): SetPower, cx: &mut C) -> Result<(), DeviceError> {
        on_bus(cx, WritePower(power)).await?;
        self.power = Some(power);
        let timer = (cx.id().clone(), VERIFY_TIMER);
        let verify = Start {
            due: VERIFY_AFTER,
            period: None,
            request: VerifyPower.into(),
        };
        cx.call_local(&timer, verify)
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
            on_bus(cx, WritePower(expected)).await?;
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
            Some(power) => on_bus(cx, WritePower(power)).await,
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

impl<C, R> LocalDispatch<C, R> for Device
where
    C: Activation<Interface = DeviceApi>
        + LocalForKey<HvacBusApi, ReadPower>
        + LocalForKey<HvacBusApi, WritePower>
        + LocalOnSilo<TimerApi<DeviceApi>, Start<DeviceApi>>,
    R: Respond<SetPower> + Respond<GetPower> + Respond<VerifyPower> + Respond<Activated>,
{
    fn access(request: &DeviceRequest) -> Access {
        match request {
            DeviceRequest::SetPower(_)
            | DeviceRequest::VerifyPower(_)
            | DeviceRequest::Activated(_) => Access::Write,
            DeviceRequest::GetPower(_) => Access::Read,
        }
    }

    fn activated() -> Option<DeviceRequest> {
        Some(runtime::activated().into())
    }

    async fn dispatch(
        &mut self,
        request: DeviceRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), DeviceError> {
        match request {
            DeviceRequest::SetPower(msg) => {
                Respond::<SetPower>::respond(responder, LocalHandle::handle(self, msg, cx).await?);
            }
            DeviceRequest::GetPower(msg) => {
                Respond::<GetPower>::respond(responder, LocalQuery::query(&*self, msg, cx).await?);
            }
            DeviceRequest::VerifyPower(msg) => {
                Respond::<VerifyPower>::respond(
                    responder,
                    LocalHandle::handle(self, msg, cx).await?,
                );
            }
            DeviceRequest::Activated(msg) => {
                Respond::<Activated>::respond(responder, LocalHandle::handle(self, msg, cx).await?);
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: DeviceRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), DeviceError>, DeviceRequest> {
        match request {
            DeviceRequest::GetPower(msg) => Ok(LocalQuery::query(self, msg, cx)
                .await
                .map(|reply| Respond::<GetPower>::respond(responder, reply))),
            write @ (DeviceRequest::SetPower(_)
            | DeviceRequest::VerifyPower(_)
            | DeviceRequest::Activated(_)) => Err(write),
        }
    }
}

impl From<Power> for u8 {
    fn from(power: Power) -> Self {
        match power {
            Power::Off => 0,
            Power::On => 1,
        }
    }
}

impl TryFrom<u8> for Power {
    type Error = UnitFault;

    fn try_from(value: u8) -> Result<Self, UnitFault> {
        match value {
            0 => Ok(Self::Off),
            1 => Ok(Self::On),
            _ => Err(UnitFault::InvalidReading),
        }
    }
}

impl From<ErrorKind> for UnitFault {
    fn from(_: ErrorKind) -> Self {
        Self::NotResponding
    }
}

/// The HVAC unit behind an I2C bus: a pinned grain the edge silo creates with
/// its bus. Hosting it gives the silo the [`HvacBusApi`] capability for one
/// device. The bus need not be `Send`.
#[derive(Debug)]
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
        WritePower(power): WritePower,
        _cx: &mut C,
    ) -> Result<Result<(), UnitFault>, Infallible> {
        let written = self
            .bus
            .write(self.address, &[POWER_REGISTER, power.into()])
            .await;
        Ok(written.map_err(|e| embedded_hal_async::i2c::Error::kind(&e).into()))
    }
}

impl<B: I2c + 'static, C> LocalHandle<ReadPower, C> for HvacBus<B> {
    async fn handle(
        &mut self,
        _: ReadPower,
        _cx: &mut C,
    ) -> Result<Result<Power, UnitFault>, Infallible> {
        let mut value = [0];
        let read = self
            .bus
            .write_read(self.address, &[POWER_REGISTER], &mut value)
            .await;
        let [value] = value;
        Ok(read
            .map_err(|e| embedded_hal_async::i2c::Error::kind(&e).into())
            .and_then(|()| Power::try_from(value)))
    }
}

impl<B: I2c + 'static, C, R> LocalDispatch<C, R> for HvacBus<B>
where
    R: Respond<WritePower> + Respond<ReadPower>,
{
    fn access(request: &HvacBusRequest) -> Access {
        match request {
            HvacBusRequest::WritePower(_) | HvacBusRequest::ReadPower(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: HvacBusRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), Infallible> {
        match request {
            HvacBusRequest::WritePower(msg) => {
                Respond::<WritePower>::respond(
                    responder,
                    LocalHandle::handle(self, msg, cx).await?,
                );
            }
            HvacBusRequest::ReadPower(msg) => {
                Respond::<ReadPower>::respond(responder, LocalHandle::handle(self, msg, cx).await?);
            }
        }
        Ok(())
    }

    fn query(
        &self,
        request: HvacBusRequest,
        _cx: &mut C,
        _responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, HvacBusRequest>> {
        ready(Err(request))
    }
}
