//! The cloud grain that follows the temperature of an installation's
//! devices: a topic subscriber whose turns defer their save.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::Persist;
use teatro::Persistence;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Delivery;
use teatro::system::Subscriptions;

use crate::api::DeviceId;
use crate::api::InstallationId;
use crate::mailbox::mailbox;
use crate::telemetry::Reading;
use crate::telemetry::Telemetry;

/// The temperatures of one installation.
#[derive(Debug)]
pub enum ClimateApi {}

impl GrainInterface for ClimateApi {
    const NAME: &'static str = "hvac.climate";
    const VERSION: u16 = 1;
    type Key = InstallationId;
    type Request = ClimateRequest;
    type Placement = Anywhere;
}

mailbox! {
    /// Mailbox of [`ClimateApi`].
    ClimateRequest of ClimateApi { Follow, Unfollow, GetClimate, TemperatureRead }
}

/// Follow the temperature of a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Follow {
    /// Device to follow.
    pub device: DeviceId,
}

impl Message for Follow {
    const NAME: &'static str = "hvac.climate.follow";
    type Reply = ();
}

/// Stop following a device and forget its temperature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unfollow {
    /// Device to stop following.
    pub device: DeviceId,
}

impl Message for Unfollow {
    const NAME: &'static str = "hvac.climate.unfollow";
    type Reply = ();
}

/// The latest reading of every device followed that sent one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetClimate;

impl Message for GetClimate {
    const NAME: &'static str = "hvac.climate.get_climate";
    type Reply = Vec<(DeviceId, Reading)>;
}

/// An item of [`Telemetry`]: the subscription's context names the device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemperatureRead {
    /// The device that measured it.
    pub device: DeviceId,
    /// What it measured.
    pub reading: Reading,
}

impl Message for TemperatureRead {
    const NAME: &'static str = "hvac.climate.temperature_read";
    type Reply = ();
}

impl From<(DeviceId, Reading)> for TemperatureRead {
    fn from((device, reading): (DeviceId, Reading)) -> Self {
        Self { device, reading }
    }
}

impl Delivery<Telemetry> for TemperatureRead {
    type Context = DeviceId;
}

/// The devices followed and the latest reading of each. This is the
/// persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Climate {
    devices: BTreeMap<DeviceId, Option<Reading>>,
}

/// The subscription could not be changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotSubscribed;

impl Grain for Climate {
    type Interface = ClimateApi;
    type Error = NotSubscribed;
}

impl Virtual for Climate {}

impl<C> Handle<Follow, C> for Climate
where
    C: Activation<Interface = ClimateApi>
        + Subscriptions<Telemetry, ClimateApi, TemperatureRead>
        + Send,
{
    async fn handle(&mut self, Follow { device }: Follow, cx: &mut C) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.subscribe(&device, &me, device)
            .await
            .map_err(|_undelivered| NotSubscribed)?;
        self.devices.entry(device).or_default();
        Ok(())
    }
}

impl<C> Handle<Unfollow, C> for Climate
where
    C: Activation<Interface = ClimateApi>
        + Subscriptions<Telemetry, ClimateApi, TemperatureRead>
        + Send,
{
    async fn handle(
        &mut self,
        Unfollow { device }: Unfollow,
        cx: &mut C,
    ) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.unsubscribe(&device, &me)
            .await
            .map_err(|_undelivered| NotSubscribed)?;
        self.devices.remove(&device);
        Ok(())
    }
}

/// Losing a reading in a crash is fine, since a newer one follows, so its
/// save is deferred and shared with others. Late and repeated readings
/// change nothing and are not saved at all.
impl<C> Handle<TemperatureRead, C> for Climate
where
    C: Persist + Activation<Interface = ClimateApi> + Send,
{
    fn handle(
        &mut self,
        TemperatureRead { device, reading }: TemperatureRead,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NotSubscribed>> + Send {
        let newer = self
            .devices
            .get_mut(&device)
            .filter(|last| last.is_none_or(|last| last.revision < reading.revision));
        cx.persist(match newer {
            Some(last) => {
                *last = Some(reading);
                Persistence::Defer
            }
            None => Persistence::Skip,
        });
        ready(Ok(()))
    }
}

impl<C: Send> Query<GetClimate, C> for Climate {
    fn query(
        &self,
        _: GetClimate,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<(DeviceId, Reading)>, NotSubscribed>> + Send {
        ready(Ok(self
            .devices
            .iter()
            .filter_map(|(device, reading)| reading.map(|reading| (*device, reading)))
            .collect()))
    }
}

impl<C, R> Dispatch<C, R> for Climate
where
    C: Persist
        + Activation<Interface = ClimateApi>
        + Subscriptions<Telemetry, ClimateApi, TemperatureRead>
        + Send,
    R: Respond<Follow> + Respond<Unfollow> + Respond<GetClimate> + Respond<TemperatureRead> + Send,
{
    fn access(request: &ClimateRequest) -> Access {
        match request {
            ClimateRequest::GetClimate(_) => Access::Read,
            ClimateRequest::Follow(_)
            | ClimateRequest::Unfollow(_)
            | ClimateRequest::TemperatureRead(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: ClimateRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NotSubscribed> {
        match request {
            ClimateRequest::Follow(msg) => {
                self.handle(msg, cx).await?;
                Respond::<Follow>::respond(responder, ());
            }
            ClimateRequest::Unfollow(msg) => {
                self.handle(msg, cx).await?;
                Respond::<Unfollow>::respond(responder, ());
            }
            ClimateRequest::TemperatureRead(msg) => {
                self.handle(msg, cx).await?;
                Respond::<TemperatureRead>::respond(responder, ());
            }
            ClimateRequest::GetClimate(msg) => {
                let climate = Query::query(&*self, msg, cx).await?;
                Respond::<GetClimate>::respond(responder, climate);
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: ClimateRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), NotSubscribed>, ClimateRequest> {
        match request {
            ClimateRequest::GetClimate(msg) => Ok(Query::query(self, msg, cx)
                .await
                .map(|climate| Respond::<GetClimate>::respond(responder, climate))),
            write @ (ClimateRequest::Follow(_)
            | ClimateRequest::Unfollow(_)
            | ClimateRequest::TemperatureRead(_)) => Err(write),
        }
    }
}
