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
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Persist;
use teatro::Persistence;
use teatro::Query;
use teatro::Virtual;
use teatro::system::Delivery;
use teatro::system::Subscriptions;

use crate::api::DeviceId;
use crate::api::InstallationId;
use crate::telemetry::Reading;
use crate::telemetry::Telemetry;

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

/// The devices followed and the latest reading of each. This is the
/// persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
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
