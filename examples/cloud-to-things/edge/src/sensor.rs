//! The edge grain that samples a unit's temperature: a periodic reminder, a
//! topic publisher, and write turns that skip their save.

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Dispatch;
use teatro::ForKey;
use teatro::Grain;
use teatro::Handle;
use teatro::Interfaces;
use teatro::Messenger;
use teatro::Persist;
use teatro::Persistence;
use teatro::Query;
use teatro::Virtual;
use teatro::system::Publish;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminder;
use teatro::system::TopicApi;

use crate::api::GetReading;
use crate::api::HvacBusApi;
use crate::api::ReadTemperature;
use crate::api::Reading;
use crate::api::Sample;
use crate::api::SensorApi;
use crate::api::StartSampling;
use crate::api::StopSampling;
use crate::api::Telemetry;
use crate::device::DeviceError;
use crate::device::on_bus;

/// Name of the sampling reminder.
pub const SAMPLE_REMINDER: ReminderName = ReminderName::new("sample");

/// What the sensor last published. This is the persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch, Interfaces)]
#[interfaces]
pub struct Sensor {
    last: Option<Reading>,
}

impl Grain for Sensor {
    type Interface = SensorApi;
    type Error = DeviceError;
}

impl Virtual for Sensor {}

impl<C> Handle<StartSampling, C> for Sensor
where
    C: SetReminder<Self>,
{
    async fn handle(
        &mut self,
        StartSampling { every }: StartSampling,
        cx: &mut C,
    ) -> Result<(), DeviceError> {
        let schedule = Schedule::every(every).starting_after(Duration::ZERO);
        cx.remind(SAMPLE_REMINDER, schedule, Sample)
            .await
            .map_err(|_unanswered| DeviceError::Unavailable)
    }
}

impl<C> Handle<StopSampling, C> for Sensor
where
    C: SetReminder<Self>,
{
    async fn handle(&mut self, _: StopSampling, cx: &mut C) -> Result<(), DeviceError> {
        cx.forget(SAMPLE_REMINDER)
            .await
            .map_err(|_unanswered| DeviceError::Unavailable)
    }
}

impl<C> Handle<Sample, C> for Sensor
where
    C: Persist
        + Activation<Interface = SensorApi>
        + ForKey<HvacBusApi, ReadTemperature>
        + Messenger<TopicApi<Telemetry>, Publish<Telemetry>>,
{
    async fn handle(&mut self, _: Sample, cx: &mut C) -> Result<(), DeviceError> {
        let celsius = on_bus(cx, ReadTemperature).await?;
        if self.last.is_some_and(|last| last.celsius == celsius) {
            cx.persist(Persistence::Skip);
            return Ok(());
        }
        let reading = Reading {
            revision: self.last.map_or(0, |last| last.revision) + 1,
            celsius,
        };
        let device = *cx.id().key();
        cx.grain::<TopicApi<Telemetry>>(device)
            .post(Publish(reading))
            .await
            .map_err(|_undelivered| DeviceError::Unavailable)?;
        self.last = Some(reading);
        Ok(())
    }
}

impl<C> Query<GetReading, C> for Sensor {
    fn query(
        &self,
        _: GetReading,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Reading>, DeviceError>> {
        ready(Ok(self.last))
    }
}
