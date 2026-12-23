//! The edge grain that samples a unit's temperature: a periodic timer, a
//! topic publisher, and write turns that skip their save.

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activated;
use teatro::Activation;
use teatro::Grain;
use teatro::GrainId;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalDispatch;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Persist;
use teatro::Persistence;
use teatro::Virtual;
use teatro::system::Publish;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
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

/// Name of the sampling timer.
pub const SAMPLE_TIMER: &str = "sample";

/// How often the sensor samples, and what it last published. This is the
/// persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub struct Sensor {
    every: Option<Duration>,
    last: Option<Reading>,
}

impl Grain for Sensor {
    type Interface = SensorApi;
    type Error = DeviceError;
}

impl Virtual for Sensor {}

async fn start_timer<C>(cx: &mut C, every: Duration) -> Result<(), DeviceError>
where
    C: Activation<Interface = SensorApi> + LocalOnSilo<TimerApi<SensorApi>, Start<SensorApi>>,
{
    let timer = (cx.id().clone(), SAMPLE_TIMER);
    let start = Start::new(Duration::ZERO, Some(every), Sample.into());
    cx.call_local(&timer, start)
        .await
        .map_err(|_unanswered| DeviceError::Unavailable)
}

impl<C> LocalHandle<StartSampling, C> for Sensor
where
    C: Activation<Interface = SensorApi> + LocalOnSilo<TimerApi<SensorApi>, Start<SensorApi>>,
{
    async fn handle(
        &mut self,
        StartSampling { every }: StartSampling,
        cx: &mut C,
    ) -> Result<(), DeviceError> {
        start_timer(cx, every).await?;
        self.every = Some(every);
        Ok(())
    }
}

impl<C> LocalHandle<StopSampling, C> for Sensor
where
    C: Activation<Interface = SensorApi> + LocalOnSilo<TimerApi<SensorApi>, Stop>,
{
    async fn handle(&mut self, _: StopSampling, cx: &mut C) -> Result<(), DeviceError> {
        let timer = (cx.id().clone(), SAMPLE_TIMER);
        cx.call_local(&timer, Stop)
            .await
            .map_err(|_unanswered| DeviceError::Unavailable)?;
        self.every = None;
        Ok(())
    }
}

/// A silo does not wake a timer it stored, or lost, when it ended: a sensor
/// that was sampling starts again as soon as it is next activated.
impl<C> LocalHandle<Activated, C> for Sensor
where
    C: Activation<Interface = SensorApi> + LocalOnSilo<TimerApi<SensorApi>, Start<SensorApi>>,
{
    async fn handle(&mut self, _: Activated, cx: &mut C) -> Result<(), DeviceError> {
        match self.every {
            Some(every) => start_timer(cx, every).await,
            None => Ok(()),
        }
    }
}

impl<C> LocalHandle<Sample, C> for Sensor
where
    C: Persist
        + Activation<Interface = SensorApi>
        + LocalForKey<HvacBusApi, ReadTemperature>
        + LocalMessenger<TopicApi<Telemetry>, Publish<Telemetry>>,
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
        let stream = GrainId::<TopicApi<Telemetry>>::new(*cx.id().key());
        cx.send(&stream, Publish(reading))
            .await
            .map_err(|_undelivered| DeviceError::Unavailable)?;
        self.last = Some(reading);
        Ok(())
    }
}

impl<C> LocalQuery<GetReading, C> for Sensor {
    fn query(
        &self,
        _: GetReading,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Reading>, DeviceError>> {
        ready(Ok(self.last))
    }
}
