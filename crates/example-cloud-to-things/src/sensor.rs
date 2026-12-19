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
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Mailbox;
use teatro::Message;
use teatro::NextTo;
use teatro::NoReply;
use teatro::Persist;
use teatro::Persistence;
use teatro::Virtual;
use teatro::system::Publish;
use teatro::system::Start;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro::system::TopicApi;

use crate::api::DeviceId;
use crate::api::HvacBusApi;
use crate::api::ReadTemperature;
use crate::edge::DeviceError;
use crate::edge::on_bus;
use crate::telemetry::Reading;
use crate::telemetry::Telemetry;

/// Name of the sampling timer.
pub const SAMPLE_TIMER: &str = "sample";

/// The temperature sensor of one device, placed next to its bus.
#[derive(Debug, GrainInterface)]
#[interface(
    name = "hvac.sensor",
    version = 1,
    key = DeviceId,
    request = SensorRequest,
    placement = NextTo<HvacBusApi>,
)]
pub enum SensorApi {}

/// Mailbox of [`SensorApi`].
#[derive(Debug, Clone, Mailbox)]
#[mailbox(interface = SensorApi)]
pub enum SensorRequest {
    /// See [`StartSampling`].
    StartSampling(StartSampling),
    /// See [`StopSampling`].
    StopSampling(StopSampling),
    /// See [`GetReading`].
    GetReading(GetReading),
    /// See [`Sample`].
    #[mailbox(local)]
    Sample(Sample),
    /// See [`Activated`].
    #[mailbox(local)]
    Activated(Activated),
}

/// Measure the temperature now and then every `every`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.sensor.start_sampling", reply = ())]
pub struct StartSampling {
    /// Time between two measurements.
    pub every: Duration,
}

/// Measure nothing more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.sensor.stop_sampling", reply = ())]
pub struct StopSampling;

/// The last reading published, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "hvac.sensor.get_reading", reply = Option<Reading>)]
pub struct GetReading;

/// Timer tick: measure, and publish the temperature if it changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "hvac.sensor.sample", reply = ())]
pub struct Sample;

/// How often the sensor samples, and what it last published. This is the
/// persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch)]
#[dispatch(
    request = SensorRequest,
    handle(StartSampling, StopSampling, Sample, Activated),
    query(GetReading)
)]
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
    let start = Start {
        due: Duration::ZERO,
        period: Some(every),
        request: Sample.into(),
    };
    cx.call_local(&timer, start)
        .await
        .map_err(|NoReply| DeviceError::Unavailable)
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
            .map_err(|NoReply| DeviceError::Unavailable)?;
        self.every = None;
        Ok(())
    }
}

/// Timers end with their silo: a sensor that was sampling starts again as
/// soon as it is next activated.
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
