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
use teatro::LocalForKey;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NextTo;
use teatro::NoReply;
use teatro::Persist;
use teatro::Persistence;
use teatro::Virtual;
use teatro::runtime;
use teatro::runtime::Access;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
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
use crate::mailbox::mailbox;
use crate::telemetry::Reading;
use crate::telemetry::Telemetry;

/// Name of the sampling timer.
pub const SAMPLE_TIMER: &str = "sample";

/// The temperature sensor of one device, placed next to its bus.
#[derive(Debug)]
pub enum SensorApi {}

impl GrainInterface for SensorApi {
    const NAME: &'static str = "hvac.sensor";
    const VERSION: u16 = 1;
    type Key = DeviceId;
    type Request = SensorRequest;
    type Placement = NextTo<HvacBusApi>;
}

mailbox! {
    /// Mailbox of [`SensorApi`].
    SensorRequest of SensorApi { StartSampling, StopSampling, GetReading }
    here { Sample, Activated }
}

/// Measure the temperature now and then every `every`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartSampling {
    /// Time between two measurements.
    pub every: Duration,
}

impl Message for StartSampling {
    const NAME: &'static str = "hvac.sensor.start_sampling";
    type Reply = ();
}

/// Measure nothing more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopSampling;

impl Message for StopSampling {
    const NAME: &'static str = "hvac.sensor.stop_sampling";
    type Reply = ();
}

/// The last reading published, if any.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetReading;

impl Message for GetReading {
    const NAME: &'static str = "hvac.sensor.get_reading";
    type Reply = Option<Reading>;
}

/// Timer tick: measure, and publish the temperature if it changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample;

impl Message for Sample {
    const NAME: &'static str = "hvac.sensor.sample";
    type Reply = ();
}

/// How often the sensor samples, and what it last published. This is the
/// persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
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

impl<C, R> LocalDispatch<C, R> for Sensor
where
    C: Persist
        + Activation<Interface = SensorApi>
        + LocalForKey<HvacBusApi, ReadTemperature>
        + LocalMessenger<TopicApi<Telemetry>, Publish<Telemetry>>
        + LocalOnSilo<TimerApi<SensorApi>, Start<SensorApi>>
        + LocalOnSilo<TimerApi<SensorApi>, Stop>,
    R: Respond<StartSampling>
        + Respond<StopSampling>
        + Respond<GetReading>
        + Respond<Sample>
        + Respond<Activated>,
{
    fn access(request: &SensorRequest) -> Access {
        match request {
            SensorRequest::GetReading(_) => Access::Read,
            SensorRequest::StartSampling(_)
            | SensorRequest::StopSampling(_)
            | SensorRequest::Sample(_)
            | SensorRequest::Activated(_) => Access::Write,
        }
    }

    fn activated() -> Option<SensorRequest> {
        Some(runtime::activated().into())
    }

    async fn dispatch(
        &mut self,
        request: SensorRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), DeviceError> {
        match request {
            SensorRequest::StartSampling(msg) => {
                self.handle(msg, cx).await?;
                Respond::<StartSampling>::respond(responder, ());
            }
            SensorRequest::StopSampling(msg) => {
                self.handle(msg, cx).await?;
                Respond::<StopSampling>::respond(responder, ());
            }
            SensorRequest::Sample(msg) => {
                self.handle(msg, cx).await?;
                Respond::<Sample>::respond(responder, ());
            }
            SensorRequest::Activated(msg) => {
                self.handle(msg, cx).await?;
                Respond::<Activated>::respond(responder, ());
            }
            SensorRequest::GetReading(msg) => {
                let reading = LocalQuery::query(&*self, msg, cx).await?;
                Respond::<GetReading>::respond(responder, reading);
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: SensorRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), DeviceError>, SensorRequest> {
        match request {
            SensorRequest::GetReading(msg) => Ok(LocalQuery::query(self, msg, cx)
                .await
                .map(|reading| Respond::<GetReading>::respond(responder, reading))),
            write @ (SensorRequest::StartSampling(_)
            | SensorRequest::StopSampling(_)
            | SensorRequest::Sample(_)
            | SensorRequest::Activated(_)) => Err(write),
        }
    }
}
