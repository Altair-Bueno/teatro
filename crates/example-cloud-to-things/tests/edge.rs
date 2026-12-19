//! The rules of the edge grains, each turn run against a stub context.

use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use embedded_hal_async::i2c::ErrorKind;
use embedded_hal_async::i2c::ErrorType;
use embedded_hal_async::i2c::I2c;
use embedded_hal_async::i2c::Operation;
use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::DeviceSettingsApi;
use example_cloud_to_things::api::GetPower;
use example_cloud_to_things::api::GetVerifyAfter;
use example_cloud_to_things::api::HvacBusApi;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::api::ReadPower;
use example_cloud_to_things::api::SetPower;
use example_cloud_to_things::api::UnitFault;
use example_cloud_to_things::api::WritePower;
use example_cloud_to_things::edge::Device;
use example_cloud_to_things::edge::DeviceError;
use example_cloud_to_things::edge::DeviceMail;
use example_cloud_to_things::edge::HvacBus;
use example_cloud_to_things::edge::TEMPERATURE_REGISTER;
use example_cloud_to_things::edge::VERIFY_TIMER;
use example_cloud_to_things::edge::VerifyPower;
use example_cloud_to_things::sensor::GetReading;
use example_cloud_to_things::sensor::Sample;
use example_cloud_to_things::sensor::Sensor;
use example_cloud_to_things::sensor::SensorApi;
use example_cloud_to_things::telemetry::Reading;
use example_cloud_to_things::telemetry::Telemetry;
use teatro::Accepts;
use teatro::Activation;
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
use teatro::Undelivered;
use teatro::runtime::activated;
use teatro::system::Publish;
use teatro::system::Start;
use teatro::system::TimerApi;
use teatro::system::TopicApi;

/// Every stub resolves immediately, so one poll finishes a turn.
#[expect(clippy::panic, reason = "a stub that waits is a bug in this test")]
fn run<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("stub contexts never wait"),
    }
}

/// An I2C register file standing in for the HVAC unit.
struct Registers([u8; 256]);

impl ErrorType for Registers {
    type Error = ErrorKind;
}

impl I2c for Registers {
    fn transaction(
        &mut self,
        _: u8,
        operations: &mut [Operation<'_>],
    ) -> impl Future<Output = Result<(), ErrorKind>> {
        let mut cursor = 0;
        for operation in operations {
            match operation {
                Operation::Write([register, values @ ..]) => {
                    cursor = usize::from(*register);
                    for value in values {
                        self.0[cursor] = *value;
                        cursor += 1;
                    }
                }
                Operation::Write([]) => {}
                Operation::Read(buffer) => {
                    let len = buffer.len();
                    buffer.copy_from_slice(&self.0[cursor..cursor + len]);
                }
            }
        }
        ready(Ok(()))
    }
}

/// Edge silo context of one grain of interface `I` next to its device's
/// bus. It hosts the bus grain, a timer and a topic, and delivers calls to
/// them on the same thread.
struct EdgeCx<I: GrainInterface> {
    id: GrainId<I>,
    hvac: HvacBus<Registers>,
    timers: Vec<(&'static str, Duration)>,
    published: Vec<Reading>,
    persisted: Option<Persistence>,
}

impl<I: GrainInterface<Key = DeviceId>> EdgeCx<I> {
    fn new(device: DeviceId) -> Self {
        Self {
            id: GrainId::new(device),
            hvac: HvacBus::new(Registers([0; 256]), 0x42),
            timers: Vec::new(),
            published: Vec::new(),
            persisted: None,
        }
    }

    fn unit(&mut self) -> Result<Power, UnitFault> {
        let Ok(reply) = run(LocalHandle::handle(&mut self.hvac, ReadPower, &mut ()));
        reply
    }

    fn force_unit(&mut self, power: Power) -> Result<(), UnitFault> {
        let Ok(reply) = run(LocalHandle::handle(
            &mut self.hvac,
            WritePower { power },
            &mut (),
        ));
        reply
    }

    fn set_temperature(&mut self, celsius: i8) {
        let mut registers = [0; 256];
        registers[usize::from(TEMPERATURE_REGISTER)] = celsius.cast_unsigned();
        self.hvac = HvacBus::new(Registers(registers), 0x42);
    }
}

impl<I: GrainInterface> Activation for EdgeCx<I> {
    type Interface = I;

    fn id(&self) -> &GrainId<I> {
        &self.id
    }
}

impl<I, M> LocalForKey<HvacBusApi, M> for EdgeCx<I>
where
    I: GrainInterface<Placement = NextTo<HvacBusApi>>,
    M: Message,
    HvacBusApi: Accepts<M>,
    HvacBus<Registers>: LocalHandle<M, ()>,
{
    async fn call_colocated(&mut self, msg: M) -> Result<M::Reply, NoReply> {
        let Ok(reply) = LocalHandle::handle(&mut self.hvac, msg, &mut ()).await;
        Ok(reply)
    }
}

/// The read-back delay the edge silo is configured with.
const READ_BACK: Duration = Duration::from_secs(3);

impl LocalOnSilo<DeviceSettingsApi, GetVerifyAfter> for EdgeCx<DeviceApi> {
    fn call_local(
        &mut self,
        (): &(),
        _: GetVerifyAfter,
    ) -> impl Future<Output = Result<Duration, NoReply>> {
        ready(Ok(READ_BACK))
    }
}

impl LocalOnSilo<TimerApi<DeviceApi, DeviceMail>, Start<DeviceApi, DeviceMail>>
    for EdgeCx<DeviceApi>
{
    fn call_local(
        &mut self,
        (_, name): &(GrainId<DeviceApi>, &'static str),
        msg: Start<DeviceApi, DeviceMail>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.timers.push((name, msg.due));
        ready(Ok(()))
    }
}

impl Persist for EdgeCx<SensorApi> {
    fn persist(&mut self, persistence: Persistence) {
        self.persisted = Some(persistence);
    }
}

impl LocalMessenger<TopicApi<Telemetry>, Publish<Telemetry>> for EdgeCx<SensorApi> {
    fn send(
        &mut self,
        _: &GrainId<TopicApi<Telemetry>>,
        Publish(reading): Publish<Telemetry>,
    ) -> impl Future<Output = Result<(), Undelivered<Publish<Telemetry>>>> {
        self.published.push(reading);
        ready(Ok(()))
    }
}

#[test]
fn a_device_switches_its_unit_and_starts_a_read_back_timer() {
    let mut cx = EdgeCx::<DeviceApi>::new(DeviceId(9));
    let mut device = Device::default();

    run(device.handle(SetPower { power: Power::On }, &mut cx)).unwrap();

    assert_eq!(cx.unit(), Ok(Power::On));
    assert_eq!(cx.timers, [(VERIFY_TIMER, READ_BACK)]);
}

#[test]
fn a_device_reading_back_restores_a_unit_that_drifted() {
    let mut cx = EdgeCx::<DeviceApi>::new(DeviceId(9));
    let mut device = Device::default();
    run(device.handle(SetPower { power: Power::On }, &mut cx)).unwrap();
    cx.force_unit(Power::Off).unwrap();

    run(device.handle(VerifyPower, &mut cx)).unwrap();

    assert_eq!(cx.unit(), Ok(Power::On));
    let power = run(LocalQuery::query(&device, GetPower, &mut cx));
    assert_eq!(power, Ok(Some(Power::On)));
}

#[test]
fn an_activated_device_reapplies_its_stored_power() {
    let mut cx = EdgeCx::<DeviceApi>::new(DeviceId(9));
    let mut device = Device::default();
    run(device.handle(SetPower { power: Power::On }, &mut cx)).unwrap();
    cx.force_unit(Power::Off).unwrap();

    run(device.handle(activated(), &mut cx)).unwrap();

    assert_eq!(cx.unit(), Ok(Power::On));
}

#[test]
fn a_device_fails_when_the_unit_reports_garbage() {
    let mut cx = EdgeCx::<DeviceApi>::new(DeviceId(9));
    let mut device = Device::default();
    run(device.handle(SetPower { power: Power::On }, &mut cx)).unwrap();
    cx.hvac = HvacBus::new(Registers([0xff; 256]), 0x42);

    let result = run(device.handle(VerifyPower, &mut cx));

    assert_eq!(result, Err(DeviceError::Unit(UnitFault::InvalidReading)));
}

#[test]
fn a_sensor_publishes_a_new_temperature_and_skips_the_save_of_an_unchanged_one() {
    let mut cx = EdgeCx::<SensorApi>::new(DeviceId(9));
    let mut sensor = Sensor::default();
    cx.set_temperature(21);

    run(sensor.handle(Sample, &mut cx)).unwrap();
    assert_eq!(cx.persisted, None);
    run(sensor.handle(Sample, &mut cx)).unwrap();
    assert_eq!(cx.persisted, Some(Persistence::Skip));
    cx.set_temperature(22);
    run(sensor.handle(Sample, &mut cx)).unwrap();

    let first = Reading {
        revision: 1,
        celsius: 21,
    };
    let second = Reading {
        revision: 2,
        celsius: 22,
    };
    assert_eq!(cx.published, [first, second]);
    let last = run(LocalQuery::query(&sensor, GetReading, &mut cx));
    assert_eq!(last, Ok(Some(second)));
}
