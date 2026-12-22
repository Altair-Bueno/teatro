//! The rules of the edge grains, each turn run on a stage that hosts the
//! device's bus and the silo's settings.

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use cloud_to_things_edge::api::DeviceId;
use cloud_to_things_edge::api::GetPower;
use cloud_to_things_edge::api::GetReading;
use cloud_to_things_edge::api::HvacBusApi;
use cloud_to_things_edge::api::Power;
use cloud_to_things_edge::api::ReadPower;
use cloud_to_things_edge::api::Reading;
use cloud_to_things_edge::api::Sample;
use cloud_to_things_edge::api::SensorApi;
use cloud_to_things_edge::api::SetPower;
use cloud_to_things_edge::api::StartSampling;
use cloud_to_things_edge::api::StopSampling;
use cloud_to_things_edge::api::Telemetry;
use cloud_to_things_edge::api::UnitFault;
use cloud_to_things_edge::api::WritePower;
use cloud_to_things_edge::device::ConfiguredDevices;
use cloud_to_things_edge::device::Device;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge::device::DeviceError;
use cloud_to_things_edge::device::HvacBus;
use cloud_to_things_edge::device::TEMPERATURE_REGISTER;
use cloud_to_things_edge::device::VERIFY_REMINDER;
use cloud_to_things_edge::sensor::SAMPLE_TIMER;
use cloud_to_things_edge::sensor::Sensor;
use embedded_hal_async::i2c::ErrorKind;
use embedded_hal_async::i2c::ErrorType;
use embedded_hal_async::i2c::I2c;
use embedded_hal_async::i2c::Operation;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Persistence;
use teatro::runtime::activated;
use teatro::system::Publish;
use teatro::system::Schedule;
use teatro::system::Stop;
use teatro::system::TimerApi;
use teatro::system::TopicApi;
use teatro::testing::Stage;

/// An I2C register file standing in for the HVAC unit.
struct Registers([u8; 256]);

impl Registers {
    /// A unit that measures `celsius`.
    fn measuring(celsius: i8) -> Self {
        let mut registers = [0; 256];
        registers[usize::from(TEMPERATURE_REGISTER)] = celsius.cast_unsigned();
        Self(registers)
    }
}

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

/// Address of the unit on its bus.
const UNIT: u8 = 0x42;

const KITCHEN: DeviceId = DeviceId(9);

/// The read-back delay the edge silo is configured with.
const READ_BACK: Duration = Duration::from_secs(3);

/// A grain of the kitchen, next to a unit whose registers are `registers`,
/// on a silo that reads units back after [`READ_BACK`].
fn kitchen<G: teatro::Grain<Interface: GrainInterface<Key = DeviceId>> + Default>(
    registers: Registers,
) -> Stage<G> {
    let mut stage = Stage::new(KITCHEN);
    stage.hosts(KITCHEN, HvacBus::new(registers, UNIT)).hosts(
        (),
        ConfiguredDevices(DeviceConfig::builder().verify_after(READ_BACK).build()),
    );
    stage
}

/// The power the unit reports, asked as the test.
fn unit<G: teatro::Grain>(stage: &mut Stage<G>) -> Result<Result<Power, UnitFault>, CallError> {
    stage.ask::<HvacBusApi, _>(&KITCHEN, ReadPower)
}

/// Switch the unit behind the grain's back, as a reboot would.
fn force_unit<G: teatro::Grain>(stage: &mut Stage<G>, power: Power) {
    let written = stage.ask::<HvacBusApi, _>(&KITCHEN, WritePower { power });
    assert_eq!(written, Ok(Ok(())));
}

#[test]
fn a_device_switches_its_unit_and_sets_a_read_back_reminder() {
    let mut stage = kitchen::<Device>(Registers([0; 256]));

    stage
        .on(SetPower { power: Power::On })
        .sets_reminder(VERIFY_REMINDER, Schedule::Once(READ_BACK))
        .replies(())
        .run();

    assert_eq!(unit(&mut stage), Ok(Ok(Power::On)));
}

#[test]
fn a_device_reading_back_restores_a_unit_that_drifted() {
    let mut stage = kitchen::<Device>(Registers([0; 256]));
    stage
        .on(SetPower { power: Power::On })
        .sets_reminder(VERIFY_REMINDER, Schedule::Once(READ_BACK))
        .run();
    force_unit(&mut stage, Power::Off);

    stage.fire(VERIFY_REMINDER).run();

    assert_eq!(unit(&mut stage), Ok(Ok(Power::On)));
    stage.on(GetPower).replies(Some(Power::On)).run();
}

#[test]
fn an_activated_device_reapplies_its_stored_power() {
    let mut stage = kitchen::<Device>(Registers([0; 256]));
    stage
        .on(SetPower { power: Power::On })
        .accepts(|_| true)
        .run();
    force_unit(&mut stage, Power::Off);

    stage.deliver(activated()).replies(()).run();

    assert_eq!(unit(&mut stage), Ok(Ok(Power::On)));
}

#[test]
fn a_device_fails_when_the_unit_reports_garbage() {
    let mut stage = kitchen::<Device>(Registers([0; 256]));
    stage
        .on(SetPower { power: Power::On })
        .sets_reminder(VERIFY_REMINDER, Schedule::Once(READ_BACK))
        .run();
    stage.hosts(KITCHEN, HvacBus::new(Registers([0xff; 256]), UNIT));

    stage
        .fire(VERIFY_REMINDER)
        .fails(DeviceError::Unit(UnitFault::InvalidReading))
        .persists(Persistence::Save)
        .run();
}

#[test]
fn a_sensor_publishes_a_new_temperature_and_skips_the_save_of_an_unchanged_one() {
    let mut stage = kitchen::<Sensor>(Registers::measuring(21));
    let telemetry = GrainId::<TopicApi<Telemetry>>::new(KITCHEN);
    let first = Reading {
        revision: 1,
        celsius: 21,
    };
    let second = Reading {
        revision: 2,
        celsius: 22,
    };

    stage
        .on(Sample)
        .sends(&telemetry, Publish(first))
        .persists(Persistence::Save)
        .run();
    stage.on(Sample).persists(Persistence::Skip).run();
    stage.hosts(KITCHEN, HvacBus::new(Registers::measuring(22), UNIT));
    stage.on(Sample).sends(&telemetry, Publish(second)).run();

    stage.on(GetReading).replies(Some(second)).run();
}

#[test]
fn a_sensor_samples_on_a_timer_until_it_is_stopped() {
    let mut stage = kitchen::<Sensor>(Registers::measuring(21));
    let timer = (stage.grain_id().clone(), SAMPLE_TIMER);
    let every = Duration::from_secs(10);

    stage
        .on(StartSampling { every })
        .starts_timer(SAMPLE_TIMER, Duration::ZERO, Some(every))
        .replies(())
        .run();

    stage
        .on(StopSampling)
        .calls_local::<TimerApi<SensorApi>, _>(&timer, Stop, Ok(()))
        .replies(())
        .run();
}

#[test]
fn an_activated_sensor_samples_again_only_if_it_was_sampling() {
    let mut idle = kitchen::<Sensor>(Registers::measuring(21));
    idle.deliver(activated()).replies(()).run();

    let mut sampling = kitchen::<Sensor>(Registers::measuring(21));
    let every = Duration::from_secs(10);
    sampling.on(StartSampling { every }).accepts(|_| true).run();
    sampling
        .deliver(activated())
        .starts_timer(SAMPLE_TIMER, Duration::ZERO, Some(every))
        .replies(())
        .run();
}
