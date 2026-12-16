//! The edge grains of the example on the embassy binding: a device next
//! to its bus, with a timer that reads the unit back.

extern crate alloc;

use alloc::boxed::Box;
use core::future::Future;
use core::future::ready;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::sync::mpsc::{self};

use embassy_executor::Executor;
use embassy_executor::Spawner;
use embedded_hal_async::i2c::ErrorKind;
use embedded_hal_async::i2c::ErrorType;
use embedded_hal_async::i2c::I2c;
use embedded_hal_async::i2c::Operation;
use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::DeviceSettingsApi;
use example_cloud_to_things::api::GetPower;
use example_cloud_to_things::api::HvacBusApi;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::api::SetPower;
use example_cloud_to_things::edge::ConfiguredDevices;
use example_cloud_to_things::edge::Device;
use example_cloud_to_things::edge::DeviceConfig;
use example_cloud_to_things::edge::DeviceSettings as _;
use example_cloud_to_things::edge::HvacBus;
use example_cloud_to_things::edge::POWER_REGISTER;
use futures_executor::block_on;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::GrainId;
use teatro::NoReply;
use teatro::Undelivered;
use teatro::system::Load;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TimerApi;
use teatro_embassy::Embassy;
use teatro_embassy::MemoryStore;
use teatro_embassy::Tasks;
use teatro_embassy::Timers;
use teatro_embassy::drive;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Route;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;

/// What the unit saw happen to its power register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    Wrote(u8),
    Read(u8),
}

/// An I2C register file standing in for the HVAC unit. It reports every
/// access to the power register on `seen`, and before each transaction
/// applies the `(register, value)` pairs injected on `drift`.
struct Unit {
    registers: [u8; 256],
    seen: Sender<Seen>,
    drift: Receiver<(u8, u8)>,
}

/// The test's side of a [`Unit`].
struct Probe {
    seen: Receiver<Seen>,
    drift: Sender<(u8, u8)>,
}

impl Probe {
    fn seen(&self) -> Vec<Seen> {
        self.seen.try_iter().collect()
    }
}

fn unit() -> (Unit, Probe) {
    let (seen, observed) = mpsc::channel();
    let (drift, drifts) = mpsc::channel();
    let unit = Unit {
        registers: [0; 256],
        seen,
        drift: drifts,
    };
    let probe = Probe {
        seen: observed,
        drift,
    };
    (unit, probe)
}

impl ErrorType for Unit {
    type Error = ErrorKind;
}

impl I2c for Unit {
    fn transaction(
        &mut self,
        _: u8,
        operations: &mut [Operation<'_>],
    ) -> impl Future<Output = Result<(), ErrorKind>> {
        for (register, value) in self.drift.try_iter() {
            self.registers[usize::from(register)] = value;
        }
        let power = usize::from(POWER_REGISTER);
        let mut cursor = 0;
        for operation in operations {
            match operation {
                Operation::Write([register, values @ ..]) => {
                    cursor = usize::from(*register);
                    for value in values {
                        self.registers[cursor] = *value;
                        if cursor == power {
                            let _ = self.seen.send(Seen::Wrote(*value));
                        }
                        cursor += 1;
                    }
                }
                Operation::Write([]) => {}
                Operation::Read(buffer) => {
                    let len = buffer.len();
                    buffer.copy_from_slice(&self.registers[cursor..cursor + len]);
                    if (cursor..cursor + len).contains(&power) {
                        let _ = self.seen.send(Seen::Read(self.registers[power]));
                    }
                }
            }
        }
        ready(Ok(()))
    }
}

struct Edge {
    binding: Embassy,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    devices: Host<DeviceApi, Self>,
    store: Host<StoreApi<Device>, Self>,
    buses: Host<HvacBusApi, Self>,
    timers: Host<TimerApi<DeviceApi>, Self>,
    settings: Host<DeviceSettingsApi, Self>,
}

impl Silo for Edge {
    type Binding = Embassy;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Embassy {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

macro_rules! routes {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl Route<$interface> for Edge {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes! {
    SpawnApi<LocalTask> => spawner,
    DeviceApi => devices,
    StoreApi<Device> => store,
    HvacBusApi => buses,
    TimerApi<DeviceApi> => timers,
    DeviceSettingsApi => settings,
}

const DEVICE: DeviceId = DeviceId(3);

fn edge(unit: Unit) -> (&'static Edge, Tasks) {
    let (binding, tasks) = Embassy::new();
    let mut boot = Boot::new();
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        devices: local::host_virtual::<Device, _>(&mut boot, HostConfig::default()),
        store: local::pin_all(
            &mut boot,
            HostConfig::default(),
            MemoryStore::<Device>::default(),
        ),
        buses: local::pin(
            &mut boot,
            HostConfig::default(),
            [(DEVICE, HvacBus::new(unit, 0x42))],
        ),
        timers: local::pin_all(
            &mut boot,
            HostConfig::default(),
            Timers::<DeviceApi>::default(),
        ),
        settings: local::pin_all(
            &mut boot,
            HostConfig::default(),
            ConfiguredDevices(DeviceConfig::default()),
        ),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    (silo, tasks)
}

async fn power(client: Client<Edge>, device: DeviceId) -> Result<Option<Power>, NoReply> {
    let awaiting = client
        .request_local(&GrainId::<DeviceApi>::new(device), GetPower)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

async fn switch(client: Client<Edge>, device: DeviceId, to: Power) -> Result<(), NoReply> {
    let awaiting = client
        .request_local(&GrainId::<DeviceApi>::new(device), SetPower(to))
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

/// Run `test` to completion, driving the silo's activations meanwhile.
fn run<T>(tasks: Tasks, test: impl Future<Output = T>) -> T {
    match block_on(select(pin!(test), pin!(drive(tasks)))) {
        Either::Left((done, _)) => done,
        Either::Right((never, _)) => match never {},
    }
}

#[test]
fn a_device_switches_its_unit_and_remembers_the_power() {
    let (unit, probe) = unit();
    let (silo, tasks) = edge(unit);
    let client = Client::new(silo);
    run(tasks, async {
        assert_eq!(power(client, DEVICE).await, Ok(None));
        assert_eq!(switch(client, DEVICE, Power::On).await, Ok(()));
        assert_eq!(power(client, DEVICE).await, Ok(Some(Power::On)));
    });
    assert_eq!(probe.seen(), [Seen::Wrote(1)]);
}

#[test]
fn a_device_without_a_bus_on_this_silo_is_never_activated() {
    let (unit, probe) = unit();
    let (silo, tasks) = edge(unit);
    let client = Client::new(silo);
    let elsewhere = GrainId::<DeviceApi>::new(DeviceId(4));
    let undelivered = block_on(client.post_local(&elsewhere, SetPower(Power::On)));
    assert_eq!(
        undelivered.map_err(Undelivered::into_message),
        Err(SetPower(Power::On))
    );
    let stored = run(tasks, async {
        let store = GrainId::<StoreApi<Device>>::new(elsewhere);
        client
            .request_local(&store, Load::new())
            .await
            .unwrap()
            .reply()
            .await
    });
    assert!(matches!(stored, Ok(None)), "nothing was stored");
    assert_eq!(probe.seen(), [], "the unit was never touched");
}

async fn drift_and_wait(silo: &'static Edge, drift: Sender<(u8, u8)>) {
    assert_eq!(switch(Client::new(silo), DEVICE, Power::On).await, Ok(()));
    assert!(drift.send((POWER_REGISTER, 0)).is_ok(), "the unit is gone");
    silo.binding()
        .sleep(DeviceConfig::default().verify_after() + Duration::from_millis(300))
        .await;
}

/// Switched on, read back as off after the drift, then switched on again.
const RESTORED: [Seen; 3] = [Seen::Wrote(1), Seen::Read(0), Seen::Wrote(1)];

#[test]
fn the_read_back_timer_restores_a_unit_that_drifted() {
    let (unit, probe) = unit();
    let (silo, tasks) = edge(unit);
    run(tasks, drift_and_wait(silo, probe.drift.clone()));
    assert_eq!(probe.seen(), RESTORED);
}

#[embassy_executor::task]
async fn driver(tasks: Tasks) -> ! {
    drive(tasks).await
}

#[embassy_executor::task]
async fn scenario(test: Pin<Box<dyn Future<Output = ()>>>, done: Sender<()>) {
    test.await;
    assert!(done.send(()).is_ok(), "the executor stopped waiting");
}

#[test]
fn the_read_back_timer_runs_on_an_embassy_executor() {
    let seen = std::thread::spawn(|| {
        let (unit, probe) = unit();
        let (silo, tasks) = edge(unit);
        let (done, finished) = mpsc::channel();
        let executor: &'static mut Executor = Box::leak(Box::new(Executor::new()));
        let test = Box::pin(drift_and_wait(silo, probe.drift.clone()));
        executor.run_until(
            |spawner: Spawner| {
                spawner.spawn(driver(tasks).unwrap());
                spawner.spawn(scenario(test, done).unwrap());
            },
            || finished.try_recv().is_ok(),
        );
        probe.seen()
    })
    .join()
    .unwrap();
    assert_eq!(seen, RESTORED);
}
