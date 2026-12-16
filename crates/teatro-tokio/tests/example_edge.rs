//! The edge grains of the example on the local tokio binding: a device next
//! to its bus, with a timer that reads the unit back. Time is paused, so the
//! read-back timer fires as soon as every task waits.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::sync::mpsc;
use std::time::Instant;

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
use teatro::GrainId;
use teatro::NoReply;
use teatro::Undelivered;
use teatro::system::Load;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TimerApi;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Route;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;
use teatro_tokio::MemoryStore;
use teatro_tokio::Timers;
use teatro_tokio::TokioLocal;

/// The HVAC unit behind an I2C bus: a register file owned by the bus grain.
/// It reports every value written to the power register on `written`, and
/// applies values sent on `drift` before its next transaction, as a unit
/// changed by hand would.
struct Registers {
    values: [u8; 256],
    written: mpsc::Sender<u8>,
    drift: mpsc::Receiver<u8>,
}

/// The test's side of a [`Registers`].
struct Unit {
    written: mpsc::Receiver<u8>,
    drift: mpsc::Sender<u8>,
}

impl Unit {
    /// Values written to the power register since the last call.
    fn writes(&self) -> Vec<u8> {
        self.written.try_iter().collect()
    }

    /// Set the power register behind the bus grain's back.
    fn drift(&self, value: u8) {
        assert!(self.drift.send(value).is_ok(), "the unit is gone");
    }
}

/// A unit and the register file its bus grain owns.
fn hvac_unit() -> (Registers, Unit) {
    let (written, observed) = mpsc::channel();
    let (drift, drifted) = mpsc::channel();
    let registers = Registers {
        values: [0; 256],
        written,
        drift: drifted,
    };
    (
        registers,
        Unit {
            written: observed,
            drift,
        },
    )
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
        let power = usize::from(POWER_REGISTER);
        for value in self.drift.try_iter() {
            self.values[power] = value;
        }
        let mut cursor = 0;
        for operation in operations {
            match operation {
                Operation::Write([register, values @ ..]) => {
                    cursor = usize::from(*register);
                    for value in values {
                        self.values[cursor] = *value;
                        if cursor == power {
                            let _test_gone = self.written.send(*value);
                        }
                        cursor += 1;
                    }
                }
                Operation::Write([]) => {}
                Operation::Read(buffer) => {
                    let len = buffer.len();
                    buffer.copy_from_slice(&self.values[cursor..cursor + len]);
                }
            }
        }
        ready(Ok(()))
    }
}

struct Edge {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    devices: Host<DeviceApi, Self>,
    store: Host<StoreApi<Device>, Self>,
    buses: Host<HvacBusApi, Self>,
    timers: Host<TimerApi<DeviceApi>, Self>,
    settings: Host<DeviceSettingsApi, Self>,
}

impl Silo for Edge {
    type Binding = TokioLocal;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &TokioLocal {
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

fn edge(registers: Registers) -> (&'static Edge, Client<Edge>) {
    let mut boot = Boot::new();
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding: TokioLocal::current().unwrap(),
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
            [(DEVICE, HvacBus::new(registers, 0x42))],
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
    (silo, Client::new(silo))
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

#[tokio::test(start_paused = true)]
async fn a_device_switches_its_unit_and_remembers_the_power() {
    let (registers, unit) = hvac_unit();
    let (silo, client) = edge(registers);
    silo.binding()
        .run_until(async {
            assert_eq!(power(client, DEVICE).await, Ok(None));
            assert_eq!(switch(client, DEVICE, Power::On).await, Ok(()));
            assert_eq!(power(client, DEVICE).await, Ok(Some(Power::On)));
        })
        .await;
    assert_eq!(unit.writes(), [1]);
}

#[tokio::test(start_paused = true)]
async fn a_device_without_a_bus_on_this_silo_is_never_activated() {
    let (silo, client) = edge(hvac_unit().0);
    let elsewhere = GrainId::<DeviceApi>::new(DeviceId(4));
    let undelivered = client.post_local(&elsewhere, SetPower(Power::On)).await;
    assert_eq!(
        undelivered.map_err(Undelivered::into_message),
        Err(SetPower(Power::On))
    );
    let stored = silo
        .binding()
        .run_until(async {
            let store = GrainId::<StoreApi<Device>>::new(elsewhere);
            client
                .request_local(&store, Load::new())
                .await
                .unwrap()
                .reply()
                .await
        })
        .await;
    assert!(matches!(stored, Ok(None)), "nothing was stored");
}

#[tokio::test(start_paused = true)]
async fn the_read_back_timer_restores_a_unit_that_drifted() {
    let (registers, unit) = hvac_unit();
    let (silo, client) = edge(registers);
    let started = Instant::now();
    silo.binding()
        .run_until(async {
            assert_eq!(switch(client, DEVICE, Power::On).await, Ok(()));
            assert_eq!(unit.writes(), [1]);
            unit.drift(0);
            tokio::time::sleep(DeviceConfig::default().verify_after() + Duration::from_millis(300))
                .await;
        })
        .await;
    assert_eq!(
        unit.writes(),
        [1],
        "the read-back restored the drifted unit"
    );
    assert!(
        started.elapsed() < DeviceConfig::default().verify_after(),
        "time was paused"
    );
}
