//! A turso store hosted by a silo: devices of the example retire, reload
//! their power from SQLite and re-apply it to their unit.

extern crate alloc;

use core::future::{Future, ready};
use core::time::Duration;
use std::sync::mpsc;

use embedded_hal_async::i2c::{ErrorKind, ErrorType, I2c, Operation};
use example_cloud_to_things::api::{DeviceApi, DeviceId, GetPower, HvacBusApi, Power, SetPower};
use example_cloud_to_things::edge::{Device, HvacBus, POWER_REGISTER};
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::runtime::{Codec, Decode, Encode};
use teatro::system::{SpawnApi, StoreApi, TimerApi};
use teatro::{GrainId, Message, NoReply};
use teatro_silo::{
    Binding as _, Boot, Client, Host, HostConfig, LocalTask, Route, Silo, SiloConfig, local,
};
use teatro_std::{Local, LocalPool, Timers};
use teatro_turso::{TursoConfig, TursoStore};

struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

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
    binding: Local,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    devices: Host<DeviceApi, Self>,
    store: Host<StoreApi<Device>, Self>,
    buses: Host<HvacBusApi, Self>,
    timers: Host<TimerApi<DeviceApi>, Self>,
}

impl Silo for Edge {
    type Binding = Local;
    type Config = SiloConfig;

    fn binding(&self) -> &Local {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl Route<SpawnApi<LocalTask>> for Edge {
    fn host(&self) -> &Host<SpawnApi<LocalTask>, Self> {
        &self.spawner
    }
}

impl Route<DeviceApi> for Edge {
    fn host(&self) -> &Host<DeviceApi, Self> {
        &self.devices
    }
}

impl Route<StoreApi<Device>> for Edge {
    fn host(&self) -> &Host<StoreApi<Device>, Self> {
        &self.store
    }
}

impl Route<HvacBusApi> for Edge {
    fn host(&self) -> &Host<HvacBusApi, Self> {
        &self.buses
    }
}

impl Route<TimerApi<DeviceApi>> for Edge {
    fn host(&self) -> &Host<TimerApi<DeviceApi>, Self> {
        &self.timers
    }
}

const DEVICE: DeviceId = DeviceId(3);
const IDLE: Duration = Duration::from_millis(100);

async fn ask<M>(client: Client<Edge>, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message,
    DeviceApi: teatro::Accepts<M>,
{
    let awaiting = client
        .request_local(&GrainId::<DeviceApi>::new(DEVICE), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

#[test]
fn a_retired_device_reloads_its_power_from_sqlite_and_reapplies_it() {
    let mut pool = LocalPool::new();
    let (registers, unit) = hvac_unit();
    let store = pool
        .run_until(TursoStore::memory(Postcard, TursoConfig::default()))
        .unwrap();
    let mut boot = Boot::new();
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding: Local::new(pool.spawner()),
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        devices: local::host_virtual::<Device, _>(
            &mut boot,
            HostConfig::builder().idle(Some(IDLE)).build(),
        ),
        store: local::pin_all(
            &mut boot,
            HostConfig::default(),
            store.grain::<Device>().unwrap(),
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
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let client = Client::new(silo);

    pool.run_until(async {
        assert_eq!(ask(client, SetPower(Power::On)).await, Ok(()));
        assert_eq!(unit.writes(), [1]);
        silo.binding().sleep(IDLE * 3).await;
        unit.drift(0);
        assert_eq!(ask(client, GetPower).await, Ok(Some(Power::On)));
    });
    assert_eq!(unit.writes(), [1], "Activated re-applied the stored power");
}
