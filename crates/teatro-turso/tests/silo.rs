//! A turso store hosted by a silo: devices of the example retire, reload
//! their power from SQLite and re-apply it to their unit.

extern crate alloc;

use alloc::rc::Rc;
use core::cell::RefCell;
use core::future::{Future, ready};
use core::time::Duration;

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

#[derive(Clone)]
struct Registers(Rc<RefCell<[u8; 256]>>);

impl Registers {
    fn power(&self) -> u8 {
        self.0.borrow()[usize::from(POWER_REGISTER)]
    }

    fn force(&self, value: u8) {
        self.0.borrow_mut()[usize::from(POWER_REGISTER)] = value;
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
        let mut registers = self.0.borrow_mut();
        let mut cursor = 0;
        for operation in operations {
            match operation {
                Operation::Write([register, values @ ..]) => {
                    cursor = usize::from(*register);
                    for value in values {
                        registers[cursor] = *value;
                        cursor += 1;
                    }
                }
                Operation::Write([]) => {}
                Operation::Read(buffer) => {
                    let len = buffer.len();
                    buffer.copy_from_slice(&registers[cursor..cursor + len]);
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
        .request(&GrainId::<DeviceApi>::new(DEVICE), msg)
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

#[test]
fn a_retired_device_reloads_its_power_from_sqlite_and_reapplies_it() {
    let mut pool = LocalPool::new();
    let unit = Registers(Rc::new(RefCell::new([0; 256])));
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
            [(DEVICE, HvacBus::new(unit.clone(), 0x42))],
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
        assert_eq!(unit.power(), 1);
        silo.binding().sleep(IDLE * 3).await;
        unit.force(0);
        assert_eq!(ask(client, GetPower).await, Ok(Some(Power::On)));
    });
    assert_eq!(unit.power(), 1, "Activated re-applied the stored power");
}
