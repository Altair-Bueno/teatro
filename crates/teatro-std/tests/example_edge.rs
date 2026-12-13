//! The edge grains of the example on the local pool binding: a device next
//! to its bus, with a timer that reads the unit back.

extern crate alloc;

use alloc::rc::Rc;
use core::cell::RefCell;
use core::future::{Future, ready};
use core::time::Duration;

use embedded_hal_async::i2c::{ErrorKind, ErrorType, I2c, Operation};
use example_cloud_to_things::api::{DeviceApi, DeviceId, GetPower, HvacBusApi, Power, SetPower};
use example_cloud_to_things::edge::{Device, HvacBus, POWER_REGISTER, VERIFY_AFTER};
use teatro::system::{Load, SpawnApi, StoreApi, TimerApi};
use teatro::{GrainId, NoReply, Undelivered};
use teatro_silo::{Boot, Client, Host, HostConfig, LocalTask, Route, Silo, SiloConfig, local};
use teatro_std::{Local, LocalPool, MemoryStore, Timers};

/// An I2C register file standing in for the HVAC unit.
#[derive(Clone)]
struct Registers(Rc<RefCell<[u8; 256]>>);

impl Default for Registers {
    fn default() -> Self {
        Self(Rc::new(RefCell::new([0; 256])))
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
}

const DEVICE: DeviceId = DeviceId(3);

fn edge(pool: &LocalPool, unit: &Registers) -> Client<Edge> {
    let mut boot = Boot::new();
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding: Local::new(pool.spawner()),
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
            [(DEVICE, HvacBus::new(unit.clone(), 0x42))],
        ),
        timers: local::pin_all(
            &mut boot,
            HostConfig::default(),
            Timers::<DeviceApi>::default(),
        ),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    Client::new(silo)
}

async fn power(client: Client<Edge>, device: DeviceId) -> Result<Option<Power>, NoReply> {
    let awaiting = client
        .request(&GrainId::<DeviceApi>::new(device), GetPower)
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

async fn switch(client: Client<Edge>, device: DeviceId, to: Power) -> Result<(), NoReply> {
    let awaiting = client
        .request(&GrainId::<DeviceApi>::new(device), SetPower(to))
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

#[test]
fn a_device_switches_its_unit_and_remembers_the_power() {
    let mut pool = LocalPool::new();
    let unit = Registers::default();
    let client = edge(&pool, &unit);
    pool.run_until(async {
        assert_eq!(power(client, DEVICE).await, Ok(None));
        assert_eq!(switch(client, DEVICE, Power::On).await, Ok(()));
        assert_eq!(power(client, DEVICE).await, Ok(Some(Power::On)));
    });
    assert_eq!(unit.0.borrow()[usize::from(POWER_REGISTER)], 1);
}

#[test]
fn a_device_without_a_bus_on_this_silo_is_never_activated() {
    let mut pool = LocalPool::new();
    let client = edge(&pool, &Registers::default());
    let elsewhere = GrainId::<DeviceApi>::new(DeviceId(4));
    let undelivered = client.post(&elsewhere, SetPower(Power::On));
    assert_eq!(
        undelivered.map_err(Undelivered::into_message),
        Err(SetPower(Power::On))
    );
    let stored = pool.run_until(async {
        let store = GrainId::<StoreApi<Device>>::new(elsewhere);
        client.request(&store, Load::new()).unwrap().reply().await
    });
    assert!(matches!(stored, Ok(None)), "nothing was stored");
}

#[test]
fn the_read_back_timer_restores_a_unit_that_drifted() {
    let mut pool = LocalPool::new();
    let unit = Registers::default();
    let client = edge(&pool, &unit);
    let silo_binding = Local::new(pool.spawner());
    pool.run_until(async {
        assert_eq!(switch(client, DEVICE, Power::On).await, Ok(()));
        unit.0.borrow_mut()[usize::from(POWER_REGISTER)] = 0;
        teatro_silo::Binding::sleep(&silo_binding, VERIFY_AFTER + Duration::from_millis(300)).await;
    });
    assert_eq!(unit.0.borrow()[usize::from(POWER_REGISTER)], 1);
}
