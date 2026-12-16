//! A turso store hosted by silos: devices of the example retire, reload
//! their power from SQLite and re-apply it to their unit, and grains of
//! different types save at once through one database grain.

extern crate alloc;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;
use std::sync::mpsc;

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
use example_cloud_to_things::edge::HvacBus;
use example_cloud_to_things::edge::POWER_REGISTER;
use futures_executor::ThreadPool;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Respond;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TimerApi;
use teatro_silo::Awaiting;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;
use teatro_silo::shared;
use teatro_std::Local;
use teatro_std::LocalPool;
use teatro_std::Threads;
use teatro_std::Timers;
use teatro_std::block_on;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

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
    databases: Host<DatabaseApi, Self>,
    buses: Host<HvacBusApi, Self>,
    timers: Host<TimerApi<DeviceApi>, Self>,
    settings: Host<DeviceSettingsApi, Self>,
}

impl Silo for Edge {
    type Binding = Local;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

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

impl Route<DatabaseApi> for Edge {
    fn host(&self) -> &Host<DatabaseApi, Self> {
        &self.databases
    }
}

impl Route<HvacBusApi> for Edge {
    fn host(&self) -> &Host<HvacBusApi, Self> {
        &self.buses
    }
}

impl Route<DeviceSettingsApi> for Edge {
    fn host(&self) -> &Host<DeviceSettingsApi, Self> {
        &self.settings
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
    M: Message<Reply: Send>,
    DeviceApi: Accepts<M>,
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
    let database = pool
        .run_until(Database::memory(&DatabaseConfig::default()))
        .unwrap();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding: Local::new(pool.spawner()),
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        devices: local::host_virtual::<Device, _>(
            &mut boot,
            HostConfig::builder().idle(Some(IDLE)).build(),
        ),
        store: local::pin_all(&mut boot, HostConfig::default(), store.grain::<Device>()),
        databases: local::pin_all(&mut boot, HostConfig::default(), database),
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

/// Which fruit a [`Tally`] counts: each kind is its own grain type.
trait Fruit: 'static {
    const NAME: &'static str;
}

enum Apples {}

impl Fruit for Apples {
    const NAME: &'static str = "test.apples";
}

enum Pears {}

impl Fruit for Pears {
    const NAME: &'static str = "test.pears";
}

struct TallyApi<F>(PhantomData<fn() -> F>);

impl<F: Fruit> GrainInterface for TallyApi<F> {
    const NAME: &'static str = F::NAME;
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = TallyRequest;
    type Placement = Anywhere;
}

enum TallyRequest {
    Add(Add),
}

/// Count `n` more; the reply is the new total.
struct Add(u64);

impl Message for Add {
    const NAME: &'static str = "test.tally.add";
    type Reply = u64;
}

impl From<Add> for TallyRequest {
    fn from(msg: Add) -> Self {
        Self::Add(msg)
    }
}

impl<F: Fruit> Accepts<Add> for TallyApi<F> {}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Tally<F> {
    total: u64,
    #[serde(skip)]
    fruit: PhantomData<fn() -> F>,
}

impl<F> Default for Tally<F> {
    fn default() -> Self {
        Self {
            total: 0,
            fruit: PhantomData,
        }
    }
}

impl<F: Fruit> Grain for Tally<F> {
    type Interface = TallyApi<F>;
    type Error = Infallible;
}

impl<F: Fruit> Virtual for Tally<F> {}

impl<F: Fruit, C, R: Respond<Add> + Send> Dispatch<C, R> for Tally<F> {
    fn access(_: &TallyRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        TallyRequest::Add(Add(n)): TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.total += n;
        Respond::<Add>::respond(responder, self.total);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TallyRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TallyRequest>> + Send {
        ready(Err(request))
    }
}

struct Orchard {
    binding: Threads,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    apples: Host<TallyApi<Apples>, Self>,
    pears: Host<TallyApi<Pears>, Self>,
    stored_apples: Host<StoreApi<Tally<Apples>>, Self>,
    stored_pears: Host<StoreApi<Tally<Pears>>, Self>,
    databases: Host<DatabaseApi, Self>,
}

impl Silo for Orchard {
    type Binding = Threads;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Threads {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

macro_rules! routes {
    ($silo:ty { $($interface:ty => $field:ident),* $(,)? }) => {
        $(
            impl Route<$interface> for $silo {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes!(Orchard {
    SpawnApi<SendTask> => spawner,
    TallyApi<Apples> => apples,
    TallyApi<Pears> => pears,
    StoreApi<Tally<Apples>> => stored_apples,
    StoreApi<Tally<Pears>> => stored_pears,
    DatabaseApi => databases,
});

#[expect(clippy::expect_used, reason = "a failed setup fails the test")]
fn orchard(idle: Option<Duration>) -> Client<Orchard> {
    let database = block_on(Database::memory(&DatabaseConfig::default())).expect("a database");
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let silo: &'static Orchard = Box::leak(Box::new(Orchard {
        binding: Threads::new(ThreadPool::new().expect("a thread pool")),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        apples: shared::host_virtual::<Tally<Apples>, _>(
            &mut boot,
            HostConfig::builder().idle(idle).build(),
        ),
        pears: shared::host_virtual::<Tally<Pears>, _>(
            &mut boot,
            HostConfig::builder().idle(idle).build(),
        ),
        stored_apples: shared::pin_all(&mut boot, HostConfig::default(), store.grain()),
        stored_pears: shared::pin_all(&mut boot, HostConfig::default(), store.grain()),
        databases: shared::pin_all(&mut boot, HostConfig::default(), database),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    Client::new(silo)
}

#[expect(clippy::expect_used, reason = "an undelivered request fails the test")]
fn add<F: Fruit>(client: Client<Orchard>, key: u32, n: u64) -> Awaiting<Orchard, u64>
where
    Orchard: Route<TallyApi<F>>,
{
    let sent = client.request(&GrainId::<TallyApi<F>>::new(key), Add(n));
    block_on(sent).map_err(|_| NoReply).expect("delivered")
}

fn tally_concurrently(client: Client<Orchard>) {
    const KEYS: u32 = 16;
    const ROUNDS: u64 = 8;
    let mut apples = Vec::new();
    let mut pears = Vec::new();
    for _ in 0..ROUNDS {
        for key in 0..KEYS {
            apples.push(add::<Apples>(client, key, 1));
            pears.push(add::<Pears>(client, key, 2));
        }
    }
    let apples: Vec<_> = apples.into_iter().map(|a| block_on(a.reply())).collect();
    let pears: Vec<_> = pears.into_iter().map(|p| block_on(p.reply())).collect();
    assert!(apples.iter().all(Result::is_ok), "{apples:?}");
    assert!(pears.iter().all(Result::is_ok), "{pears:?}");

    for key in 0..KEYS {
        assert_eq!(block_on(add::<Apples>(client, key, 0).reply()), Ok(ROUNDS));
        assert_eq!(
            block_on(add::<Pears>(client, key, 0).reply()),
            Ok(2 * ROUNDS)
        );
    }
}

#[test]
fn grains_of_two_types_save_at_once_through_one_database_grain() {
    tally_concurrently(orchard(None));
}

#[test]
fn activations_retiring_on_many_threads_lose_no_saves() {
    tally_concurrently(orchard(Some(Duration::from_millis(1))));
}
