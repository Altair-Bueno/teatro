//! A turso store hosted by silos: grains retire and reload from SQLite, and
//! grains of different types save at once through one database grain.

extern crate alloc;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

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
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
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
    Turns(Turns),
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

/// Ask how many requests this activation has handled, this one included.
struct Turns;

impl Message for Turns {
    const NAME: &'static str = "test.tally.turns";
    type Reply = u64;
}

impl From<Turns> for TallyRequest {
    fn from(msg: Turns) -> Self {
        Self::Turns(msg)
    }
}

impl<F: Fruit> Accepts<Turns> for TallyApi<F> {}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
struct Tally<F> {
    total: u64,
    #[serde(skip)]
    turns: u64,
    #[serde(skip)]
    fruit: PhantomData<fn() -> F>,
}

impl<F> Default for Tally<F> {
    fn default() -> Self {
        Self {
            total: 0,
            turns: 0,
            fruit: PhantomData,
        }
    }
}

impl<F: Fruit> Grain for Tally<F> {
    type Interface = TallyApi<F>;
    type Error = Infallible;
}

impl<F: Fruit> Virtual for Tally<F> {}

impl<F> Tally<F> {
    fn answer<R: Respond<Add> + Respond<Turns>>(
        &mut self,
        request: &TallyRequest,
        responder: &mut R,
    ) {
        self.turns += 1;
        match *request {
            TallyRequest::Add(Add(n)) => {
                self.total += n;
                Respond::<Add>::respond(responder, self.total);
            }
            TallyRequest::Turns(Turns) => Respond::<Turns>::respond(responder, self.turns),
        }
    }
}

impl<F: Fruit, C, R: Respond<Add> + Respond<Turns>> Dispatch<C, R> for Tally<F> {
    fn access(_: &TallyRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.answer(&request, responder);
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

impl<F: Fruit, C, R: Respond<Add> + Respond<Turns>> LocalDispatch<C, R> for Tally<F> {
    fn access(_: &TallyRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: TallyRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.answer(&request, responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: TallyRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, TallyRequest>> {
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

struct Grove {
    binding: Local,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    apples: Host<TallyApi<Apples>, Self>,
    stored_apples: Host<StoreApi<Tally<Apples>>, Self>,
    databases: Host<DatabaseApi, Self>,
}

impl Silo for Grove {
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

routes!(Grove {
    SpawnApi<LocalTask> => spawner,
    TallyApi<Apples> => apples,
    StoreApi<Tally<Apples>> => stored_apples,
    DatabaseApi => databases,
});

async fn ask<M>(client: Client<Grove>, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send>,
    TallyApi<Apples>: Accepts<M>,
{
    let awaiting = client
        .request_local(&GrainId::<TallyApi<Apples>>::new(1), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

#[test]
fn a_retired_grain_on_a_local_silo_reloads_from_sqlite() {
    const IDLE: Duration = Duration::from_millis(100);
    let mut pool = LocalPool::new();
    let database = pool
        .run_until(Database::memory(&DatabaseConfig::default()))
        .unwrap();
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let silo: &'static Grove = Box::leak(Box::new(Grove {
        binding: Local::new(pool.spawner()),
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        apples: local::host_virtual::<Tally<Apples>, _>(
            &mut boot,
            HostConfig::builder().idle(Some(IDLE)).build(),
        ),
        stored_apples: local::pin_all(&mut boot, HostConfig::default(), store.grain()),
        databases: local::pin_all(&mut boot, HostConfig::default(), database),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let client = Client::new(silo);

    pool.run_until(async {
        assert_eq!(ask(client, Add(2)).await, Ok(2));
        silo.binding().sleep(IDLE * 3).await;
        assert_eq!(ask(client, Turns).await, Ok(1), "a new activation");
        assert_eq!(ask(client, Add(3)).await, Ok(5));
    });
}
