//! A turso store hosted by silos: grains retire and reload from SQLite, and
//! grains of different types save at once through one database grain.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::future::join_all;
use serde::Deserialize;
use serde::Serialize;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::Persist;
use teatro::Persistence;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::system::Load;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_postcard::Postcard;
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
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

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

#[teatro::interface(name = F::NAME, version = 1, key = u32, placement = Anywhere)]
trait TallyApi<F: Fruit> {
    /// Count `n` more; the reply is the new total.
    #[message(name = "test.tally.add")]
    fn add(n: u64) -> u64;
    /// Ask how many requests this activation has handled, this one included.
    #[message(name = "test.tally.turns")]
    fn turns() -> u64;
    /// Delete the stored tally; the reply is the total the activation keeps.
    #[message(name = "test.tally.erase")]
    fn erase() -> u64;
}

#[derive(Serialize, Deserialize, LocalDispatch, Dispatch)]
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

duplicate! {
    [
        handle_trait;
        [LocalHandle];
        [Handle];
    ]
    impl<F: Fruit, C> handle_trait<Add, C> for Tally<F> {
        fn handle(
            &mut self,
            Add { n }: Add,
            _: &mut C,
        ) -> impl Future<Output = Result<u64, Infallible>> {
            self.turns += 1;
            self.total += n;
            ready(Ok(self.total))
        }
    }

    impl<F: Fruit, C> handle_trait<Turns, C> for Tally<F> {
        fn handle(
            &mut self,
            Turns: Turns,
            _: &mut C,
        ) -> impl Future<Output = Result<u64, Infallible>> {
            self.turns += 1;
            ready(Ok(self.turns))
        }
    }

    impl<F: Fruit, C: Persist> handle_trait<Erase, C> for Tally<F> {
        fn handle(
            &mut self,
            Erase: Erase,
            cx: &mut C,
        ) -> impl Future<Output = Result<u64, Infallible>> {
            self.turns += 1;
            cx.persist(Persistence::Clear);
            ready(Ok(self.total))
        }
    }
}

struct Orchard {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    apples: Host<TallyApi<Apples>, Self>,
    pears: Host<TallyApi<Pears>, Self>,
    stored_apples: Host<StoreApi<Tally<Apples>>, Self>,
    stored_pears: Host<StoreApi<Tally<Pears>>, Self>,
    databases: Host<DatabaseApi, Self>,
    scanned_apples: Host<ScanApi<Tally<Apples>>, Self>,
}

impl Silo for Orchard {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Orchard {
    SpawnApi<SendTask> => spawner,
    TallyApi<Apples> => apples,
    TallyApi<Pears> => pears,
    StoreApi<Tally<Apples>> => stored_apples,
    StoreApi<Tally<Pears>> => stored_pears,
    DatabaseApi => databases,
    ScanApi<Tally<Apples>> => scanned_apples,
});
teatro_silo::tasks!(Orchard {
    virtual Tally<Apples>,
    virtual Tally<Pears>,
    pinned teatro_turso::StoreGrain<Tally<Apples>, Postcard>,
    pinned teatro_turso::StoreGrain<Tally<Pears>, Postcard>,
    pinned teatro_turso::ScanGrain<Tally<Apples>, Postcard>,
    pinned Database,
});

#[expect(clippy::expect_used, reason = "a failed setup fails the test")]
async fn orchard(idle: Option<Duration>) -> Client<Orchard> {
    let database = Database::memory(&DatabaseConfig::default())
        .await
        .expect("a database");
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let silo: &'static Orchard = Box::leak(Box::new(Orchard {
        binding: Tokio::current().expect("a tokio runtime"),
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
        scanned_apples: shared::pin_all(&mut boot, HostConfig::default(), store.scanner()),
        databases: shared::pin_all(&mut boot, HostConfig::default(), database),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    Client::new(silo)
}

#[expect(clippy::expect_used, reason = "an undelivered request fails the test")]
async fn add<F: Fruit>(client: Client<Orchard>, key: u32, n: u64) -> Awaiting<Orchard, u64>
where
    Orchard: Route<TallyApi<F>>,
    teatro_silo::Mail<TallyApi<F>, Orchard>: Send,
{
    let sent = client.request(&GrainId::<TallyApi<F>>::new(key), Add { n });
    sent.await
        .map_err(|_| CallError::Refused(Refusal::Other))
        .expect("delivered")
}

async fn tally_concurrently(client: Client<Orchard>) {
    const KEYS: u32 = 16;
    const ROUNDS: u64 = 8;
    let mut apples = Vec::new();
    let mut pears = Vec::new();
    for _ in 0..ROUNDS {
        for key in 0..KEYS {
            apples.push(add::<Apples>(client, key, 1).await);
            pears.push(add::<Pears>(client, key, 2).await);
        }
    }
    let apples = join_all(apples.into_iter().map(Awaiting::reply)).await;
    let pears = join_all(pears.into_iter().map(Awaiting::reply)).await;
    assert!(apples.iter().all(Result::is_ok), "{apples:?}");
    assert!(pears.iter().all(Result::is_ok), "{pears:?}");

    for key in 0..KEYS {
        assert_eq!(
            add::<Apples>(client, key, 0).await.reply().await,
            Ok(ROUNDS)
        );
        assert_eq!(
            add::<Pears>(client, key, 0).await.reply().await,
            Ok(2 * ROUNDS)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_of_two_types_save_at_once_through_one_database_grain() {
    tally_concurrently(orchard(None).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn activations_retiring_on_many_threads_lose_no_saves() {
    tally_concurrently(orchard(Some(Duration::from_millis(1))).await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silo_is_asked_which_grains_its_database_holds() {
    let client = orchard(None).await;
    for (key, n) in [(1, 5), (2, 7)] {
        let total = add::<Apples>(client, key, n).await.reply().await;
        assert_eq!(total, Ok(n));
    }
    let scan = Scan::new(NonZeroUsize::MAX, |tally: &Tally<Apples>| tally.total > 5);
    let scanner = GrainId::<ScanApi<Tally<Apples>>>::new(());
    let sent = client.request_local(&scanner, scan).await;
    let page = sent
        .map_err(|_| CallError::Refused(Refusal::Other))
        .expect("delivered");
    let page = page.reply().await.expect("scanned");
    assert_eq!(page.ids, [GrainId::new(2)]);
    assert_eq!(page.next, None);
}

struct Grove {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    apples: Host<TallyApi<Apples>, Self>,
    stored_apples: Host<StoreApi<Tally<Apples>>, Self>,
    databases: Host<DatabaseApi, Self>,
}

impl Silo for Grove {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Grove {
    SpawnApi<LocalTask> => spawner,
    TallyApi<Apples> => apples,
    StoreApi<Tally<Apples>> => stored_apples,
    DatabaseApi => databases,
});

async fn ask<M>(client: Client<Grove>, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send>,
    TallyApi<Apples>: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request_local(&GrainId::<TallyApi<Apples>>::new(1), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

/// The total SQLite holds for apple tally 1, if any.
async fn stored(client: Client<Grove>) -> Option<u64> {
    let store = GrainId::<StoreApi<Tally<Apples>>>::new(GrainId::new(1));
    let awaiting = client.request_local(&store, Load::new()).await.ok()?;
    let loaded = awaiting.reply().await;
    assert!(loaded.is_ok(), "the store did not answer");
    loaded.ok().flatten().map(|(tally, _)| tally.total)
}

/// How long an apple tally of a [`Grove`] waits for a request before it
/// retires.
const IDLE: Duration = Duration::from_millis(100);

/// A local silo on the current runtime keeping its apple tallies in SQLite.
#[expect(clippy::expect_used, reason = "a failed setup fails the test")]
async fn grove() -> &'static Grove {
    let database = Database::memory(&DatabaseConfig::default())
        .await
        .expect("a database");
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let silo: &'static Grove = Box::leak(Box::new(Grove {
        binding: TokioLocal::current().expect("a tokio runtime"),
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
    silo
}

#[tokio::test]
async fn a_grain_that_clears_itself_leaves_nothing_in_sqlite_to_reload() {
    let silo = grove().await;
    let client = Client::new(silo);

    silo.binding()
        .run_until(async {
            assert_eq!(ask(client, Add { n: 2 }).await, Ok(2));
            assert_eq!(stored(client).await, Some(2));
            assert_eq!(ask(client, Erase).await, Ok(2));
            assert_eq!(stored(client).await, None);
            assert_eq!(ask(client, Add { n: 3 }).await, Ok(5), "saved again");
            assert_eq!(stored(client).await, Some(5));
            assert_eq!(ask(client, Erase).await, Ok(5));
            assert_eq!(stored(client).await, None);
            silo.binding().sleep(IDLE * 3).await;
            assert_eq!(stored(client).await, None);
            assert_eq!(ask(client, Turns).await, Ok(1), "a new activation");
            assert_eq!(ask(client, Add { n: 0 }).await, Ok(0));
        })
        .await;
}

#[tokio::test]
async fn a_retired_grain_on_a_local_silo_reloads_from_sqlite() {
    let silo = grove().await;
    let client = Client::new(silo);

    silo.binding()
        .run_until(async {
            assert_eq!(ask(client, Add { n: 2 }).await, Ok(2));
            silo.binding().sleep(IDLE * 3).await;
            assert_eq!(ask(client, Turns).await, Ok(1), "a new activation");
            assert_eq!(ask(client, Add { n: 3 }).await, Ok(5));
        })
        .await;
}
