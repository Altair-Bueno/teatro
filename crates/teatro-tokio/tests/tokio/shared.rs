//! Silos on the multi-threaded tokio binding: stateless grains calling virtual
//! ones from many threads, virtual grains retiring into a memory store, and
//! pools serving requests from many threads.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroU32;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::time::Duration;

use futures_util::future::join_all;
use teatro::Activated;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Refusal;
use teatro::SiloOnly;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::system::BlockingApi;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::PoolConfig;
use teatro_silo::SendTask;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::part;
use teatro_silo::shared;
use teatro_silo::silo::Route;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use tokio::sync::mpsc;

/// What a [`Counter`] answers: its count, and how many turns this activation
/// has run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Counted {
    total: u32,
    turns: u32,
}

#[teatro::interface(
    name = "test.shared.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy),
)]
trait CounterApi {
    /// Count `n` more.
    #[message(name = "test.shared.add")]
    fn add(n: u32) -> Counted;
}

#[derive(Debug, Default, LocalDispatch)]
struct Counter {
    total: u32,
    turns: u32,
}

/// The memory store keeps clones, and a stored counter has run no turns.
impl Clone for Counter {
    fn clone(&self) -> Self {
        Self {
            total: self.total,
            turns: 0,
        }
    }
}

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = Infallible;
}

impl Virtual for Counter {}

impl<C> LocalHandle<Add, C> for Counter {
    fn handle(
        &mut self,
        Add { n }: Add,
        _: &mut C,
    ) -> impl Future<Output = Result<Counted, Infallible>> {
        self.total += n;
        self.turns += 1;
        ready(Ok(Counted {
            total: self.total,
            turns: self.turns,
        }))
    }
}

#[teatro::interface(name = "test.shared.front", version = 1, key = u32, placement = Worker)]
trait FrontApi {
    #[accepts]
    #[query]
    fn add(_: Add);
    /// Call the counter sharing its key in every way a grain can, then answer
    /// what a member of the pool did.
    #[message(name = "test.shared.tour")]
    #[query]
    fn tour() -> u32;
}

/// Passes requests on to the counter sharing its key, awaiting the reply in
/// its turn.
#[derive(Debug, Default, LocalDispatch)]
struct Front;

impl Grain for Front {
    type Interface = FrontApi;
    type Error = NoReply;
}

impl Stateless for Front {}

impl<C> LocalQuery<Add, C> for Front
where
    C: Activation<Interface = FrontApi> + LocalCaller<CounterApi, Add>,
{
    async fn query(&self, add: Add, cx: &mut C) -> Result<Counted, NoReply> {
        let key = *cx.id().key();
        Ok(cx.grain::<CounterApi>(key).add(add.n).await?)
    }
}

impl<C> LocalQuery<Tour, C> for Front
where
    C: Activation<Interface = FrontApi>
        + LocalMessenger<CounterApi, Add>
        + LocalCaller<CounterApi, Add>
        + LocalOnSilo<PoolApi, Take>,
{
    async fn query(&self, _: Tour, cx: &mut C) -> Result<u32, NoReply> {
        let key = *cx.id().key();
        let mut counter = cx.grain::<CounterApi>(key);
        counter.post(Add { n: 1 }).await.map_err(|_| NoReply)?;
        let asked = counter.request(Add { n: 2 }).await;
        asked.map_err(|_| NoReply)?.await?;
        counter.add(4).await?;
        Ok(cx.grain::<PoolApi>(1_u32).take(0).await?)
    }
}

/// Members of the silo's pool.
const MEMBERS: NonZeroUsize = NonZeroUsize::new(3).unwrap();

#[teatro::interface(
    name = "test.shared.pool",
    version = 1,
    key = u32,
    placement = SiloOnly,
    derive(Debug, Clone, Copy),
)]
trait PoolApi {
    /// Keep the member for `ms` milliseconds, then answer how many turns it
    /// has run since it started.
    fn take(ms: u64) -> u32;
}

/// A pool member counting its turns once started.
#[derive(Debug, Default, LocalDispatch, Interfaces)]
#[interfaces(LifecycleApi)]
struct Tally {
    started: bool,
    turns: u32,
}

impl Grain for Tally {
    type Interface = PoolApi;
    type Error = NoReply;
}

impl Pinned for Tally {}

impl<C> LocalHandle<Activated, C> for Tally {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.started = true;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Take, C> for Tally {
    async fn handle(&mut self, Take { ms }: Take, _: &mut C) -> Result<u32, NoReply> {
        if !self.started {
            return Err(NoReply);
        }
        tokio::time::sleep(Duration::from_millis(ms)).await;
        self.turns += 1;
        Ok(self.turns)
    }
}

struct Counting {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    fronts: Host<FrontApi, Self>,
    counters: Host<CounterApi, Self>,
    store: Host<StoreApi<Counter>, Self>,
    pool: Host<PoolApi, Self>,
}

impl Silo for Counting {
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

teatro_silo::routes!(Counting {
    SpawnApi<SendTask> => spawner,
    FrontApi => fronts,
    CounterApi => counters,
    StoreApi<Counter> => store,
    PoolApi => pool,
});
teatro_silo::tasks!(Counting {
    stateless Front,
    virtual Counter,
    pool Tally,
});

fn counting(idle: Option<Duration>) -> &'static Counting {
    configured(SiloConfig::default(), idle)
}

fn configured(config: SiloConfig, idle: Option<Duration>) -> &'static Counting {
    let mut boot = Boot::new();
    let silo: &'static Counting = Box::leak(Box::new(Counting {
        binding: Tokio::current().unwrap(),
        config,
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        fronts: shared::host_stateless::<Front, _>(&mut boot, HostConfig::default()),
        counters: shared::host_virtual::<Counter, _>(
            &mut boot,
            HostConfig::builder().idle(idle).build(),
        ),
        store: shared::pin_all(
            &mut boot,
            HostConfig::default(),
            MemoryStore::<Counter>::default(),
        ),
        pool: shared::pool::<Tally, _>(
            &mut boot,
            PoolConfig::builder().members(MEMBERS).build(),
            [1],
        ),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    silo
}

async fn add(client: Client<Counting>, key: u32, n: u32) -> Result<Counted, CallError> {
    let awaiting = client
        .request(&GrainId::<FrontApi>::new(key), Add { n })
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stateless_grains_call_virtual_ones_at_once_and_lose_nothing() {
    const KEYS: u32 = 8;
    const ROUNDS: u32 = 16;
    let client = Client::new(counting(None));
    let replies = join_all((0..KEYS * ROUNDS).map(|i| add(client, i % KEYS, 1))).await;
    assert!(replies.iter().all(Result::is_ok), "{replies:?}");
    for key in 0..KEYS {
        assert_eq!(
            add(client, key, 0).await.map(|counted| counted.total),
            Ok(ROUNDS)
        );
    }
}

/// Have the counter `key` count `n` more, in code that promises no `Send`.
async fn add_locally<C>(mut cx: C, key: u32, n: u32) -> Result<Counted, CallError>
where
    C: LocalCaller<CounterApi, Add>,
{
    let called = cx.call(&GrainId::new(key), Add { n }).await;
    called.map_err(|undelivered| undelivered.error())?.await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_awaited_by_code_without_send_bounds_may_change_threads() {
    let added = add_locally(Client::new(counting(None)), 1, 2);
    let added: Pin<Box<dyn Future<Output = Result<Counted, CallError>> + Send>> = Box::pin(added);
    let added = tokio::spawn(added).await.unwrap();
    assert_eq!(added, Ok(Counted { total: 2, turns: 1 }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_by_reference_are_awaited_in_spawned_tasks() {
    let client = Client::new(counting(None));
    let counted = tokio::spawn(async move { client.grain::<CounterApi>(1_u32).add(2).await }).await;
    assert_eq!(counted.unwrap(), Ok(Counted { total: 2, turns: 1 }));
    let asked = tokio::spawn(async move {
        let mut second = client.grain::<CounterApi>(2_u32);
        assert!(second.post(Add { n: 1 }).await.is_ok());
        let asked = second.request(Add { n: 2 }).await;
        asked.map_err(|undelivered| undelivered.error())?.await
    });
    assert_eq!(asked.await.unwrap(), Ok(Counted { total: 3, turns: 2 }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_call_grains_by_reference_and_lose_nothing() {
    let client = Client::new(counting(None));
    let toured = client.grain::<FrontApi>(1_u32).tour().await;
    assert_eq!(toured, Ok(1), "the pool answered");
    assert_eq!(add(client, 1, 0).await, Ok(Counted { total: 7, turns: 4 }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_are_offered_to_an_activation_with_a_single_attempt() {
    let config = SiloConfig::builder()
        .resolve_attempts(NonZeroU32::MIN)
        .build();
    let client = Client::new(configured(config, None));
    assert_eq!(add(client, 1, 2).await, Ok(Counted { total: 2, turns: 1 }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retired_grains_reload_from_the_memory_store() {
    let idle = Duration::from_millis(50);
    let silo = counting(Some(idle));
    let client = Client::new(silo);
    assert_eq!(add(client, 1, 2).await, Ok(Counted { total: 2, turns: 1 }));
    silo.binding().sleep(idle * 6).await;
    assert_eq!(
        add(client, 1, 3).await,
        Ok(Counted { total: 5, turns: 1 }),
        "a new activation starts from the stored total"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pools_serve_requests_from_many_threads_with_their_members() {
    const REQUESTS: usize = 64;
    let client = Client::new(counting(None));
    let take = || async {
        let awaiting = client
            .request(&GrainId::<PoolApi>::new(1), Take { ms: 1 })
            .await
            .map_err(|_| CallError::Refused(Refusal::Other))?;
        awaiting.reply().await
    };
    let turns = join_all((0..REQUESTS).map(|_| take())).await;
    assert!(turns.iter().all(Result::is_ok), "{turns:?}");
    let started = turns.iter().filter(|turns| **turns == Ok(1)).count();
    assert!(
        (1..=MEMBERS.get()).contains(&started),
        "{started} members started"
    );
}

#[teatro::interface(
    name = "test.shared.asker",
    version = 1,
    key = (),
    placement = Anywhere,
    derive(Debug, Clone, Copy),
)]
trait AskerApi {
    /// Have `counter` count one more, and hear of it later.
    #[message(name = "test.shared.ask")]
    fn ask(counter: u32);
    /// What the counter answered.
    #[outcome(Add)]
    fn told(counter: u32, counted: Result<Counted, CallError>);
}

impl Outcome<Add> for Told {
    type Context = u32;
}

impl From<(u32, Result<Counted, CallError>)> for Told {
    fn from((counter, answer): (u32, Result<Counted, CallError>)) -> Self {
        Self {
            counter,
            counted: answer,
        }
    }
}

/// Passes on to the test every outcome it is told.
#[derive(Debug, LocalDispatch)]
struct Asker(mpsc::UnboundedSender<Told>);

impl Grain for Asker {
    type Interface = AskerApi;
    type Error = NoReply;
}

impl Pinned for Asker {}

impl<C> LocalHandle<Ask, C> for Asker
where
    C: Activation<Interface = AskerApi> + LocalCallInto<CounterApi, Add, AskerApi, Told>,
{
    async fn handle(&mut self, Ask { counter }: Ask, cx: &mut C) -> Result<(), NoReply> {
        let me = cx.id().clone();
        count_into(cx, counter, &me).await.map_err(|_| NoReply)
    }
}

impl<C> LocalHandle<Told, C> for Asker {
    fn handle(&mut self, told: Told, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(self.0.send(told).map_err(|_| NoReply))
    }
}

/// Have `counter` count one more and tell `asker`, in code that promises no
/// `Send`.
async fn count_into<C>(cx: &mut C, counter: u32, asker: &GrainId<AskerApi>) -> Result<(), CallError>
where
    C: LocalCallInto<CounterApi, Add, AskerApi, Told>,
{
    let to = GrainId::new(counter);
    let called = cx.call_into(&to, Add { n: 1 }, asker, counter);
    called.await.map_err(|undelivered| undelivered.error())
}

teatro_silo::silo! {
    struct Asking on Tokio {
        counters: virtual CounterApi => Counter,
        store: hosted StoreApi<Counter> => MemoryStore<Counter> by part::Pinned<MemoryStore<Counter>>,
        asker: pinned AskerApi => Asker,
        work: blocking,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outcomes_asked_for_by_code_without_send_bounds_reach_their_grain() {
    let (tells, mut told) = mpsc::unbounded_channel();
    let asking = Asking {
        counters: part::Virtual::default(),
        store: part::Pinned::new(MemoryStore::default()),
        asker: part::Pinned::new(Asker(tells)),
        work: part::Blocking::new(NonZeroUsize::MIN),
    };
    let running = asking.start(Tokio::current().unwrap()).unwrap();
    let asker = GrainId::new(());

    let mut client = running.client();
    let to = asker.clone();
    let called: Pin<Box<dyn Future<Output = Result<(), CallError>> + Send>> =
        Box::pin(async move { count_into(&mut client, 1, &to).await });
    assert_eq!(tokio::spawn(called).await.unwrap(), Ok(()));
    let first = told.recv().await.unwrap();
    assert_eq!(first.counter, 1);
    assert_eq!(first.counted, Ok(Counted { total: 1, turns: 1 }));

    let sent = running.client().request(&asker, Ask { counter: 2 }).await;
    assert_eq!(sent.unwrap().reply().await, Ok(()));
    let second = told.recv().await.unwrap();
    assert_eq!(second.counter, 2);
    assert_eq!(second.counted, Ok(Counted { total: 1, turns: 1 }));
}

/// Have counter 1 count one more and tell `asker`, from code that does not
/// know the silo.
fn count_from_outside<S>(
    client: Client<S>,
    asker: GrainId<AskerApi>,
) -> impl Future<Output = Result<(), CallError>> + Send
where
    S: SharedRoute<CounterApi> + SharedRoute<AskerApi> + Route<SpawnApi<SendTask>>,
    S: Silo<Cluster = Standalone>,
{
    let to = GrainId::<CounterApi>::new(1);
    let called = client.request_into::<_, _, _, Told>(&to, Add { n: 1 }, &asker, 1);
    async move { called.await.map_err(|undelivered| undelivered.error()) }
}

/// Run `work` in the pool of a silo this code does not know.
fn work_from_outside<S>(client: Client<S>) -> impl Future<Output = Result<u32, CallError>> + Send
where
    S: SharedRoute<BlockingApi>,
{
    client.request_blocking(|| 7)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn code_generic_over_a_shared_silo_asks_for_outcomes_and_blocking_work() {
    let (tells, mut told) = mpsc::unbounded_channel();
    let asking = Asking {
        counters: part::Virtual::default(),
        store: part::Pinned::new(MemoryStore::default()),
        asker: part::Pinned::new(Asker(tells)),
        work: part::Blocking::new(NonZeroUsize::MIN),
    };
    let running = asking.start(Tokio::current().unwrap()).unwrap();

    let counted = tokio::spawn(count_from_outside(running.client(), GrainId::new(())));
    assert_eq!(counted.await.unwrap(), Ok(()));
    let first = told.recv().await.unwrap();
    assert_eq!(first.counter, 1);
    assert_eq!(first.counted, Ok(Counted { total: 1, turns: 1 }));

    let worked = tokio::spawn(work_from_outside(running.client()));
    assert_eq!(worked.await.unwrap(), Ok(7));
}
