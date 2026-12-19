//! Silos on the thread-pool binding: stateless grains calling virtual ones
//! from many threads, and virtual grains retiring into a memory store.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use futures_executor::ThreadPool;
use futures_util::future::join_all;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Caller;
use teatro::Grain;
use teatro::GrainId;
use teatro::NoReply;
use teatro::Stateless;
use teatro::Virtual;
use teatro::Worker;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_std::MemoryStore;
use teatro_std::Threads;
use teatro_std::block_on;

/// What a [`Counter`] answers: its count, and how many turns this activation
/// has run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Counted {
    total: u32,
    turns: u32,
}

#[teatro::interface(
    name = "test.threads.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy),
)]
trait CounterApi {
    /// Count `n` more.
    #[message(name = "test.threads.add")]
    fn add(n: u32) -> Counted;
}

#[derive(Debug, Default)]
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

impl<C, R: Respond<Add>> Dispatch<C, R> for Counter {
    type Mailbox = CounterApiRequest;

    fn access(_: &CounterApiRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        CounterApiRequest::Add(Add { n }): CounterApiRequest,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.total += n;
        self.turns += 1;
        responder.respond(Counted {
            total: self.total,
            turns: self.turns,
        });
        ready(Ok(()))
    }

    fn query(
        &self,
        request: CounterApiRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, CounterApiRequest>> + Send {
        ready(Err(request))
    }
}

#[teatro::interface(name = "test.threads.front", version = 1, key = u32, placement = Worker)]
trait FrontApi {
    #[accepts]
    fn add(_: Add);
}

/// Passes requests on to the counter sharing its key, awaiting the reply in
/// its turn.
#[derive(Debug, Default)]
struct Front;

impl Grain for Front {
    type Interface = FrontApi;
    type Error = NoReply;
}

impl Stateless for Front {}

impl<C, R> Dispatch<C, R> for Front
where
    C: Activation<Interface = FrontApi> + Caller<CounterApi, Add> + Send,
    R: Respond<Add> + Send,
{
    type Mailbox = FrontApiRequest;

    fn access(_: &FrontApiRequest) -> Access {
        Access::Read
    }

    async fn dispatch(
        &mut self,
        request: FrontApiRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NoReply> {
        Dispatch::query(&*self, request, cx, responder)
            .await
            .unwrap_or(Err(NoReply))
    }

    async fn query(
        &self,
        FrontApiRequest::Add(add): FrontApiRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), NoReply>, FrontApiRequest> {
        let counter = GrainId::new(*cx.id().key());
        let reply = match cx.call(&counter, add).await {
            Ok(pending) => pending.await,
            Err(_undelivered) => Err(NoReply),
        };
        Ok(reply.map(|counted| responder.respond(counted)))
    }
}

struct Counting {
    binding: Threads,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    fronts: Host<FrontApi, Self>,
    counters: Host<CounterApi, Self>,
    store: Host<StoreApi<Counter>, Self>,
}

impl Silo for Counting {
    type Binding = Threads;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Threads {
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
});

fn counting(idle: Option<Duration>) -> &'static Counting {
    let mut boot = Boot::new();
    let silo: &'static Counting = Box::leak(Box::new(Counting {
        binding: Threads::new(ThreadPool::new().unwrap()),
        config: SiloConfig::default(),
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
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    silo
}

async fn add(client: Client<Counting>, key: u32, n: u32) -> Result<Counted, NoReply> {
    let awaiting = client
        .request(&GrainId::<FrontApi>::new(key), Add { n })
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

#[test]
fn stateless_grains_call_virtual_ones_at_once_and_lose_nothing() {
    const KEYS: u32 = 8;
    const ROUNDS: u32 = 16;
    let client = Client::new(counting(None));
    block_on(async {
        let replies = join_all((0..KEYS * ROUNDS).map(|i| add(client, i % KEYS, 1))).await;
        assert!(replies.iter().all(Result::is_ok), "{replies:?}");
        for key in 0..KEYS {
            assert_eq!(
                add(client, key, 0).await.map(|counted| counted.total),
                Ok(ROUNDS)
            );
        }
    });
}

#[test]
fn retired_grains_reload_from_the_memory_store() {
    let idle = Duration::from_millis(50);
    let silo = counting(Some(idle));
    let client = Client::new(silo);
    block_on(async {
        assert_eq!(add(client, 1, 2).await, Ok(Counted { total: 2, turns: 1 }));
        silo.binding().sleep(idle * 6).await;
        assert_eq!(
            add(client, 1, 3).await,
            Ok(Counted { total: 5, turns: 1 }),
            "a new activation starts from the stored total"
        );
    });
}
