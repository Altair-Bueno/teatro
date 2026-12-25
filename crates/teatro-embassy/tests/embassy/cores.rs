//! Two real silos over the link between cores: on one executor and the test
//! clock, so that each run is the same, and once on two threads.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::task::Poll;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;

use embassy_sync::blocking_mutex::raw::CriticalSectionRawMutex;
use embassy_sync::channel::Channel;
use embassy_time::Instant;
use embassy_time::Timer;
use futures_executor::LocalSpawner;
use futures_executor::block_on;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::join3;
use futures_util::future::select;
use futures_util::task::LocalSpawnExt as _;
use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::CallError;
use teatro::CallInto;
use teatro::Caller;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Query;
use teatro::Virtual;
use teatro::interface;
use teatro_embassy::Embassy;
use teatro_embassy::EmbassyChannels;
use teatro_embassy::EmbassySender;
use teatro_embassy::Tasks;
use teatro_embassy::cores::Address;
use teatro_embassy::cores::Core;
use teatro_embassy::cores::RingCluster;
use teatro_embassy::cores::RingLink;
use teatro_embassy::cores::RingTask;
use teatro_embassy::cores::Rings;
use teatro_embassy::drive;
use teatro_postcard::Postcard;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Flavor;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::MemoryStores;
use teatro_silo::Running;
use teatro_silo::Seed;
use teatro_silo::Silo;
use teatro_silo::StoredConfig;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::cluster::Membership;
use teatro_silo::fixed::FixedDirectory;
use teatro_silo::part::Remote;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;

use crate::clock;
use crate::pool;

/// Holds more than any test sends at once.
type Wide = Embassy<128, 256>;
type Events = EmbassyChannels<3>;
type Bytes = Vec<u8>;

/// Far more than any call takes that does not wait for a time to pass, and far
/// less than the response timeout.
const SOON: embassy_time::Duration = embassy_time::Duration::from_secs(1);

/// Lives on the second core.
#[interface(
    name = "test.cores.work",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(Clone, Debug, Serialize, Deserialize),
)]
trait WorkApi {
    fn double(n: u32) -> u32;
    /// Calls the first core before it answers.
    fn heavy(n: u32) -> u32;
    fn nap(millis: u64);
    fn note(n: u32);
    #[message(ttl = Duration::from_millis(50))]
    fn brief(n: u32);
    #[query]
    fn noted() -> u32;
}

/// Lives on the first core.
#[interface(
    name = "test.cores.home",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(Clone, Debug, Serialize, Deserialize),
)]
trait HomeApi {
    fn step() -> u32;
    /// Calls the second core before it answers.
    fn fetch(n: u32) -> u32;
    fn gather(count: u8);
    #[outcome(Double)]
    fn heard(n: u32, doubled: Option<u32>);
    #[query]
    fn gathered() -> Vec<u32>;
}

impl Outcome<Double> for Heard {
    type Context = u32;
}

impl From<(u32, Result<u32, CallError>)> for Heard {
    fn from((n, doubled): (u32, Result<u32, CallError>)) -> Self {
        Self {
            n,
            doubled: doubled.ok(),
        }
    }
}

/// The grain of each core that the turns of the other one call.
const BUSY: u8 = 99;

#[derive(Clone, Default, Dispatch)]
struct Work(u32);

impl Grain for Work {
    type Interface = WorkApi;
    type Error = NoReply;
}

impl Virtual for Work {}

impl<C> Handle<Double, C> for Work {
    fn handle(
        &mut self,
        Double { n }: Double,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(2 * n))
    }
}

impl<C: Caller<HomeApi, Step>> Handle<Heavy, C> for Work {
    async fn handle(&mut self, Heavy { n }: Heavy, cx: &mut C) -> Result<u32, NoReply> {
        let _steps = cx.grain::<HomeApi>(BUSY).step().await?;
        Ok(n + 1)
    }
}

impl<C> Handle<Nap, C> for Work {
    async fn handle(&mut self, Nap { millis }: Nap, _: &mut C) -> Result<(), NoReply> {
        Timer::after_millis(millis).await;
        Ok(())
    }
}

impl<C> Handle<Note, C> for Work {
    fn handle(&mut self, Note { n }: Note, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.0 += n;
        ready(Ok(()))
    }
}

impl<C> Handle<Brief, C> for Work {
    fn handle(
        &mut self,
        Brief { n }: Brief,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.0 += n;
        ready(Ok(()))
    }
}

impl<C> Query<Noted, C> for Work {
    fn query(&self, _: Noted, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.0))
    }
}

#[derive(Clone, Default, Dispatch)]
struct Home {
    steps: u32,
    gathered: Vec<u32>,
}

impl Grain for Home {
    type Interface = HomeApi;
    type Error = NoReply;
}

impl Virtual for Home {}

impl<C> Handle<Step, C> for Home {
    fn handle(&mut self, _: Step, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.steps += 1;
        ready(Ok(self.steps))
    }
}

impl<C: Caller<WorkApi, Double>> Handle<Fetch, C> for Home {
    async fn handle(&mut self, Fetch { n }: Fetch, cx: &mut C) -> Result<u32, NoReply> {
        Ok(cx.grain::<WorkApi>(BUSY).double(n).await?)
    }
}

impl<C> Handle<Gather, C> for Home
where
    C: Activation<Interface = HomeApi> + CallInto<WorkApi, Double, HomeApi, Heard>,
{
    async fn handle(&mut self, Gather { count }: Gather, cx: &mut C) -> Result<(), NoReply> {
        let me = cx.id().clone();
        for key in 0..count {
            let n = u32::from(key);
            cx.call_into(&GrainId::new(key), Double { n }, &me, n)
                .await
                .map_err(|_undelivered| NoReply)?;
        }
        Ok(())
    }
}

impl<C> Handle<Heard, C> for Home {
    fn handle(
        &mut self,
        Heard { n, doubled }: Heard,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        assert_eq!(doubled, Some(2 * n));
        self.gathered.push(n);
        ready(Ok(()))
    }
}

impl<C> Query<Gathered, C> for Home {
    fn query(&self, _: Gathered, _: &mut C) -> impl Future<Output = Result<Vec<u32>, NoReply>> {
        ready(Ok(self.gathered.clone()))
    }
}

teatro_silo::silo! {
    struct First<const N: usize> on Wide in RingCluster<Postcard, Bytes, N> {
        homes: stored HomeApi => Home in MemoryStores,
        works: remote WorkApi,
    }
}

teatro_silo::silo! {
    struct Second<const N: usize> on Wide in RingCluster<Postcard, Bytes, N> {
        homes: remote HomeApi,
        works: stored WorkApi => Work in MemoryStores,
    }
}

const fn address(core: Core, run: u64) -> Address {
    Address { core, run }
}

fn seed(run: u64) -> Seed {
    Seed::from_bytes(u128::from(run).to_le_bytes())
}

/// Grains with a mailbox of one place, so that a few calls fill them.
fn narrow() -> StoredConfig {
    let grains = HostConfig {
        mailbox: Capacity::ONE,
        ..HostConfig::default()
    };
    StoredConfig::builder().grains(grains).build()
}

fn first<const N: usize>(
    rings: &'static Rings<Bytes, N>,
    run: u64,
) -> (Running<SiloOf<First<N>>>, Tasks<256>) {
    first_with(rings, run, ClusterConfig::default())
}

fn first_with<const N: usize>(
    rings: &'static Rings<Bytes, N>,
    run: u64,
    config: ClusterConfig,
) -> (Running<SiloOf<First<N>>>, Tasks<256>) {
    let (binding, tasks) = Wide::new();
    let joined = rings.join(address(Core::First, run), Postcard, seed(run));
    let silo = First {
        cluster: Membership {
            directory: joined.directory.hosting::<HomeApi>(),
            config,
            ..joined
        },
        homes: Stored::new(MemoryStores).with(narrow()),
        works: Remote::default(),
    };
    (silo.start(binding).unwrap(), tasks)
}

fn second<const N: usize>(
    rings: &'static Rings<Bytes, N>,
    run: u64,
) -> (Running<SiloOf<Second<N>>>, Tasks<256>) {
    let (binding, tasks) = Wide::new();
    let joined = rings.join(address(Core::Second, run), Postcard, seed(run));
    let silo = Second {
        cluster: Membership {
            directory: joined.directory.hosting::<WorkApi>(),
            ..joined
        },
        homes: Remote::default(),
        works: Stored::new(MemoryStores).with(narrow()),
    };
    (silo.start(binding).unwrap(), tasks)
}

/// What happens to the executor of a silo.
enum Order {
    /// It runs nothing for so many milliseconds.
    Rest(u64),
    /// Its tasks are dropped.
    Drop,
    /// Its core is reset: no task runs again, and none is dropped.
    Reset,
}

/// A silo on the executor of a test.
struct On<S: Silo> {
    running: Running<S>,
    orders: EmbassySender<Order, 3>,
    /// Hears when the driver returned.
    returned: mpsc::Receiver<()>,
}

impl<S: Silo> On<S> {
    fn new(spawner: &LocalSpawner, (running, tasks): (Running<S>, Tasks<256>)) -> Self {
        let (orders, mut heard) = Events::channel(Capacity::Unbounded);
        let (returning, returned) = mpsc::channel();
        spawner
            .spawn_local(async move {
                let mut living = Box::pin(drive(tasks));
                loop {
                    let order = Box::pin(Events::recv(&mut heard));
                    let next = match select(&mut living, order).await {
                        Either::Left(((), _)) => None,
                        Either::Right((order, _)) => Some(order.unwrap_or(Order::Drop)),
                    };
                    match next {
                        Some(Order::Rest(millis)) => sleep(millis).await,
                        Some(Order::Reset) => {
                            let _never_dropped = Box::leak(Box::new(living));
                            return;
                        }
                        Some(Order::Drop) => return,
                        None => {
                            let _test_is_over = returning.send(());
                            return;
                        }
                    }
                }
            })
            .unwrap();
        Self {
            running,
            orders,
            returned,
        }
    }

    fn client(&self) -> Client<S> {
        self.running.client()
    }

    fn order(&self, order: Order) {
        assert!(Events::try_send(&self.orders, order).is_ok());
    }

    /// Stops the silo, after which no task of it is left.
    async fn stop(self) {
        let drained = self.running.stop(DrainConfig::default()).await;
        assert!(drained.is_clean(), "{drained:?}");
        Timer::after(clock::STEP).await;
        assert_eq!(self.returned.try_recv(), Ok(()), "the silo is still driven");
    }
}

async fn sleep(millis: u64) {
    Timer::after_millis(millis).await;
}

type OnFirst<const N: usize> = On<SiloOf<First<N>>>;
type OnSecond<const N: usize> = On<SiloOf<Second<N>>>;

async fn double<const N: usize>(client: &Client<SiloOf<First<N>>>, key: u8, n: u32) -> Option<u32> {
    client.grain::<WorkApi>(key).double(n).await.ok()
}

async fn heavy<const N: usize>(client: &Client<SiloOf<First<N>>>, key: u8, n: u32) -> Option<u32> {
    client.grain::<WorkApi>(key).heavy(n).await.ok()
}

async fn step<const N: usize>(client: &Client<SiloOf<Second<N>>>, key: u8) -> Option<u32> {
    client.grain::<HomeApi>(key).step().await.ok()
}

async fn fetch<const N: usize>(client: &Client<SiloOf<Second<N>>>, key: u8, n: u32) -> Option<u32> {
    client.grain::<HomeApi>(key).fetch(n).await.ok()
}

/// Lets every other task run until the second core answers the first.
async fn until_up<const N: usize>(client: &Client<SiloOf<First<N>>>, rest: impl AsyncFn()) {
    while double(client, 0, 1).await.is_none() {
        rest().await;
    }
}

/// Runs `test` with both silos up, over rings of `N` places.
fn with_both<const N: usize, F>(
    test: impl FnOnce(LocalSpawner, &'static Rings<Bytes, N>, OnFirst<N>, OnSecond<N>) -> F + 'static,
) where
    F: Future<Output = ()> + 'static,
{
    pool::run_spawning(|spawner| async move {
        let rings: &'static Rings<Bytes, N> = Box::leak(Box::default());
        let one = On::new(&spawner, first(rings, 100));
        let other = On::new(&spawner, second(rings, 200));
        until_up(&one.client(), async || sleep(1).await).await;
        test(spawner, rings, one, other).await;
    });
}

#[test]
fn calls_cross_both_ways() {
    with_both(|_, _: &'static Rings<_, 2>, first, second| async move {
        assert_eq!(double(&first.client(), 1, 21).await, Some(42));
        assert_eq!(step(&second.client(), 1).await, Some(1));
        second.stop().await;
        first.stop().await;
    });
}

/// The turns of both sides call back to the other one, and the outcomes of
/// other calls come to a grain with one place for them.
fn many_calls_from_both_sides_at_once<const N: usize>() {
    with_both(|_, _: &'static Rings<_, N>, first, second| async move {
        let begun = Instant::now();
        let (client, other) = (first.client(), second.client());
        let mut home = client.grain::<HomeApi>(50);
        let key = |n: u32| u8::try_from(n % 7).unwrap();
        let (up, down, gathering) = join3(
            join_all((0..64).map(|n| heavy(&client, key(n), n))),
            join_all((0..64).map(|n| fetch(&other, key(n), n))),
            async { home.gather(12).await },
        )
        .await;
        assert_eq!(up, (1..=64).map(Some).collect::<Vec<_>>());
        assert_eq!(down, (0..64).map(|n| Some(2 * n)).collect::<Vec<_>>());
        assert_eq!(gathering, Ok(()));
        sleep(10).await;
        let mut gathered = home.gathered().await.unwrap();
        gathered.sort_unstable();
        assert_eq!(gathered, (0..12).collect::<Vec<_>>());
        assert!(begun.elapsed() < SOON, "a call waited for a time to pass");
        second.stop().await;
        first.stop().await;
    });
}

#[test]
fn many_calls_cross_rings_of_one_place() {
    many_calls_from_both_sides_at_once::<1>();
}

#[test]
fn many_calls_cross_rings_of_four_places() {
    many_calls_from_both_sides_at_once::<4>();
}

/// One grain of each core has more calls than it has room for, and so has the
/// grain of the other core that its turns call.
#[test]
fn full_grains_on_both_sides_do_not_hold_up_each_other() {
    with_both(|_, _: &'static Rings<_, 1>, first, second| async move {
        let begun = Instant::now();
        let (up, down) = (&first.client(), &second.client());
        let (called, calling) = join(
            join(
                join_all((0..16).map(|n| heavy(up, 1, n))),
                join_all((0..16).map(|n| double(up, BUSY, n))),
            ),
            join(
                join_all((0..16).map(|n| fetch(down, 1, n))),
                join_all((0..16).map(|_| step(down, BUSY))),
            ),
        )
        .await;
        let doubled: Vec<_> = (0..16).map(|n| Some(2 * n)).collect();
        assert_eq!(called.0, (1..=16).map(Some).collect::<Vec<_>>());
        assert_eq!(called.1, doubled);
        assert_eq!(calling.0, doubled);
        assert!(calling.1.iter().all(Option::is_some), "{:?}", calling.1);
        assert!(begun.elapsed() < SOON, "a call waited for a time to pass");
        second.stop().await;
        first.stop().await;
    });
}

/// The first core does nothing for a while, and the ring has room for one
/// reply.
#[test]
fn a_drain_loses_no_reply_that_waits_for_a_busy_core() {
    with_both(|_, _: &'static Rings<_, 1>, first, second| async move {
        let client = &first.client();
        let naps = (1..=6).map(|key| async move {
            let napper = GrainId::<WorkApi>::new(key);
            client
                .request_local(&napper, Nap { millis: 5 })
                .await
                .unwrap()
        });
        let naps = join_all(naps).await;
        sleep(1).await;
        let begun = Instant::now();
        first.order(Order::Rest(200));
        second.stop().await;
        assert!(begun.elapsed().as_millis() >= 200, "no reply waited");
        for nap in naps {
            assert_eq!(nap.reply().await, Ok(()));
        }
        first.stop().await;
    });
}

/// The message is sent once the second silo drains and a nap holds it up.
#[test]
fn messages_sent_while_a_silo_stops_reach_its_next_run() {
    with_both(
        |spawner, rings: &'static Rings<_, 2>, first, second| async move {
            let client = first.client();
            let (napper, grain) = (GrainId::<WorkApi>::new(1), GrainId::<WorkApi>::new(2));
            let nap = client.request_local(&napper, Nap { millis: 500 }).await;
            sleep(10).await;
            join(second.stop(), async {
                sleep(10).await;
                assert!(client.post_local(&grain, Note { n: 7 }).await.is_ok());
            })
            .await;
            assert_eq!(nap.unwrap().reply().await, Ok(()));
            let again = On::new(&spawner, self::second(rings, 201));
            sleep(5_000).await;
            assert_eq!(client.grain::<WorkApi>(2).noted().await, Ok(7));
            again.stop().await;
            first.stop().await;
        },
    );
}

#[test]
fn a_core_starts_and_stops_three_times() {
    with_both(
        |spawner, rings: &'static Rings<_, 1>, first, second| async move {
            let mut second = second;
            for run in 201..=203 {
                assert_eq!(heavy(&first.client(), 1, 4).await, Some(5));
                second.stop().await;
                assert_eq!(heavy(&first.client(), 1, 4).await, None);
                second = On::new(&spawner, self::second(rings, run));
                until_up(&first.client(), async || sleep(1).await).await;
            }
            second.stop().await;
            first.stop().await;
        },
    );
}

/// Told or not, the next run is reached, and the word only counts for its own.
#[test]
fn a_core_that_was_reset_starts_again() {
    for told in [true, false] {
        with_both(
            move |spawner, rings: &'static Rings<_, 1>, first, second| async move {
                second.order(Order::Reset);
                sleep(1).await;
                if told {
                    rings.gone(address(Core::Second, 200)).await;
                    sleep(1).await;
                    assert_eq!(double(&first.client(), 1, 4).await, None);
                }
                let again = On::new(&spawner, self::second(rings, 201));
                sleep(5).await;
                rings.gone(address(Core::Second, 200)).await;
                sleep(5).await;
                assert_eq!(double(&first.client(), 1, 4).await, Some(8));
                again.stop().await;
                first.stop().await;
            },
        );
    }
}

/// Nobody tells the first core, which would else learn of it by the response
/// timeout of its call.
#[test]
fn a_run_that_is_dropped_says_so() {
    with_both(|_, _: &'static Rings<_, 1>, first, second| async move {
        second.order(Order::Drop);
        sleep(1).await;
        let begun = Instant::now();
        assert_eq!(double(&first.client(), 1, 4).await, None);
        assert!(begun.elapsed() < SOON, "the call was sent all the same");
        first.stop().await;
    });
}

/// Counts how often a task is polled.
#[derive(Debug)]
struct Counted<T> {
    task: T,
    polls: mpsc::Sender<()>,
}

impl<S: Silo, T: Companion<S, Local>> Companion<S, Local> for Counted<T> {
    fn run(self, silo: Accompanied<S>) -> <Local as Flavor>::Boxed<CompanionResult> {
        let Self { task, polls } = self;
        let mut task = task.run(silo);
        Box::pin(poll_fn(move |cx| {
            let _nobody_counts = polls.send(());
            task.as_mut().poll(cx)
        }))
    }
}

type Watched = Membership<
    Address,
    Postcard,
    RingLink<Bytes>,
    FixedDirectory<Bytes, Address, Box<dyn FnMut() -> Option<Address>>>,
    Counted<RingTask<Bytes, 1>>,
>;

teatro_silo::silo! {
    struct Alone on Wide in Watched {
        works: remote WorkApi,
    }
}

/// One message is in the ring and two wait for a place while the other core
/// does nothing, and all three run out of time.
#[test]
fn a_link_that_waits_is_polled_only_for_what_happens() {
    pool::run_spawning(|spawner| async move {
        let rings: &'static Rings<Bytes, 1> = Box::leak(Box::default());
        let (polls, polled) = mpsc::channel();
        let joined = rings.join(address(Core::First, 100), Postcard, seed(100));
        let caller = Alone {
            cluster: Membership {
                me: joined.me,
                codec: joined.codec,
                seed: joined.seed,
                config: joined.config,
                host: joined.host,
                links: joined.links,
                directory: joined.directory,
                listener: Counted {
                    task: joined.listener,
                    polls,
                },
                upkeep: (),
            },
            works: Remote::default(),
        };
        let (binding, tasks) = Wide::new();
        let first = On::new(&spawner, (caller.start(binding).unwrap(), tasks));
        let second = On::new(&spawner, second(rings, 200));
        let client = first.client();
        sleep(10).await;
        let _starting = polled.try_iter().count();
        sleep(100).await;
        // Nothing was sent, and no time is waited for.
        assert_eq!(polled.try_iter().count(), 0, "polls of an idle link");

        second.order(Order::Rest(200));
        sleep(1).await;
        let grain = GrainId::<WorkApi>::new(1);
        let posts = [1, 2, 4].map(|n| client.post_local(&grain, Brief { n }));
        let (_sent, ()) = join(join_all(posts), sleep(150)).await;
        // One takes the three messages, which were sent together, and one gives
        // up the two that wait as their time runs out.
        let waiting = polled.try_iter().count();
        assert_eq!(waiting, 2, "polls of a link that waits");
        sleep(100).await;
        assert_eq!(client.grain::<WorkApi>(1).noted().await, Ok(0));
        second.stop().await;
        first.stop().await;
    });
}

/// Lets the other thread run, without waiting for time to pass.
async fn pause() {
    let mut paused = false;
    poll_fn(|cx| {
        if paused {
            return Poll::Ready(());
        }
        paused = true;
        thread::yield_now();
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

type Word<T> = Channel<CriticalSectionRawMutex, T, 1>;

/// Runs a silo on this thread for as long as `work` lasts, then stops it.
fn run_here<S: Silo>(
    (running, tasks): (Running<S>, Tasks<256>),
    work: impl AsyncFnOnce(Client<S>),
) {
    let living = async {
        work(running.client()).await;
        let clean = running.stop(DrainConfig::default()).await;
        assert!(clean.is_clean(), "{clean:?}");
    };
    block_on(join(drive(tasks), living));
}

#[test]
fn silos_on_two_threads_start_and_stop() {
    static RINGS: Rings<Bytes, 4> = Rings::new();
    static ON: Word<Option<u64>> = Channel::new();
    static OFF: Word<()> = Channel::new();
    static LEFT: Word<()> = Channel::new();

    let other = thread::spawn(|| {
        while let Some(run) = block_on(ON.receive()) {
            run_here(second(&RINGS, run), async |_| OFF.receive().await);
            block_on(LEFT.send(()));
        }
    });
    // The clock stands still here, and a call that a leaving run gave back is
    // made again after this long.
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::ZERO)
        .build();
    run_here(first_with(&RINGS, 1, config), async |client| {
        for run in 1..=3 {
            ON.send(Some(run)).await;
            until_up(&client, pause).await;
            let asked = (0..48).map(|n| heavy(&client, u8::try_from(n % 7).unwrap(), n));
            let expected: Vec<_> = (1..=48).map(Some).collect();
            assert_eq!(join_all(asked).await, expected);
            OFF.send(()).await;
            LEFT.receive().await;
        }
        ON.send(None).await;
    });
    other.join().unwrap();
}

#[test]
fn what_joins_a_silo_can_be_printed() {
    let rings: &'static Rings<Bytes, 1> = Box::leak(Box::default());
    let printed: &dyn fmt::Debug = &rings.join(address(Core::First, 7), Postcard, seed(7));
    assert!(format!("{printed:?}").contains("run: 7"));
}
