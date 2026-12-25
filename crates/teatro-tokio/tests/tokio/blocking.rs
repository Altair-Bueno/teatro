//! Work that holds its thread runs on tokio's threads for it: as many pieces
//! at once as the pool has members, beside the turns of other grains.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::fmt;
use core::future::ready;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;

use futures_util::future::join;
use futures_util::future::join3;
use futures_util::future::poll_immediate;
use teatro::Anywhere;
use teatro::Blocking;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalBlocking;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Refusal;
use teatro::Virtual;
use teatro::system::BlockingApi;
use teatro::system::SpawnApi;
use teatro_conformance::blocking::Quarry;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::MemoryStores;
use teatro_silo::PoolConfig;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;

/// How long a [`Mine`] is worth handling.
const TTL: Duration = Duration::from_secs(1);

/// Boxed work, in a struct: rustc cannot prove the grain's task `Send` when the
/// type of the work it hands over names a `Box<dyn FnOnce()>`.
struct Closure(Box<dyn FnOnce() -> u32 + Send>);

impl Closure {
    fn run(self) -> u32 {
        (self.0)()
    }
}

/// Tell that the turn began, have the silo's pool do the work, and tell what
/// came of it. It never leaves its silo, so it goes one way.
struct Mine {
    began: UnboundedSender<()>,
    work: Closure,
    outcome: UnboundedSender<Result<u32, CallError>>,
}

impl fmt::Debug for Mine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Mine")
    }
}

impl Message for Mine {
    const NAME: &'static str = "test.blocking.mine";
    const TTL: Option<Duration> = Some(TTL);
    type Reply = ();
}

#[teatro::interface(
    name = "test.blocking.miner",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug),
)]
trait MinerApi {
    #[accepts]
    #[silo_only]
    fn mine(_: Mine);
    /// Answer, and do nothing else.
    fn beat() -> u32;
}

#[derive(Debug, Clone, Default, LocalDispatch)]
struct Miner;

impl Grain for Miner {
    type Interface = MinerApi;
    type Error = NoReply;
}

impl Virtual for Miner {}

impl<C: LocalBlocking> LocalHandle<Mine, C> for Miner {
    async fn handle(
        &mut self,
        Mine {
            began,
            work,
            outcome,
        }: Mine,
        cx: &mut C,
    ) -> Result<(), NoReply> {
        let _ = began.send(());
        let _ = outcome.send(cx.blocking(move || work.run()).await);
        Ok(())
    }
}

impl<C> LocalHandle<Beat, C> for Miner {
    fn handle(&mut self, _: Beat, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(1))
    }
}

struct Mines {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    pool: Host<BlockingApi, Self>,
    miners: Stored<Miner, Self>,
}

impl Silo for Mines {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Mines {
    SpawnApi<SendTask> => spawner,
    BlockingApi => pool,
    stored MinerApi = Miner => miners,
});
teatro_silo::tasks!(Mines {
    virtual Miner,
});

fn pool(members: usize, mailbox: Capacity) -> PoolConfig {
    PoolConfig::builder()
        .members(NonZeroUsize::new(members).unwrap())
        .mailbox(mailbox)
        .build()
}

fn start(config: SiloConfig, pool: PoolConfig) -> (Client<Mines>, Running<Mines>) {
    let mut boot = Boot::new();
    let silo: &'static Mines = Box::leak(Box::new(Mines {
        binding: Tokio::current().unwrap(),
        config,
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        pool: shared::blocking(&mut boot, pool),
        miners: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
    }));
    let running = boot.start(silo);
    (Client::new(silo), running.unwrap())
}

async fn work<T: Send + 'static>(
    mut client: Client<Mines>,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, CallError> {
    Blocking::blocking(&mut client, work).await
}

async fn mine(
    client: Client<Mines>,
    key: u32,
    began: UnboundedSender<()>,
    work: impl FnOnce() -> u32 + Send + 'static,
) -> Result<u32, CallError> {
    let miner = GrainId::<MinerApi>::new(key);
    let (outcome, mut outcomes) = unbounded_channel();
    let mine = Mine {
        began,
        work: Closure(Box::new(work)),
        outcome,
    };
    client.deliver_post(&miner, mine).await.unwrap();
    outcomes.recv().await.unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    Started(u32),
    Ended(u32),
}

/// Work that tells as it starts and ends, and holds its thread until it is
/// released, or whoever may release it is gone.
fn held(
    n: u32,
    events: &UnboundedSender<Event>,
) -> (impl FnOnce() -> u32 + use<>, mpsc::Sender<()>) {
    let events = events.clone();
    let (release, released) = mpsc::channel();
    let work = move || {
        let _ = events.send(Event::Started(n));
        let _ = released.recv();
        let _ = events.send(Event::Ended(n));
        n
    };
    (work, release)
}

/// Release the first and then the others of three pieces handed to a pool of
/// two members in their order, once both members hold one.
async fn steer(mut events: UnboundedReceiver<Event>, releases: [mpsc::Sender<()>; 3]) {
    let mut first = [events.recv().await.unwrap(), events.recv().await.unwrap()];
    first.sort_by_key(|event| matches!(event, Event::Started(1)));
    assert_eq!(first, [Event::Started(0), Event::Started(1)]);
    let [one, two, three] = releases;
    one.send(()).unwrap();
    assert_eq!(events.recv().await, Some(Event::Ended(0)));
    assert_eq!(events.recv().await, Some(Event::Started(2)));
    two.send(()).unwrap();
    three.send(()).unwrap();
}

#[tokio::test]
async fn as_many_pieces_of_work_run_at_once_as_the_pool_has_members() {
    let (client, _running) = start(SiloConfig::default(), pool(2, Capacity::Unbounded));
    let (events, heard) = unbounded_channel();
    let [(a, one), (b, two), (c, three)] = [0, 1, 2].map(|n| held(n, &events));
    let dug = join3(work(client, a), work(client, b), work(client, c));
    let (dug, ()) = join(dug, steer(heard, [one, two, three])).await;
    assert_eq!(dug, (Ok(0), Ok(1), Ok(2)));
}

#[tokio::test]
async fn as_many_pieces_of_work_run_at_once_on_a_local_silo_too() {
    let binding = TokioLocal::current().unwrap();
    let driver = binding.clone();
    let test = async move {
        let (client, _running) = Quarry::start(binding, pool(2, Capacity::Unbounded));
        let (events, heard) = unbounded_channel();
        let [(a, one), (b, two), (c, three)] = [0, 1, 2].map(|n| held(n, &events));
        let [mut first, mut second, mut third] = [client; 3];
        let dug = join3(
            LocalBlocking::blocking(&mut first, a),
            LocalBlocking::blocking(&mut second, b),
            LocalBlocking::blocking(&mut third, c),
        );
        let (dug, ()) = join(dug, steer(heard, [one, two, three])).await;
        assert_eq!(dug, (Ok(0), Ok(1), Ok(2)));
        let here = thread::current().id();
        let there = LocalBlocking::blocking(&mut first, || thread::current().id()).await;
        assert_ne!(there.unwrap(), here);
    };
    Box::pin(driver.run_until(test)).await;
}

/// On a runtime of one thread, which the work would hold.
#[tokio::test]
async fn grains_answer_while_work_holds_its_thread() {
    let (client, _running) = start(SiloConfig::default(), pool(1, Capacity::Unbounded));
    let (events, mut heard) = unbounded_channel();
    let (piece, release) = held(0, &events);
    let steer = async {
        assert_eq!(heard.recv().await, Some(Event::Started(0)));
        let beat = client.request(&GrainId::<MinerApi>::new(2), Beat).await;
        assert_eq!(beat.unwrap().reply().await, Ok(1));
        release.send(()).unwrap();
    };
    let (began, _turns) = unbounded_channel();
    let (dug, ()) = join(mine(client, 1, began, piece), steer).await;
    assert_eq!(dug, Ok(0));
}

#[tokio::test]
async fn work_that_panics_gives_no_reply_and_the_pool_goes_on() {
    let (client, _running) = start(SiloConfig::default(), pool(1, Capacity::Unbounded));
    // A `()` too, which an empty reply could be taken for.
    assert_eq!(
        work(client, || panic!("as the test wants")).await,
        Err::<(), _>(CallError::NoReply)
    );
    assert_eq!(work(client, || 3).await, Ok(3));
}

/// Nobody waits for room, as the response timeout is zero.
#[tokio::test]
async fn work_that_finds_the_mailbox_full_is_told_so() {
    let config = SiloConfig::builder()
        .response_timeout(Duration::ZERO)
        .build();
    let (client, _running) = start(config, pool(1, Capacity::ONE));
    let (events, mut heard) = unbounded_channel();
    let (piece, release) = held(0, &events);
    let mut running = pin!(work(client, piece));
    let started = join(poll_immediate(&mut running), heard.recv()).await;
    assert_eq!(started, (None, Some(Event::Started(0))));

    let mut queued = pin!(work(client, || 1));
    assert_eq!(poll_immediate(&mut queued).await, None);
    let refused = work(client, || 2).await;
    assert_eq!(refused, Err(CallError::Refused(Refusal::Full)));

    release.send(()).unwrap();
    assert_eq!(join(running, queued).await, (Ok(0), Ok(1)));
}

/// The response timeout, zero here, does not count for the work itself.
#[tokio::test]
async fn work_may_outlast_the_response_timeout() {
    let config = SiloConfig::builder()
        .response_timeout(Duration::ZERO)
        .build();
    let (client, _running) = start(config, pool(1, Capacity::Unbounded));
    let (events, mut heard) = unbounded_channel();
    let (piece, release) = held(0, &events);
    let steer = async {
        assert_eq!(heard.recv().await, Some(Event::Started(0)));
        tokio::time::sleep(Duration::from_millis(5)).await;
        release.send(()).unwrap();
    };
    assert_eq!(join(work(client, piece), steer).await, (Ok(0), ()));
}

/// The clock moves only when the test moves it, as a runtime with blocking
/// work under way does not advance its paused clock.
#[tokio::test(start_paused = true)]
async fn queued_work_whose_message_expired_is_refused_but_not_as_full() {
    let (client, _running) = start(SiloConfig::default(), pool(1, Capacity::Unbounded));
    let (events, mut heard) = unbounded_channel();
    let (first, release) = held(0, &events);
    let (second, _never) = held(1, &events);
    let late = async {
        assert_eq!(heard.recv().await, Some(Event::Started(0)));
        let (began, mut turns) = unbounded_channel();
        let expire = async {
            turns.recv().await.unwrap();
            tokio::time::advance(TTL).await;
            release.send(()).unwrap();
        };
        join(mine(client, 1, began, second), expire).await.0
    };
    let (dug, late) = join(work(client, first), late).await;
    assert_eq!(
        (dug, late),
        (Ok(0), Err(CallError::Refused(Refusal::Other)))
    );
}

#[tokio::test]
async fn drains_wait_for_turns_that_await_running_and_queued_work() {
    let (client, running) = start(SiloConfig::default(), pool(1, Capacity::Unbounded));
    let (events, mut heard) = unbounded_channel();
    let (first, one) = held(0, &events);
    let (second, two) = held(1, &events);
    let (began, mut turns) = unbounded_channel();
    let steer = async {
        assert_eq!(heard.recv().await, Some(Event::Started(0)));
        turns.recv().await.unwrap();
        turns.recv().await.unwrap();
        let mut drain = pin!(running.drain(DrainConfig::default()));
        assert!(poll_immediate(&mut drain).await.is_none());
        one.send(()).unwrap();
        two.send(()).unwrap();
        let drained = drain.await;
        assert!(drained.is_clean(), "{drained:?}");
        let ended = [heard.try_recv(), heard.try_recv(), heard.try_recv()].map(Result::unwrap);
        assert_eq!(ended, [Event::Ended(0), Event::Started(1), Event::Ended(1)]);
    };
    let digs = async {
        let first = mine(client, 1, began.clone(), first);
        let second = mine(client, 2, began.clone(), second);
        join(first, second).await
    };
    assert_eq!(join(digs, steer).await, ((Ok(0), Ok(1)), ()));
}

/// No grain's turn awaits this work: the drain waits for the pool itself.
#[tokio::test]
async fn drains_wait_for_running_and_queued_work_of_clients() {
    let (client, running) = start(SiloConfig::default(), pool(1, Capacity::Unbounded));
    let (events, mut heard) = unbounded_channel();
    let (first, one) = held(0, &events);
    let (second, two) = held(1, &events);
    let steer = async {
        assert_eq!(heard.recv().await, Some(Event::Started(0)));
        let mut drain = pin!(running.drain(DrainConfig::default()));
        assert!(poll_immediate(&mut drain).await.is_none());
        one.send(()).unwrap();
        two.send(()).unwrap();
        let drained = drain.await;
        assert!(drained.is_clean(), "{drained:?}");
        let ended = [heard.try_recv(), heard.try_recv(), heard.try_recv()].map(Result::unwrap);
        assert_eq!(ended, [Event::Ended(0), Event::Started(1), Event::Ended(1)]);
    };
    // Polled in this order, so both are in the mailbox before `steer` hears.
    let digs = join(work(client, first), work(client, second));
    assert_eq!(join(digs, steer).await, ((Ok(0), Ok(1)), ()));
}

/// The stop does not wait for work that began, as nothing can cancel it. It
/// would wait for an hour if the pool did not say what it had left.
#[tokio::test]
async fn a_stop_leaves_work_that_began_running() {
    let config = SiloConfig::builder()
        .response_timeout(Duration::from_secs(3600))
        .build();
    let (client, running) = start(config, pool(1, Capacity::Unbounded));
    let (events, mut heard) = unbounded_channel();
    let (first, release) = held(0, &events);
    let (second, _never) = held(1, &events);
    drop(events);
    let stop = async {
        assert_eq!(heard.recv().await, Some(Event::Started(0)));
        let window = Some(Duration::from_millis(10));
        let window = DrainConfig::builder().window(window).build();
        let drained = running.stop(window).await;
        assert!(drained.cut_short, "{drained:?}");
        assert!(heard.try_recv().is_err(), "the work ended");
    };
    // Polled in this order, so both are in the mailbox before `stop` hears.
    let digs = join(work(client, first), work(client, second));
    let queued = Err(CallError::Refused(Refusal::Other));
    let (dug, ()) = join(digs, stop).await;
    assert_eq!(dug, (Err(CallError::NoReply), queued));

    release.send(()).unwrap();
    assert_eq!(heard.recv().await, Some(Event::Ended(0)));
    assert_eq!(heard.recv().await, None, "a closure is kept");
}
