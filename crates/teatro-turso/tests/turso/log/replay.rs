//! A persistent channel over the log in a file: what a process that ended took
//! in, the next one on the same files runs, once and in order.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test fixtures fail loudly"
)]

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::time::Duration;

use async_channel::Receiver;
use async_channel::Sender;
use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Settled;
use teatro::Undelivered;
use teatro::Virtual;
use teatro::system::Append;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::ForgetEntries;
use teatro::system::Identify;
use teatro::system::Identity;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::Load;
use teatro::system::LogApi;
use teatro::system::Logged;
use teatro::system::Read;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::LEFT;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_postcard::Postcard;
use teatro_router::beyond::Alone;
use teatro_silo::Awaiting;
use teatro_silo::Boot;
use teatro_silo::ChannelApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::ReplayConfig;
use teatro_silo::Running;
use teatro_silo::Seed;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::MessageLog;
use teatro_turso::StoreGrain;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::time::timeout;

use super::files;
use super::open;
use super::page;

/// How long a child process, or one wait of a test, may take on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

/// The ledger the tests send to.
const KEY: u32 = 1;

/// Grains that note every number they are sent.
#[teatro::interface(
    name = "turso.replay.ledger",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait LedgerApi {
    #[message(name = "turso.replay.enter")]
    fn enter(n: u32);
    #[message(name = "turso.replay.list")]
    #[query]
    fn list() -> Vec<u32>;
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
struct Ledger {
    numbers: Vec<u32>,
    settled: Settled,
}

impl Grain for Ledger {
    type Interface = LedgerApi;
    type Error = NoReply;
}

impl Virtual for Ledger {
    fn settled(&mut self) -> Option<&mut Settled> {
        Some(&mut self.settled)
    }
}

impl<C> Handle<Enter, C> for Ledger {
    fn handle(
        &mut self,
        Enter { n }: Enter,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.numbers.push(n);
        ready(Ok(()))
    }
}

impl<C> Query<List, C> for Ledger {
    fn query(
        &self,
        List: List,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<u32>, NoReply>> + Send {
        ready(Ok(self.numbers.clone()))
    }
}

/// What the test hears of.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Event {
    /// The store handed out the ledger, with these numbers if it had one.
    Loaded(Option<Vec<u32>>),
    /// The store took the ledger with these numbers.
    Saved(Vec<u32>),
    /// The store refused the ledger.
    Refused,
    /// The log forgot what it was asked to.
    Forgot,
}

/// How a silo's stores behave.
#[derive(Debug, Clone, Copy)]
struct Terms {
    /// How many saves the ledgers' store takes before it refuses the rest.
    saves: usize,
    /// Whether the process ends as the log is asked to forget an entry. It
    /// tells its parent of that and of each save before.
    dies_forgetting: bool,
}

impl Default for Terms {
    fn default() -> Self {
        Self {
            saves: usize::MAX,
            dies_forgetting: false,
        }
    }
}

type Ledgers = StoreGrain<Ledger, Postcard>;

/// The store of the ledgers, which takes only so many saves.
#[derive(Dispatch)]
struct Shelf {
    store: Ledgers,
    saves: usize,
    tells_saves: bool,
    events: Sender<Event>,
}

impl Grain for Shelf {
    type Interface = StoreApi<Ledger>;
    type Error = <Ledgers as Grain>::Error;
}

impl Pinned for Shelf {}

impl<C: Send> Handle<Load<Ledger>, C> for Shelf
where
    Ledgers: Handle<Load<Ledger>, C>,
{
    async fn handle(
        &mut self,
        load: Load<Ledger>,
        cx: &mut C,
    ) -> Result<Option<(Ledger, ETag)>, Self::Error> {
        let loaded = self.store.handle(load, cx).await?;
        let numbers = loaded.as_ref().map(|(ledger, _)| ledger.numbers.clone());
        let _test_gone = self.events.try_send(Event::Loaded(numbers));
        Ok(loaded)
    }
}

impl<C: Send> Handle<Save<Ledger>, C> for Shelf
where
    Ledgers: Handle<Save<Ledger>, C>,
{
    async fn handle(
        &mut self,
        save: Save<Ledger>,
        cx: &mut C,
    ) -> Result<Saved<Ledger>, Self::Error> {
        let Some(left) = self.saves.checked_sub(1) else {
            let _test_gone = self.events.try_send(Event::Refused);
            return Ok(Saved {
                grain: save.grain,
                outcome: Err(Conflict),
            });
        };
        self.saves = left;
        let saved = self.store.handle(save, cx).await?;
        if saved.outcome.is_ok() {
            let numbers = saved.grain.numbers.clone();
            if self.tells_saves {
                tell(format_args!("saved {numbers:?}"));
            }
            let _test_gone = self.events.try_send(Event::Saved(numbers));
        }
        Ok(saved)
    }
}

impl<C: Send> Handle<Clear<Ledger>, C> for Shelf
where
    Ledgers: Handle<Clear<Ledger>, C>,
{
    fn handle(
        &mut self,
        clear: Clear<Ledger>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, Self::Error>> + Send {
        self.store.handle(clear, cx)
    }
}

/// The log, which tells the test what it forgot.
#[derive(Dispatch)]
struct Journal {
    log: MessageLog,
    dies_forgetting: bool,
    events: Sender<Event>,
}

impl Grain for Journal {
    type Interface = LogApi;
    type Error = <MessageLog as Grain>::Error;
}

impl Pinned for Journal {}

duplicate! {
    [
        message    reply;
        [Identify] [Identity];
        [Append]   [Option<u64>];
        [Lines]    [LinePage];
        [Read]     [Vec<Logged>];
    ]
    impl<C: Send> Handle<message, C> for Journal {
        fn handle(
            &mut self,
            msg: message,
            cx: &mut C,
        ) -> impl Future<Output = Result<reply, Self::Error>> + Send {
            Handle::handle(&mut self.log, msg, cx)
        }
    }
}

impl<C: Send> Handle<ForgetEntries, C> for Journal {
    async fn handle(&mut self, forget: ForgetEntries, cx: &mut C) -> Result<(), Self::Error> {
        if self.dies_forgetting {
            tell(format_args!("forgetting"));
            std::process::abort();
        }
        Handle::handle(&mut self.log, forget, cx).await?;
        let _test_gone = self.events.try_send(Event::Forgot);
        Ok(())
    }
}

/// A cluster of one silo.
enum Shops {}

impl Cluster for Shops {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

struct Shop {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    ledgers: Host<LedgerApi, Self>,
    shelf: Host<StoreApi<Ledger>, Self>,
    databases: Host<DatabaseApi, Self>,
    outbox: Host<ChannelApi<Self>, Self>,
    log: Host<LogApi, Self>,
    network: Network<Self>,
}

impl Silo for Shop {
    type Binding = Tokio;
    type Cluster = Shops;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }
}

teatro_silo::routes!(Shop {
    SpawnApi<SendTask> => spawner,
    through outbox: LedgerApi => ledgers,
    StoreApi<Ledger> => shelf,
    DatabaseApi => databases,
    LogApi => log,
});

/// The files of a silo, which the next one opens again.
fn file(dir: &str, name: &str) -> String {
    format!("{dir}/{name}")
}

async fn open_log(dir: &str) -> MessageLog {
    open(&file(dir, "log.db")).await
}

/// How many entries wait in a page of the log, which has one line at most.
fn waiting(page: &LinePage) -> usize {
    page.lines.iter().map(|waiting| waiting.entries).sum()
}

/// A silo of this process, on the files in a directory.
struct Life {
    client: Client<Shop>,
    events: Receiver<Event>,
    /// What came from `events` so far.
    heard: Vec<Event>,
    _running: Running<Shop>,
}

impl Life {
    async fn start(dir: &str, terms: Terms) -> Self {
        let (told, events) = async_channel::unbounded();
        let database = Database::open(&file(dir, "state.db"), &DatabaseConfig::default())
            .await
            .unwrap();
        let shelf = Shelf {
            store: TursoStore::new(Postcard, &TursoConfig::default()).grain(),
            saves: terms.saves,
            tells_saves: terms.dies_forgetting,
            events: told.clone(),
        };
        let journal = Journal {
            log: open_log(dir).await,
            dies_forgetting: terms.dies_forgetting,
            events: told,
        };
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let links = KitLink::<Tokio>::new(LEFT, Vec::new());
        let joining = Joining {
            me: LEFT,
            codec: Postcard,
            seed: Seed::from_bytes([3; 16]),
            config: ClusterConfig::default(),
            links: shared::pin_all(&mut boot, config(), links),
            directory: shared::pin_all(&mut boot, config(), Alone::new()),
        };
        let replay = ReplayConfig::builder().retry_every(Duration::from_millis(10));
        let silo: &'static Shop = Box::leak(Box::new(Shop {
            binding: Tokio::current().unwrap(),
            config: SiloConfig::default(),
            spawner: shared::spawner(&mut boot, config()),
            ledgers: shared::host_virtual::<Ledger, _>(&mut boot, config()),
            shelf: shared::pin_all(&mut boot, config(), shelf),
            databases: shared::pin_all(&mut boot, config(), database),
            outbox: shared::channel(&mut boot, replay.build()),
            log: shared::pin_all(&mut boot, config(), journal),
            network: shared::network(&mut boot, joining),
        }));
        let running = boot.start(silo).expect("the silo starts");
        Self {
            client: Client::new(silo),
            events,
            heard: Vec::new(),
            _running: running,
        }
    }

    /// The silo after one that died, on the same files.
    async fn next(dir: &str) -> Self {
        timeout(WITHIN, Self::start(dir, Terms::default()))
            .await
            .expect("the next silo opens its files in time")
    }

    /// What `wait` comes to, or a failure that tells what it was for and what
    /// the test heard until then.
    async fn bounded<T>(&mut self, what: &str, wait: impl AsyncFnOnce(&mut Self) -> T) -> T {
        if let Ok(came) = timeout(WITHIN, wait(self)).await {
            return came;
        }
        while let Ok(event) = self.events.try_recv() {
            self.heard.push(event);
        }
        panic!("{what} took over {WITHIN:?}, after {:?}", self.heard)
    }

    /// Send the ledger each of `numbers`, once the log has the one before.
    async fn enter(&mut self, numbers: impl IntoIterator<Item = u32>) {
        for n in numbers {
            let what = format!("storing {n}");
            let sent = self.bounded(&what, async |life| {
                let ledger = GrainId::<LedgerApi>::new(KEY);
                life.client.post(&ledger, Enter { n }).await
            });
            let sent = sent.await;
            sent.map_err(|undelivered| undelivered.error()).unwrap();
        }
    }

    async fn hear(&mut self, wanted: &Event) {
        loop {
            let event = self.events.recv().await.unwrap();
            self.heard.push(event);
            if self.heard.last() == Some(wanted) {
                return;
            }
        }
    }

    /// Wait until the test hears of `wanted`.
    async fn until(&mut self, wanted: Event) {
        let what = format!("waiting for {wanted:?}");
        self.bounded(&what, async |life| life.hear(&wanted).await)
            .await;
    }

    /// Wait until the log has forgotten every entry, and tell what the ledger
    /// noted.
    async fn settled(&mut self) -> Vec<u32> {
        self.bounded("forgetting every entry", async |life| {
            let log = GrainId::<LogApi>::new(());
            loop {
                life.hear(&Event::Forgot).await;
                let lines = Lines {
                    after: None,
                    limit: NonZeroUsize::MIN,
                };
                if waiting(&answer(life.client.request(&log, lines).await).await) == 0 {
                    return;
                }
            }
        })
        .await;
        self.bounded("listing the ledger", async |life| {
            let ledger = GrainId::<LedgerApi>::new(KEY);
            answer(life.client.request(&ledger, List).await).await
        })
        .await
    }
}

/// The answer to a request, once it comes.
async fn answer<M, T: 'static>(asked: Result<Awaiting<Shop, T>, Undelivered<M>>) -> T {
    let asked = asked.map_err(|undelivered| undelivered.error()).unwrap();
    asked.reply().await.unwrap()
}

/// The first life of the first test: it settles one message, and ends with
/// three that its ledger could not save.
async fn accept_and_die(dir: &str) {
    let terms = Terms {
        saves: 1,
        ..Terms::default()
    };
    let mut life = Life::start(dir, terms).await;
    life.enter([1]).await;
    life.until(Event::Saved(vec![1])).await;
    life.enter(2..=4).await;
    life.until(Event::Refused).await;
    tell(format_args!("refused"));
    std::process::abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_a_dead_silo_could_not_save_run_once_and_in_order_in_the_next() {
    if let Some(dir) = part() {
        return accept_and_die(&dir).await;
    }
    let files = files();
    let dir = files.path().to_str().unwrap();
    let test = concat!(
        module_path!(),
        "::messages_a_dead_silo_could_not_save_run_once_and_in_order_in_the_next"
    );
    let ended = rerun(test, dir, WITHIN);
    assert_eq!(ended.told(), ["refused"], "{ended:#?}");
    assert!(ended.aborted(), "{ended:#?}");
    // The log may or may not have forgotten the first, which was saved.
    let left = waiting(&page(&mut open_log(dir).await, None, 1).await);
    assert!((3..=4).contains(&left), "{left} entries were left");

    let mut life = Life::next(dir).await;
    assert_eq!(life.settled().await, [1, 2, 3, 4]);
}

/// The first life of the second test, which ends as its log is asked to
/// forget the message that its ledger saved.
async fn save_and_die(dir: &str) {
    let terms = Terms {
        dies_forgetting: true,
        ..Terms::default()
    };
    let mut life = Life::start(dir, terms).await;
    life.enter([1]).await;
    core::future::pending::<()>().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_saved_but_not_forgotten_does_not_take_effect_again() {
    if let Some(dir) = part() {
        return save_and_die(&dir).await;
    }
    let files = files();
    let dir = files.path().to_str().unwrap();
    let test = concat!(
        module_path!(),
        "::a_message_saved_but_not_forgotten_does_not_take_effect_again"
    );
    let ended = rerun(test, dir, WITHIN);
    assert_eq!(ended.told(), ["saved [1]", "forgetting"], "{ended:#?}");
    assert!(ended.aborted(), "{ended:#?}");
    assert_eq!(waiting(&page(&mut open_log(dir).await, None, 1).await), 1);

    let mut life = Life::next(dir).await;
    life.enter([2, 3]).await;
    assert_eq!(life.settled().await, [1, 2, 3]);
    // The first process did save it, and did not only say so.
    let loaded = Event::Loaded(Some(vec![1]));
    assert_eq!(life.heard.first(), Some(&loaded), "{:?}", life.heard);
}
