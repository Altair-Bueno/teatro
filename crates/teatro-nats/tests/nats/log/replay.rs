//! A persistent channel over the log: what a process that ended took in, the
//! next one on the same stream runs, once and in order.

use core::future::Future;
use core::future::pending;
use core::num::NonZeroUsize;
use core::time::Duration;

use async_nats::jetstream;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use teatro::Dispatch;
use teatro::grain::Grain;
use teatro::grain::GrainId;
use teatro::grain::Handle;
use teatro::grain::Query;
use teatro::grain::Virtual;
use teatro::messaging::NoReply;
use teatro::persistence::Settled;
use teatro::placement::Anywhere;
use teatro::system::log::Lines;
use teatro::system::log::LogApi;
use teatro::system::spawn::SpawnApi;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::LEFT;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_nats::log::NatsLog;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_nats::store::StoreGrain;
use teatro_postcard::Postcard;
use teatro_router::beyond::Alone;
use teatro_silo::Boot;
use teatro_silo::ChannelApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::ReplayConfig;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::binding::SendTask;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Stored;
use teatro_silo::host::StoredConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use tokio::time::sleep;
use tokio::time::timeout;

use super::open;
use super::waiting;
use crate::server::connect;
use crate::server::nats;

/// How long a child process or a wait may take on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

const KEY: u32 = 1;

/// Grains that note every number they are sent.
#[teatro::interface(
    name = "nats.replay.ledger",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait LedgerApi {
    #[message(name = "nats.replay.enter")]
    fn enter(n: u32);
    #[message(name = "nats.replay.list")]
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

impl<C: Send> Handle<Enter, C> for Ledger {
    /// In the process that dies, the second one is never done with.
    async fn handle(&mut self, Enter { n }: Enter, _: &mut C) -> Result<(), NoReply> {
        self.numbers.push(n);
        if n == 2 && part().is_some() {
            pending::<()>().await;
        }
        Ok(())
    }
}

impl<C> Query<List, C> for Ledger {
    fn query(
        &self,
        List: List,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<u32>, NoReply>> + Send {
        core::future::ready(Ok(self.numbers.clone()))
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
    ledgers: Stored<Ledger, Self>,
    outbox: Host<ChannelApi<Self>, Self>,
    log: Host<LogApi, Self>,
    network: Network<Self>,
}

impl Silo for Shop {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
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
    through outbox: stored LedgerApi = Ledger => ledgers,
    LogApi => log,
});
teatro_silo::tasks!(Shop {
    virtual Ledger,
    pinned StoreGrain<Ledger, Postcard>,
    pinned NatsLog,
    pinned KitLink<Tokio>,
    pinned Alone<Vec<u8>, KitPeer>,
});

async fn start(address: &str) -> (Client<Shop>, Running<Shop>) {
    let binding = Tokio::current().unwrap();
    let nats = connect(address).await;
    let jetstream = jetstream::new(nats.clone());
    let states = StoreConfig::default();
    let store = NatsStore::open(&jetstream, &binding, Postcard, &states);
    let store = store.await.unwrap();
    let log = open(nats).await;
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let links = KitLink::<Tokio>::new(LEFT, Vec::new());
    let joining = Joining {
        me: LEFT,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: shared::pin_all(&mut boot, config(), links),
        directory: shared::pin_all(&mut boot, config(), Alone::new()),
    };
    let replay = ReplayConfig::builder().retry_every(Duration::from_millis(10));
    let silo: &'static Shop = Box::leak(Box::new(Shop {
        binding,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        ledgers: shared::host_stored(&mut boot, StoredConfig::default(), store),
        outbox: shared::channel(&mut boot, replay.build()),
        log: shared::pin_all(&mut boot, config(), log),
        network: shared::network(&mut boot, joining),
    }));
    let running = boot.start(silo).unwrap();
    (Client::new(silo), running)
}

/// Send the ledger each of `numbers`, once the log has the one before.
async fn enter(client: Client<Shop>, numbers: impl IntoIterator<Item = u32>) {
    let ledger = GrainId::<LedgerApi>::new(KEY);
    for n in numbers {
        let sent = client.post(&ledger, Enter { n }).await;
        sent.map_err(|undelivered| undelivered.error()).unwrap();
    }
}

/// How many entries the log of a running silo has.
async fn left(client: Client<Shop>) -> usize {
    let lines = Lines {
        after: None,
        limit: NonZeroUsize::MIN,
    };
    let page = client.request(&GrainId::<LogApi>::new(()), lines).await;
    let page = page.map_err(|undelivered| undelivered.error()).unwrap();
    let page = page.reply().await.unwrap();
    page.lines.iter().map(|waiting| waiting.entries).sum()
}

async fn accept_and_die(address: &str) {
    let (client, _running) = start(address).await;
    enter(client, 1..=4).await;
    tell(format_args!("accepted"));
    std::process::abort();
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_of_a_dead_silo_run_once_and_in_order_in_the_next() {
    if let Some(address) = part() {
        return accept_and_die(&address).await;
    }
    let Some(server) = nats().await else { return };
    let test = concat!(
        module_path!(),
        "::messages_of_a_dead_silo_run_once_and_in_order_in_the_next"
    );
    let ended = rerun(test, &server.address(), WITHIN);
    assert_eq!(ended.told(), ["accepted"], "{ended:#?}");
    assert!(ended.aborted(), "{ended:#?}");
    // The log may or may not have forgotten the first.
    let waiting = waiting(&mut open(server.connect().await).await).await;
    assert!(matches!(waiting[..], [3 | 4]), "{waiting:?} were left");

    let (client, _running) = start(&server.address()).await;
    enter(client, [5]).await;
    let settled = timeout(WITHIN, async {
        while left(client).await > 0 {
            sleep(Duration::from_millis(10)).await;
        }
    });
    settled.await.unwrap();
    let listed = client.request(&GrainId::<LedgerApi>::new(KEY), List).await;
    let listed = listed.map_err(|undelivered| undelivered.error()).unwrap();
    assert_eq!(listed.reply().await.unwrap(), [1, 2, 3, 4, 5]);
}
