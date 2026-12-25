//! What one look of a silo through the store of its reminder grains costs:
//! how long it takes to read every table, and how much time of a processor the
//! silo's thread, and all threads of the process, spend on it, for stores in
//! SQLite and in NATS. What the NATS server spends is not counted.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]
#![expect(clippy::print_stdout, reason = "the harness prints its table")]

use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::time::Instant;

use futures_util::StreamExt as _;
use futures_util::stream;
use rustix::time::ClockId;
use rustix::time::clock_gettime;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Virtual;
use teatro::system::Load;
use teatro::system::ReminderName;
use teatro::system::Save;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::StoreApi;
use teatro_bench::BenchConfig;
use teatro_bench::report::table;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStores;
use teatro_silo::Network;
use teatro_silo::ReminderHosts;
use teatro_silo::Reminders;
use teatro_silo::RemindersConfig;
use teatro_silo::ScanConfig;
use teatro_silo::Scans;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Stores;
use teatro_silo::local;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

teatro_bench::use_jemalloc!();

#[teatro::interface(
    name = "bench.chime",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
trait ChimeApi {
    fn strike(n: u64);
}

#[derive(Debug, Default, Clone, LocalDispatch, Interfaces)]
#[interfaces]
struct Chime;

impl Grain for Chime {
    type Interface = ChimeApi;
    type Error = NoReply;
}

impl Virtual for Chime {}

impl<C> LocalHandle<Strike, C> for Chime {
    fn handle(&mut self, _: Strike, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

type ChimeMail = <Chime as Interfaces>::Mailbox;
type Tables = Reminders<ChimeApi, ChimeMail>;

enum Wire {}

impl Cluster for Wire {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

struct Node {
    binding: TokioLocal,
    config: SiloConfig,
    network: Option<Network<Self>>,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    databases: Host<DatabaseApi, Self>,
    chimes: Host<ChimeApi, Self, ChimeMail>,
    chime_store: Host<StoreApi<Chime>, Self>,
    clock: Host<ClockApi<Local>, Self>,
    reminders: ReminderHosts<ChimeApi, Self>,
    claims: Host<KitClaimsApi, Self>,
}

impl Silo for Node {
    type Binding = TokioLocal;
    type Flavor = Local;
    type Cluster = Wire;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(Node {
    SpawnApi<LocalTask> => spawner,
    DatabaseApi => databases,
    ChimeApi => chimes as Chime,
    StoreApi<Chime> => chime_store,
    ClockApi<Local> => clock,
    SetReminderApi<ChimeApi, _> => reminders,
    KitClaimsApi => claims,
});

const ME: KitPeer = 1;

/// Longer than the harness runs.
const NEVER: Duration = Duration::from_secs(1_000_000);

fn node<P, G, C>(binding: TokioLocal, database: Option<Database>, stores: P) -> &'static Node
where
    P: Stores<Tables, Grain = G> + Scans<Tables, Scanner = C>,
    G: local::PinAll<Node, Interface = StoreApi<Tables>>,
    C: local::PinAll<Node, Interface = ScanApi<Tables>>,
{
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let joining = Joining {
        me: ME,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: local::pin_all(
            &mut boot,
            config(),
            KitLink::<TokioLocal>::new(ME, Vec::new()),
        ),
        directory: local::pin_all(&mut boot, config(), KitDirectory::new(ME)),
    };
    let scan = ScanConfig::builder().every(Some(NEVER)).build();
    let reminders = RemindersConfig::builder().scan(scan).build();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding,
        config: SiloConfig::default(),
        network: Some(local::network(&mut boot, joining)),
        spawner: local::spawner(&mut boot, config()),
        databases: database.map_or_else(Host::nothing, |database| {
            local::pin_all(&mut boot, config(), database)
        }),
        chimes: local::host_virtual::<Chime, _>(&mut boot, config()),
        chime_store: local::pin_all(&mut boot, config(), Stores::<Chime>::grain(&MemoryStores)),
        clock: local::clock(&mut boot, ClockConfig::default()),
        reminders: local::host_reminders(&mut boot, reminders, stores),
        claims: local::pin_all(&mut boot, config(), KitClaims::default()),
    }));
    assert!(boot.start(node).is_ok(), "the binding refused a grain");
    node
}

/// Keep the table of a grain with one reminder, not due for long, for each of
/// the grains `from..to`.
async fn fill(client: Client<Node>, from: u32, to: u32) {
    let reminder = GrainId::<SetReminderApi<ChimeApi, ChimeMail>>::new((
        GrainId::new(u32::MAX),
        ReminderName::new("chime"),
    ));
    let start = Start::new(Schedule::once(NEVER), Chime::mail(Strike { n: 1 }));
    let armed = client.request_local(&reminder, start).await.unwrap();
    assert_eq!(armed.reply().await, Ok(()));
    let tables = |key| GrainId::<StoreApi<Tables>>::new(GrainId::new(key));
    let model = client.request_local(&tables(u32::MAX), Load::new()).await;
    let (model, _) = model.unwrap().reply().await.unwrap().unwrap();
    stream::iter(from..to)
        .for_each_concurrent(256, |key| {
            let save = Save {
                grain: model.clone(),
                expected: None,
            };
            async move {
                let saved = client.request_local(&tables(key), save).await.unwrap();
                assert!(saved.reply().await.unwrap().outcome.is_ok());
            }
        })
        .await;
}

/// The processor time that `clock` counted so far, whoever else uses the
/// machine.
fn spent(clock: ClockId) -> Duration {
    clock_gettime(clock).try_into().unwrap()
}

/// What a look costs.
#[derive(Clone, Copy)]
struct Cost {
    pages: usize,
    elapsed: Duration,
    /// Of the silo's thread.
    thread: Duration,
    /// Of all threads, those a store starts included.
    process: Duration,
}

/// Read every table, `limit` at a time, as a look does that finds nothing
/// due.
async fn look(client: Client<Node>, limit: NonZeroUsize) -> Cost {
    let scanner = GrainId::<ScanApi<Tables>>::new(());
    let thread = spent(ClockId::ThreadCPUTime);
    let process = spent(ClockId::ProcessCPUTime);
    let began = Instant::now();
    let (mut pages, mut cursor) = (0, None);
    loop {
        let scan = Scan::new(limit, |_: &Tables| false).after(cursor);
        let page = client.request_local(&scanner, scan).await.unwrap();
        cursor = page.reply().await.unwrap().next;
        pages += 1;
        if cursor.is_none() {
            break;
        }
    }
    Cost {
        pages,
        elapsed: began.elapsed(),
        thread: spent(ClockId::ThreadCPUTime).saturating_sub(thread),
        process: spent(ClockId::ProcessCPUTime).saturating_sub(process),
    }
}

async fn measure(store: &str, client: Client<Node>, config: &BenchConfig) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    let mut filled = 0;
    for &tables in &config.scanned {
        fill(client, filled, tables).await;
        filled = tables;
        for &limit in &config.scan_pages {
            let mut looks = Vec::new();
            for _ in 0..config.scan_looks {
                looks.push(look(client, limit).await);
            }
            looks.sort_unstable_by_key(|cost| cost.process);
            let cost = looks[looks.len() / 2];
            rows.push(vec![
                format!("{store}/{tables}_tables/{limit}_a_page"),
                cost.pages.to_string(),
                format!("{:.1?}", cost.elapsed),
                format!("{:.1?}", cost.thread),
                format!("{:.1?}", cost.process),
            ]);
        }
    }
    rows
}

fn on_a_thread<T>(work: impl AsyncFnOnce(TokioLocal) -> T) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let binding = TokioLocal::current().unwrap();
        binding.clone().run_until(work(binding)).await
    })
}

fn main() {
    let config = BenchConfig::from_env();
    let mut rows = on_a_thread(async |binding| {
        let file = Scratch::new("bench-scans", &ScratchSetup::default()).unwrap();
        let path = file.path().join("scans.db");
        let database = turso::Builder::new_local(path.to_str().unwrap());
        let database = database.build().await.unwrap();
        let database = Database::new(&database, &DatabaseConfig::default())
            .await
            .unwrap();
        let store = TursoStore::new(Postcard, &TursoConfig::default());
        let node = node(binding, Some(database), &store);
        measure("turso", Client::new(node), &config).await
    });
    rows.extend(on_a_thread(async |binding| {
        let Some(server) = teatro_fixtures::nats().await else {
            return Vec::new();
        };
        let jetstream = async_nats::jetstream::new(server.connect().await);
        let timer = Tokio::current().unwrap();
        let store = NatsStore::open(&jetstream, &timer, Postcard, &StoreConfig::default())
            .await
            .unwrap();
        let node = node(binding, None, &store);
        measure("nats", Client::new(node), &config).await
    }));
    let head = ["scan", "pages", "elapsed", "thread", "process"];
    println!("{}", table(&head, &rows));
}
