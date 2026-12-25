//! Reminders of grains kept in a SQLite file, read by a silo of another
//! process.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use rstest::fixture;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::NoReply;
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::SpawnApi;
use teatro::system::Start;
use teatro::system::StoreApi;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::reminders::Elsewhere;
use teatro_fixtures::Patience;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_postcard::Postcard;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::ReminderHosts;
use teatro_silo::RemindersConfig;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::local;
use teatro_tokio::TokioLocal;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

type Binding = Elsewhere<TokioLocal>;

/// A grain that notes when its reminders strike it.
#[teatro::interface(
    name = "turso.gong",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug, Clone)),
)]
trait GongApi {
    fn strike(n: u8);
    /// When, since the epoch, the reminder that strikes with `n` first did.
    #[query]
    fn struck(n: u8) -> Option<Duration>;
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch, Interfaces)]
#[interfaces]
struct Gong {
    struck: [Option<Duration>; 2],
}

impl Grain for Gong {
    type Interface = GongApi;
    type Error = NoReply;
}

impl Virtual for Gong {}

type GongMail = <Gong as Interfaces>::Mailbox;

impl<S: Silo> Handle<Strike, Cx<S, GongApi>> for Gong {
    fn handle(
        &mut self,
        Strike { n }: Strike,
        cx: &mut Cx<S, GongApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let now = cx.silo().binding().since_epoch();
        let struck = &mut self.struck[usize::from(n)];
        *struck = struck.or(now);
        ready(Ok(()))
    }
}

impl<C> Query<Struck, C> for Gong {
    fn query(
        &self,
        Struck { n }: Struck,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Duration>, NoReply>> {
        ready(Ok(self.struck[usize::from(n)]))
    }
}

/// What the silo would carry across links.
enum Wire {}

impl Cluster for Wire {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

/// A silo alone in its cluster, keeping the reminders of gongs in SQLite.
struct Tower {
    binding: Binding,
    config: SiloConfig,
    network: Option<Network<Self>>,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    databases: Host<DatabaseApi, Self>,
    gongs: Host<GongApi, Self, GongMail>,
    gong_store: Host<StoreApi<Gong>, Self>,
    clock: Host<ClockApi<Local>, Self>,
    reminders: ReminderHosts<GongApi, Self>,
    claims: Host<KitClaimsApi, Self>,
}

impl Silo for Tower {
    type Binding = Binding;
    type Flavor = Local;
    type Cluster = Wire;

    fn binding(&self) -> &Binding {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(Tower {
    SpawnApi<LocalTask> => spawner,
    DatabaseApi => databases,
    GongApi => gongs as Gong,
    StoreApi<Gong> => gong_store,
    ClockApi<Local> => clock,
    SetReminderApi<GongApi, _> => reminders,
    KitClaimsApi => claims,
});

const ME: KitPeer = 1;

const GONG: u32 = 7;

/// The time since the epoch as the first silo is started.
const EPOCH: Duration = Duration::from_secs(1_700_000_000);

/// Far longer than the test runs: only the second silo's clock, which is
/// set ahead by almost as much, reaches it.
const DUE: Duration = Duration::from_secs(3600);

/// How much later than a reminder is due the second silo starts.
const BEFORE_DUE: Duration = Duration::from_secs(1);

/// Run `life` in a runtime of its own, as a process does, with a silo that
/// keeps its grains in `file`, is told that `since_epoch` passed since the
/// epoch, and has a monotonic clock `ahead` of a new binding's. The silo
/// ends with the runtime.
fn process<T>(
    file: &Scratch,
    since_epoch: Duration,
    ahead: Duration,
    life: impl AsyncFnOnce(SiloHandle<Tower>) -> T,
) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let tokio = TokioLocal::current().unwrap().with_since_epoch(since_epoch);
        let binding = Elsewhere::new(tokio.clone(), ahead);
        tokio
            .run_until(async {
                let path = file.path().join("reminders.db");
                let database = turso::Builder::new_local(path.to_str().unwrap())
                    .build()
                    .await
                    .unwrap();
                let database = Database::new(&database, &DatabaseConfig::default())
                    .await
                    .unwrap();
                let store = TursoStore::new(Postcard, &TursoConfig::default());
                let mut boot = Boot::new();
                let config = HostConfig::default;
                let joining = Joining {
                    me: ME,
                    codec: Postcard,
                    seed: teatro_tokio::seed().unwrap(),
                    config: ClusterConfig::default(),
                    links: local::pin_all(&mut boot, config(), KitLink::<Binding>::new(ME, vec![])),
                    directory: local::pin_all(&mut boot, config(), KitDirectory::new(ME)),
                };
                let network = local::network(&mut boot, joining);
                let silo = Tower {
                    binding,
                    config: SiloConfig::default(),
                    network: Some(network),
                    spawner: local::spawner(&mut boot, config()),
                    databases: local::pin_all(&mut boot, config(), database),
                    gongs: local::host_virtual::<Gong, _>(&mut boot, config()),
                    gong_store: local::pin_all(&mut boot, config(), store.grain()),
                    clock: local::clock(&mut boot, ClockConfig::default()),
                    reminders: local::host_reminders(&mut boot, RemindersConfig::default(), &store),
                    claims: local::pin_all(&mut boot, config(), KitClaims::default()),
                };
                let running = boot.start(silo).unwrap();
                life(running.handle()).await
            })
            .await
    })
}

impl Tower {
    async fn start(
        silo: &SiloHandle<Self>,
        name: &'static str,
        due: Duration,
        period: Option<Duration>,
        n: u8,
    ) {
        let reminder = GrainId::<SetReminderApi<GongApi, GongMail>>::new((
            GrainId::new(GONG),
            ReminderName::new(name),
        ));
        let start = Start::new(Schedule { due, period }, Gong::mail(Strike { n }));
        let awaiting = Client::new(silo)
            .request_local(&reminder, start)
            .await
            .map_err(|_| CallError::Refused(Refusal::Other))
            .unwrap();
        assert_eq!(awaiting.reply().await, Ok(()), "the reminder was refused");
    }

    async fn struck(silo: &SiloHandle<Self>, n: u8) -> Option<Duration> {
        let gong = GrainId::<GongApi>::new(GONG);
        let awaiting = Client::new(silo)
            .request_local(&gong, Struck { n })
            .await
            .map_err(|_| CallError::Refused(Refusal::Other))
            .unwrap();
        awaiting.reply().await.unwrap()
    }
}

/// Where the test keeps its database.
#[fixture]
fn file() -> Scratch {
    Scratch::new("turso-reminders", &ScratchSetup::default()).unwrap()
}

/// Reminders kept in a file fire on a silo of another process, whose monotonic
/// clock has another origin, no earlier than they are due, although the first
/// one ended without a drain and nothing touches their reminder grain.
#[rstest]
fn reminders_in_a_file_keep_their_deadlines_in_another_process(file: Scratch) {
    let started = process(&file, EPOCH, DUE * 3, async |silo| {
        let started = silo.binding.since_epoch().unwrap();
        Tower::start(&silo, "once", DUE, None, 0).await;
        Tower::start(&silo, "every", DUE, Some(DUE), 1).await;
        started
    });
    let later = (EPOCH + DUE).saturating_sub(BEFORE_DUE);
    process(&file, later, Duration::ZERO, async |silo| {
        let rang = Patience::builder()
            .within(Duration::from_secs(30))
            .every(Duration::from_millis(20))
            .build()
            .eventually_after(
                |span| silo.binding.sleep(span),
                || async {
                    Tower::struck(&silo, 0).await.is_some()
                        && Tower::struck(&silo, 1).await.is_some()
                },
            )
            .await;
        assert!(rang, "a reminder of the file did not fire");
        for n in [0, 1] {
            let struck = Tower::struck(&silo, n).await.unwrap();
            assert!(
                struck >= started + DUE,
                "reminder {n} fired early: {struck:?}"
            );
        }
    });
}
