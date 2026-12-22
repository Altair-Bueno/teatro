//! Reminders kept in a SQLite file: grains register them through their
//! silo's reminder grain, and the silo's firings deliver them.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test fixtures fail loudly"
)]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use duplicate::duplicate;
use rstest::fixture;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::runtime::Fingerprint;
use teatro::runtime::Postcard;
use teatro::system::Forget;
use teatro::system::LocalForget;
use teatro::system::LocalSetReminder;
use teatro::system::ReminderApi;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminder;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_fixtures::Patience;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::conformance::KitClaims;
use teatro_silo::conformance::KitClaimsApi;
use teatro_silo::conformance::KitDirectory;
use teatro_silo::conformance::KitLink;
use teatro_silo::conformance::KitPeer;
use teatro_silo::local;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use teatro_tokio::TokioLocal;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::Firing;
use teatro_turso::Firings;
use teatro_turso::Known;
use teatro_turso::LocalDelivery;
use teatro_turso::ReminderConfig;
use teatro_turso::ReminderTable;
use teatro_turso::ReminderTableApi;
use teatro_turso::ReminderTableConfig;
use teatro_turso::SendDelivery;
use teatro_turso::SettleReminder;
use teatro_turso::TakeReminder;
use teatro_turso::Taken;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use teatro_turso::WallClock;

/// A counter that reminds itself to count.
#[teatro::interface(
    name = "turso.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait TallyApi {
    /// Count by `by`, after failing as often as `failures` says in total.
    fn bump(by: u32, failures: u32) -> u32;
    /// The count, and how often counting failed.
    #[query]
    fn read() -> (u32, u32);
    /// Be reminded of `bump`, and tell whether the silo took the reminder.
    fn arm(schedule: Schedule, bump: Bump) -> bool;
    /// Drop the reminder, and tell whether the silo did.
    fn disarm() -> bool;
    /// Be reminded of a message no silo knows how to deliver.
    #[message(name = "turso.tally.arm-unknown")]
    fn arm_unknown() -> bool;
    /// Count one, after this many milliseconds.
    fn nap(millis: u64);
    /// Be reminded at once to nap.
    #[message(name = "turso.tally.arm-nap")]
    fn arm_nap(nap: Nap) -> bool;
    /// Carry bytes to nowhere.
    fn ballast(bytes: Vec<u8>);
    /// Be reminded of `chime`, and tell whether the silo took the reminder.
    fn arm_chime(schedule: Schedule, by: u32, failures: u32) -> bool;
    /// Be reminded at once of `lapse`.
    fn arm_lapse() -> bool;
}

/// What only a tally reminds itself of.
#[teatro::interface(
    private,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug))
)]
trait TallyReminders {
    /// Count by `by`, after failing as often as `failures` says in total.
    #[message(name = "turso.tally.chime")]
    fn chime(by: u32, failures: u32) -> u32;
    /// Count one, unless it expired first, which it always does.
    #[message(name = "turso.tally.lapse", ttl = Duration::from_nanos(1))]
    fn lapse();
}

type TallyMail = <Tally as Interfaces>::Mailbox;

const WAKE: ReminderName = ReminderName::new("wake");

const KEY: u32 = 300;

const ME: KitPeer = 1;

#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch, Dispatch, Interfaces)]
#[interfaces(TallyReminders)]
struct Tally {
    count: u32,
    failures: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl Tally {
    fn count(&mut self, by: u32, failures: u32) -> Result<u32, NoReply> {
        if self.failures < failures {
            self.failures += 1;
            return Err(NoReply);
        }
        self.count += by;
        Ok(self.count)
    }
}

duplicate! {
[
    handle_trait set_reminder_trait forget_trait maybe_send any_cx nap_bounds;
    [LocalHandle] [LocalSetReminder] [LocalForget] [] [C] [];
    [Handle] [SetReminder] [Forget] [+ Send] [C: Send] [
        Cx<S, TallyApi>: Send,
        <S::Binding as teatro_silo::Binding>::Sleep: Send,
    ];
]
impl<C> handle_trait<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by, failures }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(self.count(by, failures))
    }
}

impl<C> handle_trait<Chime, C> for Tally {
    fn handle(
        &mut self,
        Chime { by, failures }: Chime,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        ready(self.count(by, failures))
    }
}

impl<C> handle_trait<Lapse, C> for Tally {
    fn handle(&mut self, Lapse {}: Lapse, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.count += 1;
        ready(Ok(()))
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<Arm, C> for Tally {
    async fn handle(&mut self, Arm { schedule, bump }: Arm, cx: &mut C) -> Result<bool, NoReply> {
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, schedule, bump)
            .await
            .is_ok())
    }
}

impl<C: forget_trait maybe_send> handle_trait<Disarm, C> for Tally {
    async fn handle(&mut self, Disarm {}: Disarm, cx: &mut C) -> Result<bool, NoReply> {
        Ok(cx.forget(WAKE).await.is_ok())
    }
}

impl<S: Silo> handle_trait<Nap, Cx<S, TallyApi>> for Tally
where
    nap_bounds
{
    async fn handle(&mut self, Nap { millis }: Nap, cx: &mut Cx<S, TallyApi>) -> Result<(), NoReply> {
        cx.silo().binding().sleep(Duration::from_millis(millis)).await;
        self.count += 1;
        Ok(())
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<ArmNap, C> for Tally {
    async fn handle(&mut self, ArmNap { nap }: ArmNap, cx: &mut C) -> Result<bool, NoReply> {
        let soon = Schedule::Once(Duration::ZERO);
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, soon, nap)
            .await
            .is_ok())
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<ArmUnknown, C> for Tally {
    async fn handle(&mut self, ArmUnknown {}: ArmUnknown, cx: &mut C) -> Result<bool, NoReply> {
        let soon = Schedule::Once(Duration::ZERO);
        let unknown = Ballast { bytes: Vec::new() };
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, soon, unknown)
            .await
            .is_ok())
    }
}

impl<any_cx> handle_trait<Ballast, C> for Tally {
    fn handle(&mut self, _: Ballast, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<ArmChime, C> for Tally {
    async fn handle(
        &mut self,
        ArmChime { schedule, by, failures }: ArmChime,
        cx: &mut C,
    ) -> Result<bool, NoReply> {
        let chime = Chime { by, failures };
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, schedule, chime)
            .await
            .is_ok())
    }
}

impl<C: set_reminder_trait<Self> maybe_send> handle_trait<ArmLapse, C> for Tally {
    async fn handle(&mut self, ArmLapse {}: ArmLapse, cx: &mut C) -> Result<bool, NoReply> {
        let soon = Schedule::Once(Duration::ZERO);
        Ok(set_reminder_trait::<Self>::remind(cx, WAKE, soon, Lapse {})
            .await
            .is_ok())
    }
}
}

duplicate! {
[
    query_trait;
    [LocalQuery];
    [Query];
]
impl<C> query_trait<Read, C> for Tally {
    fn query(&self, Read {}: Read, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        ready(Ok((self.count, self.failures)))
    }
}
}

/// What the silos carry across links: postcard frames in vectors.
enum Wire {}

impl Cluster for Wire {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

duplicate! {
[
    silo_type binding_type task_type;
    [Pool] [Tokio] [SendTask];
    [Lone] [TokioLocal] [LocalTask];
]
/// A silo alone in its cluster, keeping tallies and their reminders in
/// SQLite.
struct silo_type {
    binding: binding_type,
    config: SiloConfig,
    network: Option<Network<Self>>,
    spawner: Host<SpawnApi<task_type>, Self>,
    databases: Host<DatabaseApi, Self>,
    tables: Host<ReminderTableApi, Self>,
    tallies: Host<TallyApi, Self, TallyMail>,
    tally_store: Host<StoreApi<Tally>, Self>,
    reminders: Host<ReminderApi<TallyApi, Vec<u8>>, Self>,
    claims: Host<KitClaimsApi, Self>,
}

impl Silo for silo_type {
    type Binding = binding_type;
    type Cluster = Wire;

    fn binding(&self) -> &binding_type {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(silo_type {
    SpawnApi<task_type> => spawner,
    DatabaseApi => databases,
    ReminderTableApi => tables,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => tally_store,
    ReminderApi<TallyApi, Vec<u8>> => reminders,
    KitClaimsApi => claims,
});
}

/// Where a test keeps its databases.
#[fixture]
fn files() -> Scratch {
    Scratch::new("turso-reminders", &ScratchSetup::default()).unwrap()
}

/// The databases of grains and of reminders.
struct Databases {
    grains: turso::Database,
    reminders: turso::Database,
}

/// The databases in `files`, opened once per test so silos started one
/// after the other share them.
async fn database(files: &Scratch) -> Databases {
    let open = |name: &str| {
        let path = files.path().join(name);
        async move {
            turso::Builder::new_local(path.to_str().unwrap())
                .build()
                .await
                .unwrap()
        }
    };
    Databases {
        grains: open("grains.db").await,
        reminders: open("reminders.db").await,
    }
}

/// Settings that notice failures soon. They hold firings for long, as one
/// whose hold lapses while a loaded machine stalls is delivered twice.
fn hasty() -> ReminderConfig {
    ReminderConfig::builder()
        .retry_every(Duration::from_millis(50))
        .scan_every(Duration::from_millis(500))
        .build()
}

fn known() -> Known<TallyApi, Pool, SendDelivery> {
    Known::<_, _, SendDelivery>::default()
        .knowing::<Bump, _>()
        .knowing::<Nap, _>()
        .knowing::<Chime, _>()
        .knowing::<Lapse, _>()
}

/// A silo that started, and the firings it delivers once asked to.
struct Started {
    silo: &'static Pool,
    client: Client<Pool>,
    running: Running<Pool>,
    firings: Option<Firings<TallyApi, Pool, SendDelivery>>,
}

/// Stops the firings of a silo when dropped.
struct Reminding {
    _stop: <TokioChannels as Channels>::Sender<()>,
}

impl Started {
    /// Deliver the silo's reminders until the returned value drops.
    fn remind(&mut self) -> Reminding {
        let firings = self.firings.take().unwrap();
        let (stop, mut stopped) = TokioChannels::channel::<()>(Capacity::ONE);
        let shutdown = async move {
            let _stopped = poll_fn(|cx| TokioChannels::poll_recv(&mut stopped, cx)).await;
        };
        let silo = self.silo;
        let run: SendTask = Box::pin(firings.run(silo, shutdown));
        let _detached = self.silo.binding().spawn(run);
        Reminding { _stop: stop }
    }

    async fn ask<M>(&self, msg: M) -> Result<M::Reply, CallError>
    where
        M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
        TallyApi: Accepts<M> + Decodes<M>,
    {
        let to = GrainId::<TallyApi>::new(KEY);
        let awaiting = self
            .client
            .request(&to, msg)
            .await
            .map_err(|_| CallError::Refused)?;
        awaiting.reply().await
    }

    async fn arm(&self, schedule: Schedule, by: u32, failures: u32) {
        let bump = Bump { by, failures };
        assert_eq!(
            self.ask(Arm { schedule, bump }).await,
            Ok(true),
            "the reminder was refused"
        );
    }

    async fn count(&self) -> u32 {
        self.ask(Read {}).await.unwrap().0
    }

    async fn counts(&self, wanted: u32) -> bool {
        self.eventually(|| async move { self.count().await == wanted })
            .await
    }

    /// Take the due reminder as a silo would, holding it for `hold`.
    async fn take(&self, hold: Duration) -> Firing {
        let now = u64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap();
        let take = TakeReminder {
            interface: Fingerprint::interface::<TallyApi>(),
            now: now + 10,
            hold_until: now + u64::try_from(hold.as_millis()).unwrap(),
        };
        let table = GrainId::<ReminderTableApi>::new(());
        let taken = self.client.request(&table, take).await.unwrap();
        match taken.reply().await {
            Ok(Taken::Firing(firing)) => firing,
            other => panic!("nothing to take: {other:?}"),
        }
    }

    /// Settle `firing` as a silo would, as given up.
    async fn settle(&self, firing: Firing) {
        let settle = SettleReminder {
            row: firing.row,
            generation: firing.generation,
            next: None,
        };
        let table = GrainId::<ReminderTableApi>::new(());
        let settled = self.client.request(&table, settle).await.unwrap();
        assert_eq!(settled.reply().await, Ok(()));
    }

    async fn sleep(&self, span: Duration) {
        self.silo.binding().sleep(span).await;
    }

    /// Whether `check` holds within ten seconds.
    async fn eventually<F: Future<Output = bool>>(&self, check: impl FnMut() -> F) -> bool {
        Patience::builder()
            .within(Duration::from_secs(10))
            .every(Duration::from_millis(20))
            .build()
            .eventually_after(|span| self.sleep(span), check)
            .await
    }
}

/// Start a silo storing in `database`, whose reminders are due by `clock`
/// when given, and by the system's otherwise.
async fn start(
    database: &Databases,
    clock: Option<Duration>,
    settings: &ReminderConfig,
) -> Started {
    let binding = Tokio::current().unwrap();
    let table = ReminderTable::new(&database.reminders, &ReminderTableConfig::default())
        .await
        .unwrap();
    let database = Database::new(&database.grains, &DatabaseConfig::default())
        .await
        .unwrap();
    let clock = clock.map_or_else(
        || WallClock::system(&binding),
        |since_epoch| WallClock::starting_at(since_epoch, &binding),
    );
    let (reminders, firings) = teatro_turso::reminders(Postcard, clock, known(), settings);
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let joining = Joining {
        me: ME,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links: shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(ME, vec![])),
        directory: shared::pin_all(&mut boot, config(), KitDirectory::new(ME)),
    };
    let network = shared::network(&mut boot, joining);
    let silo: &'static Pool = Box::leak(Box::new(Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(20))
            .build(),
        network: Some(network),
        spawner: shared::spawner(&mut boot, config()),
        databases: shared::pin_all(&mut boot, config(), database),
        tables: shared::pin_all(&mut boot, config(), table),
        tallies: shared::host_virtual::<Tally, _>(&mut boot, config()),
        tally_store: shared::pin_all(&mut boot, config(), store.grain()),
        reminders: shared::pin_all(&mut boot, config(), reminders),
        claims: shared::pin_all(&mut boot, config(), KitClaims::default()),
    }));
    let running = boot.start(silo).unwrap();
    Started {
        silo,
        client: Client::new(silo),
        running,
        firings: Some(firings),
    }
}

/// How many reminders `database` keeps.
async fn stored(database: &Databases) -> i64 {
    let connection = database.reminders.connect().unwrap();
    let mut rows = connection
        .query(
            "SELECT COUNT(*) FROM teatro_reminders WHERE due IS NOT NULL",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    *row.get_value(0).unwrap().as_integer().unwrap()
}

/// The slot the one stored reminder is due at, in milliseconds since the
/// Unix epoch.
async fn slot(database: &Databases) -> i64 {
    let connection = database.reminders.connect().unwrap();
    let mut rows = connection
        .query(
            "SELECT slot FROM teatro_reminders WHERE due IS NOT NULL",
            (),
        )
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();
    *row.get_value(0).unwrap().as_integer().unwrap()
}

const fn millis(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_shots_fire_once(files: Scratch) {
    let database = database(&files).await;
    let mut silo = start(&database, None, &hasty()).await;
    let _reminding = silo.remind();
    let armed = Instant::now();
    silo.arm(Schedule::Once(millis(300)), 1, 0).await;
    assert!(silo.counts(1).await);
    assert!(armed.elapsed() >= millis(300), "{:?}", armed.elapsed());
    silo.sleep(millis(500)).await;
    assert_eq!(silo.count().await, 1);
    assert!(
        silo.eventually(|| async { stored(&database).await == 0 })
            .await
    );
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_reminders_fire_until_forgotten(files: Scratch) {
    let database = database(&files).await;
    let mut silo = start(&database, None, &hasty()).await;
    let _reminding = silo.remind();
    silo.arm(Schedule::Every(millis(100)), 1, 0).await;
    assert!(silo.eventually(|| async { silo.count().await >= 3 }).await);
    assert_eq!(silo.ask(Disarm {}).await, Ok(true));
    silo.sleep(Duration::from_secs(1)).await;
    let forgotten = silo.count().await;
    silo.sleep(millis(500)).await;
    assert_eq!(silo.count().await, forgotten);
    assert_eq!(stored(&database).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registering_again_replaces_the_reminder(files: Scratch) {
    let database = database(&files).await;
    let mut silo = start(&database, None, &hasty()).await;
    silo.arm(Schedule::Once(Duration::ZERO), 100, 0).await;
    assert_eq!(stored(&database).await, 1);
    silo.arm(Schedule::Once(millis(100)), 1, 0).await;
    assert_eq!(stored(&database).await, 1);
    let _reminding = silo.remind();
    assert!(silo.counts(1).await, "{}", silo.count().await);
    silo.sleep(millis(300)).await;
    assert_eq!(silo.count().await, 1);
    assert!(
        silo.eventually(|| async { stored(&database).await == 0 })
            .await
    );
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_schedules_cannot_express_are_refused(files: Scratch) {
    let database = database(&files).await;
    let silo = start(&database, None, &hasty()).await;
    for schedule in [
        Schedule::Every(Duration::from_micros(1_500)),
        Schedule::Every(Duration::from_micros(500)),
        Schedule::Every(Duration::ZERO),
        Schedule::Once(Duration::MAX),
    ] {
        let bump = Bump { by: 1, failures: 0 };
        assert_eq!(silo.ask(Arm { schedule, bump }).await, Ok(false));
    }
    assert_eq!(silo.ask(ArmUnknown {}).await, Ok(false));
    assert_eq!(stored(&database).await, 0);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_are_delivered_again_until_the_grain_answers(files: Scratch) {
    let database = database(&files).await;
    let mut silo = start(&database, None, &hasty()).await;
    let _reminding = silo.remind();
    silo.arm(Schedule::Once(Duration::ZERO), 1, 3).await;
    assert!(silo.counts(1).await);
    assert_eq!(silo.ask(Read {}).await, Ok((1, 3)));
    assert!(
        silo.eventually(|| async { stored(&database).await == 0 })
            .await
    );
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_are_given_up_after_the_last_attempt(files: Scratch) {
    let database = database(&files).await;
    let settings = ReminderConfig::builder()
        .retry_every(millis(50))
        .delivery_attempts(Capacity::from_const(2))
        .build();
    let mut silo = start(&database, None, &settings).await;
    let _reminding = silo.remind();
    silo.arm(Schedule::Once(Duration::ZERO), 1, u32::MAX).await;
    let failed = || async { silo.ask(Read {}).await == Ok((0, 2)) };
    assert!(silo.eventually(failed).await);
    assert!(
        silo.eventually(|| async { stored(&database).await == 0 })
            .await
    );
    silo.sleep(millis(300)).await;
    assert!(failed().await, "delivered after it was given up");
}

/// A periodic reminder given up waits for its next period instead.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_reminders_given_up_keep_their_pace(files: Scratch) {
    let database = database(&files).await;
    let settings = ReminderConfig::builder()
        .retry_every(millis(10))
        .delivery_attempts(Capacity::from_const(1))
        .build();
    let mut silo = start(&database, None, &settings).await;
    let _reminding = silo.remind();
    silo.arm(Schedule::Every(millis(100)), 1, 2).await;
    let paced = || async {
        silo.ask(Read {})
            .await
            .is_ok_and(|(count, failures)| count >= 1 && failures == 2)
    };
    assert!(silo.eventually(paced).await);
    assert_eq!(stored(&database).await, 1);
}

/// The silo that registered the reminder stops before it is due; one
/// started later on the same database delivers it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_outlive_the_silo_that_registered_them(files: Scratch) {
    let database = database(&files).await;
    let registrar = start(&database, None, &hasty()).await;
    registrar.arm(Schedule::Once(millis(100)), 1, 0).await;
    assert!(
        registrar
            .running
            .drain(DrainConfig::default())
            .await
            .is_clean()
    );
    let mut survivor = start(&database, None, &hasty()).await;
    let _reminding = survivor.remind();
    assert!(survivor.counts(1).await);
    assert!(
        survivor
            .eventually(|| async { stored(&database).await == 0 })
            .await
    );
}

/// The silo that registered the reminder stops and every handle on the
/// database files is dropped; a silo started on the files opened again
/// from disk delivers the one-shot, once.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_shots_survive_reopening_the_database_files(files: Scratch) {
    let first_files = database(&files).await;
    {
        let registrar = start(&first_files, None, &hasty()).await;
        registrar.arm(Schedule::Once(millis(100)), 1, 0).await;
        assert_eq!(stored(&first_files).await, 1);
        assert!(
            registrar
                .running
                .drain(DrainConfig::default())
                .await
                .is_clean()
        );
    }
    drop(first_files);
    let reopened = database(&files).await;
    {
        assert_eq!(stored(&reopened).await, 1);
        let mut survivor = start(&reopened, None, &hasty()).await;
        let _reminding = survivor.remind();
        assert!(survivor.counts(1).await);
        survivor.sleep(millis(500)).await;
        assert_eq!(survivor.count().await, 1);
        assert!(
            survivor
                .eventually(|| async { stored(&reopened).await == 0 })
                .await
        );
    }
}

/// The same for a periodic reminder: the missed periods collapse into one
/// late delivery, and the reminder keeps its pace.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_reminders_survive_reopening_the_database_files(files: Scratch) {
    const HOUR: Duration = Duration::from_hours(1);
    let first_files = database(&files).await;
    let start_of_day = Duration::from_hours(500_000);
    let registered = {
        let first = start(&first_files, Some(start_of_day), &hasty()).await;
        first.arm(Schedule::Every(HOUR), 1, 0).await;
        let registered = slot(&first_files).await;
        assert!(first.running.drain(DrainConfig::default()).await.is_clean());
        registered
    };
    drop(first_files);
    let reopened = database(&files).await;
    {
        assert_eq!(slot(&reopened).await, registered);
        let later = start_of_day + HOUR * 7 / 2;
        let mut second = start(&reopened, Some(later), &hasty()).await;
        let _reminding = second.remind();
        let three_hours = i64::try_from((HOUR * 3).as_millis()).unwrap();
        let settled = || async { slot(&reopened).await == registered + three_hours };
        assert!(second.eventually(settled).await);
        second.sleep(millis(300)).await;
        assert_eq!(second.count().await, 1, "missed periods did not collapse");
    }
}

/// The test takes the firing as a silo would, and never settles it, as if
/// that silo stopped while delivering it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn firings_held_by_a_silo_that_stopped_are_delivered_again(files: Scratch) {
    let database = database(&files).await;
    let mut silo = start(&database, None, &hasty()).await;
    silo.arm(Schedule::Once(Duration::ZERO), 1, 0).await;
    let _held = silo.take(millis(3_000)).await;
    let _reminding = silo.remind();
    silo.sleep(millis(300)).await;
    assert_eq!(silo.count().await, 0, "delivered while another held it");
    assert!(silo.counts(1).await);
}

/// The reminder is removed and registered again while a firing of it is
/// under way: settling that firing leaves the new one alone.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn firings_of_reminders_registered_again_settle_nothing(files: Scratch) {
    let database = database(&files).await;
    let silo = start(&database, None, &hasty()).await;
    silo.arm(Schedule::Once(Duration::ZERO), 1, 0).await;
    let held = silo.take(millis(3_000)).await;
    assert_eq!(silo.ask(Disarm {}).await, Ok(true));
    assert_eq!(stored(&database).await, 0);
    silo.arm(Schedule::Once(Duration::from_hours(1)), 1, 0)
        .await;
    silo.settle(held).await;
    assert_eq!(stored(&database).await, 1);
}

/// The turn takes longer than a silo may hold a firing without a word. The
/// silo may stall for half that hold, and still renew it in time. A turn
/// longer than the response timeout would count as failed.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_turns_are_not_delivered_again(files: Scratch) {
    let database = database(&files).await;
    let settings = ReminderConfig::builder()
        .ack_wait(Duration::from_secs(6))
        .retry_every(millis(50))
        .build();
    let mut silo = start(&database, None, &settings).await;
    let _reminding = silo.remind();
    let nap = Nap { millis: 7_000 };
    assert_eq!(silo.ask(ArmNap { nap }).await, Ok(true));
    assert!(silo.counts(1).await);
    assert!(
        silo.eventually(|| async { stored(&database).await == 0 })
            .await
    );
    assert_eq!(silo.count().await, 1);
}

/// What periods missed while no silo ran turn into: one late delivery, and
/// then the reminder's own pace. The second silo's clock starts three and a
/// half hours after the first one's.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_reminders_catch_up_once_after_downtime(files: Scratch) {
    const HOUR: Duration = Duration::from_hours(1);
    let database = database(&files).await;
    let start_of_day = Duration::from_hours(500_000);
    let first = start(&database, Some(start_of_day), &hasty()).await;
    first.arm(Schedule::Every(HOUR), 1, 0).await;
    let registered = slot(&database).await;
    assert!(first.running.drain(DrainConfig::default()).await.is_clean());
    let later = start_of_day + HOUR * 7 / 2;
    let mut second = start(&database, Some(later), &hasty()).await;
    let _reminding = second.remind();
    let three_hours = i64::try_from((HOUR * 3).as_millis()).unwrap();
    let settled = || async { slot(&database).await == registered + three_hours };
    assert!(second.eventually(settled).await);
    second.sleep(millis(300)).await;
    assert_eq!(second.count().await, 1, "missed periods did not collapse");
}

/// A grain reminds itself of a message of an interface only it implements:
/// the silo decodes it into the grain's mailbox when it fires, and delivers
/// it again until the grain answers.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_deliver_messages_only_their_grain_takes(files: Scratch) {
    let database = database(&files).await;
    let mut silo = start(&database, None, &hasty()).await;
    let _reminding = silo.remind();
    let arm = ArmChime {
        schedule: Schedule::Once(Duration::ZERO),
        by: 3,
        failures: 1,
    };
    assert_eq!(silo.ask(arm).await, Ok(true));
    assert!(silo.counts(3).await);
    assert_eq!(silo.ask(Read {}).await, Ok((3, 1)));
}

/// A reminder's message keeps its time to live: one that expired before
/// its turn is never handled, however often it is delivered.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reminders_of_expired_messages_are_not_handled(files: Scratch) {
    let database = database(&files).await;
    let settings = ReminderConfig::builder()
        .retry_every(millis(50))
        .delivery_attempts(Capacity::from_const(2))
        .build();
    let mut silo = start(&database, None, &settings).await;
    let _reminding = silo.remind();
    assert_eq!(silo.ask(ArmLapse {}).await, Ok(true));
    assert!(
        silo.eventually(|| async { stored(&database).await == 0 })
            .await
    );
    silo.sleep(millis(300)).await;
    assert_eq!(silo.count().await, 0, "handled after it expired");
}

/// A silo keeping its grains on one thread registers and delivers
/// reminders too.
#[rstest]
#[tokio::test]
async fn silos_on_one_thread_are_reminded_until_they_forget(files: Scratch) {
    let database = database(&files).await;
    let binding = TokioLocal::current().unwrap();
    let settings = hasty();
    binding
        .run_until(async {
            let grains = Database::new(&database.grains, &DatabaseConfig::default())
                .await
                .unwrap();
            let table = ReminderTable::new(&database.reminders, &ReminderTableConfig::default())
                .await
                .unwrap();
            let known = Known::<TallyApi, Lone, LocalDelivery>::default().knowing::<Bump, _>();
            let clock = WallClock::system(&binding);
            let (reminders, firings) = teatro_turso::reminders(Postcard, clock, known, &settings);
            let store = TursoStore::new(Postcard, &TursoConfig::default());
            let mut boot = Boot::new();
            let config = HostConfig::default;
            let joining = Joining {
                me: ME,
                codec: Postcard,
                seed: teatro_tokio::seed().unwrap(),
                config: ClusterConfig::default(),
                links: local::pin_all(&mut boot, config(), KitLink::<TokioLocal>::new(ME, vec![])),
                directory: local::pin_all(&mut boot, config(), KitDirectory::new(ME)),
            };
            let network = local::network(&mut boot, joining);
            let silo: &'static Lone = Box::leak(Box::new(Lone {
                binding: binding.clone(),
                config: SiloConfig::default(),
                network: Some(network),
                spawner: local::spawner(&mut boot, config()),
                databases: local::pin_all(&mut boot, config(), grains),
                tables: local::pin_all(&mut boot, config(), table),
                tallies: local::host_virtual::<Tally, _>(&mut boot, config()),
                tally_store: local::pin_all(&mut boot, config(), store.grain()),
                reminders: local::pin_all(&mut boot, config(), reminders),
                claims: local::pin_all(&mut boot, config(), KitClaims::default()),
            }));
            let _running = boot.start(silo).unwrap();
            let run: LocalTask = Box::pin(firings.run(silo, core::future::pending()));
            let _detached = binding.spawn_local(run);
            let client = Client::new(silo);
            let to = &GrainId::<TallyApi>::new(KEY);
            let read = || async move {
                let awaiting = client
                    .request_local(to, Read {})
                    .await
                    .map_err(|_| CallError::Refused)?;
                awaiting.reply().await
            };
            let arm = Arm {
                schedule: Schedule::Every(millis(100)),
                bump: Bump { by: 1, failures: 1 },
            };
            let armed = client
                .request_local(to, arm)
                .await
                .map_err(|_| CallError::Refused);
            assert_eq!(armed.unwrap().reply().await, Ok(true));
            let mut reminded = false;
            for _ in 0..250 {
                if read().await.is_ok_and(|(count, _)| count >= 2) {
                    reminded = true;
                    break;
                }
                silo.binding().sleep(millis(20)).await;
            }
            assert!(reminded);
            let disarm = client
                .request_local(to, Disarm {})
                .await
                .map_err(|_| CallError::Refused);
            assert_eq!(disarm.unwrap().reply().await, Ok(true));
            silo.binding().sleep(Duration::from_secs(1)).await;
            let forgotten = read().await.unwrap();
            silo.binding().sleep(millis(400)).await;
            assert_eq!(read().await, Ok(forgotten));
            assert_eq!(stored(&database).await, 0);
        })
        .await;
}
