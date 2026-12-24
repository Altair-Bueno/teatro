//! Store grains driven turn by turn, as a silo's runtime would, reaching a
//! database grain that runs on a thread of its own.

use core::any::Any;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use std::sync::mpsc;
use std::thread::JoinHandle;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Persistence;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::LocalDispatch;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Scan;
use teatro::system::ScanCursor;
use teatro::system::ScanPage;
use teatro::system::StoreApi;
use teatro::testing::Drive;
use teatro::testing::Local;
use teatro::testing::Shared;
use teatro::testing::Slot;
use teatro::testing::Stage;
use teatro::testing::StageCx;
use teatro_postcard::Postcard;
use teatro_turso::ClearRow;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::LoadRow;
use teatro_turso::RowId;
use teatro_turso::SaveRow;
use teatro_turso::StoreError;
use teatro_turso::StoreGrain;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

#[teatro::interface(name = "test.counter", version = 1, key = u32, placement = Anywhere)]
trait CounterApi {}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Counter(u64);

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = ();
}

impl Virtual for Counter {}

#[teatro::interface(name = "test.thermostat", version = 1, key = u32, placement = Anywhere)]
trait ThermostatApi {}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Thermostat {
    target: String,
}

impl Grain for Thermostat {
    type Interface = ThermostatApi;
    type Error = ();
}

impl Virtual for Thermostat {}

#[teatro::interface(name = "test.single", version = 1, key = (), placement = Anywhere)]
trait SingleApi {}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Single(u64);

impl Grain for Single {
    type Interface = SingleApi;
    type Error = ();
}

impl Virtual for Single {}

#[teatro::interface(name = "test.blob", version = 1, key = u32, placement = Anywhere)]
trait BlobApi {}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Blob(Vec<u8>);

impl Grain for Blob {
    type Interface = BlobApi;
    type Error = ();
}

impl Virtual for Blob {}

type Answer = Result<Box<dyn Any + Send>, NoReply>;

type DatabaseRequest = <DatabaseApi as GrainInterface>::Request;

type StoreRequest<G> = <StoreApi<G> as GrainInterface>::Request;

/// A request to the database grain and where its reply goes.
type Job = (DatabaseRequest, mpsc::Sender<Answer>);

/// The database grain running turn after turn on a thread of its own, as
/// a silo hosts it, fed over a channel.
struct DatabaseThread {
    jobs: mpsc::Sender<Job>,
    thread: JoinHandle<()>,
}

impl DatabaseThread {
    fn start(mut database: Database) -> Self {
        let (jobs, inbox) = mpsc::channel::<Job>();
        let thread = std::thread::spawn(move || {
            for (request, reply_to) in inbox {
                let mut slot = Slot::default();
                let outcome = pollster::block_on(LocalDispatch::<(), Slot>::dispatch(
                    &mut database,
                    request,
                    &mut (),
                    &mut slot,
                ));
                let answer = outcome
                    .map_err(|_| NoReply)
                    .and_then(|()| slot.take_any().ok_or(NoReply));
                let _caller_gone = reply_to.send(answer);
            }
        });
        Self { jobs, thread }
    }

    #[expect(
        clippy::expect_used,
        reason = "a crashed database grain fails the test"
    )]
    fn stop(self) {
        drop(self.jobs);
        self.thread.join().expect("the database grain stops");
    }
}

fn call<M>(jobs: &mpsc::Sender<Job>, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send>,
    DatabaseRequest: From<M>,
{
    let (reply_to, replied) = mpsc::channel();
    jobs.send((msg.into(), reply_to)).map_err(|_| NoReply)?;
    let answer = replied.recv().map_err(|_| NoReply)??;
    answer.downcast().map(|reply| *reply).map_err(|_| NoReply)
}

/// The database grain as the store grains of a test reach it: a pinned
/// grain that hands every request to the thread running the database.
#[derive(LocalDispatch)]
struct Remote(mpsc::Sender<Job>);

impl Grain for Remote {
    type Interface = DatabaseApi;
    type Error = NoReply;
}

impl Pinned for Remote {}

impl<M, C> LocalHandle<M, C> for Remote
where
    M: Message<Reply: Send>,
    DatabaseRequest: From<M>,
{
    fn handle(&mut self, msg: M, _: &mut C) -> impl Future<Output = Result<M::Reply, NoReply>> {
        ready(call(&self.0, msg))
    }
}

/// A database grain and the store whose grains use it.
struct Fixture {
    raw: Option<turso::Database>,
    database: DatabaseThread,
    store: TursoStore<Postcard>,
}

impl Fixture {
    /// An in-memory database the test can also reach through connections
    /// of its own.
    #[expect(clippy::expect_used, reason = "a failed setup fails the test")]
    fn memory(database: &DatabaseConfig, store: &TursoConfig) -> Self {
        let raw = pollster::block_on(turso::Builder::new_local(":memory:").build());
        let raw = raw.expect("opened");
        let grain = pollster::block_on(Database::new(&raw, database)).expect("a table");
        Self {
            raw: Some(raw),
            database: DatabaseThread::start(grain),
            store: TursoStore::new(Postcard, store),
        }
    }

    #[expect(clippy::expect_used, reason = "a failed setup fails the test")]
    fn file(path: &str) -> Self {
        let grain = pollster::block_on(Database::open(path, &DatabaseConfig::default()));
        Self {
            raw: None,
            database: DatabaseThread::start(grain.expect("opened")),
            store: TursoStore::new(Postcard, &TursoConfig::default()),
        }
    }

    #[expect(clippy::expect_used, reason = "a failed setup fails the test")]
    fn connect(&self) -> Result<turso::Connection, turso::Error> {
        self.raw.as_ref().expect("an in-memory fixture").connect()
    }

    fn grain<G: Virtual>(&self) -> Store<G> {
        Store {
            turso: self.store.clone(),
            database: self.database.jobs.clone(),
            grain: PhantomData,
        }
    }

    fn call<M>(&self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message<Reply: Send>,
        DatabaseRequest: From<M>,
    {
        call(&self.database.jobs, msg)
    }

    fn count(&self, sql: &str) -> Result<Option<i64>, turso::Error> {
        pollster::block_on(async {
            let connection = self.connect()?;
            let mut rows = connection.query(sql, ()).await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            Ok(row.get_value(0)?.as_integer().copied())
        })
    }

    fn close(self) {
        self.database.stop();
    }
}

/// The store grains of type `G` and the way to the database grain they
/// use.
struct Store<G> {
    turso: TursoStore<Postcard>,
    database: mpsc::Sender<Job>,
    grain: PhantomData<fn() -> G>,
}

type StoreOf<G> = StoreGrain<G, Postcard>;

type Failure = StoreError<postcard::Error>;

impl<G: Virtual<Interface: GrainInterface<Key = u32>>> Store<G> {
    /// The store grain about grain `key`, next to the database grain.
    fn stage(&self, key: u32) -> Stage<StoreOf<G>> {
        let mut stage = Stage::with(self.turso.grain(), GrainId::new(key));
        stage.hosts((), Remote(self.database.clone()));
        stage
    }
}

/// A store turn about grain `key`, on a local executor.
fn turn<G, M>(store: &Store<G>, key: u32, msg: M) -> Result<M::Reply, Failure>
where
    G: Virtual<Interface: GrainInterface<Key = u32>>,
    M: Message,
    StoreRequest<G>: From<M>,
    StoreOf<G>: Grain<Interface = StoreApi<G>, Error = Failure>
        + Drive<StageCx<StoreOf<G>>, Slot, Local, Mailbox: From<StoreRequest<G>>>,
{
    store
        .stage(key)
        .on(msg)
        .persists(Persistence::Save)
        .run::<Local>()
        .result
}

/// A store turn about grain `key`, on a work-stealing executor.
fn send_turn<G, M>(store: &Store<G>, key: u32, msg: M) -> Result<M::Reply, Failure>
where
    G: Virtual<Interface: GrainInterface<Key = u32>>,
    M: Message,
    StoreRequest<G>: From<M>,
    StoreOf<G>: Grain<Interface = StoreApi<G>, Error = Failure>
        + Drive<StageCx<StoreOf<G>>, Slot, Shared, Mailbox: From<StoreRequest<G>>>,
{
    store.stage(key).on(msg).run::<Shared>().result
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn load<G>(store: &Store<G>, key: u32) -> Option<(G, ETag)>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Serialize + DeserializeOwned + Send,
{
    turn(store, key, Load::new()).expect("load succeeds")
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn save<G>(store: &Store<G>, key: u32, grain: G, expected: Option<ETag>) -> Saved<G>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Serialize + DeserializeOwned + Send,
{
    turn(store, key, Save { grain, expected }).expect("save succeeds")
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn clear<G>(store: &Store<G>, key: u32, expected: impl Into<Option<ETag>>) -> Result<(), Conflict>
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + Serialize + DeserializeOwned + Send,
{
    turn(store, key, Clear::new(expected.into())).expect("clear succeeds")
}

fn memory_with(database: &DatabaseConfig, store: &TursoConfig) -> Fixture {
    Fixture::memory(database, store)
}

fn memory() -> Fixture {
    memory_with(&DatabaseConfig::default(), &TursoConfig::default())
}

/// What `sql` selects in the database of `fixture`: one line per row, its
/// values as SQL writes them.
///
/// A snapshot that changed means that the new version keeps something else
/// in the database than the old one did, which the database still holds
/// when the new one opens it.
#[expect(clippy::expect_used, reason = "a failed query fails the test")]
fn selected(fixture: &Fixture, sql: &str) -> String {
    pollster::block_on(async {
        let connection = fixture.connect().expect("connected");
        let mut rows = connection.query(sql, ()).await.expect("selected");
        let mut lines = Vec::new();
        while let Some(row) = rows.next().await.expect("a row") {
            let values: Vec<String> = (0..row.column_count())
                .map(|column| match row.get_value(column).expect("a value") {
                    turso::Value::Null => "NULL".to_owned(),
                    turso::Value::Integer(value) => value.to_string(),
                    turso::Value::Real(value) => value.to_string(),
                    turso::Value::Text(value) => value,
                    turso::Value::Blob(value) => {
                        let hex: Vec<String> =
                            value.iter().map(|byte| format!("{byte:02x}")).collect();
                        format!("x'{}'", hex.concat())
                    }
                })
                .collect();
            lines.push(format!("{}\n", values.join(" | ")));
        }
        lines.concat()
    })
}

/// The tables are created only when missing, so a database keeps those an
/// earlier version made. A column or a key changed here is not there in
/// such a database, and statements that count on it fail or misbehave.
#[test]
fn the_tables_keep_their_schema() {
    let fixture = memory();
    let schema = selected(
        &fixture,
        "SELECT type, name, sql FROM sqlite_master ORDER BY name",
    );

    insta::assert_snapshot!(schema);
}

/// Saved grains outlive their silo. A version that writes the interface,
/// the key or the value otherwise does not find the grains saved before and
/// starts each afresh, or cannot load them.
#[test]
fn saved_grains_keep_their_row() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    let tag = save(&store, 300, Counter(1), None).outcome.ok();
    assert!(save(&store, 300, Counter(1000), tag).outcome.is_ok());

    insta::assert_snapshot!(selected(&fixture, "SELECT * FROM teatro_grains"));
}

/// A cleared grain leaves no row, only the highest tag ever cleared, which
/// a grain saved anew starts above. A version that does not find it there
/// uses tags again, so that a tag from before the clear may match the grain
/// saved after it and overwrite it.
#[test]
fn cleared_grains_keep_the_highest_tag_cleared() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    let tag = save(&store, 1, Counter(1), None).outcome.ok();
    let tag = save(&store, 1, Counter(2), tag).outcome.ok();
    assert_eq!(clear(&store, 1, tag), Ok(()));
    let grains = selected(&fixture, "SELECT * FROM teatro_grains");
    let cleared = selected(&fixture, "SELECT * FROM teatro_grains_cleared");

    insta::assert_snapshot!(format!("grains\n{grains}cleared\n{cleared}"));
}

#[test]
fn every_request_is_a_write_turn_and_query_hands_it_back() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    store
        .stage(1)
        .on(Load::new())
        .persists(Persistence::Save)
        .run::<Local>();
    store.stage(1).on(Load::new()).hands_back::<Local>();
    store.stage(1).on(Load::new()).hands_back::<Shared>();
    store
        .stage(1)
        .on(Clear::new(Some(ETag(1))))
        .hands_back::<Local>();
}

#[test]
fn a_grain_never_stored_loads_as_none() {
    let store = memory().grain::<Counter>();
    assert_eq!(load(&store, 7), None);
}

#[test]
fn a_saved_grain_loads_back_with_its_tag() {
    let store = memory().grain::<Counter>();
    let saved = save(&store, 7, Counter(42), None);
    assert_eq!(saved.grain, Counter(42));
    let tag = saved.outcome.expect("a new grain is saved");
    assert_eq!(load(&store, 7), Some((Counter(42), tag)));

    let resaved = save(&store, 7, Counter(43), Some(tag));
    let next = resaved.outcome.expect("the current tag is accepted");
    assert_ne!(next, tag);
    assert_eq!(load(&store, 7), Some((Counter(43), next)));
}

#[test]
fn a_stale_tag_conflicts_and_hands_the_grain_back() {
    let store = memory().grain::<Counter>();
    let first = save(&store, 7, Counter(1), None).outcome.expect("saved");
    let second = save(&store, 7, Counter(2), Some(first))
        .outcome
        .expect("saved");

    let stale = save(&store, 7, Counter(3), Some(first));
    assert_eq!(stale.grain, Counter(3));
    assert_eq!(stale.outcome, Err(Conflict));
    assert_eq!(load(&store, 7), Some((Counter(2), second)));
}

#[test]
fn saving_a_new_grain_over_a_stored_one_conflicts() {
    let store = memory().grain::<Counter>();
    let tag = save(&store, 7, Counter(1), None).outcome.expect("saved");

    let duplicate = save(&store, 7, Counter(9), None);
    assert_eq!(duplicate.grain, Counter(9));
    assert_eq!(duplicate.outcome, Err(Conflict));
    assert_eq!(load(&store, 7), Some((Counter(1), tag)));
}

#[test]
fn saving_with_a_tag_a_grain_never_stored_conflicts() {
    let store = memory().grain::<Counter>();
    let saved = save(&store, 7, Counter(1), Some(ETag(1)));
    assert_eq!(saved.outcome, Err(Conflict));
    assert_eq!(load(&store, 7), None);
}

#[test]
fn clear_compares_the_tag() {
    let store = memory().grain::<Counter>();
    let tag = save(&store, 7, Counter(1), None).outcome.expect("saved");

    assert_eq!(clear(&store, 7, ETag(tag.0 + 1)), Err(Conflict));
    assert_eq!(load(&store, 7), Some((Counter(1), tag)));

    assert_eq!(clear(&store, 7, tag), Ok(()));
    assert_eq!(load(&store, 7), None);
    assert_eq!(clear(&store, 7, tag), Err(Conflict));
}

#[test]
fn clearing_a_grain_never_stored_conflicts() {
    let store = memory().grain::<Counter>();
    assert_eq!(clear(&store, 7, ETag(1)), Err(Conflict));
}

#[test]
fn clears_expecting_nothing_stored_conflict_with_a_stored_grain() {
    let store = memory().grain::<Counter>();
    assert_eq!(clear(&store, 7, None), Ok(()));
    let tag = save(&store, 7, Counter(1), None).outcome.expect("saved");
    assert_eq!(clear(&store, 7, None), Err(Conflict));
    assert_eq!(load(&store, 7), Some((Counter(1), tag)));
    assert_eq!(clear(&store, 7, tag), Ok(()));
    assert_eq!(clear(&store, 7, None), Ok(()));
    assert_eq!(load(&store, 7), None);
}

#[test]
fn a_tag_from_before_a_clear_never_matches_again() {
    let store = memory().grain::<Counter>();
    let old = save(&store, 7, Counter(1), None).outcome.expect("saved");
    clear(&store, 7, old).expect("cleared");

    let new = save(&store, 7, Counter(2), None)
        .outcome
        .expect("a cleared grain is saved as new");
    assert_ne!(new, old);
    assert_eq!(
        save(&store, 7, Counter(3), Some(old)).outcome,
        Err(Conflict)
    );
    assert_eq!(load(&store, 7), Some((Counter(2), new)));
}

/// Save grain 7, clear it, and check that `leftovers` finds nothing of it
/// and that its tag is refused from then on, also once `anew` reopened the
/// store and the grain was saved again.
#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn cleared_grains_leave_nothing_an_old_tag_matches(
    fixture: Fixture,
    leftovers: impl Fn(&Fixture),
    anew: impl Fn(Fixture) -> Fixture,
) -> Fixture {
    let store = fixture.grain::<Counter>();
    let first = save(&store, 7, Counter(1), None).outcome.expect("saved");
    let old = save(&store, 7, Counter(2), Some(first))
        .outcome
        .expect("saved");
    clear(&store, 7, old).expect("cleared");
    leftovers(&fixture);
    drop(store);

    let fixture = anew(fixture);
    let store = fixture.grain::<Counter>();
    let refused = |held: Option<(Counter, ETag)>| {
        for stale in [first, old] {
            let late = save(&store, 7, Counter(3), Some(stale));
            assert_eq!(late.outcome, Err(Conflict), "saved over {held:?}");
            assert_eq!(clear(&store, 7, stale), Err(Conflict), "cleared {held:?}");
        }
        assert_eq!(load(&store, 7), held);
    };
    refused(None);
    let mut tag = save(&store, 7, Counter(4), None).outcome.expect("saved");
    refused(Some((Counter(4), tag)));
    tag = save(&store, 7, Counter(5), Some(tag))
        .outcome
        .expect("saved");
    refused(Some((Counter(5), tag)));
    drop(store);
    fixture
}

#[test]
fn cleared_grains_in_memory_leave_nothing_an_old_tag_matches() {
    let empty = |fixture: &Fixture| {
        let rows = fixture.count("SELECT count(*) FROM teatro_grains");
        assert_eq!(rows.expect("counted"), Some(0));
    };
    cleared_grains_leave_nothing_an_old_tag_matches(memory(), empty, |fixture| fixture);
}

#[test]
fn cleared_grains_on_file_leave_nothing_an_old_tag_matches_after_reopening() {
    let file = DatabaseFile::new("clearing");
    let reopen = |fixture: Fixture| {
        fixture.close();
        file.open()
    };
    cleared_grains_leave_nothing_an_old_tag_matches(file.open(), |_| {}, reopen).close();
}

/// A tag nothing was stored under is refused without using up the tags of
/// grains saved later.
#[test]
fn clearing_under_a_made_up_tag_changes_nothing() {
    let store = memory().grain::<Counter>();
    let made_up = ETag(i64::MAX.unsigned_abs());
    assert_eq!(clear(&store, 7, made_up), Err(Conflict));
    let tag = save(&store, 7, Counter(1), None).outcome.expect("saved");
    assert_eq!(clear(&store, 7, made_up), Err(Conflict));
    assert_eq!(load(&store, 7), Some((Counter(1), tag)));
    clear(&store, 7, tag).expect("cleared");
    save(&store, 7, Counter(2), None).outcome.expect("saved");
}

/// Clearing a grain of low tags does not let those of one cleared before,
/// at higher tags, be issued again.
#[test]
fn clearing_another_grain_at_a_lower_tag_frees_no_tag() {
    let store = memory().grain::<Counter>();
    let low = save(&store, 8, Counter(0), None).outcome.expect("saved");
    let mut old = vec![save(&store, 7, Counter(0), None).outcome.expect("saved")];
    for n in 1..5 {
        let next = save(&store, 7, Counter(n), old.last().copied());
        old.push(next.outcome.expect("saved"));
    }
    let high = *old.last().expect("saved");
    assert!(low.0 < high.0, "{low:?} {high:?}");
    clear(&store, 7, high).expect("cleared");
    clear(&store, 8, low).expect("cleared");

    let mut tag = None;
    for n in 0..5 {
        let saved = save(&store, 7, Counter(10 + n), tag)
            .outcome
            .expect("saved");
        for stale in &old {
            let late = save(&store, 7, Counter(99), Some(*stale));
            assert_eq!(late.outcome, Err(Conflict), "{stale:?} is {saved:?}");
        }
        assert_eq!(load(&store, 7), Some((Counter(10 + n), saved)));
        tag = Some(saved);
    }
}

/// Two database grains on connections of their own save and clear one row.
/// A turn that finds the database locked fails, and is made again.
#[test]
fn connections_racing_to_save_and_clear_never_issue_a_tag_twice() {
    const SAVES: usize = 200;
    let raw = pollster::block_on(turso::Builder::new_local(":memory:").build()).expect("opened");
    let row = || RowId::of::<CounterApi>(vec![7]);
    let work = |jobs: &mpsc::Sender<Job>| {
        let mut issued = Vec::new();
        while issued.len() < SAVES {
            let Ok(found) = call(jobs, LoadRow(row())) else {
                continue;
            };
            let expected = found.map(|(_, tag)| tag);
            if let Some(expected) = expected.filter(|tag| tag.0 % 2 == 0) {
                let _refused = call(
                    jobs,
                    ClearRow {
                        row: row(),
                        expected: Some(expected),
                    },
                );
                continue;
            }
            let save = SaveRow {
                row: row(),
                value: vec![1],
                expected,
            };
            if let Ok(Ok(tag)) = call(jobs, save) {
                issued.push(tag.0);
            }
        }
        issued
    };
    let [left, right] = [(); 2].map(|()| {
        let grain = pollster::block_on(Database::new(&raw, &DatabaseConfig::default()));
        DatabaseThread::start(grain.expect("a table"))
    });
    let mut issued = std::thread::scope(|scope| {
        let racing = scope.spawn(|| work(&left.jobs));
        let mut issued = work(&right.jobs);
        issued.extend(racing.join().expect("the other connection"));
        issued
    });
    left.stop();
    right.stop();
    issued.sort_unstable();
    let total = issued.len();
    issued.dedup();
    assert_eq!(issued.len(), total, "a tag was issued twice");
}

#[test]
fn the_database_grain_stores_rows_by_interface_and_encoded_key() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    let tag = save(&store, 7, Counter(5), None).outcome.expect("saved");
    let key = postcard::to_allocvec(&7_u32).expect("an encoded key");

    let row = fixture.call(LoadRow(RowId::of::<CounterApi>(key.clone())));
    let expected = postcard::to_allocvec(&Counter(5)).expect("an encoded grain");
    assert_eq!(row, Ok(Some((expected, tag))));
    assert_eq!(
        fixture.call(LoadRow(RowId::of::<ThermostatApi>(key))),
        Ok(None)
    );
}

#[test]
fn an_unreadable_stored_value_fails_the_turn() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    let tag = save(&store, 7, Counter(1), None).outcome.expect("saved");
    let corrupt = SaveRow {
        row: RowId::of::<CounterApi>(postcard::to_allocvec(&7_u32).expect("an encoded key")),
        value: Vec::new(),
        expected: Some(tag),
    };
    assert!(matches!(fixture.call(corrupt), Ok(Ok(_))), "corrupted");

    let outcome = turn(&store, 7, Load::new());
    assert!(matches!(outcome, Err(StoreError::Decode(_))));
}

#[test]
fn a_malformed_row_fails_the_database_turn_and_the_store_turn() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    save(&store, 7, Counter(1), None).outcome.expect("saved");
    assert_eq!(
        fixture
            .count("UPDATE teatro_grains SET etag = 'stale' RETURNING 0")
            .ok(),
        Some(Some(0))
    );

    let outcome = turn(&store, 7, Load::new());
    assert!(
        matches!(outcome, Err(StoreError::Database(NoReply))),
        "{outcome:?}"
    );
}

#[test]
fn an_unreachable_database_grain_fails_the_turn() {
    let fixture = memory();
    let mut store = fixture.grain::<Counter>();
    store.database = mpsc::channel().0;
    let outcome = turn(
        &store,
        1,
        Save {
            grain: Counter(1),
            expected: None,
        },
    );
    assert!(matches!(outcome, Err(StoreError::Database(NoReply))));
}

#[test]
fn grain_types_and_keys_do_not_collide() {
    let fixture = memory();
    let counters = fixture.grain::<Counter>();
    let thermostats = fixture.grain::<Thermostat>();

    save(&counters, 1, Counter(10), None)
        .outcome
        .expect("saved");
    save(&counters, 2, Counter(20), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&thermostats, 1), None);

    let warm = Thermostat {
        target: "21C".to_owned(),
    };
    save(&thermostats, 1, warm.clone(), None)
        .outcome
        .expect("a thermostat shares no row with the counter of the same key");

    assert_eq!(load(&counters, 1).map(|(c, _)| c), Some(Counter(10)));
    assert_eq!(load(&counters, 2).map(|(c, _)| c), Some(Counter(20)));
    assert_eq!(load(&thermostats, 1).map(|(t, _)| t), Some(warm));
}

#[test]
fn grains_larger_than_the_first_buffer_are_stored() {
    let store = memory().grain::<Blob>();
    let big = Blob(vec![7; 10_000]);
    save(&store, 1, big.clone(), None).outcome.expect("saved");
    assert_eq!(load(&store, 1).map(|(b, _)| b), Some(big));
}

#[test]
fn grains_beyond_the_maximum_length_fail_the_turn() {
    let fixture = memory_with(
        &DatabaseConfig::default(),
        &TursoConfig::builder().max_encoded_len(64).build(),
    );
    let store = fixture.grain::<Blob>();
    let outcome = turn(
        &store,
        1,
        Save {
            grain: Blob(vec![7; 100]),
            expected: None,
        },
    );
    assert!(matches!(outcome, Err(StoreError::Encode(_))));
}

#[test]
fn turns_run_on_work_stealing_executors() {
    let store = memory().grain::<Counter>();
    let request = Save {
        grain: Counter(5),
        expected: None,
    };
    let saved = send_turn(&store, 3, request).expect("saved");
    assert!(saved.outcome.is_ok());
}

struct DatabaseFile(String);

impl DatabaseFile {
    fn new(name: &str) -> Self {
        let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("teatro-turso-{name}-{}.db", std::process::id()));
        let file = Self(path.to_string_lossy().into_owned());
        file.remove();
        file
    }

    fn open(&self) -> Fixture {
        Fixture::file(&self.0)
    }

    fn remove(&self) {
        for suffix in ["", "-wal", "-shm"] {
            drop(std::fs::remove_file(format!("{}{suffix}", self.0)));
        }
    }
}

impl Drop for DatabaseFile {
    fn drop(&mut self) {
        self.remove();
    }
}

#[test]
fn a_file_backed_store_survives_reopening() {
    let file = DatabaseFile::new("reopening");

    let fixture = file.open();
    let tag = save(&fixture.grain::<Counter>(), 9, Counter(99), None)
        .outcome
        .expect("saved");
    fixture.close();

    let written: u64 = ["", "-wal"]
        .iter()
        .filter_map(|suffix| std::fs::metadata(format!("{}{suffix}", file.0)).ok())
        .map(|file| file.len())
        .sum();
    assert!(written > 0, "the grain reached the file");

    let fixture = file.open();
    let store = fixture.grain::<Counter>();
    assert_eq!(load(&store, 9), Some((Counter(99), tag)));
    drop(store);
    fixture.close();
}

#[test]
fn store_grains_of_different_types_save_in_parallel() {
    const ROUNDS: u64 = 300;
    let fixture = memory();
    let counters = fixture.grain::<Counter>();
    let thermostats = fixture.grain::<Thermostat>();

    let (counted, set) = std::thread::scope(|scope| {
        let counting = scope.spawn(|| {
            let mut tag = None;
            for n in 0..ROUNDS {
                let request = Save {
                    grain: Counter(n),
                    expected: tag,
                };
                let saved: Saved<Counter> =
                    send_turn(&counters, 1, request).expect("the turn succeeds");
                tag = Some(saved.outcome.expect("no other writer"));
            }
            tag
        });
        let setting = scope.spawn(|| {
            let mut tag = None;
            for n in 0..ROUNDS {
                let request = Save {
                    grain: Thermostat {
                        target: n.to_string(),
                    },
                    expected: tag,
                };
                let saved: Saved<Thermostat> =
                    send_turn(&thermostats, 1, request).expect("the turn succeeds");
                tag = Some(saved.outcome.expect("no other writer"));
            }
            tag
        });
        (
            counting.join().expect("counter thread"),
            setting.join().expect("thermostat thread"),
        )
    });

    assert_eq!(
        load(&counters, 1),
        Some((Counter(ROUNDS - 1), counted.expect("saved")))
    );
    assert_eq!(
        load(&thermostats, 1),
        Some((
            Thermostat {
                target: (ROUNDS - 1).to_string()
            },
            set.expect("saved")
        ))
    );
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn racing_saves_of_one_new_grain_admit_exactly_one(fixture: &Fixture) {
    for key in 0..100 {
        let left = fixture.grain::<Counter>();
        let right = fixture.grain::<Counter>();
        let race = |store: &Store<Counter>, n| {
            let request = Save {
                grain: Counter(n),
                expected: None,
            };
            send_turn(store, key, request)
                .expect("the turn succeeds")
                .outcome
        };
        let (a, b) = std::thread::scope(|scope| {
            let a = scope.spawn(|| race(&left, 1));
            let b = scope.spawn(|| race(&right, 2));
            (a.join().expect("left"), b.join().expect("right"))
        });
        assert!(
            matches!((a, b), (Ok(_), Err(Conflict)) | (Err(Conflict), Ok(_))),
            "{a:?} {b:?}"
        );
    }
}

#[test]
fn racing_saves_of_one_new_grain_in_memory_admit_exactly_one() {
    racing_saves_of_one_new_grain_admit_exactly_one(&memory());
}

#[test]
fn racing_saves_of_one_new_grain_on_file_admit_exactly_one() {
    let file = DatabaseFile::new("racing-creates");
    let fixture = file.open();
    racing_saves_of_one_new_grain_admit_exactly_one(&fixture);
    fixture.close();
}

#[test]
fn store_grains_of_one_store_share_the_database() {
    let fixture = memory();
    let writer = fixture.grain::<Counter>();
    let reader = fixture.grain::<Counter>();
    let tag = save(&writer, 4, Counter(8), None).outcome.expect("saved");
    assert_eq!(load(&reader, 4), Some((Counter(8), tag)));
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn racing_compare_and_set_loses_no_update(fixture: &Fixture) {
    const WRITERS: u64 = 8;
    const INCREMENTS: u64 = 50;
    let seed = fixture.grain::<Counter>();
    let first = save(&seed, 1, Counter(0), None).outcome.expect("saved");

    let conflicts: u64 = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|_| {
                let store = fixture.grain::<Counter>();
                scope.spawn(move || {
                    let mut conflicts = 0;
                    let mut done = 0;
                    while done < INCREMENTS {
                        let request = Load::new();
                        let (Counter(n), tag) = send_turn(&store, 1, request)
                            .expect("the load succeeds")
                            .expect("stored");
                        let request = Save {
                            grain: Counter(n + 1),
                            expected: Some(tag),
                        };
                        let saved = send_turn(&store, 1, request).expect("the save succeeds");
                        match saved.outcome {
                            Ok(_) => done += 1,
                            Err(Conflict) => conflicts += 1,
                        }
                    }
                    conflicts
                })
            })
            .collect();
        writers
            .into_iter()
            .map(|writer| writer.join().expect("writer thread"))
            .sum()
    });

    let (counter, tag) = load(&seed, 1).expect("stored");
    assert_eq!(
        counter,
        Counter(WRITERS * INCREMENTS),
        "{conflicts} conflicts"
    );
    assert_eq!(tag, ETag(first.0 + WRITERS * INCREMENTS));
}

#[test]
fn racing_compare_and_set_in_memory_loses_no_update() {
    racing_compare_and_set_loses_no_update(&memory());
}

#[test]
fn racing_compare_and_set_on_file_loses_no_update() {
    let file = DatabaseFile::new("racing-updates");
    let fixture = file.open();
    racing_compare_and_set_loses_no_update(&fixture);
    fixture.close();
}

#[test]
fn a_database_locked_by_another_connection_fails_the_turn_at_once_and_keeps_the_row() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    let tag = save(&store, 2, Counter(1), None).outcome.expect("saved");
    let holder = fixture.connect().expect("a connection");

    pollster::block_on(holder.execute("BEGIN IMMEDIATE", ())).expect("write lock held");
    let outcome = turn(
        &store,
        2,
        Save {
            grain: Counter(2),
            expected: Some(tag),
        },
    );
    assert!(
        matches!(outcome, Err(StoreError::Database(NoReply))),
        "{outcome:?}"
    );
    pollster::block_on(holder.execute("ROLLBACK", ())).expect("write lock released");

    assert_eq!(load(&store, 2), Some((Counter(1), tag)));
    let next = save(&store, 2, Counter(3), Some(tag))
        .outcome
        .expect("the tag still matches");
    assert_eq!(load(&store, 2), Some((Counter(3), next)));
}

#[test]
fn grains_are_stored_in_the_configured_table() {
    let fixture = memory_with(
        &DatabaseConfig::builder().table("custom \"grains\"").build(),
        &TursoConfig::builder().initial_buffer_len(1).build(),
    );
    let store = fixture.grain::<Blob>();
    let big = Blob(vec![3; 1_000]);
    save(&store, 5, big.clone(), None).outcome.expect("saved");
    assert_eq!(load(&store, 5).map(|(b, _)| b), Some(big));

    assert_eq!(
        fixture
            .count("SELECT count(*) FROM \"custom \"\"grains\"\"\"")
            .ok(),
        Some(Some(1))
    );
    assert!(fixture.count("SELECT count(*) FROM teatro_grains").is_err());
}

/// One page of a scan of the grains of type `G`.
#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn page<G>(fixture: &Fixture, scan: Scan<G>) -> ScanPage<G::Interface>
where
    G: Virtual + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: DeserializeOwned + Send,
{
    let mut stage = Stage::with(fixture.store.scanner::<G>(), ());
    stage.hosts((), Remote(fixture.database.jobs.clone()));
    let page: Result<_, Failure> = stage.on(scan).run::<Shared>().result;
    page.expect("the page is read")
}

/// The keys every page of a scan found, sorted, each as often as it was
/// found, and how many pages it took. `between` runs after each page.
#[expect(clippy::expect_used, reason = "a failed setup fails the test")]
fn pages<G>(
    fixture: &Fixture,
    limit: usize,
    matches: fn(&G) -> bool,
    mut between: impl FnMut(usize),
) -> (Vec<u32>, usize)
where
    G: Virtual<Interface: GrainInterface<Key = u32>> + DeserializeOwned + Send,
{
    let limit = NonZeroUsize::new(limit).expect("a limit");
    let mut found = Vec::new();
    let mut cursor: Option<ScanCursor> = None;
    let mut read = 0;
    while read < 100 {
        let page = page(fixture, Scan::new(limit, matches).after(cursor));
        assert!(page.ids.len() <= limit.get(), "{page:?}");
        found.extend(page.ids.iter().map(|id| *id.key()));
        read += 1;
        between(read);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(cursor, None, "the scan did not end: {found:?}");
    found.sort_unstable();
    (found, read)
}

fn scanned(fixture: &Fixture, limit: usize) -> (Vec<u32>, usize) {
    pages::<Counter>(fixture, limit, |_| true, |_| {})
}

/// Counters `keys`, each holding its key.
#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn counted(fixture: &Fixture, keys: impl IntoIterator<Item = u32>) -> Vec<ETag> {
    let store = fixture.grain::<Counter>();
    keys.into_iter()
        .map(|key| {
            let saved = save(&store, key, Counter(key.into()), None);
            saved.outcome.expect("saved")
        })
        .collect()
}

#[test]
fn a_scan_of_an_empty_store_ends_at_once() {
    let fixture = memory();
    assert_eq!(scanned(&fixture, 3), (Vec::new(), 1));
    let mut stage = Stage::with(fixture.store.scanner::<Counter>(), ());
    stage.hosts((), Remote(fixture.database.jobs.clone()));
    let all = Scan::new(NonZeroUsize::MIN, |_: &Counter| true);
    let page: Result<_, Failure> = stage.on(all).run::<Local>().result;
    assert_eq!(page.expect("read").next, None);
}

#[test]
fn scans_find_each_stored_grain_of_their_type_once() {
    let fixture = memory();
    let tags = counted(&fixture, 0..20);
    let thermostats = fixture.grain::<Thermostat>();
    for key in 0..30 {
        save(&thermostats, key, Thermostat::default(), None)
            .outcome
            .expect("saved");
    }
    let store = fixture.grain::<Counter>();
    for (key, tag) in [(0, tags[0]), (7, tags[7]), (19, tags[19])] {
        clear(&store, key, tag).expect("cleared");
    }
    let held: Vec<u32> = (1..19).filter(|key| *key != 7).collect();
    assert_eq!(scanned(&fixture, 3), (held, 6));
    let even = pages::<Counter>(&fixture, 3, |Counter(n)| n % 2 == 0, |_| {});
    assert_eq!(even.0, [2, 4, 6, 8, 10, 12, 14, 16, 18]);
}

/// The page after the last full one finds nothing and ends the scan.
#[test]
fn scans_of_a_whole_number_of_pages_end() {
    let fixture = memory();
    counted(&fixture, 0..6);
    assert_eq!(scanned(&fixture, 3), ((0..6).collect(), 3));
}

#[test]
fn scans_find_a_grain_whose_encoded_key_is_empty() {
    let fixture = memory();
    let value = postcard::to_allocvec(&Single(5)).expect("an encoded grain");
    let save = SaveRow {
        row: RowId::of::<SingleApi>(Vec::new()),
        value,
        expected: None,
    };
    assert!(matches!(fixture.call(save), Ok(Ok(_))), "saved");
    let five = || Scan::new(NonZeroUsize::MIN, |Single(n)| *n == 5);
    let first = page(&fixture, five());
    assert_eq!(first.ids, [GrainId::new(())]);
    let second = page(&fixture, five().after(first.next));
    assert_eq!((second.ids, second.next), (Vec::new(), None));
}

/// A value the codec cannot read, or of no bytes at all, a key it cannot
/// read and one of no bytes are passed over.
#[test]
fn scans_pass_over_rows_they_cannot_read() {
    let fixture = memory();
    let tags = counted(&fixture, 0..5);
    let row =
        |key: u32| RowId::of::<CounterApi>(postcard::to_allocvec(&key).expect("an encoded key"));
    let corrupt = SaveRow {
        row: row(1),
        value: Vec::new(),
        expected: Some(tags[1]),
    };
    assert!(matches!(fixture.call(corrupt), Ok(Ok(_))), "corrupted");
    let unreadable_key = SaveRow {
        row: RowId::of::<CounterApi>(vec![0xff; 16]),
        value: vec![1],
        expected: None,
    };
    assert!(matches!(fixture.call(unreadable_key), Ok(Ok(_))), "saved");
    let no_bytes_key = "INSERT INTO teatro_grains (interface, key, value, etag) \
         SELECT interface, 'text', x'01', 1 FROM teatro_grains LIMIT 1 RETURNING 0";
    assert_eq!(fixture.count(no_bytes_key).ok(), Some(Some(0)));
    let text = "UPDATE teatro_grains SET value = 'text' WHERE key = x'03' RETURNING 0";
    assert_eq!(fixture.count(text).ok(), Some(Some(0)));
    assert_eq!(scanned(&fixture, 1).0, [0, 2, 4]);
}

#[test]
fn a_grain_saved_between_two_pages_is_not_found_twice() {
    let fixture = memory();
    let tags = counted(&fixture, 0..6);
    let store = fixture.grain::<Counter>();
    let found = pages::<Counter>(
        &fixture,
        2,
        |_| true,
        |read| {
            if read == 1 {
                for (key, tag) in [(0, tags[0]), (5, tags[5])] {
                    save(&store, key, Counter(100), Some(tag))
                        .outcome
                        .expect("saved again");
                }
            }
        },
    );
    assert_eq!(found.0, (0..6).collect::<Vec<_>>());
}
