//! Store grains driven turn by turn, as a silo's runtime would, reaching a
//! database grain that runs on a thread of its own.

use core::any::Any;
use core::future::Future;
use core::future::ready;
use std::sync::mpsc;
use std::thread::JoinHandle;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro_core::Accepts;
use teatro_core::Activation;
use teatro_core::Anywhere;
use teatro_core::Grain;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::LocalOnSilo;
use teatro_core::Message;
use teatro_core::NoReply;
use teatro_core::OnSilo;
use teatro_core::Virtual;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::Dispatch;
use teatro_core::runtime::Encode;
use teatro_core::runtime::LocalDispatch;
use teatro_core::runtime::Respond;
use teatro_system::Clear;
use teatro_system::Conflict;
use teatro_system::ETag;
use teatro_system::Load;
use teatro_system::Save;
use teatro_system::Saved;
use teatro_system::StoreApi;
use teatro_system::StoreRequest;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::DatabaseRequest;
use teatro_turso::LoadRow;
use teatro_turso::RowId;
use teatro_turso::SaveRow;
use teatro_turso::StoreError;
use teatro_turso::StoreGrain;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;

struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

enum CounterApi {}

impl GrainInterface for CounterApi {
    const NAME: &'static str = "test.counter";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = ();
    type Placement = Anywhere;
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Counter(u64);

impl Grain for Counter {
    type Interface = CounterApi;
    type Error = ();
}

impl Virtual for Counter {}

enum ThermostatApi {}

impl GrainInterface for ThermostatApi {
    const NAME: &'static str = "test.thermostat";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = ();
    type Placement = Anywhere;
}

#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
struct Thermostat {
    target: String,
}

impl Grain for Thermostat {
    type Interface = ThermostatApi;
    type Error = ();
}

impl Virtual for Thermostat {}

enum BlobApi {}

impl GrainInterface for BlobApi {
    const NAME: &'static str = "test.blob";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = ();
    type Placement = Anywhere;
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Blob(Vec<u8>);

impl Grain for Blob {
    type Interface = BlobApi;
    type Error = ();
}

impl Virtual for Blob {}

#[derive(Default)]
struct Replies(Vec<Box<dyn Any + Send>>);

impl<M: Message<Reply: Send>> Respond<M> for Replies {
    fn respond(&mut self, reply: M::Reply) {
        self.0.push(Box::new(reply));
    }
}

impl Replies {
    #[expect(clippy::expect_used, reason = "a missing reply fails the test")]
    fn take<T: 'static>(&mut self) -> T {
        *self
            .0
            .pop()
            .expect("a reply")
            .downcast()
            .expect("a reply of this type")
    }
}

type Answer = Result<Box<dyn Any + Send>, NoReply>;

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
                let mut replies = Replies::default();
                let outcome = pollster::block_on(LocalDispatch::<(), Replies>::dispatch(
                    &mut database,
                    request,
                    &mut (),
                    &mut replies,
                ));
                let answer = outcome
                    .map_err(|_| NoReply)
                    .and_then(|()| replies.0.pop().ok_or(NoReply));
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

/// The context of a store turn: the stored grain's id and the way to the
/// database grain.
struct Cx<G: Virtual> {
    id: GrainId<StoreApi<G>>,
    database: mpsc::Sender<Job>,
}

impl<G: Virtual> Activation for Cx<G> {
    type Interface = StoreApi<G>;
    fn id(&self) -> &GrainId<StoreApi<G>> {
        &self.id
    }
}

impl<G, M> LocalOnSilo<DatabaseApi, M> for Cx<G>
where
    G: Virtual,
    M: Message<Reply: Send>,
    DatabaseApi: Accepts<M>,
    DatabaseRequest: From<M>,
{
    fn call_local(&mut self, (): &(), msg: M) -> impl Future<Output = Result<M::Reply, NoReply>> {
        ready(call(&self.database, msg))
    }
}

impl<G, M> OnSilo<DatabaseApi, M> for Cx<G>
where
    G: Virtual,
    M: Message<Reply: Send>,
    DatabaseApi: Accepts<M>,
    DatabaseRequest: From<M>,
{
    fn call_local(
        &mut self,
        (): &(),
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, NoReply>> + Send {
        ready(call(&self.database, msg))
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
            grain: self.store.grain(),
            database: self.database.jobs.clone(),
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

/// A store grain and the way to the database grain it uses.
struct Store<G> {
    grain: StoreGrain<G, Postcard>,
    database: mpsc::Sender<Job>,
}

impl<G: Virtual> Store<G> {
    fn cx(&self, key: <G::Interface as GrainInterface>::Key) -> Cx<G> {
        Cx {
            id: GrainId::new(GrainId::new(key)),
            database: self.database.clone(),
        }
    }
}

type Failure = StoreError<postcard::Error>;

fn turn<G>(
    store: &mut Store<G>,
    key: <G::Interface as GrainInterface>::Key,
    request: impl Into<StoreRequest<G>>,
) -> (Result<(), Failure>, Replies)
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize,
{
    let mut replies = Replies::default();
    let mut cx = store.cx(key);
    let outcome = pollster::block_on(LocalDispatch::dispatch(
        &mut store.grain,
        request.into(),
        &mut cx,
        &mut replies,
    ));
    (outcome, replies)
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn load<G>(store: &mut Store<G>, key: <G::Interface as GrainInterface>::Key) -> Option<(G, ETag)>
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize,
{
    let (outcome, mut replies) = turn(store, key, Load::new());
    outcome.expect("load succeeds");
    replies.take()
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn save<G>(
    store: &mut Store<G>,
    key: <G::Interface as GrainInterface>::Key,
    grain: G,
    expected: Option<ETag>,
) -> Saved<G>
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize,
{
    let (outcome, mut replies) = turn(store, key, Save { grain, expected });
    outcome.expect("save succeeds");
    replies.take()
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn clear<G>(
    store: &mut Store<G>,
    key: <G::Interface as GrainInterface>::Key,
    expected: ETag,
) -> Result<(), Conflict>
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize,
{
    let (outcome, mut replies) = turn(store, key, Clear::new(expected));
    outcome.expect("clear succeeds");
    replies.take()
}

fn memory_with(database: &DatabaseConfig, store: &TursoConfig) -> Fixture {
    Fixture::memory(database, store)
}

fn memory() -> Fixture {
    memory_with(&DatabaseConfig::default(), &TursoConfig::default())
}

#[test]
fn every_request_is_a_write_turn_and_query_hands_it_back() {
    let fixture = memory();
    let store = fixture.grain::<Counter>();
    let request = StoreRequest::Load(Load::new());
    assert_eq!(
        <StoreGrain<Counter, Postcard> as LocalDispatch<Cx<Counter>, Replies>>::access(&request),
        teatro_core::runtime::Access::Write
    );
    let handed_back = pollster::block_on(LocalDispatch::query(
        &store.grain,
        request,
        &mut store.cx(1),
        &mut Replies::default(),
    ));
    assert!(matches!(handed_back, Err(StoreRequest::Load(_))));
}

#[test]
fn a_grain_never_stored_loads_as_none() {
    let mut store = memory().grain::<Counter>();
    assert_eq!(load(&mut store, 7), None);
}

#[test]
fn a_saved_grain_loads_back_with_its_tag() {
    let mut store = memory().grain::<Counter>();
    let saved = save(&mut store, 7, Counter(42), None);
    assert_eq!(saved.grain, Counter(42));
    let tag = saved.outcome.expect("a new grain is saved");
    assert_eq!(load(&mut store, 7), Some((Counter(42), tag)));

    let resaved = save(&mut store, 7, Counter(43), Some(tag));
    let next = resaved.outcome.expect("the current tag is accepted");
    assert_ne!(next, tag);
    assert_eq!(load(&mut store, 7), Some((Counter(43), next)));
}

#[test]
fn a_stale_tag_conflicts_and_hands_the_grain_back() {
    let mut store = memory().grain::<Counter>();
    let first = save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");
    let second = save(&mut store, 7, Counter(2), Some(first))
        .outcome
        .expect("saved");

    let stale = save(&mut store, 7, Counter(3), Some(first));
    assert_eq!(stale.grain, Counter(3));
    assert_eq!(stale.outcome, Err(Conflict));
    assert_eq!(load(&mut store, 7), Some((Counter(2), second)));
}

#[test]
fn saving_a_new_grain_over_a_stored_one_conflicts() {
    let mut store = memory().grain::<Counter>();
    let tag = save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");

    let duplicate = save(&mut store, 7, Counter(9), None);
    assert_eq!(duplicate.grain, Counter(9));
    assert_eq!(duplicate.outcome, Err(Conflict));
    assert_eq!(load(&mut store, 7), Some((Counter(1), tag)));
}

#[test]
fn saving_with_a_tag_a_grain_never_stored_conflicts() {
    let mut store = memory().grain::<Counter>();
    let saved = save(&mut store, 7, Counter(1), Some(ETag(1)));
    assert_eq!(saved.outcome, Err(Conflict));
    assert_eq!(load(&mut store, 7), None);
}

#[test]
fn clear_compares_the_tag() {
    let mut store = memory().grain::<Counter>();
    let tag = save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");

    assert_eq!(clear(&mut store, 7, ETag(tag.0 + 1)), Err(Conflict));
    assert_eq!(load(&mut store, 7), Some((Counter(1), tag)));

    assert_eq!(clear(&mut store, 7, tag), Ok(()));
    assert_eq!(load(&mut store, 7), None);
    assert_eq!(clear(&mut store, 7, tag), Err(Conflict));
}

#[test]
fn clearing_a_grain_never_stored_conflicts() {
    let mut store = memory().grain::<Counter>();
    assert_eq!(clear(&mut store, 7, ETag(1)), Err(Conflict));
}

#[test]
fn a_tag_from_before_a_clear_never_matches_again() {
    let mut store = memory().grain::<Counter>();
    let old = save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");
    clear(&mut store, 7, old).expect("cleared");

    let new = save(&mut store, 7, Counter(2), None)
        .outcome
        .expect("a cleared grain is saved as new");
    assert_ne!(new, old);
    assert_eq!(
        save(&mut store, 7, Counter(3), Some(old)).outcome,
        Err(Conflict)
    );
    assert_eq!(load(&mut store, 7), Some((Counter(2), new)));
}

#[test]
fn the_database_grain_stores_rows_by_interface_and_encoded_key() {
    let fixture = memory();
    let mut store = fixture.grain::<Counter>();
    let tag = save(&mut store, 7, Counter(5), None)
        .outcome
        .expect("saved");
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
    let mut store = fixture.grain::<Counter>();
    let tag = save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");
    let corrupt = SaveRow {
        row: RowId::of::<CounterApi>(postcard::to_allocvec(&7_u32).expect("an encoded key")),
        value: Vec::new(),
        expected: Some(tag),
    };
    assert!(matches!(fixture.call(corrupt), Ok(Ok(_))), "corrupted");

    let (outcome, replies) = turn(&mut store, 7, Load::new());
    assert!(matches!(outcome, Err(StoreError::Decode(_))));
    assert!(replies.0.is_empty());
}

#[test]
fn a_malformed_row_fails_the_database_turn_and_the_store_turn() {
    let fixture = memory();
    let mut store = fixture.grain::<Counter>();
    save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");
    assert_eq!(
        fixture
            .count("UPDATE teatro_grains SET etag = 'stale' RETURNING 0")
            .ok(),
        Some(Some(0))
    );

    let (outcome, replies) = turn(&mut store, 7, Load::new());
    assert!(
        matches!(outcome, Err(StoreError::Database(NoReply))),
        "{outcome:?}"
    );
    assert!(replies.0.is_empty());
}

#[test]
fn an_unreachable_database_grain_fails_the_turn() {
    let fixture = memory();
    let mut store = fixture.grain::<Counter>();
    store.database = mpsc::channel().0;
    let (outcome, replies) = turn(
        &mut store,
        1,
        Save {
            grain: Counter(1),
            expected: None,
        },
    );
    assert!(matches!(outcome, Err(StoreError::Database(NoReply))));
    assert!(replies.0.is_empty());
}

#[test]
fn grain_types_and_keys_do_not_collide() {
    let fixture = memory();
    let mut counters = fixture.grain::<Counter>();
    let mut thermostats = fixture.grain::<Thermostat>();

    save(&mut counters, 1, Counter(10), None)
        .outcome
        .expect("saved");
    save(&mut counters, 2, Counter(20), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut thermostats, 1), None);

    let warm = Thermostat {
        target: "21C".to_owned(),
    };
    save(&mut thermostats, 1, warm.clone(), None)
        .outcome
        .expect("a thermostat shares no row with the counter of the same key");

    assert_eq!(load(&mut counters, 1).map(|(c, _)| c), Some(Counter(10)));
    assert_eq!(load(&mut counters, 2).map(|(c, _)| c), Some(Counter(20)));
    assert_eq!(load(&mut thermostats, 1).map(|(t, _)| t), Some(warm));
}

#[test]
fn grains_larger_than_the_first_buffer_are_stored() {
    let mut store = memory().grain::<Blob>();
    let big = Blob(vec![7; 10_000]);
    save(&mut store, 1, big.clone(), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut store, 1).map(|(b, _)| b), Some(big));
}

#[test]
fn grains_beyond_the_maximum_length_fail_the_turn() {
    let fixture = memory_with(
        &DatabaseConfig::default(),
        &TursoConfig::builder().max_encoded_len(64).build(),
    );
    let mut store = fixture.grain::<Blob>();
    let (outcome, replies) = turn(
        &mut store,
        1,
        Save {
            grain: Blob(vec![7; 100]),
            expected: None,
        },
    );
    assert!(matches!(outcome, Err(StoreError::Encode(_))));
    assert!(replies.0.is_empty());
}

fn assert_send<F: Future + Send>(future: F) -> F {
    future
}

fn send_turn<G>(
    store: &mut Store<G>,
    key: <G::Interface as GrainInterface>::Key,
    request: StoreRequest<G>,
) -> (Result<(), Failure>, Replies)
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize + Send,
{
    let mut replies = Replies::default();
    let mut cx = store.cx(key);
    let outcome = pollster::block_on(assert_send(Dispatch::dispatch(
        &mut store.grain,
        request,
        &mut cx,
        &mut replies,
    )));
    (outcome, replies)
}

#[test]
fn turns_run_on_work_stealing_executors() {
    let mut store = memory().grain::<Counter>();
    let request = StoreRequest::Save(Save {
        grain: Counter(5),
        expected: None,
    });
    let (outcome, mut replies) = send_turn(&mut store, 3, request);
    outcome.expect("saved");
    let saved: Saved<Counter> = replies.take();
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
    let tag = save(&mut fixture.grain::<Counter>(), 9, Counter(99), None)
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
    let mut store = fixture.grain::<Counter>();
    assert_eq!(load(&mut store, 9), Some((Counter(99), tag)));
    drop(store);
    fixture.close();
}

#[test]
fn store_grains_of_different_types_save_in_parallel() {
    const ROUNDS: u64 = 300;
    let fixture = memory();
    let mut counters = fixture.grain::<Counter>();
    let mut thermostats = fixture.grain::<Thermostat>();

    let (counted, set) = std::thread::scope(|scope| {
        let counting = scope.spawn(|| {
            let mut tag = None;
            for n in 0..ROUNDS {
                let request = StoreRequest::Save(Save {
                    grain: Counter(n),
                    expected: tag,
                });
                let (outcome, mut replies) = send_turn(&mut counters, 1, request);
                outcome.expect("the turn succeeds");
                let saved: Saved<Counter> = replies.take();
                tag = Some(saved.outcome.expect("no other writer"));
            }
            tag
        });
        let setting = scope.spawn(|| {
            let mut tag = None;
            for n in 0..ROUNDS {
                let request = StoreRequest::Save(Save {
                    grain: Thermostat {
                        target: n.to_string(),
                    },
                    expected: tag,
                });
                let (outcome, mut replies) = send_turn(&mut thermostats, 1, request);
                outcome.expect("the turn succeeds");
                let saved: Saved<Thermostat> = replies.take();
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
        load(&mut counters, 1),
        Some((Counter(ROUNDS - 1), counted.expect("saved")))
    );
    assert_eq!(
        load(&mut thermostats, 1),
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
        let mut left = fixture.grain::<Counter>();
        let mut right = fixture.grain::<Counter>();
        let race = |store: &mut Store<Counter>, n| {
            let request = StoreRequest::Save(Save {
                grain: Counter(n),
                expected: None,
            });
            let (outcome, mut replies) = send_turn(store, key, request);
            outcome.expect("the turn succeeds");
            replies.take::<Saved<Counter>>().outcome
        };
        let (a, b) = std::thread::scope(|scope| {
            let a = scope.spawn(|| race(&mut left, 1));
            let b = scope.spawn(|| race(&mut right, 2));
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
    let mut writer = fixture.grain::<Counter>();
    let mut reader = fixture.grain::<Counter>();
    let tag = save(&mut writer, 4, Counter(8), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut reader, 4), Some((Counter(8), tag)));
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn racing_compare_and_set_loses_no_update(fixture: &Fixture) {
    const WRITERS: u64 = 8;
    const INCREMENTS: u64 = 50;
    let mut seed = fixture.grain::<Counter>();
    let first = save(&mut seed, 1, Counter(0), None).outcome.expect("saved");

    let conflicts: u64 = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|_| {
                let mut store = fixture.grain::<Counter>();
                scope.spawn(move || {
                    let mut conflicts = 0;
                    let mut done = 0;
                    while done < INCREMENTS {
                        let request = StoreRequest::Load(Load::new());
                        let (outcome, mut replies) = send_turn(&mut store, 1, request);
                        outcome.expect("the load succeeds");
                        let (Counter(n), tag) =
                            replies.take::<Option<(Counter, ETag)>>().expect("stored");
                        let request = StoreRequest::Save(Save {
                            grain: Counter(n + 1),
                            expected: Some(tag),
                        });
                        let (outcome, mut replies) = send_turn(&mut store, 1, request);
                        outcome.expect("the save succeeds");
                        match replies.take::<Saved<Counter>>().outcome {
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

    let (counter, tag) = load(&mut seed, 1).expect("stored");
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
    let mut store = fixture.grain::<Counter>();
    let tag = save(&mut store, 2, Counter(1), None)
        .outcome
        .expect("saved");
    let holder = fixture.connect().expect("a connection");

    pollster::block_on(holder.execute("BEGIN IMMEDIATE", ())).expect("write lock held");
    let (outcome, replies) = turn(
        &mut store,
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
    assert!(replies.0.is_empty());
    pollster::block_on(holder.execute("ROLLBACK", ())).expect("write lock released");

    assert_eq!(load(&mut store, 2), Some((Counter(1), tag)));
    let next = save(&mut store, 2, Counter(3), Some(tag))
        .outcome
        .expect("the tag still matches");
    assert_eq!(load(&mut store, 2), Some((Counter(3), next)));
}

#[test]
fn grains_are_stored_in_the_configured_table() {
    let fixture = memory_with(
        &DatabaseConfig::builder().table("custom \"grains\"").build(),
        &TursoConfig::builder().initial_buffer_len(1).build(),
    );
    let mut store = fixture.grain::<Blob>();
    let big = Blob(vec![3; 1_000]);
    save(&mut store, 5, big.clone(), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut store, 5).map(|(b, _)| b), Some(big));

    assert_eq!(
        fixture
            .count("SELECT count(*) FROM \"custom \"\"grains\"\"\"")
            .ok(),
        Some(Some(1))
    );
    assert!(fixture.count("SELECT count(*) FROM teatro_grains").is_err());
}
