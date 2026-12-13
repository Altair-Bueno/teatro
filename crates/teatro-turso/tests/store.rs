//! Store grains driven turn by turn, as a silo's runtime would.

use core::any::Any;
use core::future::Future;
use core::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use teatro_core::runtime::{Codec, Decode, Dispatch, Encode, LocalDispatch, Respond};
use teatro_core::{Activation, Anywhere, Grain, GrainId, GrainInterface, Message, Virtual};
use teatro_system::{Clear, Conflict, ETag, Load, Save, Saved, StoreApi, StoreRequest};
use teatro_turso::{StoreError, StoreGrain, TursoConfig, TursoStore};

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

struct Cx<G: Virtual>(GrainId<StoreApi<G>>);

impl<G: Virtual> Cx<G> {
    fn of(key: <G::Interface as GrainInterface>::Key) -> Self {
        Self(GrainId::new(GrainId::new(key)))
    }
}

impl<G: Virtual> Activation for Cx<G> {
    type Interface = StoreApi<G>;
    fn id(&self) -> &GrainId<StoreApi<G>> {
        &self.0
    }
}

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

type Failure = StoreError<postcard::Error>;

fn turn<G>(
    store: &mut StoreGrain<G, Postcard>,
    key: <G::Interface as GrainInterface>::Key,
    request: impl Into<StoreRequest<G>>,
) -> (Result<(), Failure>, Replies)
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize,
{
    let mut replies = Replies::default();
    let mut cx = Cx::<G>::of(key);
    let outcome = pollster::block_on(LocalDispatch::dispatch(
        store,
        request.into(),
        &mut cx,
        &mut replies,
    ));
    (outcome, replies)
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn load<G>(
    store: &mut StoreGrain<G, Postcard>,
    key: <G::Interface as GrainInterface>::Key,
) -> Option<(G, ETag)>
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
    store: &mut StoreGrain<G, Postcard>,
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
    store: &mut StoreGrain<G, Postcard>,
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

#[expect(clippy::expect_used, reason = "a failed setup fails the test")]
fn memory_with(config: TursoConfig) -> TursoStore<Postcard> {
    pollster::block_on(TursoStore::memory(Postcard, config)).expect("in-memory database")
}

fn memory() -> TursoStore<Postcard> {
    memory_with(TursoConfig::default())
}

#[expect(clippy::expect_used, reason = "a failed setup fails the test")]
fn grain<G: Virtual>(store: &TursoStore<Postcard>) -> StoreGrain<G, Postcard> {
    store.grain().expect("a connection")
}

#[test]
fn every_request_is_a_write_turn_and_query_hands_it_back() {
    let store = grain::<Counter>(&memory());
    let request = StoreRequest::Load(Load::new());
    assert_eq!(
        <StoreGrain<Counter, Postcard> as LocalDispatch<Cx<Counter>, Replies>>::access(&request),
        teatro_core::runtime::Access::Write
    );
    let handed_back = pollster::block_on(LocalDispatch::query(
        &store,
        request,
        &mut Cx::<Counter>::of(1),
        &mut Replies::default(),
    ));
    assert!(matches!(handed_back, Err(StoreRequest::Load(_))));
}

#[test]
fn a_grain_never_stored_loads_as_none() {
    let mut store = grain::<Counter>(&memory());
    assert_eq!(load(&mut store, 7), None);
}

#[test]
fn a_saved_grain_loads_back_with_its_tag() {
    let mut store = grain::<Counter>(&memory());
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
    let mut store = grain::<Counter>(&memory());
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
    let mut store = grain::<Counter>(&memory());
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
    let mut store = grain::<Counter>(&memory());
    let saved = save(&mut store, 7, Counter(1), Some(ETag(1)));
    assert_eq!(saved.outcome, Err(Conflict));
    assert_eq!(load(&mut store, 7), None);
}

#[test]
fn clear_compares_the_tag() {
    let mut store = grain::<Counter>(&memory());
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
    let mut store = grain::<Counter>(&memory());
    assert_eq!(clear(&mut store, 7, ETag(1)), Err(Conflict));
}

#[test]
fn a_tag_from_before_a_clear_never_matches_again() {
    let mut store = grain::<Counter>(&memory());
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
fn an_unreadable_stored_value_fails_the_turn() {
    let handle = memory();
    let mut store = grain::<Counter>(&handle);
    save(&mut store, 7, Counter(1), None)
        .outcome
        .expect("saved");
    pollster::block_on(async {
        handle
            .connect()
            .expect("a connection")
            .execute("UPDATE teatro_grains SET value = x''", ())
            .await
    })
    .expect("corrupted");

    let (outcome, replies) = turn(&mut store, 7, Load::new());
    assert!(matches!(outcome, Err(StoreError::Decode(_))));
    assert!(replies.0.is_empty());
}

#[test]
fn grain_types_and_keys_do_not_collide() {
    let handle = memory();
    let mut counters = grain::<Counter>(&handle);
    let mut thermostats = grain::<Thermostat>(&handle);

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
    let mut store = grain::<Blob>(&memory());
    let big = Blob(vec![7; 10_000]);
    save(&mut store, 1, big.clone(), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut store, 1).map(|(b, _)| b), Some(big));
}

#[test]
fn grains_beyond_the_maximum_length_fail_the_turn() {
    let mut store = grain::<Blob>(&memory_with(
        TursoConfig::builder().max_encoded_len(64).build(),
    ));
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

#[test]
fn turns_run_on_work_stealing_executors() {
    let mut store = grain::<Counter>(&memory());
    let mut cx = Cx::<Counter>::of(3);
    let mut replies = Replies::default();
    let request = StoreRequest::Save(Save {
        grain: Counter(5),
        expected: None,
    });
    pollster::block_on(assert_send(Dispatch::dispatch(
        &mut store,
        request,
        &mut cx,
        &mut replies,
    )))
    .expect("saved");
    let saved: Saved<Counter> = replies.take();
    assert!(saved.outcome.is_ok());
}

#[test]
fn a_file_backed_store_survives_reopening() {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("teatro-turso-{}.db", std::process::id()));
    let path = path.to_str().expect("a UTF-8 path");

    let tag = {
        let handle = pollster::block_on(TursoStore::open(path, Postcard, TursoConfig::default()))
            .expect("opened");
        let mut store = grain::<Counter>(&handle);
        save(&mut store, 9, Counter(99), None)
            .outcome
            .expect("saved")
    };

    let written: u64 = ["", "-wal"]
        .iter()
        .filter_map(|suffix| std::fs::metadata(format!("{path}{suffix}")).ok())
        .map(|file| file.len())
        .sum();
    assert!(written > 0, "the grain reached the file");

    let handle = pollster::block_on(TursoStore::open(path, Postcard, TursoConfig::default()))
        .expect("reopened");
    let mut store = grain::<Counter>(&handle);
    assert_eq!(load(&mut store, 9), Some((Counter(99), tag)));
    drop(store);
    drop(handle);

    for suffix in ["", "-wal", "-shm"] {
        drop(std::fs::remove_file(format!("{path}{suffix}")));
    }
}

fn send_turn<G>(
    store: &mut StoreGrain<G, Postcard>,
    key: <G::Interface as GrainInterface>::Key,
    request: StoreRequest<G>,
) -> (Result<(), Failure>, Replies)
where
    G: Virtual + Serialize + DeserializeOwned + Send,
    <G::Interface as GrainInterface>::Key: Serialize,
{
    let mut replies = Replies::default();
    let mut cx = Cx::<G>::of(key);
    let outcome = pollster::block_on(assert_send(Dispatch::dispatch(
        store,
        request,
        &mut cx,
        &mut replies,
    )));
    (outcome, replies)
}

#[test]
fn store_grains_of_different_types_save_in_parallel() {
    const ROUNDS: u64 = 300;
    let handle = memory();
    let mut counters = grain::<Counter>(&handle);
    let mut thermostats = grain::<Thermostat>(&handle);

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

struct DatabaseFile(String);

impl DatabaseFile {
    fn new(name: &str) -> Self {
        let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("teatro-turso-{name}-{}.db", std::process::id()));
        let file = Self(path.to_string_lossy().into_owned());
        file.remove();
        file
    }

    #[expect(clippy::expect_used, reason = "a failed setup fails the test")]
    fn open(&self) -> TursoStore<Postcard> {
        pollster::block_on(TursoStore::open(&self.0, Postcard, TursoConfig::default()))
            .expect("opened")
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

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn racing_saves_of_one_new_grain_admit_exactly_one(handle: &TursoStore<Postcard>) {
    for key in 0..100 {
        let mut left = grain::<Counter>(handle);
        let mut right = grain::<Counter>(handle);
        let race = |store: &mut StoreGrain<Counter, Postcard>, n| {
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
    racing_saves_of_one_new_grain_admit_exactly_one(&file.open());
}

#[test]
fn store_grains_of_one_store_share_the_database() {
    let handle = memory();
    let mut writer = grain::<Counter>(&handle);
    let mut reader = grain::<Counter>(&handle);
    let tag = save(&mut writer, 4, Counter(8), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut reader, 4), Some((Counter(8), tag)));
    drop(handle);
    assert_eq!(load(&mut reader, 4), Some((Counter(8), tag)));
}

#[expect(clippy::expect_used, reason = "a failed turn fails the test")]
fn racing_compare_and_set_loses_no_update(handle: &TursoStore<Postcard>) {
    const WRITERS: u64 = 8;
    const INCREMENTS: u64 = 50;
    let mut seed = grain::<Counter>(handle);
    let first = save(&mut seed, 1, Counter(0), None).outcome.expect("saved");

    let conflicts: u64 = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|_| {
                let mut store = grain::<Counter>(handle);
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
    racing_compare_and_set_loses_no_update(&file.open());
}

#[test]
fn a_locked_database_fails_the_turn_and_keeps_the_row() {
    let handle = memory_with(TursoConfig::builder().busy_timeout(Duration::ZERO).build());
    let mut store = grain::<Counter>(&handle);
    let tag = save(&mut store, 2, Counter(1), None)
        .outcome
        .expect("saved");
    let holder = handle.connect().expect("a connection");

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
        matches!(outcome, Err(StoreError::Database(turso::Error::Busy(_)))),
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

fn count(handle: &TursoStore<Postcard>, sql: &str) -> Result<Option<i64>, turso::Error> {
    pollster::block_on(async {
        let connection = handle.connect()?;
        let mut rows = connection.query(sql, ()).await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        Ok(row.get_value(0)?.as_integer().copied())
    })
}

#[test]
fn grains_are_stored_in_the_configured_table() {
    let handle = memory_with(
        TursoConfig::builder()
            .table("custom \"grains\"")
            .initial_buffer_len(1)
            .build(),
    );
    let mut store = grain::<Blob>(&handle);
    let big = Blob(vec![3; 1_000]);
    save(&mut store, 5, big.clone(), None)
        .outcome
        .expect("saved");
    assert_eq!(load(&mut store, 5).map(|(b, _)| b), Some(big));

    assert_eq!(
        count(&handle, "SELECT count(*) FROM \"custom \"\"grains\"\"\"").ok(),
        Some(Some(1))
    );
    assert!(count(&handle, "SELECT count(*) FROM teatro_grains").is_err());
}
