use core::num::NonZeroUsize;
use core::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::kv;
use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Postcard;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::ScanCursor;
use teatro::system::ScanPage;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::testing::Drive;
use teatro::testing::Shared;
use teatro::testing::Slot;
use teatro::testing::Stage;
use teatro::testing::StageCx;
use teatro_fixtures::Patience;
use teatro_nats::BucketError;
use teatro_nats::NatsStore;
use teatro_nats::StoreConfig;
use teatro_nats::StoreError;
use teatro_nats::StoreGrain;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;

use crate::clock::PAUSE;
use crate::clock::PAUSES;
use crate::clock::RESEND_FOR;
use crate::clock::Stepped;
use crate::clock::answered;
use crate::server::Fate;
use crate::server::Meddler;
use crate::server::Server;
use crate::server::UNDECIDED;
use crate::server::connect;
use crate::server::meddling;
use crate::server::nats;
use crate::server::posing;
use crate::server::withholding;
use crate::silo::Plan;
use crate::silo::Shares;
use crate::silo::ask;
use crate::silo::start;
use crate::tally::Bump;
use crate::tally::Erase;
use crate::tally::Read;
use crate::tally::Tally;

macro_rules! grains {
    ($($grain:ident($state:ty), $api:ident => $name:literal;)*) => {
        $(
            #[teatro::interface(name = $name, version = 1, key = u32, placement = Anywhere)]
            trait $api {}

            #[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
            struct $grain($state);

            impl Grain for $grain {
                type Interface = $api;
                type Error = NoReply;
            }

            impl Virtual for $grain {}
        )*
    };
}

grains! {
    Counter(u64), CounterApi => "nats.store.counter";
    Blob(Vec<u8>), BlobApi => "nats.store.blob";
}

fn binding() -> Tokio {
    Tokio::current().unwrap()
}

type Store<G> = StoreGrain<G, Postcard>;

/// A turn of the store about grain `key`, run on a stage of its own: one
/// store serves every grain of its type.
async fn turn<G, M>(store: &NatsStore<Postcard>, key: u32, msg: M) -> Result<M::Reply, StoreError>
where
    G: Virtual<Interface: GrainInterface<Key = u32>>,
    M: Message,
    <StoreApi<G> as GrainInterface>::Request: From<M>,
    Store<G>: Grain<Interface = StoreApi<G>, Error = StoreError>
        + Drive<
            StageCx<Store<G>>,
            Slot,
            Shared,
            Mailbox: From<<StoreApi<G> as GrainInterface>::Request>,
        >,
{
    let mut stage = Stage::with(store.grain::<G>(), GrainId::new(key));
    stage
        .on(msg)
        .only_reads()
        .run_async::<Shared>()
        .await
        .result
}

async fn load(store: &NatsStore<Postcard>, key: u32) -> Option<(Counter, ETag)> {
    turn::<Counter, _>(store, key, Load::new()).await.unwrap()
}

async fn save(
    store: &NatsStore<Postcard>,
    key: u32,
    count: u64,
    expected: Option<ETag>,
) -> Result<ETag, Conflict> {
    let grain = Counter(count);
    let saved: Saved<Counter> = turn::<Counter, _>(store, key, Save { grain, expected })
        .await
        .unwrap();
    assert_eq!(saved.grain, Counter(count), "another grain came back");
    saved.outcome
}

async fn clear(
    store: &NatsStore<Postcard>,
    key: u32,
    expected: impl Into<Option<ETag>>,
) -> Result<(), Conflict> {
    turn::<Counter, _>(store, key, Clear::new(expected.into()))
        .await
        .unwrap()
}

async fn open(server: &Server, settings: &StoreConfig) -> NatsStore<Postcard> {
    let jetstream = jetstream::new(server.connect().await);
    NatsStore::open(&jetstream, &binding(), Postcard, settings)
        .await
        .unwrap()
}

async fn counters(server: &Server) -> NatsStore<Postcard> {
    open(server, &StoreConfig::default()).await
}

#[rstest]
#[tokio::test]
async fn saved_grains_load_back_from_another_silo(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (one, other) = (counters(&server).await, counters(&server).await);
    assert_eq!(load(&one, 1).await, None);
    let first = save(&one, 1, 5, None).await.unwrap();
    assert_eq!(load(&other, 1).await, Some((Counter(5), first)));
    let second = save(&other, 1, 6, Some(first)).await.unwrap();
    assert_eq!(load(&one, 1).await, Some((Counter(6), second)));
    assert_eq!(load(&one, 2).await, None);
}

/// Every message the bucket holds, oldest first: its subject, its headers
/// by name, and its payload in hex, with the revision a write expected read
/// as `<revision>` unless it expected none.
async fn entries(server: &Server) -> String {
    let mut stream = jetstream::new(server.connect().await)
        .get_stream("KV_teatro-grains")
        .await
        .unwrap();
    let last = stream.info().await.unwrap().state.last_sequence;
    let mut text = Vec::new();
    for sequence in 1..=last {
        // A sequence whose message another replaced holds none.
        let Ok(message) = stream.get_raw_message(sequence).await else {
            continue;
        };
        let mut headers: Vec<String> = message
            .headers
            .iter()
            .flat_map(|(name, values)| {
                values.iter().map(move |value| {
                    let name = name.to_string();
                    let expects = name == "Nats-Expected-Last-Subject-Sequence";
                    let value = match value.as_str() {
                        "0" => "0",
                        _ if expects => "<revision>",
                        value => value,
                    };
                    format!("  {name}: {value}\n")
                })
            })
            .collect();
        headers.sort();
        let payload: Vec<String> = message
            .payload
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let mut payload = payload.concat();
        if payload.is_empty() {
            "(empty)".clone_into(&mut payload);
        }
        text.push(format!(
            "{}\n{}  {payload}\n",
            message.subject,
            headers.concat()
        ));
    }
    text.concat()
}

/// Saved grains outlive every silo. A version that names the entry
/// otherwise does not find them and starts each grain afresh, and one that
/// reads the value otherwise cannot load them.
#[rstest]
#[tokio::test]
async fn saved_grains_keep_their_entry(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    save(&store, 1, 300, None).await.unwrap();

    insta::assert_snapshot!(entries(&server).await);
}

/// A cleared grain leaves a marker until it expires. A version that does
/// not read it as one takes the grain for saved with no bytes, and fails to
/// load it.
#[rstest]
#[tokio::test]
async fn cleared_grains_keep_their_marker(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let tag = save(&store, 1, 300, None).await.unwrap();
    assert_eq!(clear(&store, 1, tag).await, Ok(()));

    insta::assert_snapshot!(entries(&server).await);
}

#[rstest]
#[tokio::test]
async fn stale_tags_conflict_and_change_nothing(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let stale = save(&store, 1, 1, None).await.unwrap();
    let tag = save(&store, 1, 2, Some(stale)).await.unwrap();
    assert_eq!(save(&store, 1, 3, Some(stale)).await, Err(Conflict));
    assert_eq!(save(&store, 1, 3, None).await, Err(Conflict));
    assert_eq!(clear(&store, 1, stale).await, Err(Conflict));
    assert_eq!(save(&store, 2, 3, Some(tag)).await, Err(Conflict));
    assert_eq!(clear(&store, 2, tag).await, Err(Conflict));
    assert_eq!(load(&store, 1).await, Some((Counter(2), tag)));
}

#[rstest]
#[tokio::test]
async fn cleared_grains_start_over_under_tags_never_used_before(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let before = save(&store, 1, 1, None).await.unwrap();
    assert_eq!(clear(&store, 1, before).await, Ok(()));
    assert_eq!(load(&store, 1).await, None);
    assert_eq!(save(&store, 1, 2, Some(before)).await, Err(Conflict));
    let after = save(&store, 1, 3, None).await.unwrap();
    assert_ne!(before, after);
    assert_eq!(clear(&store, 1, before).await, Err(Conflict));
    assert_eq!(load(&store, 1).await, Some((Counter(3), after)));
}

/// Neither the marker of a cleared grain counts as one, nor does such a clear
/// write one.
#[rstest]
#[tokio::test]
async fn clears_expecting_nothing_stored_conflict_with_a_stored_grain(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let mut bucket = jetstream::new(server.connect().await)
        .get_stream("KV_teatro-grains")
        .await
        .unwrap();
    assert_eq!(clear(&store, 1, None).await, Ok(()));
    assert_eq!(bucket.info().await.unwrap().state.last_sequence, 0);
    let tag = save(&store, 1, 1, None).await.unwrap();
    assert_eq!(clear(&store, 1, None).await, Err(Conflict));
    assert_eq!(load(&store, 1).await, Some((Counter(1), tag)));
    assert_eq!(clear(&store, 1, tag).await, Ok(()));
    let cleared = bucket.info().await.unwrap().state.last_sequence;
    assert_eq!(clear(&store, 1, None).await, Ok(()));
    assert_eq!(bucket.info().await.unwrap().state.last_sequence, cleared);
    assert_eq!(load(&store, 1).await, None);
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_saves_lose_no_update(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let racers = (0..4).map(|_| async {
        let store = counters(&server).await;
        for _ in 0..25 {
            loop {
                let (count, tag) = match load(&store, 1).await {
                    Some((Counter(count), tag)) => (count, Some(tag)),
                    None => (0, None),
                };
                if save(&store, 1, count + 1, tag).await.is_ok() {
                    break;
                }
            }
        }
    });
    futures_util::future::join_all(racers).await;
    let (total, _tag) = load(&counters(&server).await, 1).await.unwrap();
    assert_eq!(total, Counter(100));
}

#[rstest]
#[tokio::test]
async fn grain_types_with_equal_keys_do_not_collide(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = open(&server, &StoreConfig::default()).await;
    save(&store, 1, 5, None).await.unwrap();
    assert_eq!(turn(&store, 1, Load::<Blob>::new()).await.unwrap(), None);
}

/// Under the bound of the store, over that of the server, and back to
/// normal after both.
#[rstest]
#[tokio::test]
async fn grains_too_large_fail_their_turn(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let settings = StoreConfig::builder().max_encoded_len(2 << 20).build();
    let store = open(&server, &settings).await;
    for (len, fits) in [(700_000, true), (1_500_000, false), (3_000_000, false)] {
        let save = Save {
            grain: Blob(vec![7; len]),
            expected: None,
        };
        let key = u32::try_from(len).unwrap();
        assert_eq!(turn(&store, key, save).await.is_ok(), fits, "{len}");
        let loaded = turn(&store, key, Load::<Blob>::new()).await.unwrap();
        assert_eq!(loaded.is_some(), fits, "{len}");
    }
}

#[cfg(feature = "tracing")]
#[rstest]
#[tokio::test]
async fn store_requests_nats_refuses_tell_why(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let settings = StoreConfig::builder().max_encoded_len(2 << 20).build();
    let store = open(&server, &settings).await;
    let (_recording, events) = crate::told::record();
    let save = Save {
        grain: Blob(vec![7; 1_500_000]),
        expected: None,
    };
    let saved = turn(&store, 1, save).await;
    assert!(matches!(saved, Err(StoreError::JetStream(_))), "{saved:?}");
    let events: Vec<String> = events.try_iter().collect();
    assert!(
        events
            .iter()
            .any(|event| event.contains(crate::told::FAILED) && event.contains("payload")),
        "{events:#?}"
    );
}

#[rstest]
#[tokio::test]
async fn values_the_codec_cannot_read_fail_the_turn(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    save(&store, 1, 5, None).await.unwrap();
    let bucket = jetstream::new(server.connect().await)
        .get_key_value("teatro-grains")
        .await
        .unwrap();
    let entry = {
        use futures_util::StreamExt as _;
        bucket.keys().await.unwrap().next().await.unwrap().unwrap()
    };
    bucket.put(entry, vec![0xff; 16].into()).await.unwrap();
    let loaded = turn(&store, 1, Load::<Counter>::new()).await;
    assert!(matches!(loaded, Err(StoreError::Decode)), "{loaded:?}");
}

#[rstest]
#[tokio::test]
async fn saved_grains_survive_nats_crashing(#[future(awt)] nats: Option<Server>) {
    let Some(mut server) = nats else {
        return;
    };
    let tag = save(&counters(&server).await, 1, 5, None).await.unwrap();
    server.crash().await;
    server.restart().await;
    let store = counters(&server).await;
    assert_eq!(load(&store, 1).await, Some((Counter(5), tag)));
}

#[rstest]
#[tokio::test]
async fn buckets_that_forget_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    jetstream
        .create_key_value(kv::Config {
            bucket: "teatro-grains".to_owned(),
            max_age: Duration::from_secs(60),
            ..Default::default()
        })
        .await
        .unwrap();
    let opened = NatsStore::open(&jetstream, &binding(), Postcard, &StoreConfig::default()).await;
    assert!(matches!(opened, Err(BucketError::Expiring)), "{opened:?}");
}

/// Clearing a grain needs message TTLs, which a bucket made without them
/// allows once its stream says so, keeping its grains.
#[rstest]
#[tokio::test]
async fn buckets_that_keep_markers_are_refused_until_they_allow_message_ttls(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let bucket = jetstream
        .create_key_value(kv::Config {
            bucket: "teatro-grains".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    let opened = NatsStore::open(&jetstream, &binding(), Postcard, &StoreConfig::default()).await;
    assert!(
        matches!(opened, Err(BucketError::LastingMarkers)),
        "{opened:?}"
    );

    let mut config = bucket.stream.cached_info().config.clone();
    config.allow_message_ttl = true;
    jetstream.update_stream(config).await.unwrap();
    let store = counters(&server).await;
    let tag = save(&store, 1, 1, None).await.unwrap();
    assert_eq!(clear(&store, 1, tag).await, Ok(()));
}

/// How long the server may take to expire what lasts a second.
const PATIENCE: Patience = Patience {
    within: Duration::from_secs(30),
    every: Duration::from_millis(50),
};

/// The bucket of the store, as an operator reaches it.
async fn bucket(server: &Server) -> kv::Store {
    jetstream::new(server.connect().await)
        .get_key_value("teatro-grains")
        .await
        .unwrap()
}

/// Whether tags from before grain 1 was cleared are refused while the store
/// holds `held`, and leave it as it is.
async fn refuses(store: &NatsStore<Postcard>, stale: [ETag; 2], held: Option<(Counter, ETag)>) {
    for stale in stale {
        assert_eq!(save(store, 1, 9, Some(stale)).await, Err(Conflict));
        assert_eq!(clear(store, 1, stale).await, Err(Conflict));
    }
    assert_eq!(load(store, 1).await, held);
}

#[rstest]
#[tokio::test]
async fn cleared_grains_leave_nothing_an_old_tag_matches(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let settings = StoreConfig::builder()
        .marker_ttl(Duration::from_millis(500))
        .build();
    let store = open(&server, &settings).await;
    let first = save(&store, 1, 1, None).await.unwrap();
    let second = save(&store, 1, 2, Some(first)).await.unwrap();
    assert_eq!(clear(&store, 1, second).await, Ok(()));
    let bucket = bucket(&server).await;
    let empty = || async { bucket.stream.get_info().await.unwrap().state.messages == 0 };
    assert!(PATIENCE.eventually(empty).await, "the marker never expired");

    let stale = [first, second];
    refuses(&store, stale, None).await;
    let tag = save(&store, 1, 3, None).await.unwrap();
    refuses(&store, stale, Some((Counter(3), tag))).await;
    let tag = save(&store, 1, 4, Some(tag)).await.unwrap();
    refuses(&store, stale, Some((Counter(4), tag))).await;
}

/// Older servers may lose grains saved as a marker expires, whether the
/// bucket is there already or not.
#[rstest]
#[case::a_new_bucket(false)]
#[case::a_bucket_there(true)]
#[tokio::test]
async fn servers_that_lose_grains_are_refused(
    #[future(awt)] nats: Option<Server>,
    #[case] created: bool,
) {
    let Some(server) = nats else { return };
    if created {
        counters(&server).await;
    }
    for (version, refused) in [("2.11.6", true), ("2.13.99", true), ("2.14.0", false)] {
        let (address, _proxy) = posing(&server, version).await;
        let jetstream = jetstream::new(connect(address).await);
        let opened =
            NatsStore::open(&jetstream, &binding(), Postcard, &StoreConfig::default()).await;
        assert_eq!(
            matches!(opened, Err(BucketError::OldServer)),
            refused,
            "{version}: {opened:?}"
        );
        let there = jetstream.get_key_value("teatro-grains").await.is_ok();
        assert_eq!(there, created || !refused, "{version} left a bucket behind");
    }
}

/// Whether the bucket holds tally `key`.
async fn holds_tally(store: &NatsStore<Postcard>, key: u32) -> bool {
    turn::<Tally, _>(store, key, Load::new())
        .await
        .unwrap()
        .is_some()
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_that_clear_themselves_leave_nothing_in_the_bucket_to_reload(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let idle = Duration::from_millis(200);
    let plan = Plan {
        hosts: true,
        shares: Shares::Nats(1),
        tallies: Some(HostConfig::builder().idle(Some(idle)).build()),
        ..Plan::default()
    };
    let node = Box::pin(start(&server, plan)).await;
    let store = counters(&server).await;
    let bump = |by| Bump { by, failures: 0 };
    assert_eq!(ask(node.client, 7, bump(2)).await, Ok(2));
    assert!(holds_tally(&store, 7).await);
    assert_eq!(ask(node.client, 7, Erase {}).await, Ok(2));
    assert!(!holds_tally(&store, 7).await);
    assert_eq!(ask(node.client, 7, bump(3)).await, Ok(5), "saved again");
    assert!(holds_tally(&store, 7).await);
    assert_eq!(ask(node.client, 7, Erase {}).await, Ok(5));
    assert!(!holds_tally(&store, 7).await);
    tokio::time::sleep(idle * 3).await;
    assert!(!holds_tally(&store, 7).await);
    assert_eq!(ask(node.client, 7, Read {}).await, Ok((0, 0)));
}

/// A request that writes to the bucket.
#[derive(Debug, Clone, Copy)]
enum Writes {
    /// A first save.
    Create,
    /// A save over what was saved before.
    Update,
    Clear,
}

/// Whether what was sent writes a grain.
fn writes_grain(sent: &str) -> bool {
    sent.contains("$KV.teatro-grains.")
}

/// A store whose writes can be meddled with, on a clock the test steps.
async fn meddled(server: &Server) -> (NatsStore<Postcard>, Meddler, Stepped) {
    let (address, meddler) = meddling(server).await;
    let jetstream = jetstream::new(connect(address).await);
    let settings = StoreConfig::builder()
        .resend_every(PAUSE)
        .resend_for(RESEND_FOR)
        .build();
    let clock = Stepped::new();
    let store = NatsStore::open(&jetstream, &clock, Postcard, &settings).await;
    (store.unwrap(), meddler, clock)
}

impl Writes {
    /// Save what the request starts from, if anything.
    async fn prepare(self, store: &NatsStore<Postcard>) -> Option<ETag> {
        match self {
            Self::Create => None,
            Self::Update | Self::Clear => Some(save(store, 1, 1, None).await.unwrap()),
        }
    }

    async fn make(
        self,
        store: &NatsStore<Postcard>,
        tag: Option<ETag>,
    ) -> Result<Result<(), Conflict>, StoreError> {
        let grain = Counter(2);
        match self {
            Self::Create | Self::Update => {
                let msg = Save {
                    grain,
                    expected: tag,
                };
                let saved: Saved<Counter> = turn::<Counter, _>(store, 1, msg).await?;
                Ok(saved.outcome.map(drop))
            }
            Self::Clear => turn::<Counter, _>(store, 1, Clear::new(tag)).await,
        }
    }
}

#[rstest]
#[tokio::test]
async fn refused_writes_are_sent_again_until_they_are_decided(
    #[future(awt)] nats: Option<Server>,
    #[values(Writes::Create, Writes::Update, Writes::Clear)] writes: Writes,
) {
    let Some(server) = nats else { return };
    let (store, meddler, clock) = meddled(&server).await;
    let tag = writes.prepare(&store).await;
    let mut pauses = clock.pauses();
    for _ in 0..3 {
        meddler.refuse(UNDECIDED, Fate::Unsent, writes_grain);
    }
    let outcome = pauses.through(3, writes.make(&store, tag)).await;
    assert_eq!(outcome.unwrap(), Ok(()));
}

#[rstest]
#[tokio::test]
async fn refused_writes_are_given_up_after_a_while(
    #[future(awt)] nats: Option<Server>,
    #[values(Writes::Create, Writes::Update, Writes::Clear)] writes: Writes,
) {
    let Some(server) = nats else { return };
    let (store, meddler, clock) = meddled(&server).await;
    let tag = writes.prepare(&store).await;
    let mut pauses = clock.pauses();
    for _ in 0..=PAUSES {
        meddler.refuse(UNDECIDED, Fate::Unsent, writes_grain);
    }
    let outcome = pauses.through(PAUSES, writes.make(&store, tag)).await;
    assert!(
        matches!(outcome, Err(StoreError::JetStream(_))),
        "{outcome:?}"
    );
}

/// The write the server was still deciding on won.
#[rstest]
#[tokio::test]
async fn refused_writes_that_lost_are_conflicts(
    #[future(awt)] nats: Option<Server>,
    #[values(Writes::Create, Writes::Update, Writes::Clear)] writes: Writes,
) {
    let Some(server) = nats else { return };
    let (store, meddler, clock) = meddled(&server).await;
    let tag = writes.prepare(&store).await;
    let theirs = counters(&server).await;
    let mut pauses = clock.pauses();
    meddler.refuse(UNDECIDED, Fate::Unsent, writes_grain);
    let (outcome, ()) = answered(async {
        tokio::join!(writes.make(&store, tag), async {
            pauses.next().await;
            save(&theirs, 1, 3, tag).await.unwrap();
            pauses.end();
        })
    })
    .await;
    assert_eq!(outcome.unwrap(), Err(Conflict));
}

/// A first save over a marker writes twice, and has one while for both.
#[rstest]
#[tokio::test]
async fn the_writes_of_a_save_share_their_while(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (store, meddler, clock) = meddled(&server).await;
    let tag = save(&store, 1, 1, None).await.unwrap();
    assert_eq!(clear(&store, 1, tag).await, Ok(()));
    let mut pauses = clock.pauses();
    for _ in 0..PAUSES / 2 {
        meddler.refuse(UNDECIDED, Fate::Unsent, writes_grain);
    }
    meddler.pass(writes_grain);
    for _ in 0..=PAUSES {
        meddler.refuse(UNDECIDED, Fate::Unsent, writes_grain);
    }
    let outcome = pauses
        .through(PAUSES, Writes::Create.make(&store, None))
        .await;
    assert!(
        matches!(outcome, Err(StoreError::JetStream(_))),
        "{outcome:?}"
    );
}

/// However long writes may be sent again.
#[rstest]
#[tokio::test]
async fn stores_that_resend_forever_save(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let jetstream = jetstream::new(server.connect().await);
    let settings = StoreConfig::builder().resend_for(Duration::MAX).build();
    let clock = Stepped::new();
    let store = NatsStore::open(&jetstream, &clock, Postcard, &settings).await;
    let store = store.unwrap();
    clock.step(PAUSE);
    assert!(save(&store, 1, 1, None).await.is_ok());
}

#[teatro::interface(name = "nats.store.single", version = 1, key = (), placement = Anywhere)]
trait SingleApi {}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Single(u64);

impl Grain for Single {
    type Interface = SingleApi;
    type Error = NoReply;
}

impl Virtual for Single {}

/// One page of a scan of the grains of type `G`.
async fn page<G>(
    store: &NatsStore<Postcard>,
    scan: Scan<G>,
) -> Result<ScanPage<G::Interface>, StoreError>
where
    G: Virtual + Send + for<'de> Deserialize<'de>,
    <G::Interface as GrainInterface>::Key: Send + for<'de> Deserialize<'de>,
{
    let mut stage = Stage::with(store.scanner::<G>(), ());
    let turn = Box::pin(stage.on(scan).only_reads().run_async::<Shared>());
    answered(turn).await.result
}

/// The keys every page of a scan found, sorted, each as often as it was
/// found, and how many pages it took. `between` runs after each page.
async fn pages(
    store: &NatsStore<Postcard>,
    limit: usize,
    matches: fn(&Counter) -> bool,
    mut between: impl AsyncFnMut(usize),
) -> (Vec<u32>, usize) {
    let limit = NonZeroUsize::new(limit).unwrap();
    let mut found = Vec::new();
    let mut cursor: Option<ScanCursor> = None;
    let mut read = 0;
    while read < 100 {
        let scan = Scan::new(limit, matches).after(cursor);
        let page = page(store, scan).await.unwrap();
        assert!(page.ids.len() <= limit.get(), "{page:?}");
        found.extend(page.ids.iter().map(|id| *id.key()));
        read += 1;
        between(read).await;
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(cursor, None, "the scan did not end: {found:?}");
    found.sort_unstable();
    (found, read)
}

async fn scanned(store: &NatsStore<Postcard>, limit: usize) -> (Vec<u32>, usize) {
    pages(store, limit, |_| true, async |_| {}).await
}

/// Counters `keys`, each holding its key.
async fn counted(store: &NatsStore<Postcard>, keys: core::ops::Range<u32>) -> Vec<ETag> {
    let mut tags = Vec::new();
    for key in keys {
        tags.push(save(store, key, key.into(), None).await.unwrap());
    }
    tags
}

async fn consumers(server: &Server) -> usize {
    let bucket = bucket(server).await;
    bucket.stream.get_info().await.unwrap().state.consumer_count
}

/// A store whose scans time out only when the test steps its clock.
async fn stopped(server: &Server) -> (NatsStore<Postcard>, Stepped) {
    let jetstream = jetstream::new(server.connect().await);
    let clock = Stepped::new();
    let opened = NatsStore::open(&jetstream, &clock, Postcard, &StoreConfig::default()).await;
    (opened.unwrap(), clock)
}

#[rstest]
#[tokio::test]
async fn scans_of_a_bucket_holding_no_grain_end_without_waiting(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (store, _clock) = stopped(&server).await;
    assert_eq!(scanned(&store, 3).await, (Vec::new(), 1));
    let tags = counted(&store, 0..4).await;
    for (key, tag) in (0..).zip(tags) {
        assert_eq!(clear(&store, key, tag).await, Ok(()));
    }
    assert_eq!(scanned(&store, 10).await, (Vec::new(), 1), "only markers");
    assert_eq!(consumers(&server).await, 0);
}

#[rstest]
#[tokio::test]
async fn scans_find_each_stored_grain_of_their_type_once(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let tags = counted(&store, 0..20).await;
    for key in 0..30 {
        let msg = Save {
            grain: Blob(vec![1]),
            expected: None,
        };
        turn(&store, key, msg).await.unwrap().outcome.unwrap();
    }
    for (key, tag) in [(0, tags[0]), (7, tags[7]), (19, tags[19])] {
        assert_eq!(clear(&store, key, tag).await, Ok(()));
    }
    let held: Vec<u32> = (1..19).filter(|key| *key != 7).collect();
    assert_eq!(scanned(&store, 3).await, (held, 7));
    let even = pages(&store, 3, |Counter(n)| n % 2 == 0, async |_| {}).await;
    assert_eq!(even.0, [2, 4, 6, 8, 10, 12, 14, 16, 18]);
    assert_eq!(consumers(&server).await, 0);
}

#[rstest]
#[tokio::test]
async fn scans_of_a_whole_number_of_pages_end(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    counted(&store, 0..6).await;
    assert_eq!(scanned(&store, 3).await, ((0..6).collect(), 2));
}

#[rstest]
#[tokio::test]
async fn scans_find_a_grain_whose_encoded_key_is_empty(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let mut stage = Stage::with(store.grain::<Single>(), GrainId::new(()));
    let msg = Save {
        grain: Single(5),
        expected: None,
    };
    let saved = stage.on(msg).only_reads().run_async::<Shared>().await;
    saved.result.unwrap().outcome.unwrap();
    let five = Scan::new(NonZeroUsize::MIN, |Single(n)| *n == 5);
    let found = page(&store, five).await.unwrap();
    assert_eq!((found.ids, found.next), (vec![GrainId::new(())], None));
}

#[rstest]
#[tokio::test]
async fn scans_pass_over_entries_they_cannot_read(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    counted(&store, 0..3).await;
    let bucket = bucket(&server).await;
    let entry = {
        use futures_util::StreamExt as _;
        bucket.keys().await.unwrap().next().await.unwrap().unwrap()
    };
    let (interface, _key) = entry.split_once(".k").unwrap();
    for unreadable in [entry.clone(), format!("{interface}.kffffffffffff")] {
        bucket.put(unreadable, vec![0xff; 16].into()).await.unwrap();
    }
    assert_eq!(scanned(&store, 1).await.0, [1, 2]);
}

/// A grain saved again while a scan runs goes past its end: it is not found
/// twice, and saves that go on do not keep the scan going.
#[rstest]
#[tokio::test]
async fn grains_saved_between_two_pages_do_not_prolong_a_scan(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    let mut tags = counted(&store, 0..6).await;
    let found = pages(
        &store,
        2,
        |_| true,
        async |read| {
            for key in [0, 5] {
                let tag = &mut tags[key];
                let key = u32::try_from(key).unwrap();
                *tag = save(&store, key, 100, Some(*tag)).await.unwrap();
            }
            assert!(read < 10, "the scan follows the saves");
        },
    )
    .await;
    assert_eq!(found, (vec![0, 1, 2, 3, 4], 3));
}

#[rstest]
#[tokio::test]
async fn cursors_the_store_did_not_issue_fail_the_turn(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    counted(&store, 0..1).await;
    let cursor = ScanCursor::new(vec![1, 2, 3]);
    let scan = Scan::new(NonZeroUsize::MIN, |_: &Counter| true).after(Some(cursor));
    let answer = page(&store, scan).await;
    assert!(matches!(answer, Err(StoreError::Cursor)), "{answer:?}");
}

/// The request for the entries of a page never reaches the server.
#[rstest]
#[tokio::test]
async fn pages_that_stall_fail_the_turn(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    counted(&counters(&server).await, 0..3).await;
    let (address, withheld) = withholding(&server, |sent| sent.contains("CONSUMER.MSG.NEXT")).await;
    let jetstream = jetstream::new(connect(address).await);
    let clock = Stepped::new();
    let store = NatsStore::open(&jetstream, &clock, Postcard, &StoreConfig::default()).await;
    let store = store.unwrap();
    let all = || Scan::new(NonZeroUsize::MAX, |_: &Counter| true);
    let (stalled, ()) = tokio::join!(page(&store, all()), async {
        answered(withheld.kept).await.unwrap();
        clock.step(StoreConfig::default().scan_timeout);
    });
    assert!(
        matches!(stalled, Err(StoreError::JetStream(_))),
        "{stalled:?}"
    );
    assert_eq!(consumers(&server).await, 0);
    assert_eq!(scanned(&store, 10).await, (vec![0, 1, 2], 1));
}

struct Lone {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    scanner: Host<ScanApi<Counter>, Self>,
}

impl Silo for Lone {
    type Binding = Tokio;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Lone {
    SpawnApi<SendTask> => spawner,
    ScanApi<Counter> => scanner,
});

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silo_is_asked_which_grains_its_bucket_holds(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let store = counters(&server).await;
    counted(&store, 0..3).await;
    let mut boot = Boot::new();
    let silo: &'static Lone = Box::leak(Box::new(Lone {
        binding: binding(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        scanner: shared::pin_all(&mut boot, HostConfig::default(), store.scanner()),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let scan = Scan::new(NonZeroUsize::MAX, |Counter(n)| *n > 1);
    let scanner = GrainId::<ScanApi<Counter>>::new(());
    let sent = Client::new(silo).request_local(&scanner, scan).await;
    let Ok(sent) = sent else {
        panic!("not delivered");
    };
    let page = sent.reply().await.unwrap();
    assert_eq!((page.ids, page.next), (vec![GrainId::new(2)], None));
}

/// A bucket keeping a longer history than the store makes shows a grain
/// once for every value it keeps of it.
#[rstest]
#[tokio::test]
async fn a_bucket_with_history_finds_grains_by_their_old_values_too(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    jetstream::new(server.connect().await)
        .create_key_value(kv::Config {
            bucket: "teatro-grains".to_owned(),
            history: 5,
            limit_markers: Some(Duration::from_secs(60)),
            ..Default::default()
        })
        .await
        .unwrap();
    let store = counters(&server).await;
    let tag = save(&store, 1, 1, None).await.unwrap();
    save(&store, 1, 2, Some(tag)).await.unwrap();
    for (value, found) in [(1, vec![1]), (2, vec![1])] {
        let scan = Scan::new(NonZeroUsize::MAX, move |Counter(n)| *n == value);
        let page = page(&store, scan).await.unwrap();
        let ids: Vec<u32> = page.ids.iter().map(|id| *id.key()).collect();
        assert_eq!(ids, found, "{value}");
    }
    assert_eq!(scanned(&store, 10).await.0, [1, 1]);
}
