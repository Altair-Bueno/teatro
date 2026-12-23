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
use teatro_silo::HostConfig;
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

async fn clear(store: &NatsStore<Postcard>, key: u32, expected: ETag) -> Result<(), Conflict> {
    turn::<Counter, _>(store, key, Clear::new(expected))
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
            Self::Clear => turn::<Counter, _>(store, 1, Clear::new(tag.unwrap())).await,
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
