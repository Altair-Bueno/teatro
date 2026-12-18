use core::any::Any;
use core::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::kv;
use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::StoreApi;
use teatro::system::StoreRequest;
use teatro_nats::BucketError;
use teatro_nats::NatsStore;
use teatro_nats::StoreConfig;
use teatro_nats::StoreError;
use teatro_nats::StoreGrain;

use crate::server::Server;
use crate::server::server;
use crate::tally::Postcard;

macro_rules! grains {
    ($($grain:ident($state:ty), $api:ident => $name:literal;)*) => {
        $(
            enum $api {}

            impl GrainInterface for $api {
                const NAME: &'static str = $name;
                const VERSION: u16 = 1;
                type Key = u32;
                type Request = ();
                type Placement = Anywhere;
            }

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

/// The context of a store turn about one grain.
struct About<G: Virtual>(GrainId<StoreApi<G>>);

impl<G: Virtual> Activation for About<G> {
    type Interface = StoreApi<G>;

    fn id(&self) -> &GrainId<StoreApi<G>> {
        &self.0
    }
}

/// Keeps the reply of a turn.
#[derive(Default)]
struct Kept(Option<Box<dyn Any + Send>>);

impl<M: Message<Reply: Send>> Respond<M> for Kept {
    fn respond(&mut self, reply: M::Reply) {
        self.0 = Some(Box::new(reply));
    }
}

type Store<G> = StoreGrain<G, Postcard>;

async fn turn<G, M>(store: &Store<G>, key: u32, msg: M) -> Result<M::Reply, StoreError>
where
    G: Virtual<Interface: GrainInterface<Key = u32>>
        + Serialize
        + serde::de::DeserializeOwned
        + Send,
    M: Message<Reply: 'static> + Into<StoreRequest<G>>,
{
    let mut about = About(GrainId::new(GrainId::new(key)));
    let mut kept = Kept::default();
    let handed_back = Dispatch::query(store, msg.into(), &mut about, &mut kept).await;
    handed_back.ok().unwrap()?;
    Ok(*kept.0.unwrap().downcast::<M::Reply>().unwrap())
}

async fn load(store: &Store<Counter>, key: u32) -> Option<(Counter, ETag)> {
    turn(store, key, Load::new()).await.unwrap()
}

async fn save(
    store: &Store<Counter>,
    key: u32,
    count: u64,
    expected: Option<ETag>,
) -> Result<ETag, Conflict> {
    let grain = Counter(count);
    let saved: Saved<Counter> = turn(store, key, Save { grain, expected }).await.unwrap();
    assert_eq!(saved.grain, Counter(count), "another grain came back");
    saved.outcome
}

async fn clear(store: &Store<Counter>, key: u32, expected: ETag) -> Result<(), Conflict> {
    turn(store, key, Clear::new(expected)).await.unwrap()
}

async fn open(server: &Server, settings: &StoreConfig) -> NatsStore<Postcard> {
    let jetstream = jetstream::new(server.connect().await);
    NatsStore::open(&jetstream, Postcard, settings)
        .await
        .unwrap()
}

async fn counters(server: &Server) -> Store<Counter> {
    open(server, &StoreConfig::default()).await.grain()
}

#[tokio::test]
async fn saved_grains_load_back_from_another_silo() {
    let Some(server) = server().await else { return };
    let (one, other) = (counters(&server).await, counters(&server).await);
    assert_eq!(load(&one, 1).await, None);
    let first = save(&one, 1, 5, None).await.unwrap();
    assert_eq!(load(&other, 1).await, Some((Counter(5), first)));
    let second = save(&other, 1, 6, Some(first)).await.unwrap();
    assert_eq!(load(&one, 1).await, Some((Counter(6), second)));
    assert_eq!(load(&one, 2).await, None);
}

#[tokio::test]
async fn stale_tags_conflict_and_change_nothing() {
    let Some(server) = server().await else { return };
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

#[tokio::test]
async fn cleared_grains_start_over_under_tags_never_used_before() {
    let Some(server) = server().await else { return };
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_saves_lose_no_update() {
    let Some(server) = server().await else { return };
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

#[tokio::test]
async fn grain_types_with_equal_keys_do_not_collide() {
    let Some(server) = server().await else { return };
    let store = open(&server, &StoreConfig::default()).await;
    let (counters, blobs) = (store.grain::<Counter>(), store.grain::<Blob>());
    save(&counters, 1, 5, None).await.unwrap();
    assert_eq!(turn(&blobs, 1, Load::<Blob>::new()).await.unwrap(), None);
}

/// Under the bound of the store, over that of the server, and back to
/// normal after both.
#[tokio::test]
async fn grains_too_large_fail_their_turn() {
    let Some(server) = server().await else { return };
    let settings = StoreConfig::builder().max_encoded_len(2 << 20).build();
    let store = open(&server, &settings).await.grain::<Blob>();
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
#[tokio::test]
async fn store_requests_nats_refuses_tell_why() {
    let Some(server) = server().await else { return };
    let settings = StoreConfig::builder().max_encoded_len(2 << 20).build();
    let store = open(&server, &settings).await.grain::<Blob>();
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

#[tokio::test]
async fn values_the_codec_cannot_read_fail_the_turn() {
    let Some(server) = server().await else { return };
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

#[tokio::test]
async fn saved_grains_survive_nats_crashing() {
    let Some(mut server) = server().await else {
        return;
    };
    let tag = save(&counters(&server).await, 1, 5, None).await.unwrap();
    server.crash().await;
    server.restart().await;
    let store = counters(&server).await;
    assert_eq!(load(&store, 1).await, Some((Counter(5), tag)));
}

#[tokio::test]
async fn buckets_that_forget_are_refused() {
    let Some(server) = server().await else { return };
    let jetstream = jetstream::new(server.connect().await);
    jetstream
        .create_key_value(kv::Config {
            bucket: "teatro-grains".to_owned(),
            max_age: Duration::from_secs(60),
            ..Default::default()
        })
        .await
        .unwrap();
    let opened = NatsStore::open(&jetstream, Postcard, &StoreConfig::default()).await;
    assert!(matches!(opened, Err(BucketError::Expiring)), "{opened:?}");
}
