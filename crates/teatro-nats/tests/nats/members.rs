//! The directory kept in NATS, asked directly as several silos.

use core::any::Any;
use core::time::Duration;
use std::collections::HashMap;
use std::time::Instant;

use async_nats::jetstream;
use async_nats::jetstream::stream;
use bytes::Bytes;
use futures_util::StreamExt as _;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Lapsed;
use teatro::system::Locate;
use teatro::system::Release;
use teatro_nats::DirectoryConfig;
use teatro_nats::DirectoryError;
use teatro_nats::NatsDirectory;
use teatro_nats::Peer;
use teatro_silo::ClusterConfig;
use tokio::sync::mpsc;

use crate::server::Server;
use crate::server::server;
use crate::server::trio;
use crate::tally::Postcard;

const LEFT: Peer = Peer { incarnation: 1 };
const RIGHT: Peer = Peer { incarnation: 2 };

const LEASE: Duration = Duration::from_secs(1);

fn interface() -> Fingerprint {
    Fingerprint::from(7)
}

/// Keeps the reply of a turn.
#[derive(Default)]
struct Kept(Option<Box<dyn Any + Send>>);

impl<M: Message<Reply: Send>> Respond<M> for Kept {
    fn respond(&mut self, reply: M::Reply) {
        self.0 = Some(Box::new(reply));
    }
}

/// One silo's directory, asked without a silo around it.
struct Member {
    directory: NatsDirectory<Peer, Postcard>,
}

impl Member {
    async fn ask<M>(&mut self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message<Reply: 'static> + Into<<DirectoryApi<Bytes, Peer> as GrainInterface>::Request>,
    {
        let request = msg.into();
        let mut kept = Kept::default();
        match <NatsDirectory<Peer, Postcard> as Dispatch<(), Kept>>::access(&request) {
            Access::Write => self.directory.dispatch(request, &mut (), &mut kept).await?,
            Access::Read => self
                .directory
                .query(request, &mut (), &mut kept)
                .await
                .ok()
                .unwrap()?,
        }
        Ok(*kept.0.unwrap().downcast::<M::Reply>().unwrap())
    }

    async fn claim(&mut self, key: &[u8]) -> Result<Result<(), Claimed<Peer>>, NoReply> {
        self.ask(Claim::new(interface(), Bytes::copy_from_slice(key)))
            .await
    }

    async fn release(&mut self, key: &[u8]) -> Result<(), NoReply> {
        let key = Bytes::copy_from_slice(key);
        self.ask(Release {
            interface: interface(),
            key,
        })
        .await
    }

    async fn locate(&mut self, version: u16, key: &[u8]) -> Result<Option<Peer>, NoReply> {
        self.ask(Locate::new(
            interface(),
            version,
            Bytes::copy_from_slice(key),
        ))
        .await
    }

    async fn advertise(
        &mut self,
        version: u16,
        eligible: Eligible<Bytes>,
        lease: Duration,
    ) -> Result<Result<(), Lapsed>, NoReply> {
        self.ask(Advertise {
            interface: interface(),
            version,
            eligible,
            lease,
        })
        .await
    }

    /// Advertise once more, past the time advertisements share a renewal.
    async fn renew(&mut self) -> Result<Result<(), Lapsed>, NoReply> {
        tokio::time::sleep(Duration::from_millis(60)).await;
        self.advertise(1, Eligible::AnyKey, LEASE).await
    }
}

/// Sessions of three seconds.
fn hasty(replicas: usize) -> DirectoryConfig {
    DirectoryConfig::builder()
        .replicas(replicas)
        .ttl_margin(Duration::from_millis(1_700))
        .coalesce(Duration::from_millis(50))
        .marker_ttl(Duration::from_secs(2))
        .request_timeout(Duration::from_secs(2))
        .build()
}

fn cluster() -> ClusterConfig {
    ClusterConfig::builder()
        .lease(LEASE)
        .renew_every(Duration::from_millis(250))
        .build()
}

async fn open(
    nats: &async_nats::Client,
    me: Peer,
    settings: &DirectoryConfig,
) -> Result<Member, DirectoryError> {
    let mut jetstream = jetstream::new(nats.clone());
    jetstream.set_timeout(Duration::from_secs(2));
    NatsDirectory::open(
        jetstream,
        &me,
        Postcard,
        teatro_tokio::entropy,
        &cluster(),
        settings,
    )
    .await
    .map(|directory| Member { directory })
}

/// [`open`], again while a cluster has no leader yet, or lost it.
async fn join(nats: async_nats::Client, me: Peer, settings: &DirectoryConfig) -> Member {
    for _ in 0..100 {
        match open(&nats, me, settings).await {
            Ok(member) => return member,
            Err(error) => eprintln!("{me:?} tries again: {error:?}"),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{me:?} never opened the directory");
}

async fn pair(server: &Server) -> (Member, Member) {
    (
        join(server.connect().await, LEFT, &hasty(1)).await,
        join(server.connect().await, RIGHT, &hasty(1)).await,
    )
}

async fn ledger(server: &Server) -> stream::Stream {
    jetstream::new(server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap()
}

/// End every session, as an operator purging them would.
async fn end_sessions(server: &Server) {
    ledger(server)
        .await
        .purge()
        .filter("teatro.directory.session.>")
        .await
        .unwrap();
}

#[tokio::test]
async fn claims_are_exclusive_until_released() {
    let Some(server) = server().await else { return };
    let (mut left, mut right) = pair(&server).await;
    let key = b"a.b\0*";
    assert_eq!(left.claim(key).await, Ok(Ok(())));
    assert_eq!(right.claim(key).await, Ok(Err(Claimed(LEFT))));
    assert_eq!(left.claim(key).await, Ok(Ok(())));
    assert_eq!(right.release(key).await, Ok(()));
    assert_eq!(right.claim(key).await, Ok(Err(Claimed(LEFT))));
    assert_eq!(left.release(key).await, Ok(()));
    assert_eq!(right.claim(key).await, Ok(Ok(())));
    assert_eq!(left.locate(1, key).await, Ok(Some(RIGHT)));
    assert_eq!(left.claim(b"").await, Ok(Ok(())));
}

#[tokio::test]
async fn lookups_prefer_holders_then_current_versions() {
    let Some(server) = server().await else { return };
    let (mut left, mut right) = pair(&server).await;
    assert_eq!(left.locate(1, b"k").await, Ok(None));
    let any = Eligible::AnyKey;
    assert_eq!(left.advertise(2, any.clone(), LEASE).await, Ok(Ok(())));
    assert_eq!(right.advertise(1, any, LEASE).await, Ok(Ok(())));
    for _ in 0..16 {
        assert_eq!(right.locate(2, b"k").await, Ok(Some(LEFT)));
    }
    let mut seen = Vec::new();
    for _ in 0..64 {
        seen.push(left.locate(1, b"k").await.unwrap().unwrap());
    }
    assert!(seen.contains(&LEFT) && seen.contains(&RIGHT), "{seen:?}");
    assert_eq!(right.claim(b"k").await, Ok(Ok(())));
    for _ in 0..16 {
        assert_eq!(left.locate(2, b"k").await, Ok(Some(RIGHT)));
    }
}

#[tokio::test]
async fn advertisements_honour_keys_and_withdrawals() {
    let Some(server) = server().await else { return };
    let (mut left, _right) = pair(&server).await;
    let only = Eligible::Key(Bytes::from_static(b"mine"));
    assert_eq!(left.advertise(1, only.clone(), LEASE).await, Ok(Ok(())));
    assert_eq!(left.locate(1, b"mine").await, Ok(Some(LEFT)));
    assert_eq!(left.locate(1, b"yours").await, Ok(None));
    assert_eq!(left.advertise(1, only, Duration::ZERO).await, Ok(Ok(())));
    assert_eq!(left.locate(1, b"mine").await, Ok(None));
}

#[tokio::test]
async fn claims_outlive_their_silo_by_its_session_only() {
    let Some(server) = server().await else { return };
    let (mut left, mut right) = pair(&server).await;
    assert_eq!(left.advertise(1, Eligible::AnyKey, LEASE).await, Ok(Ok(())));
    let started = Instant::now();
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    while started.elapsed() < Duration::from_secs(5) {
        assert_eq!(left.renew().await, Ok(Ok(())));
        assert_eq!(right.renew().await, Ok(Ok(())));
        assert_eq!(right.claim(b"k").await, Ok(Err(Claimed(LEFT))));
    }
    let silent = Instant::now();
    while right.claim(b"k").await != Ok(Ok(())) {
        assert!(silent.elapsed() < Duration::from_secs(10), "never free");
        assert_eq!(right.renew().await, Ok(Ok(())));
    }
    assert!(
        silent.elapsed() > Duration::from_millis(2_000),
        "{:?}",
        silent.elapsed()
    );
    assert_eq!(left.locate(1, b"k").await, Ok(Some(RIGHT)));
    assert_eq!(left.locate(1, b"other").await, Ok(Some(RIGHT)));
}

#[tokio::test]
async fn claims_fail_until_a_lapsed_session_is_reported() {
    let Some(server) = server().await else { return };
    let (mut left, mut right) = pair(&server).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    end_sessions(&server).await;
    assert_eq!(left.claim(b"j").await, Err(NoReply));
    assert_eq!(left.claim(b"k").await, Err(NoReply));
    assert_eq!(left.renew().await, Ok(Err(Lapsed)));
    assert_eq!(left.renew().await, Ok(Ok(())));
    assert_eq!(left.claim(b"j").await, Ok(Ok(())));
    assert_eq!(left.locate(1, b"none").await, Ok(Some(LEFT)));
    assert_eq!(right.renew().await, Ok(Err(Lapsed)));
    assert_eq!(right.claim(b"k").await, Ok(Ok(())), "the old claim holds");
    assert_eq!(left.claim(b"k").await, Ok(Err(Claimed(RIGHT))));
}

/// Claims made before a lapse belong to nobody, the silo that made them
/// included: it has to win them again.
#[tokio::test]
async fn claims_of_an_earlier_session_are_taken_over_by_writing() {
    let Some(server) = server().await else { return };
    let (mut left, _right) = pair(&server).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    let claim = "teatro.directory.claim.0000000000000007.k6b";
    let ledger = ledger(&server).await;
    let before = ledger.get_last_raw_message_by_subject(claim).await.unwrap();
    end_sessions(&server).await;
    assert_eq!(left.renew().await, Ok(Err(Lapsed)));
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    let after = ledger.get_last_raw_message_by_subject(claim).await.unwrap();
    assert!(after.sequence > before.sequence);
    assert_ne!(after.payload, before.payload);
}

/// As when NATS lost what it had confirmed.
#[tokio::test]
async fn sessions_nats_lost_lapse() {
    let Some(server) = server().await else { return };
    let (mut left, _right) = pair(&server).await;
    assert_eq!(left.renew().await, Ok(Ok(())));
    let ledger = ledger(&server).await;
    let mut sessions = ledger
        .create_consumer(jetstream::consumer::pull::OrderedConfig {
            filter_subject: "teatro.directory.session.>".to_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .messages()
        .await
        .unwrap();
    while let Some(Ok(session)) = sessions.next().await {
        if session.payload.as_ref() == [1] {
            let sequence = session.info().unwrap().stream_sequence;
            ledger.delete_message(sequence).await.unwrap();
            break;
        }
    }
    assert_eq!(left.claim(b"k").await, Err(NoReply));
    assert_eq!(left.renew().await, Ok(Err(Lapsed)));
}

#[tokio::test]
async fn restarted_silos_end_the_session_under_their_name() {
    let Some(server) = server().await else { return };
    let settings = DirectoryConfig::builder().name("pod-0").build();
    let mut before = join(server.connect().await, LEFT, &settings).await;
    assert_eq!(before.claim(b"k").await, Ok(Ok(())));
    let mut after = join(server.connect().await, RIGHT, &settings).await;
    assert_eq!(after.claim(b"k").await, Ok(Ok(())));
    assert_eq!(before.claim(b"j").await, Err(NoReply));
}

/// Rather than looking among some of them only.
#[tokio::test]
async fn lookups_fail_among_more_silos_than_nats_hands_out() {
    let Some(server) = server().await else { return };
    let (mut left, _right) = pair(&server).await;
    let any = Eligible::AnyKey;
    assert_eq!(left.advertise(1, any, LEASE).await, Ok(Ok(())));
    let jetstream = jetstream::new(server.connect().await);
    for (silos, found) in [(1_023, Ok(Some(LEFT))), (1_100, Err(NoReply))] {
        for silo in 0..silos {
            let subject = format!("teatro.directory.advert.0000000000000007.{silo:016x}.any");
            let stored = jetstream.publish(subject, vec![0; 11].into()).await;
            stored.unwrap().await.unwrap();
        }
        assert_eq!(left.locate(1, b"k").await, found, "{silos} others");
    }
}

#[tokio::test]
async fn keys_too_long_for_subjects_are_refused() {
    let Some(server) = server().await else { return };
    let (mut left, _right) = pair(&server).await;
    assert_eq!(left.claim(&[7; 256]).await, Ok(Ok(())));
    assert_eq!(left.claim(&[7; 257]).await, Err(NoReply));
}

#[tokio::test]
async fn streams_that_could_lose_claims_are_refused() {
    let Some(server) = server().await else { return };
    let jetstream = jetstream::new(server.connect().await);
    for (at, flaw) in [
        stream::Config {
            max_age: Duration::from_secs(60),
            ..Default::default()
        },
        stream::Config {
            max_messages: 10,
            ..Default::default()
        },
        stream::Config {
            allow_direct: false,
            ..Default::default()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("flawed-{at}");
        jetstream
            .create_stream(stream::Config {
                name: name.clone(),
                subjects: vec![format!("flawed.{at}.>")],
                max_messages_per_subject: 1,
                allow_message_ttl: true,
                allow_rollup: true,
                allow_direct: flaw.allow_direct || at != 2,
                subject_delete_marker_ttl: Some(Duration::from_secs(2)),
                ..flaw
            })
            .await
            .unwrap();
        let opened = NatsDirectory::open(
            jetstream.clone(),
            &LEFT,
            Postcard,
            teatro_tokio::entropy,
            &cluster(),
            &DirectoryConfig::builder().stream(name).build(),
        )
        .await;
        assert!(
            matches!(opened, Err(DirectoryError::Unsuitable)),
            "{opened:?}"
        );
    }
}

/// Who holds a grain, as the silos themselves believe.
enum Belief {
    Holds(u8, Peer),
    Lets(u8, Peer),
}

/// Six silos claim three grains over and over for `lasting`, while the
/// server leading the stream is killed and started again. Now and then a
/// silo dies with its claims. No grain may ever have two holders.
async fn contend(lasting: Duration) -> usize {
    let Some(mut trio) = trio().await else {
        return usize::MAX;
    };
    let (tell, mut told) = mpsc::unbounded_channel();
    let until = Instant::now() + lasting;
    let mut silos = Vec::new();
    for number in 0..6_u64 {
        let nats = trio.connect().await;
        let tell = tell.clone();
        let mut me = Peer {
            incarnation: number + 1,
        };
        let mut silo = join(nats.clone(), me, &hasty(3)).await;
        silos.push(tokio::spawn(async move {
            let mut confirmed = Instant::now();
            let mut turn = number;
            while Instant::now() < until {
                turn = turn.wrapping_mul(31).wrapping_add(17);
                let key = u8::try_from(turn % 3).unwrap();
                let asked = Instant::now();
                if silo.renew().await.is_ok() {
                    confirmed = asked;
                }
                if silo.claim(&[key]).await != Ok(Ok(())) || confirmed.elapsed() >= LEASE {
                    continue;
                }
                tell.send(Belief::Holds(key, me)).unwrap();
                tokio::time::sleep(Duration::from_millis(turn % 40)).await;
                tell.send(Belief::Lets(key, me)).unwrap();
                if turn % 23 == 0 {
                    me.incarnation += 100;
                    silo = join(nats.clone(), me, &hasty(3)).await;
                    confirmed = Instant::now();
                } else {
                    let _left_to_the_next_claim = silo.release(&[key]).await;
                }
            }
        }));
    }
    drop(tell);
    let checking = tokio::spawn(async move {
        let mut holders: HashMap<u8, Peer> = HashMap::new();
        let mut held = 0;
        while let Some(belief) = told.recv().await {
            match belief {
                Belief::Holds(key, silo) => {
                    let before = holders.insert(key, silo);
                    assert_eq!(before, None, "{silo:?} took {key} from its holder");
                    held += 1;
                }
                Belief::Lets(key, silo) => assert_eq!(holders.remove(&key), Some(silo)),
            }
        }
        held
    });
    while Instant::now() + Duration::from_secs(3) < until {
        tokio::time::sleep(Duration::from_secs(1)).await;
        trio.crash_leader("teatro-directory", Duration::from_millis(700))
            .await;
        tokio::time::sleep(Duration::from_millis(1_500)).await;
    }
    for silo in silos {
        silo.await.unwrap();
    }
    checking.await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_holder_while_nats_loses_its_leaders() {
    let held = contend(Duration::from_secs(15)).await;
    eprintln!("grains were held {held} times");
    assert!(held > 20, "only {held} claims succeeded");
}

/// The same for as many seconds as `TEATRO_SOAK` says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "takes as long as it is told to"]
async fn grains_have_one_holder_for_long() {
    let seconds = std::env::var("TEATRO_SOAK").unwrap().parse().unwrap();
    let held = contend(Duration::from_secs(seconds)).await;
    eprintln!("grains were held {held} times");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clusters_remember_claims_after_losing_a_server() {
    let Some(mut trio) = trio().await else { return };
    let settings = DirectoryConfig::builder().replicas(3).build();
    let mut left = join(trio.connect().await, LEFT, &settings).await;
    let mut right = join(trio.connect().await, RIGHT, &settings).await;
    assert_eq!(left.claim(b"k").await, Ok(Ok(())));
    trio.crash_leader("teatro-directory", Duration::ZERO).await;
    let mut seen = Err(NoReply);
    for _ in 0..200 {
        seen = right.claim(b"k").await;
        if seen.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(seen, Ok(Err(Claimed(LEFT))));
}
