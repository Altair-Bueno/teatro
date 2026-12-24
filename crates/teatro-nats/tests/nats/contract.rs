//! The directory kept in NATS, held to the contract of every directory.

use core::time::Duration;

use async_nats::jetstream;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_conformance::directory::DirectoryHarness;
use teatro_conformance::directory::DirectoryMember;
use teatro_conformance::directory::LEASE;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::DirectoryError;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::link::Peer;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_silo::Domain;
use teatro_silo::Seed;
use teatro_test::Shared;
use teatro_test::Stage;
use teatro_tokio::Tokio;

use crate::server::Server;
use crate::server::nats;

/// Silos sharing a directory on a private nats-server.
struct Cluster {
    server: Server,
    binding: Tokio,
    incarnations: u64,
    /// Each silo opened, by the name it was opened under: its address, its
    /// seed and its settings.
    opened: Vec<(u8, Peer, Seed, ClusterConfig)>,
}

impl Cluster {
    fn new(server: Server) -> Self {
        Self {
            server,
            binding: Tokio::current().unwrap(),
            incarnations: 0,
            opened: Vec::new(),
        }
    }

    /// Open the directory as a silo of `cluster` named after `silo` would,
    /// with its session outlasting the silo's lease by `ttl_margin` when
    /// given, from a fresh seed, since the server is real and its sessions
    /// must not repeat, and remember it.
    async fn open_as(
        &mut self,
        silo: u8,
        cluster: ClusterConfig,
        ttl_margin: Option<Duration>,
    ) -> Member {
        let seed = teatro_tokio::seed().unwrap();
        let (me, directory) = self.connect_seeded(&cluster, ttl_margin, seed).await;
        self.opened.push((silo, me.clone(), seed, cluster));
        Member {
            me,
            directory: Stage::with(directory.unwrap(), ()),
        }
    }

    /// Open the directory as a silo of `cluster` would, with its session
    /// outlasting the silo's lease by `ttl_margin` when given, as a new
    /// silo drawing session ids from `seed`.
    async fn connect_seeded(
        &mut self,
        cluster: &ClusterConfig,
        ttl_margin: Option<Duration>,
        seed: Seed,
    ) -> (Peer, Result<Directory, DirectoryError>) {
        self.incarnations += 1;
        let me = Peer {
            name: "member".into(),
            incarnation: self.incarnations,
        };
        let directory = self.connect_as(&me, cluster, ttl_margin, seed).await;
        (me, directory)
    }

    /// Open the directory as [`connect_seeded`](Self::connect_seeded) does,
    /// as silo `me`.
    async fn connect_as(
        &self,
        me: &Peer,
        cluster: &ClusterConfig,
        ttl_margin: Option<Duration>,
        seed: Seed,
    ) -> Result<Directory, DirectoryError> {
        let settings = DirectoryConfig::builder()
            .coalesce(Duration::ZERO)
            .maybe_ttl_margin(ttl_margin)
            .build();
        NatsDirectory::open(
            jetstream::new(self.server.connect().await),
            me,
            &self.binding,
            Postcard,
            seed,
            cluster,
            &settings,
        )
        .await
    }
}

type Directory = NatsDirectory<Peer, Postcard>;

/// One silo's directory, asked without a silo around it.
struct Member {
    me: Peer,
    directory: Stage<NatsDirectory<Peer, Postcard>>,
}

impl Member {
    async fn ask<M>(&mut self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message,
        <DirectoryApi<Bytes, Peer> as GrainInterface>::Request: From<M>,
    {
        self.directory.on(msg).run_async::<Shared>().await.result
    }
}

impl DirectoryHarness for Cluster {
    type Peer = Peer;
    type Member = Member;
    type Binding = Tokio;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    async fn open(&mut self, silo: u8) -> Member {
        let cluster = ClusterConfig::builder()
            .name(format!("silo-{silo}"))
            .build();
        self.open_as(silo, cluster, None).await
    }

    async fn open_renewing(&mut self, silo: u8, lease: Duration, renew_every: Duration) -> Member {
        let cluster = ClusterConfig::builder()
            .name(format!("silo-{silo}"))
            .lease(lease)
            .renew_every(renew_every)
            .build();
        self.open_as(silo, cluster, Some(Duration::ZERO)).await
    }

    async fn reopen(&mut self, silo: u8) -> Option<Member> {
        let (_, me, seed, cluster) = self
            .opened
            .iter()
            .rev()
            .find(|(named, ..)| *named == silo)?
            .clone();
        let directory = self.connect_as(&me, &cluster, None, seed).await.ok()?;
        Some(Member {
            me,
            directory: Stage::with(directory, ()),
        })
    }

    /// End every session, as an operator purging them would.
    async fn lapse(&mut self) {
        jetstream::new(self.server.connect().await)
            .get_stream("teatro-directory")
            .await
            .unwrap()
            .purge()
            .filter("teatro.directory.session.>")
            .await
            .unwrap();
    }

    async fn leases(&mut self) -> Option<usize> {
        Some(self.sessions().await.len())
    }
}

impl Cluster {
    /// The subjects of the sessions the directory holds.
    async fn sessions(&self) -> Vec<String> {
        let ledger = jetstream::new(self.server.connect().await)
            .get_stream("teatro-directory")
            .await
            .unwrap();
        let sessions: Vec<String> = ledger
            .info_with_subjects("teatro.directory.session.>")
            .await
            .unwrap()
            .map(|found| found.unwrap().0)
            .collect()
            .await;
        let mut held = Vec::new();
        for session in sessions {
            let last = ledger.get_last_raw_message_by_subject(&session).await;
            let live = last.is_ok_and(|last| {
                last.headers.get("Nats-Marker-Reason").is_none()
                    && last.headers.get("KV-Operation").is_none()
            });
            if live {
                held.push(session);
            }
        }
        held
    }
}

impl DirectoryMember for Member {
    type Peer = Peer;

    fn peer(&self) -> Peer {
        self.me.clone()
    }

    async fn renew(&mut self, lease: Duration) -> Result<Result<Term, Superseded>, NoReply> {
        self.ask(Renew { lease }).await
    }

    async fn leave(&mut self) -> Result<(), NoReply> {
        self.ask(Leave).await
    }

    async fn advertise_sharing(
        &mut self,
        interface: Fingerprint,
        version: u16,
        eligible: Eligible<Vec<u8>>,
        hosting: Hosting,
        sharing: Sharing,
    ) -> Result<(), NoReply> {
        let eligible = match eligible {
            Eligible::AnyKey => Eligible::AnyKey,
            Eligible::Key(key) => Eligible::Key(Bytes::from(key)),
        };
        self.ask(Advertise {
            interface,
            version,
            eligible,
            hosting,
            sharing,
        })
        .await
    }

    async fn claim(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        number: ClaimNumber,
    ) -> Result<Result<(), Claimed<Peer>>, NoReply> {
        let key = Bytes::copy_from_slice(key);
        self.ask(Claim::new(interface, key, number)).await
    }

    async fn release(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        number: ClaimNumber,
    ) -> Result<(), NoReply> {
        let key = Bytes::copy_from_slice(key);
        self.ask(Release {
            interface,
            key,
            number,
        })
        .await
    }

    async fn locate(
        &mut self,
        interface: Fingerprint,
        version: u16,
        key: &[u8],
    ) -> Result<Located<Peer>, NoReply> {
        self.ask(Locate::new(interface, version, Bytes::copy_from_slice(key)))
            .await
    }
}

macro_rules! contract {
    ($($scenario:ident),* $(,)?) => {$(
        #[rstest]
        #[tokio::test]
        async fn $scenario(#[future(awt)] nats: Option<Server>) {
            let Some(server) = nats else { return };
            let cluster = Cluster::new(server);
            teatro_conformance::directory::$scenario(cluster).await;
        }
    )*};
}

teatro_conformance::directory_scenarios!(contract);

teatro_conformance::directory_sharing_scenarios!(contract);

/// Which of the silos advertising a grain a lookup picks is the backend's
/// policy: this one spreads lookups among them at random.
#[rstest]
#[tokio::test]
async fn lookups_spread_among_advertisers(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut cluster = Cluster::new(server);
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let tallies = Fingerprint::from(7);
    for member in [&mut left, &mut right] {
        let advertised = member
            .advertise(tallies, 1, Eligible::AnyKey, Hosting::Open)
            .await;
        assert_eq!(advertised, Ok(()));
    }
    let mut seen = Vec::new();
    for _ in 0..64 {
        seen.push(left.locate(tallies, 1, b"k").await.unwrap());
    }
    assert!(
        seen.contains(&Located::At(left.peer())) && seen.contains(&Located::At(right.peer())),
        "{seen:?}"
    );
}

/// A silo that left claims nothing: no claim of its ended session is
/// written, to linger until the directory's upkeep sweeps it.
#[rstest]
#[tokio::test]
async fn left_silos_write_no_claims(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut cluster = Cluster::new(server);
    let mut left = cluster.open(1).await;
    assert_eq!(left.leave().await, Ok(()));
    let claimed = left.claim(Fingerprint::from(7), b"k", ClaimNumber(1)).await;
    assert_eq!(claimed, Err(NoReply));
    let ledger = jetstream::new(cluster.server.connect().await)
        .get_stream("teatro-directory")
        .await
        .unwrap();
    let claims: Vec<String> = ledger
        .info_with_subjects("teatro.directory.claim.>")
        .await
        .unwrap()
        .map(|found| found.unwrap().0)
        .collect()
        .await;
    assert_eq!(claims, Vec::<String>::new());
}

/// A silo's sessions are the ones its seed draws: the first when it
/// opens, and the next when it starts again after its session lapsed.
#[rstest]
#[tokio::test]
async fn sessions_are_drawn_from_the_seed_and_again_after_a_lapse(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let mut cluster = Cluster::new(server);
    let seed = teatro_tokio::seed().unwrap();
    let (me, directory) = cluster
        .connect_seeded(&ClusterConfig::default(), None, seed)
        .await;
    let mut member = Member {
        me,
        directory: Stage::with(directory.unwrap(), ()),
    };
    let mut drawn = seed.draws(Domain::Session);
    let subject = |id: u64| format!("teatro.directory.session.{id:016x}");
    let first = subject(drawn.draw());
    assert_eq!(cluster.sessions().await, core::slice::from_ref(&first));
    cluster.lapse().await;
    let renewed = member.renew(LEASE).await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
    let second = subject(drawn.draw());
    assert_ne!(first, second);
    assert_eq!(cluster.sessions().await, [second]);
}

/// A second silo started from the seed of a running one draws the running
/// one's session, which exists already: it fails to start rather than
/// share it.
#[rstest]
#[tokio::test]
async fn silos_from_one_seed_are_refused_a_shared_session(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let mut cluster = Cluster::new(server);
    let seed = teatro_tokio::seed().unwrap();
    let config = ClusterConfig::default();
    let (_, first) = cluster.connect_seeded(&config, None, seed).await;
    let _first = first.unwrap();
    let (_, again) = cluster.connect_seeded(&config, None, seed).await;
    assert!(again.is_err(), "two silos run one session");
}
