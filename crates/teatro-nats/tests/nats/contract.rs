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
use teatro::runtime::Postcard;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Lapsed;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::testing::Shared;
use teatro::testing::Stage;
use teatro_nats::DirectoryConfig;
use teatro_nats::NatsDirectory;
use teatro_nats::Peer;
use teatro_silo::ClusterConfig;
use teatro_silo::conformance::directory::DirectoryHarness;
use teatro_silo::conformance::directory::DirectoryMember;
use teatro_silo::conformance::directory::LEASE;
use teatro_tokio::Tokio;

use crate::server::Server;
use crate::server::nats;

/// Silos sharing a directory on a private nats-server.
struct Cluster {
    server: Server,
    binding: Tokio,
    incarnations: u64,
}

impl Cluster {
    fn new(server: Server) -> Self {
        Self {
            server,
            binding: Tokio::current().unwrap(),
            incarnations: 0,
        }
    }

    /// Open the directory as a silo of `cluster` would, with its session
    /// outlasting the silo's lease by `ttl_margin` when given.
    async fn connect(&mut self, cluster: &ClusterConfig, ttl_margin: Option<Duration>) -> Member {
        self.incarnations += 1;
        let me = Peer {
            name: "member".into(),
            incarnation: self.incarnations,
        };
        let settings = DirectoryConfig::builder()
            .coalesce(Duration::ZERO)
            .maybe_ttl_margin(ttl_margin)
            .build();
        let directory = NatsDirectory::open(
            jetstream::new(self.server.connect().await),
            &me,
            &self.binding,
            Postcard,
            teatro_tokio::entropy,
            cluster,
            &settings,
        )
        .await
        .unwrap();
        Member {
            me,
            directory: Stage::with(directory, ()),
        }
    }
}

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
        self.connect(&cluster, None).await
    }

    async fn open_renewing(&mut self, silo: u8, lease: Duration, renew_every: Duration) -> Member {
        let cluster = ClusterConfig::builder()
            .name(format!("silo-{silo}"))
            .lease(lease)
            .renew_every(renew_every)
            .build();
        self.connect(&cluster, Some(Duration::ZERO)).await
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
        let mut held = 0;
        for session in sessions {
            let last = ledger.get_last_raw_message_by_subject(&session).await;
            let live = last.is_ok_and(|last| {
                last.headers.get("Nats-Marker-Reason").is_none()
                    && last.headers.get("Teatro-Gone").is_none()
            });
            if live {
                held += 1;
            }
        }
        Some(held)
    }
}

impl DirectoryMember for Member {
    type Peer = Peer;

    fn peer(&self) -> Peer {
        self.me.clone()
    }

    async fn renew(&mut self, lease: Duration) -> Result<Result<(), Lapsed>, NoReply> {
        self.ask(Renew { lease }).await
    }

    async fn leave(&mut self) -> Result<(), NoReply> {
        self.ask(Leave).await
    }

    async fn advertise(
        &mut self,
        interface: Fingerprint,
        version: u16,
        eligible: Eligible<Vec<u8>>,
        lease: Duration,
    ) -> Result<Result<(), Lapsed>, NoReply> {
        let eligible = match eligible {
            Eligible::AnyKey => Eligible::AnyKey,
            Eligible::Key(key) => Eligible::Key(Bytes::from(key)),
        };
        self.ask(Advertise {
            interface,
            version,
            eligible,
            lease,
        })
        .await
    }

    async fn claim(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
    ) -> Result<Result<(), Claimed<Peer>>, NoReply> {
        self.ask(Claim::new(interface, Bytes::copy_from_slice(key)))
            .await
    }

    async fn release(&mut self, interface: Fingerprint, key: &[u8]) -> Result<(), NoReply> {
        let key = Bytes::copy_from_slice(key);
        self.ask(Release { interface, key }).await
    }

    async fn locate(
        &mut self,
        interface: Fingerprint,
        version: u16,
        key: &[u8],
    ) -> Result<Option<Peer>, NoReply> {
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
            teatro_silo::conformance::directory::$scenario(cluster).await;
        }
    )*};
}

teatro_silo::directory_scenarios!(contract);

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
        let advertised = member.advertise(tallies, 1, Eligible::AnyKey, LEASE).await;
        assert_eq!(advertised, Ok(Ok(())));
    }
    let mut seen = Vec::new();
    for _ in 0..64 {
        seen.push(left.locate(tallies, 1, b"k").await.unwrap().unwrap());
    }
    assert!(
        seen.contains(&left.peer()) && seen.contains(&right.peer()),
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
    let claimed = left.claim(Fingerprint::from(7), b"k").await;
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
