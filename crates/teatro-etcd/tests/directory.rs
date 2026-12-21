//! The directory kept in etcd, held to the contract of every directory.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::time::Duration;

use etcd_client::LeaseStatus;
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
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd;
use teatro_fixtures::etcd;
use teatro_silo::ClusterConfig;
use teatro_silo::Domain;
use teatro_silo::Seed;
use teatro_silo::conformance::directory::DirectoryHarness;
use teatro_silo::conformance::directory::DirectoryMember;
use teatro_silo::conformance::directory::LEASE;
use teatro_tokio::Tokio;

type Directory = EtcdDirectory<Vec<u8>, u8, Postcard>;

/// Silos sharing a directory on a private etcd.
struct Cluster {
    server: Etcd,
    binding: Tokio,
    incarnations: u8,
}

impl Cluster {
    fn new(server: Etcd) -> Self {
        Self {
            server,
            binding: Tokio::current().unwrap(),
            incarnations: 0,
        }
    }
}

/// One silo's directory, asked without a silo around it.
struct Member {
    me: u8,
    directory: Stage<Directory>,
}

impl Member {
    async fn ask<M>(&mut self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message,
        <DirectoryApi<Vec<u8>, u8> as GrainInterface>::Request: From<M>,
    {
        Box::pin(self.directory.on(msg).run_async::<Shared>())
            .await
            .result
    }
}

impl DirectoryHarness for Cluster {
    type Peer = u8;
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

    /// Revoke every lease, as an operator would.
    async fn lapse(&mut self) {
        let mut client = self.server.client().await.unwrap();
        for lease in client.leases().await.unwrap().leases() {
            client.lease_revoke(lease.id()).await.unwrap();
        }
    }

    async fn leases(&mut self) -> Option<usize> {
        let mut client = self.server.client().await.unwrap();
        Some(client.leases().await.unwrap().leases().len())
    }
}

impl Cluster {
    /// Open the directory as a silo of `cluster` would, with etcd's lease
    /// outlasting the silo's by `ttl_margin` when given, from a fresh seed:
    /// the server is real, so its leases must not repeat.
    async fn connect(&mut self, cluster: &ClusterConfig, ttl_margin: Option<Duration>) -> Member {
        let seed = teatro_tokio::seed().unwrap();
        let (me, directory) = self.connect_seeded(cluster, ttl_margin, seed).await;
        Member {
            me,
            directory: Stage::with(directory.unwrap(), ()),
        }
    }

    /// Open the directory as [`connect`](Self::connect) does, as a new
    /// silo whose lease `seed` picks.
    async fn connect_seeded(
        &mut self,
        cluster: &ClusterConfig,
        ttl_margin: Option<Duration>,
        seed: Seed,
    ) -> (u8, Result<Directory, teatro_etcd::Error>) {
        self.incarnations += 1;
        let me = self.incarnations;
        let config = EtcdConfig::builder()
            .endpoints(vec![self.server.endpoint().to_owned()])
            .maybe_ttl_margin(ttl_margin)
            .build();
        let directory = Box::pin(Directory::connect(
            &me,
            &self.binding,
            Postcard,
            seed,
            cluster,
            &config,
        ))
        .await;
        (me, directory)
    }
}

impl DirectoryMember for Member {
    type Peer = u8;

    fn peer(&self) -> u8 {
        self.me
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
    ) -> Result<Result<(), Claimed<u8>>, NoReply> {
        self.ask(Claim::new(interface, key.to_vec())).await
    }

    async fn release(&mut self, interface: Fingerprint, key: &[u8]) -> Result<(), NoReply> {
        let key = key.to_vec();
        self.ask(Release { interface, key }).await
    }

    async fn locate(
        &mut self,
        interface: Fingerprint,
        version: u16,
        key: &[u8],
    ) -> Result<Option<u8>, NoReply> {
        self.ask(Locate::new(interface, version, key.to_vec()))
            .await
    }
}

macro_rules! contract {
    ($($scenario:ident),* $(,)?) => {$(
        #[rstest]
        #[tokio::test]
        async fn $scenario(#[future(awt)] etcd: Option<Etcd>) {
            let Some(server) = etcd else { return };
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
async fn lookups_spread_among_advertisers(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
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

#[rstest]
#[tokio::test]
async fn advertisements_under_a_lapsed_lease_get_no_reply(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let mut left = cluster.open(1).await;
    let tallies = Fingerprint::from(7);
    cluster.lapse().await;
    let advertised = left.advertise(tallies, 1, Eligible::AnyKey, LEASE).await;
    assert_eq!(advertised, Err(NoReply));
    assert_eq!(left.renew(LEASE).await, Ok(Err(Lapsed)));
}

/// A silo's lease is the positive id its seed picks.
#[rstest]
#[tokio::test]
async fn leases_are_picked_by_the_seed(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let seed = teatro_tokio::seed().unwrap();
    let (_, directory) = cluster
        .connect_seeded(&ClusterConfig::default(), None, seed)
        .await;
    let _directory = directory.unwrap();
    let picked = i64::try_from(seed.mix(Domain::Lease, &[]) >> 1)
        .unwrap()
        .max(1);
    let mut client = cluster.server.client().await.unwrap();
    let leases = client.leases().await.unwrap();
    let held: Vec<i64> = leases.leases().iter().map(LeaseStatus::id).collect();
    assert_eq!(held, [picked]);
    assert!(picked > 0);
}

/// A second silo started from the seed of a running one asks for the same
/// lease, and must be refused it: sharing it, the first silo leaving would
/// drop the second's claims and advertisements.
#[rstest]
#[tokio::test]
#[ignore = "open: connecting adopts a lease etcd already holds, so that a retried connect keeps its own; two silos from one seed share one lease"]
async fn silos_from_one_seed_are_refused_a_shared_lease(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let seed = teatro_tokio::seed().unwrap();
    let cluster_config = ClusterConfig::default();
    let (_, first) = cluster.connect_seeded(&cluster_config, None, seed).await;
    let _first = first.unwrap();
    let (_, again) = cluster.connect_seeded(&cluster_config, None, seed).await;
    assert!(again.is_err(), "etcd granted one lease to two silos");
}
