//! The directory kept in etcd, held to the contract of every directory.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::time::Duration;

use etcd_client::LeaseGrantOptions;
use etcd_client::LeaseStatus;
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
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd;
use teatro_fixtures::etcd;
use teatro_postcard::Postcard;
use teatro_silo::Binding;
use teatro_silo::ClusterConfig;
use teatro_silo::Seed;
use teatro_test::Shared;
use teatro_test::Stage;
use teatro_tokio::Tokio;

type Directory = EtcdDirectory<Vec<u8>, u8, Postcard>;

/// Silos sharing a directory on a private etcd.
struct Cluster {
    server: Etcd,
    binding: Tokio,
    incarnations: u8,
    /// Each silo opened, by the name it was opened under: its address, its
    /// seed and its settings.
    opened: Vec<(u8, u8, Seed, ClusterConfig)>,
}

impl Cluster {
    fn new(server: Etcd) -> Self {
        Self {
            server,
            binding: Tokio::current().unwrap(),
            incarnations: 0,
            opened: Vec::new(),
        }
    }

    /// Open the directory as a silo of `cluster` named after `silo` would,
    /// as [`connect_seeded`](Self::connect_seeded) does from a fresh seed,
    /// since the server is real and its leases must not repeat, and
    /// remember it.
    async fn open_as(
        &mut self,
        silo: u8,
        cluster: ClusterConfig,
        ttl_margin: Option<Duration>,
    ) -> Member {
        let seed = teatro_tokio::seed().unwrap();
        let (me, directory) = self.connect_seeded(&cluster, ttl_margin, seed).await;
        self.opened.push((silo, me, seed, cluster));
        Member {
            me,
            directory: Stage::with(directory.unwrap(), ()),
        }
    }
}

/// One silo's directory, asked without a silo around it.
struct Member {
    me: u8,
    directory: Stage<Directory>,
}

impl Member {
    /// Advertise version 1 of `interface`, saying how this silo shares it.
    async fn advertise_as(
        &mut self,
        interface: Fingerprint,
        eligible: Eligible<Vec<u8>>,
        hosting: Hosting,
        sharing: Sharing,
    ) -> Result<(), NoReply> {
        self.ask(Advertise {
            interface,
            version: 1,
            eligible,
            hosting,
            sharing,
        })
        .await
    }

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
        let directory = self.connect_as(me, &cluster, None, seed).await.ok()?;
        Some(Member {
            me,
            directory: Stage::with(directory, ()),
        })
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
    /// outlasting the silo's by `ttl_margin` when given, as a new silo
    /// whose identity `seed` gives.
    async fn connect_seeded(
        &mut self,
        cluster: &ClusterConfig,
        ttl_margin: Option<Duration>,
        seed: Seed,
    ) -> (u8, Result<Directory, teatro_etcd::Error>) {
        self.incarnations += 1;
        let me = self.incarnations;
        (me, self.connect_as(me, cluster, ttl_margin, seed).await)
    }

    /// Open the directory as [`connect_seeded`](Self::connect_seeded) does,
    /// as silo `me`.
    async fn connect_as(
        &self,
        me: u8,
        cluster: &ClusterConfig,
        ttl_margin: Option<Duration>,
        seed: Seed,
    ) -> Result<Directory, teatro_etcd::Error> {
        let config = EtcdConfig::builder()
            .endpoints(vec![self.server.endpoint().to_owned()])
            .maybe_ttl_margin(ttl_margin)
            .build();
        Box::pin(Directory::connect(
            &me,
            &self.binding,
            Postcard,
            seed,
            cluster,
            &config,
        ))
        .await
    }
}

impl DirectoryMember for Member {
    type Peer = u8;

    fn peer(&self) -> u8 {
        self.me
    }

    async fn renew(&mut self, lease: Duration) -> Result<Result<Term, Superseded>, NoReply> {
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
        hosting: Hosting,
    ) -> Result<(), NoReply> {
        self.ask(Advertise {
            interface,
            version,
            eligible,
            hosting,
            sharing: Sharing::One,
        })
        .await
    }

    async fn claim(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        number: ClaimNumber,
    ) -> Result<Result<(), Claimed<u8>>, NoReply> {
        self.ask(Claim::new(interface, key.to_vec(), number)).await
    }

    async fn release(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        number: ClaimNumber,
    ) -> Result<(), NoReply> {
        let key = key.to_vec();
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
    ) -> Result<Located<u8>, NoReply> {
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
            teatro_conformance::directory::$scenario(cluster).await;
        }
    )*};
}

teatro_conformance::directory_scenarios!(contract);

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

/// Silos opened in one cluster, each advertising `interface` under any key as
/// [`Sharing::Each`].
async fn pooling<const N: usize>(cluster: &mut Cluster, interface: Fingerprint) -> [Member; N] {
    let mut members = Vec::new();
    for silo in 1..=N {
        let mut member = cluster.open(u8::try_from(silo).unwrap()).await;
        let advertised = member
            .advertise_as(interface, Eligible::AnyKey, Hosting::Open, Sharing::Each)
            .await;
        assert_eq!(advertised, Ok(()));
        members.push(member);
    }
    members.try_into().ok().unwrap()
}

/// Where `member` is told a message to grain `k` of `interface` goes, with the
/// silos of a set in order, as they come in none.
async fn located(member: &mut Member, interface: Fingerprint) -> Result<Located<u8>, NoReply> {
    let mut found = member.locate(interface, 1, b"k").await;
    if let Ok(Located::Among(silos)) = &mut found {
        silos.sort_unstable();
    }
    found
}

#[rstest]
#[tokio::test]
async fn silos_that_each_serve_a_grain_are_all_named_once(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let pooled = Fingerprint::from(7);
    let [mut left, right] = pooling(&mut cluster, pooled).await;
    let keyed = Eligible::Key(b"k".to_vec());
    let advertised = left
        .advertise_as(pooled, keyed, Hosting::Open, Sharing::Each)
        .await;
    assert_eq!(advertised, Ok(()));
    let both = Located::Among(vec![left.peer(), right.peer()]);
    assert_eq!(located(&mut left, pooled).await, Ok(both));
}

#[rstest]
#[tokio::test]
async fn silos_that_drain_or_withdraw_leave_the_set(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let pooled = Fingerprint::from(7);
    let [mut left, mut middle, mut right] = pooling(&mut cluster, pooled).await;
    let drained = middle
        .advertise_as(pooled, Eligible::AnyKey, Hosting::Draining, Sharing::Each)
        .await;
    assert_eq!(drained, Ok(()));
    let withdrawn = right
        .advertise_as(pooled, Eligible::AnyKey, Hosting::Withdrawn, Sharing::Each)
        .await;
    assert_eq!(withdrawn, Ok(()));
    let alone = Located::Among(vec![left.peer()]);
    assert_eq!(located(&mut right, pooled).await, Ok(alone));
    let drained = left
        .advertise_as(pooled, Eligible::AnyKey, Hosting::Draining, Sharing::Each)
        .await;
    assert_eq!(drained, Ok(()));
    let found = located(&mut right, pooled).await;
    assert_eq!(found, Ok(Located::Draining));
}

#[rstest]
#[tokio::test]
async fn one_silo_is_named_when_not_all_serve_by_themselves(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let pooled = Fingerprint::from(7);
    let [mut left] = pooling(&mut cluster, pooled).await;
    let mut right = cluster.open(2).await;
    let advertised = right
        .advertise_as(pooled, Eligible::AnyKey, Hosting::Open, Sharing::One)
        .await;
    assert_eq!(advertised, Ok(()));
    let found = located(&mut left, pooled).await;
    assert!(
        matches!(found, Ok(Located::At(silo)) if silo == left.peer() || silo == right.peer()),
        "{found:?}"
    );
}

#[rstest]
#[tokio::test]
async fn a_claim_is_answered_over_those_that_advertise(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let pooled = Fingerprint::from(7);
    let [mut left, _right] = pooling(&mut cluster, pooled).await;
    let mut holder = cluster.open(3).await;
    let claimed = holder.claim(pooled, b"k", ClaimNumber(1)).await;
    assert_eq!(claimed, Ok(Ok(())));
    let found = located(&mut left, pooled).await;
    assert_eq!(found, Ok(Located::At(holder.peer())));
}

/// An advertisement etcd holds already is only looked up, so one that says
/// otherwise how the silo shares the grain must not pass for the same.
#[rstest]
#[tokio::test]
async fn advertising_again_replaces_the_sharing(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let pooled = Fingerprint::from(7);
    let [mut left] = pooling(&mut cluster, pooled).await;
    let me = left.peer();
    for (sharing, expected) in [
        (Sharing::One, Located::At(me)),
        (Sharing::Each, Located::Among(vec![me])),
    ] {
        let advertised = left
            .advertise_as(pooled, Eligible::AnyKey, Hosting::Open, sharing)
            .await;
        assert_eq!(advertised, Ok(()));
        assert_eq!(located(&mut left, pooled).await, Ok(expected));
    }
}

/// A silo whose address cannot be read is left out of a set, and only a set
/// left empty by that fails the lookup.
#[rstest]
#[tokio::test]
async fn unreadable_addresses_are_left_out_of_the_set(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let (pooled, broken) = (Fingerprint::from(7), Fingerprint::from(8));
    let [mut left] = pooling(&mut cluster, pooled).await;
    let mut admin = cluster.server.client().await.unwrap();
    // Version 1, open and `Each`, with no address.
    for interface in [pooled, broken] {
        let key = format!(
            "/teatro/default/advertise/{:016x}/other/any",
            interface.get()
        );
        admin.put(key, vec![0, 1, 2], None).await.unwrap();
    }
    let alone = Located::Among(vec![left.peer()]);
    assert_eq!(located(&mut left, pooled).await, Ok(alone));
    assert_eq!(located(&mut left, broken).await, Err(NoReply));
}

#[rstest]
#[tokio::test]
async fn advertisements_under_a_lapsed_lease_get_no_reply(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let mut left = cluster.open(1).await;
    let tallies = Fingerprint::from(7);
    cluster.lapse().await;
    let advertised = left
        .advertise(tallies, 1, Eligible::AnyKey, Hosting::Open)
        .await;
    assert_eq!(advertised, Err(NoReply));
    let renewed = left.renew(LEASE).await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
}

/// The presence key of the silo named `silo-1`: its value and the revision
/// that created it.
async fn presence(admin: &mut etcd_client::Client) -> (Vec<u8>, i64) {
    let key = format!("/teatro/default/silos/{}", hex::encode("silo-1"));
    let found = admin.get(key, None).await.unwrap();
    let kv = found.kvs().first().unwrap();
    (kv.value().to_vec(), kv.create_revision())
}

/// A run of a silo that a later one of the same name superseded is told so
/// by every renewal, even when a grant of its lease arrives late, and takes
/// nothing from the later one. It may come back once that left.
#[rstest]
#[tokio::test]
async fn superseded_silos_stay_out_while_the_later_run_lives(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let mut admin = cluster.server.client().await.unwrap();
    let mut earlier = cluster.open(1).await;
    let (lease, _) = presence(&mut admin).await;
    let lease = i64::from_be_bytes(*lease.first_chunk().unwrap());
    let mut later = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    let (tallies, first) = (Fingerprint::from(7), ClaimNumber(1));
    assert_eq!(later.claim(tallies, b"k", first).await, Ok(Ok(())));
    let written = presence(&mut admin).await;
    for late_grant in [false, true] {
        if late_grant {
            let options = LeaseGrantOptions::new().with_id(lease);
            admin.lease_grant(60, Some(options)).await.unwrap();
        }
        assert_eq!(earlier.renew(LEASE).await, Ok(Err(Superseded)));
        assert_eq!(earlier.claim(tallies, b"j", first).await, Err(NoReply));
        assert_eq!(presence(&mut admin).await, written);
        assert_eq!(later.renew(LEASE).await, Ok(Ok(Term::OPENING)));
        let claimed = other.claim(tallies, b"k", first).await;
        assert_eq!(claimed, Ok(Err(Claimed(later.peer()))));
    }
    assert_eq!(later.leave().await, Ok(()));
    let back = earlier.renew(LEASE).await;
    assert!(
        matches!(back, Ok(Ok(term)) if term != Term::OPENING),
        "{back:?}"
    );
    assert_eq!(earlier.claim(tallies, b"k", first).await, Ok(Ok(())));
}

/// A silo holds one lease, whose positive id etcd picked, and none other
/// is left behind by connecting.
#[rstest]
#[tokio::test]
async fn silos_hold_one_lease_etcd_picked(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let seed = teatro_tokio::seed().unwrap();
    let (_, directory) = cluster
        .connect_seeded(&ClusterConfig::default(), None, seed)
        .await;
    let _directory = directory.unwrap();
    let mut client = cluster.server.client().await.unwrap();
    let leases = client.leases().await.unwrap();
    let held: Vec<i64> = leases.leases().iter().map(LeaseStatus::id).collect();
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(held.iter().all(|id| *id > 0), "{held:?}");
}

/// A silo that starts again at the address of its former run counts its
/// claims from the beginning: a release of the former run, which that sent
/// late, leaves them alone.
#[rstest]
#[tokio::test]
async fn releases_of_a_former_run_at_the_same_address_change_nothing(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let interface = Fingerprint::from(7);
    let (first, high) = (ClaimNumber(1), ClaimNumber(9));
    let mut former = cluster.open(1).await;
    assert_eq!(former.claim(interface, b"k", high).await, Ok(Ok(())));
    assert_eq!(former.leave().await, Ok(()));
    let mut later = cluster.reopen(1).await.unwrap();
    assert_eq!(later.peer(), former.peer());
    assert_eq!(later.claim(interface, b"k", first).await, Ok(Ok(())));
    assert_eq!(former.release(interface, b"k", high).await, Ok(()));
    let mut other = cluster.open(2).await;
    assert_eq!(
        other.claim(interface, b"k", first).await,
        Ok(Err(Claimed(later.peer())))
    );
}

/// A second silo started from the seed of a running one has its address,
/// and must be refused the running one's presence: sharing its lease, the
/// first silo leaving would drop the second's claims and advertisements.
#[rstest]
#[tokio::test]
async fn silos_from_one_seed_are_refused_a_shared_lease(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else { return };
    let mut cluster = Cluster::new(server);
    let seed = teatro_tokio::seed().unwrap();
    let cluster_config = ClusterConfig::default();
    let (me, first) = cluster.connect_seeded(&cluster_config, None, seed).await;
    let _first = first.unwrap();
    let again = cluster.connect_as(me, &cluster_config, None, seed).await;
    assert!(
        matches!(again, Err(teatro_etcd::Error::Held)),
        "a second silo from the same seed connected: {:?}",
        again.map(|_| ())
    );
}

/// A clock whose every sleep lasts a second longer than on tokio's, so any
/// limit kept on another clock runs out first.
#[derive(Clone)]
struct Lagging(Tokio);

impl Binding for Lagging {
    type Channels = <Tokio as Binding>::Channels;
    type Sleep = <Tokio as Binding>::Sleep;

    fn now(&self) -> Duration {
        self.0.now()
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.0.since_epoch()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.0.sleep(duration + Duration::from_secs(1))
    }
}

/// A server that takes connections and never answers is a slow answer, not
/// a refused one, whether the first request authenticates the client or
/// looks for the silo's presence. Only the request timeout, on the
/// binding's clock, limits either: the time to connect is far longer.
#[rstest]
#[case::authenticating(Some(Credentials::builder().user("silo").password("secret").build()))]
#[case::anonymous(None)]
#[tokio::test]
async fn a_silent_server_times_connecting_out(#[case] credentials: Option<Credentials>) {
    let silent = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let endpoint = format!("http://{}", silent.local_addr().unwrap());
    let config = EtcdConfig::builder()
        .endpoints(vec![endpoint])
        .maybe_credentials(credentials)
        .connect_timeout(Duration::from_secs(600))
        .request_timeout(Duration::from_millis(200))
        .connect_attempts(1)
        .build();
    let binding = Lagging(Tokio::current().unwrap());
    let cluster = ClusterConfig::default();
    let seed = teatro_tokio::seed().unwrap();
    let connecting = Directory::connect(&1, &binding, Postcard, seed, &cluster, &config);
    let connected = tokio::time::timeout(Duration::from_secs(60), Box::pin(connecting))
        .await
        .unwrap();
    assert!(
        matches!(connected, Err(teatro_etcd::Error::Timeout)),
        "{:?}",
        connected.map(drop)
    );
}
