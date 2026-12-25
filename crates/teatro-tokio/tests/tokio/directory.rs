//! The in-memory directory of the conformance suite, asked through a silo
//! and held to the contract of every directory.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use duplicate::duplicate;
use teatro::Accepts;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Refusal;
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
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::TopicApi;
use teatro_conformance::Join;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitPeer;
use teatro_conformance::KitPresence;
use teatro_conformance::KitPresenceConfig;
use teatro_conformance::Lapse;
use teatro_conformance::Leases;
use teatro_conformance::directory::DirectoryHarness;
use teatro_conformance::directory::DirectoryMember;
use teatro_conformance::directory::LEASE;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;

type Dir = DirectoryApi<Vec<u8>, KitPeer>;

type Peers = TopicApi<Silos<KitPeer>>;

/// A silo's topic of silo presence: hands every item to the test, if it
/// watches.
#[derive(Default, teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(writes)]
struct Watcher {
    seen: Option<UnboundedSender<Presence<KitPeer>>>,
}

impl Grain for Watcher {
    type Interface = Peers;
    type Error = NoReply;
}

impl Pinned for Watcher {}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<C> handle_trait<Publish<Silos<KitPeer>>, C> for Watcher {
        fn handle(
            &mut self,
            Publish(presence): Publish<Silos<KitPeer>>,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            if let Some(seen) = &self.seen {
                let _test_gone = seen.send(presence);
            }
            ready(Ok(()))
        }
    }
}

/// What the first silo of a cluster published, in the order it arrived.
struct Feed {
    told: UnboundedReceiver<Presence<KitPeer>>,
    heard: Vec<Presence<KitPeer>>,
}

impl Feed {
    /// The first event `wanted`, heard already or within a few seconds.
    async fn heard(&mut self, wanted: impl Fn(&Presence<KitPeer>) -> bool) -> Presence<KitPeer> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(found) = self.heard.iter().find(|event| wanted(event)) {
                return *found;
            }
            let event = tokio::time::timeout_at(deadline, self.told.recv()).await;
            let heard = event.ok().flatten();
            assert!(heard.is_some(), "never published; heard {:?}", self.heard);
            self.heard.extend(heard);
        }
    }

    /// The silo `silo` joining after revision `after`.
    async fn joined(&mut self, silo: KitPeer, after: u64) -> u64 {
        let wanted = |event: &Presence<KitPeer>| matches!(*event, Presence::Joined { silo: at, revision } if at == silo && revision > after);
        self.heard(wanted).await.revision()
    }

    /// The silo `silo` leaving after revision `after`.
    async fn left(&mut self, silo: KitPeer, after: u64) -> u64 {
        let wanted = |event: &Presence<KitPeer>| matches!(*event, Presence::Left { silo: at, revision } if at == silo && revision > after);
        self.heard(wanted).await.revision()
    }

    /// The changes of `silo` heard, each once, by revision.
    fn changes(&self, silo: KitPeer) -> Vec<Presence<KitPeer>> {
        let mut changes: Vec<_> = self
            .heard
            .iter()
            .filter(|event| *event.silo() == silo)
            .copied()
            .collect();
        changes.sort_by_key(Presence::revision);
        changes.dedup();
        changes
    }
}

struct Lone {
    binding: Tokio,
    config: SiloConfig,
    claims: Host<KitClaimsApi, Self>,
    directory: Host<Dir, Self>,
    feed: Host<Peers, Self>,
    spawner: Host<SpawnApi<SendTask>, Self>,
}

impl Silo for Lone {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Lone {
    KitClaimsApi => claims,
    Dir => directory,
    Peers => feed,
    SpawnApi<SendTask> => spawner,
});
teatro_silo::tasks!(Lone {
    pinned KitClaims,
    pinned KitDirectory,
    pinned Watcher,
});

async fn ask<M>(client: Client<Lone>, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send> + Send,
    Dir: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

async fn lapse(client: Client<Lone>, peer: KitPeer) {
    let awaiting = client
        .request(&GrainId::<KitClaimsApi>::new(peer), Lapse(peer))
        .await
        .unwrap();
    awaiting.reply().await.unwrap();
}

struct Cluster {
    binding: Tokio,
    silos: Vec<(u8, Member, Running<Lone>)>,
    claims: Option<&'static Lone>,
    seen: Option<UnboundedSender<Presence<KitPeer>>>,
}

impl Cluster {
    fn start() -> Self {
        Self {
            binding: Tokio::new(tokio::runtime::Handle::current()),
            silos: Vec::new(),
            claims: None,
            seen: None,
        }
    }

    /// A cluster whose first silo publishes silo presence to the test.
    fn watched() -> (Self, Feed) {
        let (seen, told) = unbounded_channel();
        let cluster = Self {
            seen: Some(seen),
            ..Self::start()
        };
        let heard = Vec::new();
        (cluster, Feed { told, heard })
    }
}

#[derive(Clone, Copy)]
struct Member {
    me: KitPeer,
    client: Client<Lone>,
}

impl Member {
    async fn ask<M>(&self, msg: M) -> Result<M::Reply, NoReply>
    where
        M: Message<Reply: Send> + Send,
        Dir: Accepts<M>,
    {
        Ok(ask(self.client, msg).await?)
    }
}

impl DirectoryHarness for Cluster {
    type Peer = KitPeer;
    type Member = Member;
    type Binding = Tokio;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    async fn open(&mut self, silo: u8) -> Member {
        self.open_renewing(silo, LEASE, Duration::ZERO).await
    }

    async fn open_renewing(&mut self, silo: u8, lease: Duration, renew_every: Duration) -> Member {
        let me = KitPeer::try_from(self.silos.len() + 1).unwrap();
        let (member, running, joined) = self.join_as(me, silo, lease, renew_every).await;
        joined.unwrap();
        self.silos.push((silo, member, running));
        member
    }

    async fn reopen(&mut self, silo: u8) -> Option<Member> {
        let me = self
            .silos
            .iter()
            .rev()
            .find(|(named, _, _)| *named == silo)?
            .1
            .me;
        let (member, running, joined) = self.join_as(me, silo, LEASE, Duration::ZERO).await;
        joined.ok()?;
        self.silos.push((silo, member, running));
        Some(member)
    }

    async fn lapse(&mut self) {
        let Some(first) = self.claims else { return };
        for (_, member, _) in &self.silos {
            lapse(Client::new(first), member.me).await;
        }
    }

    async fn leases(&mut self) -> Option<usize> {
        let first = self.claims?;
        let asking = self.silos.first()?.1.me;
        let awaiting = Client::new(first)
            .request(&GrainId::<KitClaimsApi>::new(asking), Leases)
            .await
            .unwrap();
        Some(awaiting.reply().await.unwrap())
    }
}

impl Cluster {
    /// Start a silo `me` and join the cluster under the name of `silo`,
    /// with a lease of `lease` renewed every `renew_every`: its directory,
    /// what runs it, and what joining answered.
    async fn join_as(
        &mut self,
        me: KitPeer,
        silo: u8,
        lease: Duration,
        renew_every: Duration,
    ) -> (Member, Running<Lone>, Result<(), NoReply>) {
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let seen = self.seen.take();
        let watched = seen.is_some();
        let claims = self
            .claims
            .and_then(|first| first.claims.share())
            .unwrap_or_else(|| shared::pin_all(&mut boot, config(), KitClaims::default()));
        let silo_host: &'static Lone = Box::leak(Box::new(Lone {
            binding: Tokio::new(tokio::runtime::Handle::current()),
            config: SiloConfig::builder()
                .response_timeout(Duration::from_secs(2))
                .build(),
            claims,
            directory: shared::pin_all(&mut boot, config(), KitDirectory::new(me)),
            feed: shared::pin_all(&mut boot, config(), Watcher { seen }),
            spawner: shared::spawner(&mut boot, config()),
        }));
        let running = boot.start(silo_host).unwrap();
        if watched {
            let publisher = KitPresence::new(me, KitPresenceConfig::builder().build());
            tokio::spawn(publisher.publish(silo_host));
        }
        self.claims.get_or_insert(silo_host);
        let client = Client::new(silo_host);
        let join = Join {
            name: Some(format!("silo-{silo}")),
            lease,
            renew_every,
        };
        let joined = client
            .request(&GrainId::<KitClaimsApi>::new(me), join)
            .await
            .unwrap();
        let joined = joined.reply().await.map_err(NoReply::from);
        (Member { me, client }, running, joined)
    }
}

impl DirectoryMember for Member {
    type Peer = KitPeer;

    fn peer(&self) -> KitPeer {
        self.me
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
    ) -> Result<Result<(), Claimed<KitPeer>>, NoReply> {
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
    ) -> Result<Located<KitPeer>, NoReply> {
        self.ask(Locate::new(interface, version, key.to_vec()))
            .await
    }
}

macro_rules! contract {
    ($($scenario:ident),* $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $scenario() {
            teatro_conformance::directory::$scenario(Cluster::start()).await;
        }
    )*};
}

teatro_conformance::directory_scenarios!(contract);

teatro_conformance::directory_sharing_scenarios!(contract);

/// Silos joining, leaving, lapsing at an operator's hand or with time, and
/// joining again are each published once on the presence topic, with
/// revisions that grow for each silo.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn presence_follows_leases() {
    let (mut cluster, mut feed) = Cluster::watched();
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let joined = feed.joined(right.peer(), 0).await;
    assert_eq!(right.leave().await, Ok(()));
    feed.left(right.peer(), joined).await;
    let joined = feed.joined(left.peer(), 0).await;
    cluster.lapse().await;
    let lapsed = feed.left(left.peer(), joined).await;
    let renewed = left.renew(LEASE).await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
    let joined = feed.joined(left.peer(), lapsed).await;
    assert_eq!(left.renew(Duration::from_millis(50)).await, renewed);
    let expired = feed.left(left.peer(), joined).await;
    let revisions: Vec<u64> = feed
        .changes(left.peer())
        .iter()
        .map(Presence::revision)
        .collect();
    let kinds: Vec<bool> = feed
        .changes(left.peer())
        .iter()
        .map(|change| matches!(change, Presence::Joined { .. }))
        .collect();
    assert_eq!(kinds, [true, false, true, false], "{:?}", feed.heard);
    assert_eq!(revisions.last(), Some(&expired));
    assert_eq!(feed.changes(right.peer()).len(), 2, "{:?}", feed.heard);
}

/// An address that joined is not joined again, even once its lease lapsed:
/// the silo there gets its lease back by renewing. Held of the kit alone, as
/// other directories may admit such a silo.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lapsed_addresses_are_not_joined_again() {
    let mut cluster = Cluster::start();
    let mut first = cluster.open(1).await;
    cluster.lapse().await;
    assert!(
        cluster.reopen(1).await.is_none(),
        "the address joined twice"
    );
    let renewed = first.renew(LEASE).await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leases_lapse_with_time() {
    let mut cluster = Cluster::start();
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let interface = Fingerprint::interface::<KitClaimsApi>();
    let lease = Duration::from_millis(50);
    assert_eq!(left.renew(lease).await, Ok(Ok(Term::OPENING)));
    assert_eq!(
        left.claim(interface, b"k", ClaimNumber(1)).await,
        Ok(Ok(()))
    );
    tokio::time::sleep(lease * 3).await;
    assert_eq!(cluster.leases().await, Some(1));
    assert_eq!(
        right.claim(interface, b"k", ClaimNumber(1)).await,
        Ok(Ok(()))
    );
    assert_eq!(
        left.claim(interface, b"j", ClaimNumber(1)).await,
        Err(NoReply)
    );
    let renewed = left.renew(lease).await;
    assert!(
        matches!(renewed, Ok(Ok(term)) if term != Term::OPENING),
        "{renewed:?}"
    );
    assert_eq!(cluster.leases().await, Some(2));
}
