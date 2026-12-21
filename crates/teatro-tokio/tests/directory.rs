//! The in-memory directory of the conformance suite, asked through a silo
//! and held to the contract of every directory.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::time::Duration;

use teatro::Accepts;
use teatro::GrainId;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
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
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::conformance::Join;
use teatro_silo::conformance::KitClaims;
use teatro_silo::conformance::KitClaimsApi;
use teatro_silo::conformance::KitDirectory;
use teatro_silo::conformance::KitPeer;
use teatro_silo::conformance::Lapse;
use teatro_silo::conformance::Leases;
use teatro_silo::conformance::directory::DirectoryHarness;
use teatro_silo::conformance::directory::DirectoryMember;
use teatro_silo::conformance::directory::LEASE;
use teatro_silo::shared;
use teatro_tokio::Tokio;

type Dir = DirectoryApi<Vec<u8>, KitPeer>;

struct Lone {
    binding: Tokio,
    config: SiloConfig,
    claims: Host<KitClaimsApi, Self>,
    directory: Host<Dir, Self>,
}

impl Silo for Lone {
    type Binding = Tokio;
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
});

async fn ask<M>(client: Client<Lone>, msg: M) -> Result<M::Reply, NoReply>
where
    M: Message<Reply: Send> + Send,
    Dir: Accepts<M>,
{
    let awaiting = client
        .request(&GrainId::<Dir>::new(()), msg)
        .await
        .map_err(|_| NoReply)?;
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
}

impl Cluster {
    fn start() -> Self {
        Self {
            binding: Tokio::new(tokio::runtime::Handle::current()),
            silos: Vec::new(),
            claims: None,
        }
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
        ask(self.client, msg).await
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
        let mut boot = Boot::new();
        let config = HostConfig::default;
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
        }));
        let running = boot.start(silo_host).unwrap();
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
        joined.reply().await.unwrap();
        self.silos.push((silo, Member { me, client }, running));
        Member { me, client }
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

impl DirectoryMember for Member {
    type Peer = KitPeer;

    fn peer(&self) -> KitPeer {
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
    ) -> Result<Result<(), Claimed<KitPeer>>, NoReply> {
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
    ) -> Result<Option<KitPeer>, NoReply> {
        self.ask(Locate::new(interface, version, key.to_vec()))
            .await
    }
}

macro_rules! contract {
    ($($scenario:ident),* $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $scenario() {
            teatro_silo::conformance::directory::$scenario(Cluster::start()).await;
        }
    )*};
}

teatro_silo::directory_scenarios!(contract);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn leases_lapse_with_time() {
    let mut cluster = Cluster::start();
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let interface = Fingerprint::interface::<KitClaimsApi>();
    let lease = Duration::from_millis(50);
    assert_eq!(left.renew(lease).await, Ok(Ok(())));
    assert_eq!(left.claim(interface, b"k").await, Ok(Ok(())));
    tokio::time::sleep(lease * 3).await;
    assert_eq!(cluster.leases().await, Some(1));
    assert_eq!(right.claim(interface, b"k").await, Ok(Ok(())));
    assert_eq!(left.claim(interface, b"j").await, Err(NoReply));
    assert_eq!(left.renew(lease).await, Ok(Err(Lapsed)));
    assert_eq!(cluster.leases().await, Some(2));
}
