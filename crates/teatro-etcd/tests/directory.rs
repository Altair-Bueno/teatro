//! The directory kept in etcd, held to the contract of every directory.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::time::Duration;

use rstest::rstest;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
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
use teatro::testing::Shared;
use teatro::testing::Stage;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd;
use teatro_fixtures::etcd;
use teatro_silo::ClusterConfig;
use teatro_silo::conformance::directory::DirectoryHarness;
use teatro_silo::conformance::directory::DirectoryMember;
use teatro_silo::conformance::directory::LEASE;
use teatro_tokio::Tokio;

#[derive(Debug, Clone, Copy, Default)]
struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

type Directory = EtcdDirectory<Vec<u8>, u8, Postcard>;

/// Silos sharing a directory on a private etcd.
struct Cluster {
    server: Etcd,
    incarnations: u8,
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

    async fn open(&mut self, silo: u8) -> Member {
        self.incarnations += 1;
        let me = self.incarnations;
        let config = EtcdConfig::builder()
            .endpoints(vec![self.server.endpoint().to_owned()])
            .build();
        let directory = Box::pin(Directory::connect(
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::entropy,
            &ClusterConfig::builder()
                .name(format!("silo-{silo}"))
                .build(),
            &config,
        ))
        .await
        .unwrap();
        Member {
            me,
            directory: Stage::with(directory, ()),
        }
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
            let cluster = Cluster {
                server,
                incarnations: 0,
            };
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
    let mut cluster = Cluster {
        server,
        incarnations: 0,
    };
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
    let mut cluster = Cluster {
        server,
        incarnations: 0,
    };
    let mut left = cluster.open(1).await;
    let tallies = Fingerprint::from(7);
    cluster.lapse().await;
    let advertised = left.advertise(tallies, 1, Eligible::AnyKey, LEASE).await;
    assert_eq!(advertised, Err(NoReply));
    assert_eq!(left.renew(LEASE).await, Ok(Err(Lapsed)));
}
