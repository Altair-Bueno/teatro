//! Two silos of one runtime joined by the in-memory links of the conformance
//! kit, frames encoded with postcard, and a directory both share: the cost
//! of a message that crosses a link, against one that does not.

#![expect(
    missing_docs,
    missing_debug_implementations,
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    reason = "fixtures that fail loudly, with grains the interface macro generates"
)]

use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;
use std::time::Instant;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Receive;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;

use crate::BenchConfig;

pub const LEFT: KitPeer = 1;
pub const RIGHT: KitPeer = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.cluster.bump", reply = u32)]
pub struct Bump(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.cluster.read", reply = (u32, u32))]
pub struct Read;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "bench.cluster.echo", reply = Vec<u8>)]
pub struct Echo(pub Vec<u8>);

#[teatro::interface(
    name = "bench.cluster.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
pub trait TallyApi {
    #[accepts]
    fn bump(_: Bump);
    #[accepts]
    #[query]
    fn read(_: Read);
    #[accepts]
    #[query]
    fn echo(_: Echo);
}

#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub struct Tally {
    count: u32,
    activations: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C> Handle<Bump, C> for Tally {
    fn handle(&mut self, Bump(by): Bump, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.count += by;
        ready(Ok(self.count))
    }
}

impl<C> Handle<Activated, C> for Tally {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

impl<C> Query<Read, C> for Tally {
    fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        ready(Ok((self.count, self.activations)))
    }
}

impl<C> Query<Echo, C> for Tally {
    fn query(
        &self,
        Echo(bytes): Echo,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<u8>, NoReply>> {
        ready(Ok(bytes))
    }
}

pub enum PoolCluster {}

impl Cluster for PoolCluster {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

pub struct Pool {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self, <Tally as Interfaces>::Mailbox>,
    store: Host<StoreApi<Tally>, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Pool {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = PoolCluster;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(Pool {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    KitClaimsApi => claims,
});
teatro_silo::tasks!(Pool {
    virtual Tally,
    pinned KitClaims,
    pinned KitLink<Tokio>,
    pinned KitDirectory,
});

type Receipt = teatro_conformance::KitReceipt<Tokio>;
type Frames = <TokioChannels as Channels>::Sender<(Receive<Vec<u8>, KitPeer>, Receipt)>;
type Inbox = <TokioChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, Receipt)>;

fn member(
    binding: Tokio,
    me: KitPeer,
    hosts: bool,
    shared_with: Option<&Pool>,
    peers: Vec<(KitPeer, Frames)>,
    response_timeout: Duration,
) -> (Pool, Boot<Pool>) {
    let mut boot = Boot::new();
    let config = || HostConfig::builder().location_ttl(None).build();
    let store = shared_with
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), MemoryStore::<Tally>::default()));
    let claims = shared_with
        .and_then(|other| other.claims.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), KitClaims::default()));
    let links = shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, config(), KitDirectory::new(me));
    let tallies = if hosts {
        shared::host_virtual::<Tally, _>(&mut boot, config())
    } else {
        shared::host_remote::<TallyApi, _>(&mut boot, config())
    };
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_silo::Seed::from_bytes([0x5e; 16]).child(u64::from(me)),
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining);
    let silo = Pool {
        binding,
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        claims,
        network: Some(network),
    };
    (silo, boot)
}

fn read_frames(runtime: &tokio::runtime::Runtime, silo: &SiloHandle<Pool>, mut frames: Inbox) {
    let silo = silo.clone();
    runtime.spawn(async move {
        while let Some((Receive { from, frame }, receipt)) =
            poll_fn(|cx| TokioChannels::poll_recv(&mut frames, cx)).await
        {
            let client = Client::new(&silo);
            tokio::spawn(async move {
                let taken = client.receive(from, frame).await;
                let _sender_gone = TokioChannels::try_send(&receipt, taken.map(|()| None));
            });
        }
    });
}

pub async fn advertised(client: &Client<Pool>, config: &BenchConfig) -> bool {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &0, &mut buf).unwrap();
    let key = buf[..written].to_vec();
    let started = Instant::now();
    while started.elapsed() < config.poll_timeout {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, key.clone());
        let found = match client
            .request(&GrainId::<KitClaimsApi>::new(LEFT), locate)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        if matches!(found, Ok(Located::At(_))) {
            return true;
        }
        tokio::time::sleep(config.poll_every).await;
    }
    false
}

pub async fn bump(client: &Client<Pool>, key: u32, by: u32) -> u32 {
    let asked = client
        .request(&GrainId::<TallyApi>::new(key), Bump(by))
        .await
        .unwrap();
    asked.reply().await.unwrap()
}

pub async fn read(client: &Client<Pool>, key: u32) -> (u32, u32) {
    let asked = client
        .request(&GrainId::<TallyApi>::new(key), Read)
        .await
        .unwrap();
    asked.reply().await.unwrap()
}

pub async fn echo(client: &Client<Pool>, key: u32, payload: &[u8]) {
    let asked = client
        .request(&GrainId::<TallyApi>::new(key), Echo(payload.to_vec()))
        .await
        .unwrap();
    assert_eq!(asked.reply().await.as_deref(), Ok(payload));
}

pub async fn counted(
    client: &Client<Pool>,
    key: u32,
    expected: u32,
    every: Duration,
    within: Duration,
) {
    let started = Instant::now();
    while started.elapsed() < within {
        if read(client, key).await.0 == expected {
            return;
        }
        tokio::time::sleep(every).await;
    }
    assert_eq!(
        read(client, key).await.0,
        expected,
        "one-way messages were lost"
    );
}

pub fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|n| u8::try_from(n % 251).unwrap()).collect()
}

pub struct Links {
    pub runtime: tokio::runtime::Runtime,
    pub remote: Client<Pool>,
    pub on_silo: Client<Pool>,
    _left: teatro_silo::Running<Pool>,
    _right: teatro_silo::Running<Pool>,
}

impl Links {
    pub fn start(config: &BenchConfig) -> Self {
        let runtime = crate::on_silo::multi_thread(config.workers.get());
        let binding = Tokio::new(runtime.handle().clone());
        let (to_left, left_frames) = TokioChannels::channel(Capacity::Unbounded);
        let (to_right, right_frames) = TokioChannels::channel(Capacity::Unbounded);
        let peers = || vec![(LEFT, to_left.clone()), (RIGHT, to_right.clone())];
        let (left, left_boot) = member(
            binding.clone(),
            LEFT,
            false,
            None,
            peers(),
            config.response_timeout,
        );
        let (right, right_boot) = member(
            binding,
            RIGHT,
            true,
            Some(&left),
            peers(),
            config.response_timeout,
        );
        let left_running = left_boot.start(left).unwrap();
        let right_running = right_boot.start(right).unwrap();
        read_frames(&runtime, &left_running.handle(), left_frames);
        read_frames(&runtime, &right_running.handle(), right_frames);
        let remote = left_running.client();
        let on_silo = right_running.client();
        assert!(
            runtime.block_on(advertised(&remote, config)),
            "no silo advertised tallies"
        );
        runtime.block_on(async {
            assert_eq!(bump(&remote, 0, 1).await, 1);
            assert_eq!(bump(&on_silo, 0, 1).await, 2);
            assert_eq!(read(&remote, 0).await, read(&on_silo, 0).await);
        });
        Self {
            runtime,
            remote,
            on_silo,
            _left: left_running,
            _right: right_running,
        }
    }
}

impl Links {
    pub fn inside<F>(&self, task: impl FnOnce(Client<Pool>) -> F) -> F::Output
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let task = self.runtime.spawn(task(self.remote.clone()));
        self.runtime.block_on(task).unwrap()
    }
}
