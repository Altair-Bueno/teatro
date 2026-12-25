//! What a silo asks of a cluster directory in its normal life, for the
//! directories kept in etcd and in NATS, each against a server of its own on
//! loopback: locating a grain another silo holds, claiming and releasing a
//! grain, and renewing its term while it holds claims. Two silos' directories
//! are asked directly, with no silo around them.

#![expect(clippy::unwrap_used, reason = "benchmarks fail loudly")]

use core::time::Duration;
use std::time::Instant;

use async_nats::jetstream;
use bytes::Bytes;
use criterion::BenchmarkGroup;
use criterion::Criterion;
use criterion::Throughput;
use criterion::measurement::WallTime;
use teatro::Grain;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_bench::BenchConfig;
use teatro_bench::links::TallyApi;
use teatro_bench::on_silo::multi_thread;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsSetup;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::NatsDirectory;
use teatro_postcard::Postcard;
use teatro_silo::ClusterConfig;
use teatro_tokio::Tokio;
use tokio::runtime::Runtime;

type Peer = u8;
type InEtcd = EtcdDirectory<Bytes, Peer, Postcard>;
type InNats = NatsDirectory<Peer, Postcard>;

/// The silo that holds grains and renews its term.
const HOLDER: Peer = 1;
/// The silo that looks for them.
const OTHER: Peer = 2;

/// The first byte of a grain's key, so that the grains of one benchmark are
/// not those of another.
const LOCATED: u8 = 0;
const CHURNED: u8 = 1;
const HELD: u8 = 2;

/// The requests the two directories take with `&mut self` in one and `&self`
/// in the other.
trait Turns {
    async fn renew(&mut self, lease: Duration) -> Result<Result<Term, Superseded>, NoReply>;
    async fn advertise(&mut self, advert: Advertise<Bytes>) -> Result<(), NoReply>;
}

impl Turns for InEtcd {
    async fn renew(&mut self, lease: Duration) -> Result<Result<Term, Superseded>, NoReply> {
        LocalQuery::query(self, Renew { lease }, &mut ()).await
    }

    async fn advertise(&mut self, advert: Advertise<Bytes>) -> Result<(), NoReply> {
        LocalQuery::query(self, advert, &mut ()).await
    }
}

impl Turns for InNats {
    async fn renew(&mut self, lease: Duration) -> Result<Result<Term, Superseded>, NoReply> {
        LocalHandle::handle(self, Renew { lease }, &mut ()).await
    }

    async fn advertise(&mut self, advert: Advertise<Bytes>) -> Result<(), NoReply> {
        LocalHandle::handle(self, advert, &mut ()).await
    }
}

fn interface() -> Fingerprint {
    Fingerprint::interface::<TallyApi>()
}

fn key(of: u8, n: u64) -> Bytes {
    [&[of][..], &n.to_le_bytes()].concat().into()
}

async fn claim<D>(directory: &D, key: Bytes)
where
    D: Grain<Error = NoReply> + LocalQuery<Claim<Bytes, Peer>, ()>,
{
    let claim = Claim::new(interface(), key, ClaimNumber(1));
    let granted: Result<(), Claimed<Peer>> =
        LocalQuery::query(directory, claim, &mut ()).await.unwrap();
    assert_eq!(granted, Ok(()), "the claim was not granted");
}

async fn release<D>(directory: &D, key: Bytes)
where
    D: Grain<Error = NoReply> + LocalQuery<Release<Bytes>, ()>,
{
    let release = Release {
        interface: interface(),
        key,
        number: ClaimNumber(1),
    };
    LocalQuery::query(directory, release, &mut ())
        .await
        .unwrap();
}

async fn held_by_holder<D>(directory: &D, key: Bytes)
where
    D: Grain<Error = NoReply> + LocalQuery<Locate<Bytes, Peer>, ()>,
{
    let locate = Locate::new(interface(), 1, key);
    let found = LocalQuery::query(directory, locate, &mut ()).await.unwrap();
    assert_eq!(
        found,
        Located::At(HOLDER),
        "the grain is not where it was put"
    );
}

/// Both silos have renewed their terms once, as a started silo has, and only
/// `other` advertises the interface: a grain that `holder` did not claim is
/// then located at `other`, never at `holder` by chance.
async fn join<D: Turns>(holder: &mut D, other: &mut D, lease: Duration) {
    for directory in [holder, &mut *other] {
        assert_eq!(directory.renew(lease).await.unwrap(), Ok(Term::OPENING));
    }
    let advert = Advertise {
        interface: interface(),
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Open,
        sharing: Sharing::One,
    };
    other.advertise(advert).await.unwrap();
}

/// The benchmarks of one backend, whose directories of two silos `holder`
/// and `other` are. `stream` is where a renewal writes, when it writes
/// anything that can be counted.
fn backend<D>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    runtime: &Runtime,
    name: &str,
    config: &BenchConfig,
    (mut holder, mut other): (D, D),
    stream: Option<&jetstream::stream::Stream>,
) where
    D: Turns
        + Grain<Error = NoReply>
        + LocalQuery<Claim<Bytes, Peer>, ()>
        + LocalQuery<Release<Bytes>, ()>
        + LocalQuery<Locate<Bytes, Peer>, ()>,
{
    let lease = config.directory_lease;
    runtime.block_on(async {
        join(&mut holder, &mut other, lease).await;
        claim(&holder, key(LOCATED, 0)).await;
    });

    group.bench_function(format!("{name}/locate"), |bencher| {
        bencher.iter_custom(|iters| {
            runtime.block_on(async {
                let started = Instant::now();
                for _ in 0..iters {
                    held_by_holder(&other, key(LOCATED, 0)).await;
                }
                started.elapsed()
            })
        });
    });

    let mut claimed = 0;
    group.bench_function(format!("{name}/claim_release"), |bencher| {
        bencher.iter_custom(|iters| {
            runtime.block_on(async {
                let started = Instant::now();
                for _ in 0..iters {
                    claimed += 1;
                    claim(&holder, key(CHURNED, claimed)).await;
                    release(&holder, key(CHURNED, claimed)).await;
                }
                let elapsed = started.elapsed();
                // Only a released grain is another silo's to claim.
                claim(&other, key(CHURNED, claimed)).await;
                release(&other, key(CHURNED, claimed)).await;
                elapsed
            })
        });
    });

    let mut held = 0;
    for &claims in &config.directory_claims {
        runtime.block_on(async {
            while held < claims {
                claim(&holder, key(HELD, held)).await;
                held += 1;
            }
        });
        group.bench_function(format!("{name}/renew/{claims}_claims"), |bencher| {
            bencher.iter_custom(|iters| {
                runtime.block_on(async {
                    let written = async || {
                        let info = stream?.get_info().await.unwrap();
                        Some(info.state.last_sequence)
                    };
                    let before = written().await;
                    let started = Instant::now();
                    for _ in 0..iters {
                        assert_eq!(holder.renew(lease).await.unwrap(), Ok(Term::OPENING));
                    }
                    let elapsed = started.elapsed();
                    if let (Some(before), Some(after)) = (before, written().await) {
                        assert!(after - before >= iters, "renewals wrote nothing");
                    }
                    for n in [0, claims - 1] {
                        held_by_holder(&other, key(HELD, n)).await;
                    }
                    elapsed
                })
            });
        });
    }
}

fn cluster(silo: Peer, config: &BenchConfig) -> ClusterConfig {
    ClusterConfig::builder()
        .name(format!("silo-{silo}"))
        .lease(config.directory_lease)
        .build()
}

async fn etcd_silo(server: &Etcd, silo: Peer, config: &BenchConfig) -> InEtcd {
    let settings = EtcdConfig::builder()
        .endpoints(vec![server.endpoint().to_owned()])
        .build();
    let binding = Tokio::current().unwrap();
    let cluster = cluster(silo, config);
    let seed = teatro_tokio::seed().unwrap();
    Box::pin(InEtcd::connect(
        &silo, &binding, Postcard, seed, &cluster, &settings,
    ))
    .await
    .unwrap()
}

async fn nats_silo(
    server: &Nats,
    silo: Peer,
    settings: &DirectoryConfig,
    config: &BenchConfig,
) -> InNats {
    let binding = Tokio::current().unwrap();
    let cluster = cluster(silo, config);
    let seed = teatro_tokio::seed().unwrap();
    let jetstream = jetstream::new(server.connect().await);
    InNats::open(
        jetstream, &silo, &binding, Postcard, seed, &cluster, settings,
    )
    .await
    .unwrap()
}

fn directories(criterion: &mut Criterion, config: &BenchConfig) {
    // The servers, and the forwarders through which they are reached, run on
    // a runtime of their own, apart from the threads of the silos.
    let servers = multi_thread(config.fixture_workers.get());
    let runtime = multi_thread(config.workers.get());
    let mut group = criterion.benchmark_group("directory/tokio_multi_thread");
    group.sample_size(config.slow_sample_size);
    group.throughput(Throughput::Elements(1));

    if let Some(server) = servers.block_on(Etcd::start(EtcdSetup::default())) {
        let silos = runtime.block_on(async {
            (
                etcd_silo(&server, HOLDER, config).await,
                etcd_silo(&server, OTHER, config).await,
            )
        });
        backend(&mut group, &runtime, "etcd", config, silos, None);
    }

    if let Some(server) = servers.block_on(Nats::start(NatsSetup::default())) {
        // A silo renews far apart, so each renewal writes; without this,
        // those in the loop would be within `coalesce` of the one before.
        let settings = DirectoryConfig::builder().coalesce(Duration::ZERO).build();
        let (silos, stream) = runtime.block_on(async {
            let silos = (
                nats_silo(&server, HOLDER, &settings, config).await,
                nats_silo(&server, OTHER, &settings, config).await,
            );
            let jetstream = jetstream::new(server.connect().await);
            let stream = jetstream.get_stream(settings.stream.as_ref()).await;
            (silos, stream.unwrap())
        });
        backend(&mut group, &runtime, "nats", config, silos, Some(&stream));
    }
    group.finish();
}

teatro_bench::use_jemalloc!();

fn main() {
    let config = BenchConfig::from_env();
    let mut criterion = config.criterion();
    directories(&mut criterion, &config);
    criterion.final_summary();
}
