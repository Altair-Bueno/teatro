//! The lease watch and the publisher of silo presence run outside of any
//! grain: a panic in them ends the process all the same. Each case runs in a
//! child process.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "the codec panics on purpose, and test fixtures fail loudly"
)]

use core::convert::Infallible;
use core::time::Duration;

use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::TopicApi;
use teatro_etcd::EtcdConfig;
use teatro_etcd::EtcdDirectory;
use teatro_fixtures::Etcd;
use teatro_fixtures::EtcdSetup;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;

/// What the code here panics with.
const PANIC: &str = "a codec panicked on purpose";

/// How long a child process may take, on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

/// Panics while it decodes.
#[derive(Clone)]
struct Panics;

impl Codec for Panics {
    type Error = Infallible;
}

impl<T> Decode<T> for Panics {
    fn decode(&self, _: &[u8]) -> Result<T, Infallible> {
        panic!("{PANIC}");
    }
}

impl<T> Encode<T> for Panics
where
    Postcard: Encode<T>,
{
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Infallible> {
        Ok(Postcard.encode(value, buf).unwrap())
    }
}

/// What a silo's frames would carry.
enum Wire {}

impl Cluster for Wire {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = u32;
}

/// A silo that hosts nothing itself.
struct Bare {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    feed: Host<TopicApi<Silos<u8>>, Self>,
}

impl Silo for Bare {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Wire;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Bare {
    SpawnApi<SendTask> => spawner,
    TopicApi<Silos<u8>> => feed,
});
teatro_silo::tasks!(Bare {});

fn bare() -> &'static Bare {
    let mut boot = Boot::new();
    let silo: &'static Bare = Box::leak(Box::new(Bare {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        feed: shared::host_remote::<TopicApi<Silos<u8>>, _>(&mut boot, HostConfig::default()),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    silo
}

async fn directory(endpoint: &str) -> EtcdDirectory<Vec<u8>, u8, Panics> {
    let config = EtcdConfig::builder()
        .endpoints(vec![endpoint.to_owned()])
        .build();
    Box::pin(EtcdDirectory::connect(
        &7_u8,
        &Tokio::current().unwrap(),
        Panics,
        teatro_tokio::seed().unwrap(),
        &ClusterConfig::default(),
        &config,
    ))
    .await
    .unwrap()
}

/// Watch the silo's lease with a callback that panics, and end the lease as
/// an operator does.
async fn watch(endpoint: &str) {
    let mut directory = directory(endpoint).await;
    let watch = directory.lease_watch();
    let watching = tokio::spawn(watch.run(|| panic!("{PANIC}")));
    let mut operator = etcd_client::Client::connect([endpoint], None)
        .await
        .unwrap();
    let leases = operator.leases().await.unwrap();
    for lease in leases.leases() {
        operator.lease_revoke(lease.id()).await.unwrap();
    }
    let ended = watching.await;
    tell(format_args!("went on {ended:?}"));
}

/// Publish silo presence with a codec that panics.
async fn publish(endpoint: &str) {
    let publisher = directory(endpoint).await.publisher();
    let ended = tokio::spawn(publisher.publish(Client::new(bare()))).await;
    tell(format_args!("went on {ended:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_code_that_panics_outside_of_a_grain_ends_the_process() {
    if let Some(part) = part() {
        let (part, endpoint) = part.split_once(' ').unwrap();
        return match part {
            "watch" => watch(endpoint).await,
            "presence" => publish(endpoint).await,
            unknown => panic!("no part {unknown}"),
        };
    }
    let path = concat!(
        module_path!(),
        "::user_code_that_panics_outside_of_a_grain_ends_the_process"
    );
    let parts = [
        ("watch", "the etcd lease watch"),
        ("presence", "the etcd presence publisher"),
    ];
    let mut wrong = Vec::new();
    for (part, named) in parts {
        let Some(server) = Etcd::start(EtcdSetup::default()).await else {
            return;
        };
        let ended = rerun(path, &format!("{part} {}", server.endpoint()), WITHIN);
        let last = format!("a panic in {named} ends the process");
        let ended_so = ended.aborted() && ended.stderr.contains(PANIC);
        if !ended_so || !ended.stderr.contains(&last) || !ended.told().is_empty() {
            let told = ended.told().join("\n");
            wrong.push((part, ended.status, told, ended.stderr));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
