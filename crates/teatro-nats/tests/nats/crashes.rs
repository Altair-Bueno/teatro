//! The listener and the publisher of silo presence run outside of any grain: a
//! panic in them ends the process all the same. Each case runs in a child
//! process.

use core::convert::Infallible;
use core::future::pending;
use core::time::Duration;

use async_nats::jetstream;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Postcard;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::TopicApi;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_nats::DirectoryConfig;
use teatro_nats::LinkConfig;
use teatro_nats::NatsDirectory;
use teatro_nats::NatsListener;
use teatro_nats::Peer;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Network;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use tokio::task::LocalSet;

use crate::frames::body;
use crate::frames::headers;
use crate::frames::subject;
use crate::server::connect;
use crate::silo::OverNats;
use crate::tally::Read;
use crate::tally::TallyApi;

/// What the codec and the silo here panic with.
const PANIC: &str = "panicked on purpose";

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

/// A silo that hosts nothing itself.
struct Bare {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    feed: Host<TopicApi<Silos<u8>>, Self>,
    /// Whether it panics when asked for its part in a cluster, as it is by
    /// its start and by each frame that arrives.
    panics: bool,
}

impl Silo for Bare {
    type Binding = Tokio;
    type Cluster = OverNats;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        assert!(!self.panics, "{PANIC}");
        None
    }
}

teatro_silo::routes!(Bare {
    SpawnApi<SendTask> => spawner,
    TopicApi<Silos<u8>> => feed,
});

/// A silo that has started, unless it `panics` and so cannot.
fn bare(panics: bool) -> &'static Bare {
    let mut boot = Boot::new();
    let silo: &'static Bare = Box::leak(Box::new(Bare {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        feed: shared::host_remote::<TopicApi<Silos<u8>>, _>(&mut boot, HostConfig::default()),
        panics,
    }));
    assert!(
        panics || boot.start(silo).is_ok(),
        "the binding refused a grain"
    );
    silo
}

/// Listen for a silo that panics, and send the listener a frame.
async fn serve(nats: async_nats::Client) {
    let link = LinkConfig::default();
    let seed = teatro_tokio::seed().unwrap();
    let listener = NatsListener::bind(nats.clone(), &link, seed).await.unwrap();
    let from = Peer {
        name: "from".into(),
        incarnation: 1,
    };
    let subject = subject(listener.me(), &from);
    let serving = tokio::spawn(listener.serve(bare(true), pending()));
    let headers = headers::<TallyApi, Read>("send", 1);
    nats.publish_with_headers(subject, headers, body(&Read {}))
        .await
        .unwrap();
    let ended = serving.await;
    tell(format_args!("went on {ended:?}"));
}

/// Publish silo presence with a codec that panics, on a task of its own or,
/// as a silo on one thread does, on a local one.
async fn publish(nats: async_nats::Client, local: bool) {
    let directory = NatsDirectory::open(
        jetstream::new(nats),
        &7_u8,
        &Tokio::current().unwrap(),
        Panics,
        teatro_tokio::seed().unwrap(),
        &ClusterConfig::default(),
        &DirectoryConfig::default(),
    )
    .await
    .unwrap();
    let publisher = directory.publisher();
    let client = Client::new(bare(false));
    let ended = if local {
        let tasks = LocalSet::new();
        let publishing = tasks.spawn_local(publisher.publish_local(client));
        tasks.run_until(publishing).await
    } else {
        tokio::spawn(publisher.publish(client)).await
    };
    tell(format_args!("went on {ended:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_outside_of_a_grain_ends_the_process() {
    if let Some(part) = part() {
        let (part, address) = part.split_once(' ').unwrap();
        let nats = connect(address).await;
        return match part {
            "listener" => serve(nats).await,
            "presence" => publish(nats, false).await,
            "local-presence" => publish(nats, true).await,
            unknown => panic!("no part {unknown}"),
        };
    }
    let path = concat!(
        module_path!(),
        "::a_panic_outside_of_a_grain_ends_the_process"
    );
    let mut wrong = Vec::new();
    let parts = [
        ("listener", "the NATS listener"),
        ("presence", "the NATS presence publisher"),
        ("local-presence", "the NATS presence publisher"),
    ];
    for (part, named) in parts {
        // A server each: what one child leaves behind would hold up the next.
        let Some(server) = Nats::start(NatsSetup::default()).await else {
            return;
        };
        let ended = rerun(path, &format!("{part} {}", server.address()), WITHIN);
        let last = format!("a panic in {named} ends the process");
        let ended_so = ended.aborted() && ended.stderr.contains(PANIC);
        if !ended_so || !ended.stderr.contains(&last) || !ended.told().is_empty() {
            let told = ended.told().join("\n");
            wrong.push((part, ended.status, told, ended.stderr));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
