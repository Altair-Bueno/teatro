//! The listener, the firings and the publisher of silo presence run outside
//! of any grain: a panic in them ends the process all the same. Each case runs
//! in a child process.

use core::convert::Infallible;
use core::future::pending;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use teatro::Anywhere;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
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
use teatro_nats::Known;
use teatro_nats::LinkConfig;
use teatro_nats::NatsDirectory;
use teatro_nats::NatsListener;
use teatro_nats::ReminderConfig;
use teatro_nats::SendDelivery;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use tokio::task::LocalSet;

use crate::server::connect;
use crate::silo::OverNats;

/// What the codecs here panic with.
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

/// A key that panics while it is decoded.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
struct Fragile;

impl<'de> Deserialize<'de> for Fragile {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        panic!("{PANIC}");
    }
}

#[teatro::interface(
    name = "nats.crashes.fragile",
    version = 1,
    key = Fragile,
    placement = Anywhere,
    derive(Debug, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait FragileApi {
    fn poke();
}

/// A silo that hosts nothing itself.
struct Bare {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    fragile: Host<FragileApi, Self>,
    feed: Host<TopicApi<Silos<u8>>, Self>,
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
}

teatro_silo::routes!(Bare {
    SpawnApi<SendTask> => spawner,
    FragileApi => fragile,
    TopicApi<Silos<u8>> => feed,
});

fn bare() -> &'static Bare {
    let mut boot = Boot::new();
    let silo: &'static Bare = Box::leak(Box::new(Bare {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        fragile: shared::host_remote::<FragileApi, _>(&mut boot, HostConfig::default()),
        feed: shared::host_remote::<TopicApi<Silos<u8>>, _>(&mut boot, HostConfig::default()),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    silo
}

/// Listen with a codec that panics, and send the listener a frame.
async fn serve(nats: async_nats::Client) {
    let link = LinkConfig::default();
    let seed = teatro_tokio::seed().unwrap();
    let listener = NatsListener::bind(nats.clone(), Panics, &link, seed)
        .await
        .unwrap();
    let me = listener.me();
    let frames = format!("{}.{}.{:016x}.from.0", link.prefix, me.name, me.incarnation);
    let serving = tokio::spawn(listener.serve(bare(), pending()));
    nats.publish(frames, "a frame".into()).await.unwrap();
    let ended = serving.await;
    tell(format_args!("went on {ended:?}"));
}

/// Deliver firings, one of which is for a grain whose key panics.
async fn fire(nats: async_nats::Client) {
    let jetstream = jetstream::new(nats);
    let settings = ReminderConfig::default();
    let known = Known::<FragileApi, Bare, SendDelivery>::default().knowing::<Poke, _>();
    let (_reminders, firings) =
        teatro_nats::reminders(jetstream.clone(), Postcard, known, &settings)
            .await
            .unwrap();
    let due = format!(
        "{}.due.{:016x}.k00.{:016x}",
        settings.prefix,
        Fingerprint::interface::<FragileApi>().get(),
        0
    );
    let mut headers = HeaderMap::new();
    let message = Fingerprint::message::<Poke>().get();
    headers.insert("Teatro-Message", format!("{message:016x}").as_str());
    jetstream
        .publish_with_headers(due, headers, "".into())
        .await
        .unwrap()
        .await
        .unwrap();
    let ended = tokio::spawn(firings.run(bare(), pending())).await;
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
    let client = Client::new(bare());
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
async fn a_codec_that_panics_outside_of_a_grain_ends_the_process() {
    if let Some(part) = part() {
        let (part, address) = part.split_once(' ').unwrap();
        let nats = connect(address).await;
        return match part {
            "listener" => serve(nats).await,
            "firings" => fire(nats).await,
            "presence" => publish(nats, false).await,
            "local-presence" => publish(nats, true).await,
            unknown => panic!("no part {unknown}"),
        };
    }
    let path = concat!(
        module_path!(),
        "::a_codec_that_panics_outside_of_a_grain_ends_the_process"
    );
    let mut wrong = Vec::new();
    let parts = [
        ("listener", "the NATS listener"),
        ("firings", "the NATS firings"),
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
