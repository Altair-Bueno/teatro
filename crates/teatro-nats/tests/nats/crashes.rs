//! The listener and the publisher of silo presence run outside of any grain: a
//! panic in them ends the process all the same. Each case runs in a child
//! process.

use core::convert::Infallible;
use core::future::pending;
use core::time::Duration;

use async_nats::jetstream;
use rstest::rstest;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::TopicApi;
use teatro_fixtures::Nats;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::NatsListener;
use teatro_nats::link::Peer;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Network;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::io::copy;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::LocalSet;
use tokio::time::sleep;
use tokio::time::timeout;

use crate::frames::body;
use crate::frames::headers;
use crate::frames::subject;
use crate::server::Server;
use crate::server::connect;
use crate::server::nats;
use crate::silo::OverNats;
use crate::tally::Read;
use crate::tally::TallyApi;
use crate::topics::silos;
use crate::topics::silos::Kind;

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
    /// Once closed, the silo panics when asked for its part in a cluster, as
    /// each frame that arrives does.
    calm: mpsc::UnboundedSender<Infallible>,
}

impl Silo for Bare {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = OverNats;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        assert!(!self.calm.is_closed(), "{PANIC}");
        None
    }
}

teatro_silo::routes!(Bare {
    SpawnApi<SendTask> => spawner,
    TopicApi<Silos<u8>> => feed,
});
teatro_silo::tasks!(Bare {});

/// A silo that has started, and what keeps it from panicking.
fn bare() -> (SiloHandle<Bare>, mpsc::UnboundedReceiver<Infallible>) {
    let (calm, keeps_calm) = mpsc::unbounded_channel();
    let mut boot = Boot::new();
    let silo = Bare {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        feed: shared::host_remote::<TopicApi<Silos<u8>>, _>(&mut boot, HostConfig::default()),
        calm,
    };
    let running = boot.start(silo).unwrap();
    (running.handle(), keeps_calm)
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
    let (silo, keeps_calm) = bare();
    drop(keeps_calm);
    let serving = tokio::spawn(listener.serve(silo, pending()));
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
    let (silo, _keeps_calm) = bare();
    let ended = if local {
        let tasks = LocalSet::new();
        let publishing = tasks.spawn_local(publisher.publish_local(Client::new(&silo)));
        tasks.run_until(publishing).await
    } else {
        tokio::spawn(publisher.publish(Client::new(&silo))).await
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

/// When a silo dies while it hands an item out to two subscribers of a type.
#[derive(Debug, Clone, Copy)]
enum Dies {
    BeforeAnyAnswered,
    BetweenTheAnswers,
    /// Both answered, and the server heard of no acknowledgement.
    AfterBothAnswered,
}

/// The next line a client sent, with its payload if it carries a message.
async fn sent(from: &mut BufReader<OwnedReadHalf>) -> Option<Vec<u8>> {
    let mut command = Vec::new();
    let read = from.read_until(b'\n', &mut command).await;
    read.ok().filter(|n| *n > 0)?;
    if command.starts_with(b"PUB ") || command.starts_with(b"HPUB ") {
        let line = String::from_utf8_lossy(&command);
        let len: usize = line.split_whitespace().last()?.parse().unwrap();
        let mut payload = vec![0; len + 2];
        from.read_exact(&mut payload).await.ok()?;
        command.extend(payload);
    }
    Some(command)
}

/// A way to the server at `address` for one connection that loses every
/// acknowledgement, and tells of each.
async fn unacknowledging(address: String) -> (String, mpsc::UnboundedReceiver<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let through = format!("nats://{}", listener.local_addr().unwrap());
    let (lost, losses) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let (inbound, _) = listener.accept().await.unwrap();
        let outbound = TcpStream::connect(address.trim_start_matches("nats://"));
        let (mut from_server, mut to_server) = outbound.await.unwrap().into_split();
        let (from_client, mut to_client) = inbound.into_split();
        tokio::spawn(async move { drop(copy(&mut from_server, &mut to_client).await) });
        let mut from_client = BufReader::new(from_client);
        while let Some(command) = sent(&mut from_client).await {
            let text = String::from_utf8_lossy(&command);
            if text.starts_with("PUB $JS.ACK.") && text.contains("+ACK") {
                let _test_gone = lost.send(());
            } else if to_server.write_all(&command).await.is_err() {
                return;
            }
        }
    });
    (through, losses)
}

/// Run a silo in a runtime of its own that publishes an item and hands it
/// out, and end that runtime on `die`.
fn doomed_paper(address: String, plan: silos::Plan, die: oneshot::Receiver<()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let silo = Box::pin(silos::start(connect(address).await, plan)).await;
        for key in [1, 2] {
            silos::subscribe(&silo.client, Kind::First, key, 1).await;
        }
        assert!(silos::publish(&silo.client, 1, 4).await);
        die.await.unwrap();
    });
    drop(runtime);
}

/// Another silo hands out an item whose silo died while it did.
#[rstest]
#[case::before_any_answered(Dies::BeforeAnyAnswered)]
#[case::between_the_answers(Dies::BetweenTheAnswers)]
#[case::after_both_answered(Dies::AfterBothAnswered)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_outlives_the_silo_that_hands_it_out(
    #[future(awt)] nats: Option<Server>,
    #[case] dies: Dies,
) {
    let Some(server) = nats else { return };
    let (told, mut heard) = mpsc::unbounded_channel();
    let (_open, gate) = silos::gate();
    let mut address = server.address();
    let mut losses = None;
    let held: fn(Kind, u32) -> bool = match dies {
        Dies::BeforeAnyAnswered => |_, _| true,
        Dies::BetweenTheAnswers => |_, key| key == 2,
        Dies::AfterBothAnswered => {
            let (through, lost) = unacknowledging(address).await;
            address = through;
            losses = Some(lost);
            |_, _| false
        }
    };
    let plan = silos::Plan {
        held,
        gate: Some(gate),
        ..silos::Plan::new(1, &told)
    };
    let (kill, die) = oneshot::channel();
    let dying = std::thread::spawn(move || doomed_paper(address, plan, die));
    let both = [(Kind::First, 1, 4), (Kind::First, 2, 4)];
    silos::until_heard(&mut heard, &both).await;
    if matches!(dies, Dies::BetweenTheAnswers) {
        // Nothing tells when the answer of key 1 has been acted on.
        sleep(silos::WAIT * 2).await;
    }
    if let Some(losses) = &mut losses {
        // One for each type of subscriber.
        for _ in 0..2 {
            timeout(WITHIN, losses.recv()).await.unwrap().unwrap();
        }
    }
    kill.send(()).unwrap();
    tokio::task::spawn_blocking(|| dying.join().unwrap())
        .await
        .unwrap();
    let survivor = silos::start(server.connect().await, silos::Plan::new(2, &told)).await;
    let mut again = both.to_vec();
    while !again.is_empty() {
        let next = silos::next(&mut heard).await;
        if next.at == 2 {
            again.retain(|&wanted| wanted != (next.kind, next.key, next.item));
        }
    }
    silos::emptied(&server).await;
    survivor.stop().await;
}
