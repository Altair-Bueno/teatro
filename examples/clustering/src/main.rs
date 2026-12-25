//! One silo of a cluster that hosts the `Hello` grain of `hello-world`, with
//! a prompt to greet it. NATS holds the grains' state, tells which silo holds
//! each grain and carries the messages between silos.

use core::error::Error;
use std::io::Write as _;
use std::io::stdout;

use bytes::Bytes;
use clap::Parser;
use hello_world::Greet;
use hello_world::Greetings;
use hello_world::Hello;
use hello_world::HelloApi;
use teatro::grain::GrainId;
use teatro::system::directory::DirectoryApi;
use teatro::system::link::LinkApi;
use teatro::system::spawn::SpawnApi;
use teatro_nats::directory::DirectoryConfig;
use teatro_nats::directory::NatsDirectory;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::NatsLink;
use teatro_nats::link::NatsListener;
use teatro_nats::link::Peer;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_postcard::Postcard;
use teatro_silo::binding::SendTask;
use teatro_silo::cluster::Cluster;
use teatro_silo::cluster::ClusterConfig;
use teatro_silo::cluster::Joining;
use teatro_silo::cluster::Network;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Stored;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::shared;
use teatro_silo::silo::Client;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_tokio::Tokio;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::BufReader;
use tokio::io::stdin;
use tokio::sync::oneshot;
use tracing::info;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// Run one silo. Start as many as you like, each under a name of its own.
#[derive(Debug, Parser)]
struct Args {
    /// Name of the silo, kept across restarts: a silo started under the name
    /// of one that died takes its place.
    #[arg(long)]
    name: String,
    /// The NATS server, 2.14 or later, with `JetStream`.
    #[arg(long, default_value = "127.0.0.1:4222")]
    nats: String,
}

// What the frames between silos are made of.
enum OverNats {}

impl Cluster for OverNats {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

// What differs from the silo of `hello-world`: it has links to the other
// silos, a directory and its part in the cluster.
struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    // The `Hello` grains, together with the store of their state.
    hellos: Stored<Hello, Self>,
    // Sends messages to the other silos.
    links: Host<LinkApi<Bytes, Peer>, Self>,
    // Knows which silo holds each grain.
    directory: Host<DirectoryApi<Bytes, Peer>, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Tokio;
    // This silo is in a cluster.
    type Cluster = OverNats;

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

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored HelloApi = Hello => hellos,
    LinkApi<Bytes, Peer> => links,
    DirectoryApi<Bytes, Peer> => directory,
});

type Failure = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args = Args::parse();
    print_what_grains_do();

    let nats = async_nats::connect(&args.nats).await?;
    let jetstream = async_nats::jetstream::new(nats.clone());
    let binding = Tokio::current()?;

    // The address of this silo, on which it hears from the others.
    let link = LinkConfig::builder().name(args.name.clone()).build();
    let listener = NatsListener::bind(nats.clone(), &link, teatro_tokio::seed()?).await?;
    let me = listener.me().clone();

    // Shared by all silos: the state of the grains and where each one is.
    let store = NatsStore::open(&jetstream, &binding, Postcard, &StoreConfig::default()).await?;
    let cluster = ClusterConfig::builder().name(args.name.clone()).build();
    let directory = NatsDirectory::open(
        jetstream,
        &me,
        &binding,
        Postcard,
        teatro_tokio::seed()?,
        &cluster,
        &DirectoryConfig::default(),
    )
    .await?;
    // Removes what dead silos left in the directory.
    let upkeep = directory.upkeep();

    let mut boot = Boot::new();
    let hellos = shared::host_stored(&mut boot, StoredConfig::default(), store);
    let link_grain = NatsLink::new(nats, me.clone(), &link);
    let links = shared::pin_all(&mut boot, HostConfig::default(), link_grain);
    let directory = shared::pin_all(&mut boot, HostConfig::default(), directory);
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed()?,
        config: cluster,
        links: links.share().ok_or("the links are hosted here")?,
        directory: directory.share().ok_or("the directory is hosted here")?,
    };
    let network = shared::network(&mut boot, joining);
    let node: &'static Node = Box::leak(Box::new(Node {
        binding,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        hellos,
        links,
        directory,
        network: Some(network),
    }));
    let running = boot.start(node)?;
    tokio::spawn(upkeep.run(node));
    // Serve the other silos until told to stop.
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = tokio::spawn(listener.serve(node, async {
        let _stop_or_gone = stopped.await;
    }));

    prompt(Client::new(node), &args.name).await?;

    // Draining saves every grain here and releases it, so that another silo
    // can take it at once. It answers the others meanwhile.
    let drained = running.drain(DrainConfig::default()).await;
    let _already_stopped = stop.send(());
    serving.await?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!(silo = args.name, "silo drained");
    Ok(())
}

// Teatro tells through `tracing` when a grain activates on this silo and when
// it retires from it: print those, its warnings and what this program logs.
fn print_what_grains_do() {
    let wanted = Targets::new()
        .with_target("clustering", LevelFilter::INFO)
        .with_target("teatro", LevelFilter::WARN)
        .with_target("teatro::grain", LevelFilter::DEBUG);
    let print = tracing_subscriber::fmt::layer()
        .compact()
        .without_time()
        .with_target(false)
        .with_filter(wanted);
    tracing_subscriber::registry().with(print).init();
}

// Read commands until `quit` or the end of the input.
async fn prompt(client: Client<Node>, silo: &str) -> Result<(), Failure> {
    let mut out = stdout();
    writeln!(
        out,
        "{silo}: ready. Type `greet NAME`, `count NAME`, `quit` or `crash`."
    )?;
    let mut lines = BufReader::new(stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let words: Vec<&str> = line.split_whitespace().collect();
        let answer = match *words.as_slice() {
            ["greet", name] => greet(client, name).await,
            ["count", name] => count(client, name).await,
            ["quit"] => break,
            // Ends at once: nothing is drained, as when a process dies.
            ["crash"] => std::process::abort(),
            [] => continue,
            _ => Err("unknown command".into()),
        };
        match answer {
            Ok(answer) => writeln!(out, "{answer}")?,
            Err(error) => writeln!(out, "{silo}: {error}")?,
        }
    }
    Ok(())
}

// The same two calls as in `hello-world`: nothing here says which silo has the
// grain.
async fn greet(client: Client<Node>, name: &str) -> Result<String, Failure> {
    let hello = GrainId::<HelloApi>::new(name.to_owned());
    let pending = client.request(&hello, Greet).await?;
    Ok(pending.reply().await?)
}

async fn count(client: Client<Node>, name: &str) -> Result<String, Failure> {
    let hello = GrainId::<HelloApi>::new(name.to_owned());
    let pending = client.request(&hello, Greetings).await?;
    let count = pending.reply().await?;
    Ok(format!("Greetings received by {name}: {count}"))
}
