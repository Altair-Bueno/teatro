//! One silo of a cluster that hosts the `Hello` grain of `hello-world`, with
//! a prompt to greet it. NATS holds the grains' state, tells which silo holds
//! each grain and carries the messages between silos.

use core::error::Error;
use std::io::Write as _;
use std::io::stdout;

use clap::Parser;
use hello_world::Hello;
use hello_world::HelloApi;
use teatro_nats::NatsCluster;
use teatro_nats::NatsConfig;
use teatro_nats::store::NatsStore;
use teatro_nats::store::StoreConfig;
use teatro_postcard::Postcard;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::silo::Client;
use teatro_tokio::Tokio;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::BufReader;
use tokio::io::stdin;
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

teatro_silo::silo! {
    // What differs from the silo of `hello-world`: it is in a cluster on NATS,
    // and so is the store of the grains' state.
    struct Node on Tokio in NatsCluster<Postcard> {
        hellos: stored HelloApi => Hello in NatsStore<Postcard>,
    }
}

type Failure = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args = Args::parse();
    print_what_grains_do();

    let nats = async_nats::connect(&args.nats).await?;
    let jetstream = async_nats::jetstream::new(nats.clone());
    let binding = Tokio::current()?;

    // Shared by all silos: the state of the grains, and where each one is.
    let store = NatsStore::open(&jetstream, &binding, Postcard, &StoreConfig::default()).await?;
    let config = NatsConfig::builder().name(args.name.clone()).build();
    let cluster =
        teatro_nats::join(nats, &binding, Postcard, teatro_tokio::seed()?, config).await?;

    let node = Node {
        cluster,
        hellos: Stored::new(store),
    };
    let running = node.start(binding)?;

    let ran = prompt(running.client(), &args.name).await;

    // Draining saves every grain here and releases it, so that another silo
    // can take it at once. It answers the others until that is done.
    let drained = running.drain(DrainConfig::default()).await;
    ran?;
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
async fn prompt(client: Client<SiloOf<Node>>, silo: &str) -> Result<(), Failure> {
    let mut out = stdout();
    writeln!(
        out,
        "{silo}: ready. Type `greet NAME`, `count NAME`, `quit` or `crash`."
    )?;
    let mut lines = BufReader::new(stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let words: Vec<&str> = line.split_whitespace().collect();
        let answer = match *words.as_slice() {
            // The same two calls as in `hello-world`: nothing here says which
            // silo has the grain.
            ["greet", name] => client
                .grain::<HelloApi>(name)
                .greet()
                .await
                .map_err(Failure::from),
            ["count", name] => client
                .grain::<HelloApi>(name)
                .greetings()
                .await
                .map(|count| format!("Greetings received by {name}: {count}"))
                .map_err(Failure::from),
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
