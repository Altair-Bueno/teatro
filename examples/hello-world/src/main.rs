//! A silo that hosts `Hello` grains, and a client that greets them.

use core::error::Error;

use hello_world::Hello;
use hello_world::HelloApi;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::silo::Client;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::task::JoinSet;
use tracing::info;

// How many greetings are sent without waiting for one another.
const AT_ONCE: u32 = 1000;

teatro_silo::silo! {
    // The silo: the process that hosts grains. It runs their turns on tokio.
    struct Node on Tokio {
        // The `Hello` grains, and the store of their state: here, memory.
        hellos: stored HelloApi => Hello in MemoryStores,
    }
}

type Failure = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Failure> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let node = Node {
        hellos: Stored::new(MemoryStores),
    };
    let running = node.start(Tokio::current()?)?;

    let ran = run(running.client()).await;

    // Draining lets every grain finish and save before the program ends, after
    // a greeting that failed too.
    let drained = running.drain(DrainConfig::default()).await;
    ran?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

// Greet some grains, and ask them how often they were greeted.
async fn run(client: Client<SiloOf<Node>>) -> Result<(), Failure> {
    for name in ["Alice", "Bob"] {
        // Nobody creates the grain: its key is all it takes to call it.
        let greeting = client.grain::<HelloApi>(name).greet().await?;
        info!(name, greeting, "greeted");
    }

    info!(name = "Alice", times = AT_ONCE, "greeting at once");
    let mut greetings = JoinSet::new();
    for _ in 0..AT_ONCE {
        let client = client.clone();
        greetings.spawn(async move { client.grain::<HelloApi>("Alice").greet().await });
    }
    while let Some(greeting) = greetings.join_next().await {
        greeting??;
    }

    for name in ["Alice", "Bob"] {
        let count = client.grain::<HelloApi>(name).greetings().await?;
        info!(name, count, "greetings received");
    }
    Ok(())
}
