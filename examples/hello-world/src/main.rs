//! A silo that hosts `Hello` grains, and a client that greets them.

use core::error::Error;
use std::io::Write as _;
use std::io::stdout;

use hello_world::Greet;
use hello_world::Greetings;
use hello_world::Hello;
use hello_world::HelloApi;
use teatro::grain::GrainId;
use teatro::system::spawn::SpawnApi;
use teatro_silo::binding::SendTask;
use teatro_silo::cluster::Standalone;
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
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::task::JoinSet;

// How many greetings are sent without waiting for one another.
const AT_ONCE: u32 = 1000;

// The silo: the process that hosts grains. It runs their turns on tokio and
// holds one host for each interface it serves.
struct Node {
    binding: Tokio,
    config: SiloConfig,
    // Starts the tasks that activations run in.
    spawner: Host<SpawnApi<SendTask>, Self>,
    // The `Hello` grains, together with the store of their state.
    hellos: Stored<Hello, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    // This silo is on its own, without a cluster.
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

// Which field serves which interface.
teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored HelloApi = Hello => hellos,
});

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut boot = Boot::new();
    // A silo lives as long as the program, so it is leaked on purpose.
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::current()?,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        hellos: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
    }));
    let running = boot.start(node)?;

    let client = Client::new(node);
    let mut out = stdout();
    writeln!(out, "{}", greet(client, "Alice").await?)?;
    writeln!(out, "{}", greet(client, "Bob").await?)?;

    writeln!(out, "Greeting Alice {AT_ONCE} times at once...")?;
    let mut greetings = JoinSet::new();
    for _ in 0..AT_ONCE {
        greetings.spawn(greet(client, "Alice"));
    }
    while let Some(greeting) = greetings.join_next().await {
        greeting??;
    }

    for name in ["Alice", "Bob"] {
        let count = count(client, name).await?;
        writeln!(out, "Greetings received by {name}: {count}")?;
    }

    // Draining lets every grain finish and save before the program ends.
    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    writeln!(out, "Silo drained.")?;
    Ok(())
}

async fn greet(client: Client<Node>, name: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    // Nobody creates the grain: its id is all it takes to send to it.
    let hello = GrainId::<HelloApi>::new(name.to_owned());
    // The first await hands the message over, the second waits for the reply.
    let pending = client.request(&hello, Greet).await?;
    Ok(pending.reply().await?)
}

async fn count(client: Client<Node>, name: &str) -> Result<u64, Box<dyn Error + Send + Sync>> {
    let hello = GrainId::<HelloApi>::new(name.to_owned());
    let pending = client.request(&hello, Greetings).await?;
    Ok(pending.reply().await?)
}
