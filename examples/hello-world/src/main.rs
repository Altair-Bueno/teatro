//! A silo that hosts `Hello` grains, and a client that greets them.

use core::error::Error;

use hello_world::Hello;
use hello_world::HelloApi;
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
use tracing::info;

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
    type Flavor = teatro_silo::binding::Shared;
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
teatro_silo::tasks!(Node {
    virtual Hello,
});

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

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
    for name in ["Alice", "Bob"] {
        // Nobody creates the grain: its key is all it takes to call it.
        let greeting = client.grain::<HelloApi>(name).greet().await?;
        info!(name, greeting, "greeted");
    }

    info!(name = "Alice", times = AT_ONCE, "greeting at once");
    let mut greetings = JoinSet::new();
    for _ in 0..AT_ONCE {
        greetings.spawn(async move { client.grain::<HelloApi>("Alice").greet().await });
    }
    while let Some(greeting) = greetings.join_next().await {
        greeting??;
    }

    for name in ["Alice", "Bob"] {
        let count = client.grain::<HelloApi>(name).greetings().await?;
        info!(name, count, "greetings received");
    }

    // Draining lets every grain finish and save before the program ends.
    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}
