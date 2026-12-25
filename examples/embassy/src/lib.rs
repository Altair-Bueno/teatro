//! The `Hello` grain of `hello-world` on a silo of embassy, and a client that
//! greets it. All of it is `no_std`, as on a microcontroller: whoever calls
//! [`run`] brings the executor and, to see what the grains answer, a `tracing`
//! subscriber.
#![no_std]

extern crate alloc;

use alloc::borrow::ToOwned as _;
use alloc::boxed::Box;
use alloc::string::String;
use core::error::Error;

use futures_util::future::try_join_all;
use hello_world::Greet;
use hello_world::Greetings;
use hello_world::Hello;
use hello_world::HelloApi;
use teatro::grain::GrainId;
use teatro::system::spawn::SpawnApi;
use teatro_embassy::Embassy;
use teatro_silo::binding::LocalTask;
use teatro_silo::cluster::Standalone;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Stored;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::local;
use teatro_silo::silo::Client;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_silo::store::MemoryStores;
use tracing::info;

// How many greetings are sent without waiting for one another. All of them are
// held in memory at once, so a board has less room for them than a computer.
const AT_ONCE: u32 = 100;

// The silo, as in `hello-world`. What differs is the binding, and that tasks
// and hosts are the `local` ones, whose grains never change thread.
struct Node {
    binding: Embassy,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    hellos: Stored<Hello, Self>,
}

impl Silo for Node {
    type Binding = Embassy;
    type Cluster = Standalone;

    fn binding(&self) -> &Embassy {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<LocalTask> => spawner,
    stored HelloApi = Hello => hellos,
});

/// Start a silo on `binding`, greet its grains, log what they answer and drain
/// the silo.
///
/// The silo only makes progress while the [`Tasks`](teatro_embassy::Tasks)
/// that came with `binding` are driven, by another embassy task.
///
/// # Errors
///
/// When the silo does not start or drain cleanly, or a grain does not answer.
pub async fn run(binding: Embassy) -> Result<(), Box<dyn Error>> {
    let mut boot = Boot::new();
    // A silo lives as long as the program, so it is leaked on purpose.
    let node: &'static Node = Box::leak(Box::new(Node {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, HostConfig::default()),
        hellos: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
    }));
    let running = boot.start(node)?;

    let client = Client::new(node);
    for name in ["Alice", "Bob"] {
        let greeting = greet(client, name).await?;
        info!(name, greeting, "greeted");
    }

    info!(name = "Alice", times = AT_ONCE, "greeting at once");
    // Where `hello-world` spawns a task for each greeting, all of them run
    // here as futures of this one task: embassy cannot spawn them.
    try_join_all((0..AT_ONCE).map(|_| greet(client, "Alice"))).await?;

    for name in ["Alice", "Bob"] {
        let count = count(client, name).await?;
        info!(name, count, "greetings received");
    }

    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(alloc::format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

async fn greet(client: Client<Node>, name: &str) -> Result<String, Box<dyn Error>> {
    let hello = GrainId::<HelloApi>::new(name.to_owned());
    // `request_local`, where `hello-world` has `request`: the future it
    // returns stays on this thread.
    let pending = client.request_local(&hello, Greet).await?;
    Ok(pending.reply().await?)
}

async fn count(client: Client<Node>, name: &str) -> Result<u64, Box<dyn Error>> {
    let hello = GrainId::<HelloApi>::new(name.to_owned());
    let pending = client.request_local(&hello, Greetings).await?;
    Ok(pending.reply().await?)
}
