//! The `Hello` grain of `hello-world` on a silo of embassy, and a client that
//! greets it. All of it is `no_std`, as on a microcontroller: whoever calls
//! [`run`] brings the executor and, to see what the grains answer, a `tracing`
//! subscriber.
#![no_std]

extern crate alloc;

use alloc::boxed::Box;
use core::error::Error;

use futures_util::future::try_join_all;
use hello_world::Hello;
use hello_world::HelloApi;
use teatro_embassy::Embassy;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::silo::Client;
use teatro_silo::store::MemoryStores;
use tracing::info;

// How many greetings are sent without waiting for one another. All of them are
// held in memory at once, so a board has less room for them than a computer.
const AT_ONCE: u32 = 100;

teatro_silo::silo! {
    // The silo, as in `hello-world`. What differs is the binding, whose grains
    // never change thread.
    struct Node on Embassy {
        hellos: stored HelloApi => Hello in MemoryStores,
    }
}

/// Start a silo on `binding`, greet its grains, log what they answer and drain
/// the silo, after a greeting that failed too.
///
/// The silo only makes progress while the [`Tasks`](teatro_embassy::Tasks)
/// that came with `binding` are driven, by another embassy task.
///
/// # Errors
///
/// When the silo does not start or drain cleanly, or a grain does not answer.
pub async fn run(binding: Embassy) -> Result<(), Box<dyn Error>> {
    let node = Node {
        hellos: Stored::new(MemoryStores),
    };
    let running = node.start(binding)?;

    let greeted = greet(&running.client()).await;

    let drained = running.drain(DrainConfig::default()).await;
    greeted?;
    if !drained.is_clean() {
        return Err(alloc::format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

// Greet some grains, and ask them how often they were greeted.
async fn greet(client: &Client<SiloOf<Node>>) -> Result<(), Box<dyn Error>> {
    for name in ["Alice", "Bob"] {
        let greeting = client.grain::<HelloApi>(name).greet().await?;
        info!(name, greeting, "greeted");
    }

    info!(name = "Alice", times = AT_ONCE, "greeting at once");
    // Where `hello-world` spawns a task for each greeting, all of them run
    // here as futures of this one task: embassy cannot spawn them.
    let greetings =
        (0..AT_ONCE).map(|_| async move { client.grain::<HelloApi>("Alice").greet().await });
    try_join_all(greetings).await?;

    for name in ["Alice", "Bob"] {
        let count = client.grain::<HelloApi>(name).greetings().await?;
        info!(name, count, "greetings received");
    }
    Ok(())
}
