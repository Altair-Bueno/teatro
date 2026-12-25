//! A silo that hosts the three hashers, and a client that sends each the same
//! batch while it keeps asking the small grain.

use core::error::Error;
use core::future::Future;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::thread::available_parallelism;
use std::time::Instant;

use duplicate::duplicate_item;
use hashing::Digest;
use hashing::Hashed;
use hashing::PooledHasher;
use hashing::PooledHasherApi;
use hashing::Pulse;
use hashing::PulseApi;
use hashing::ROUNDS;
use hashing::StatelessHasher;
use hashing::StatelessHasherApi;
use hashing::VirtualHasher;
use hashing::VirtualHasherApi;
use hashing::most_at_once;
use hashing::slow_hash;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Blocking;
use teatro_silo::part::Pinned;
use teatro_silo::part::Pool;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stateless;
use teatro_silo::part::Stored;
use teatro_silo::silo::Client;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::task::JoinSet;
use tracing::info;

// How many hashes each of the three is asked for, all at once.
const BATCH: u32 = 64;

type Failure = Box<dyn Error + Send + Sync>;

teatro_silo::silo! {
    struct Node on Tokio {
        // Runs the hashing of all of them.
        blocking: blocking,
        // The three ways of hosting a hasher.
        virtual_hasher: stored VirtualHasherApi => VirtualHasher in MemoryStores,
        stateless_hashers: stateless StatelessHasherApi => StatelessHasher,
        pooled_hashers: pool PooledHasherApi => PooledHasher,
        pulse: pinned PulseApi => Pulse,
    }
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let cores = available_parallelism()?;
    // The silo runs as much blocking work at once as there are cores: more
    // could not hash any faster. The pooled hasher gets half as many members,
    // so that its own limit shows.
    let members = NonZeroUsize::new(cores.get() / 2).unwrap_or(NonZeroUsize::MIN);

    let node = Node {
        blocking: Blocking::new(cores),
        virtual_hasher: Stored::new(MemoryStores),
        stateless_hashers: Stateless::default(),
        pooled_hashers: Pool::new(members, [()]),
        pulse: Pinned::new(Pulse),
    };
    let running = node.start(Tokio::current()?)?;

    let asked = Instant::now();
    let _digest = slow_hash("warm-up");
    info!(
        took_ms = asked.elapsed().as_millis(),
        rounds = ROUNDS,
        "one hash"
    );
    info!(cores, blocking = cores, members, "silo started");

    let ran = run(&running.client()).await;

    let drained = running.drain(DrainConfig::default()).await;
    ran?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

// Send the batch to each of the three hashers in turn.
async fn run(client: &Client<SiloOf<Node>>) -> Result<(), Failure> {
    info!(hashes = BATCH, "asking each of the three at once");
    measure(client, "one virtual grain", ask_virtual).await?;
    measure(client, "stateless grains", ask_stateless).await?;
    measure(client, "pool", ask_pool).await
}

// One request to each of the three hashers. Their code is the same: only the
// interface differs, and with it the grain that answers.
#[duplicate_item(
    ask             Api;
    [ask_virtual]   [VirtualHasherApi];
    [ask_stateless] [StatelessHasherApi];
    [ask_pool]      [PooledHasherApi];
)]
async fn ask(client: Client<SiloOf<Node>>, data: String) -> Result<Hashed, Failure> {
    // The first await hands the message over, the second waits for the reply.
    let pending = client.grain::<Api>(()).request(Digest { data }).await?;
    Ok(pending.await?)
}

// Send the batch through `ask`, keep asking the small grain until every hash
// is back, and log what was measured.
async fn measure<F>(
    client: &Client<SiloOf<Node>>,
    label: &str,
    ask: impl Fn(Client<SiloOf<Node>>, String) -> F,
) -> Result<(), Failure>
where
    F: Future<Output = Result<Hashed, Failure>> + Send + 'static,
{
    let started = Instant::now();
    let mut requests = JoinSet::new();
    for number in 0..BATCH {
        requests.spawn(ask(client.clone(), format!("message {number}")));
    }

    // The next question follows each answer at once, with no timer in
    // between: tokio's timers wait for a free worker too, and would ask only
    // when the small grain could answer.
    let mut hashed = Vec::new();
    let mut slowest_beat = Duration::ZERO;
    while !requests.is_empty() {
        let asked = Instant::now();
        client.grain::<PulseApi>(()).beat().await?;
        slowest_beat = slowest_beat.max(asked.elapsed());

        while let Some(reply) = requests.try_join_next() {
            hashed.push(reply??);
        }
    }

    let batch_ms = started.elapsed().as_millis();
    let slowest_pulse_ms = slowest_beat.as_secs_f64() * 1000.0;
    info!(
        hasher = label,
        batch_ms,
        most_at_once = most_at_once(&hashed),
        slowest_pulse_ms = %format!("{slowest_pulse_ms:.1}"),
        "measured"
    );
    Ok(())
}
