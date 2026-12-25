//! A silo that hosts the three hashers, and a client that sends each the same
//! batch while it keeps asking the small grain.

use core::error::Error;
use core::future::Future;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::thread::available_parallelism;
use std::time::Instant;

use duplicate::duplicate_item;
use hashing::Beat;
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
use teatro::grain::GrainId;
use teatro::system::blocking::BlockingApi;
use teatro::system::spawn::SpawnApi;
use teatro_silo::binding::SendTask;
use teatro_silo::cluster::Standalone;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::PoolConfig;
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

// How many hashes each of the three is asked for, all at once.
const BATCH: u32 = 64;

type Failure = Box<dyn Error + Send + Sync>;

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    // Runs the hashing of all of them.
    blocking: Host<BlockingApi, Self>,
    // The three ways of hosting a hasher.
    virtual_hasher: Stored<VirtualHasher, Self>,
    stateless_hashers: Host<StatelessHasherApi, Self>,
    pooled_hashers: Host<PooledHasherApi, Self>,
    pulse: Host<PulseApi, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    BlockingApi => blocking,
    stored VirtualHasherApi = VirtualHasher => virtual_hasher,
    StatelessHasherApi => stateless_hashers,
    PooledHasherApi => pooled_hashers,
    PulseApi => pulse,
});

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

    let mut boot = Boot::new();
    // A silo lives as long as the program, so it is leaked on purpose.
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::current()?,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        blocking: shared::blocking(&mut boot, PoolConfig::builder().members(cores).build()),
        virtual_hasher: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        stateless_hashers: shared::host_stateless::<StatelessHasher, _>(
            &mut boot,
            HostConfig::default(),
        ),
        pooled_hashers: shared::pool::<PooledHasher, _>(
            &mut boot,
            PoolConfig::builder().members(members).build(),
            [()],
        ),
        pulse: shared::pin_all(&mut boot, HostConfig::default(), Pulse),
    }));
    let running = boot.start(node)?;
    let client = Client::new(node);

    let asked = Instant::now();
    let _digest = slow_hash("warm-up");
    info!(
        took_ms = asked.elapsed().as_millis(),
        rounds = ROUNDS,
        "one hash"
    );
    info!(cores, blocking = cores, members, "silo started");
    info!(hashes = BATCH, "asking each of the three at once");

    measure(client, "one virtual grain", ask_virtual).await?;
    measure(client, "stateless grains", ask_stateless).await?;
    measure(client, "pool", ask_pool).await?;

    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

// One request to each of the three hashers. Their code is the same: only the
// interface differs, and with it the grain that answers.
#[duplicate_item(
    ask             Api;
    [ask_virtual]   [VirtualHasherApi];
    [ask_stateless] [StatelessHasherApi];
    [ask_pool]      [PooledHasherApi];
)]
async fn ask(client: Client<Node>, data: String) -> Result<Hashed, Failure> {
    // The first await hands the message over, the second waits for the reply.
    let hasher = GrainId::<Api>::new(());
    let pending = client.request(&hasher, Digest { data }).await?;
    Ok(pending.reply().await?)
}

// Send the batch through `ask`, keep asking the small grain until every hash
// is back, and log what was measured.
async fn measure<F>(
    client: Client<Node>,
    label: &str,
    ask: impl Fn(Client<Node>, String) -> F,
) -> Result<(), Failure>
where
    F: Future<Output = Result<Hashed, Failure>> + Send + 'static,
{
    let started = Instant::now();
    let mut requests = JoinSet::new();
    for number in 0..BATCH {
        requests.spawn(ask(client, format!("message {number}")));
    }

    // The next question follows each answer at once, with no timer in
    // between: tokio's timers wait for a free worker too, and would ask only
    // when the small grain could answer.
    let mut hashed = Vec::new();
    let mut slowest_beat = Duration::ZERO;
    while !requests.is_empty() {
        let asked = Instant::now();
        beat(client).await?;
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

async fn beat(client: Client<Node>) -> Result<(), Failure> {
    let pulse = GrainId::<PulseApi>::new(());
    client.request(&pulse, Beat).await?.reply().await?;
    Ok(())
}
