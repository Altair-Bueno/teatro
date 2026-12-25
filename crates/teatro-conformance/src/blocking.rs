//! Work that holds its thread, handed to the silo's pool for it. How much of
//! it runs at once differs between bindings: teatro-tokio tests its own.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::num::NonZeroUsize;

use futures_util::future::join;
use futures_util::future::join_all;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalBlocking;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Virtual;
use teatro::system::BlockingApi;
use teatro::system::SpawnApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::MemoryStores;
use teatro_silo::NotStarted;
use teatro_silo::PoolConfig;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SpawnLocal;
use teatro_silo::Standalone;
use teatro_silo::Stored;
use teatro_silo::StoredConfig;
use teatro_silo::local;

use crate::Harness;

/// Grains that hand work to the pool of their silo.
#[teatro::interface(
    name = "conformance.blocking.digger",
    version = 1,
    key = u32,
    placement = Anywhere,
)]
pub trait DiggerApi {
    /// Have the pool work out `n`.
    fn dig(n: u32) -> u32;
}

/// Awaits the work in its write turn.
#[derive(Debug, Clone, Default, LocalDispatch)]
pub struct Digger;

impl Grain for Digger {
    type Interface = DiggerApi;
    type Error = NoReply;
}

impl Virtual for Digger {}

impl<C: LocalBlocking> LocalHandle<Dig, C> for Digger {
    async fn handle(&mut self, Dig { n }: Dig, cx: &mut C) -> Result<u32, NoReply> {
        Ok(cx.blocking(move || n).await?)
    }
}

/// A lone silo with a pool for work that holds its thread.
pub struct Quarry<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    pool: Host<BlockingApi, Self>,
    diggers: Stored<Digger, Self>,
}

impl<B: Binding> fmt::Debug for Quarry<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Quarry")
    }
}

impl<B: Binding> Silo for Quarry<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(impl<B: Binding> Quarry<B> {
    SpawnApi<LocalTask> => spawner,
    BlockingApi => pool,
    stored DiggerApi = Digger => diggers,
});

impl<B: Binding + SpawnLocal> Quarry<B> {
    /// A silo on `binding`, whose pool is set by `config`, and what starting it
    /// came to.
    pub fn start(
        binding: B,
        config: PoolConfig,
    ) -> (Client<Self>, Result<Running<Self>, NotStarted>) {
        let mut boot = Boot::new();
        let silo: &'static Self = Box::leak(Box::new(Self {
            binding,
            config: SiloConfig::default(),
            spawner: local::spawner(&mut boot, HostConfig::default()),
            pool: local::blocking(&mut boot, config),
            diggers: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        }));
        (Client::new(silo), boot.start(silo))
    }
}

/// The outcome of a call that has the digger `n` work out `n`.
async fn dig<B: Binding + SpawnLocal>(client: Client<Quarry<B>>, n: u32) -> Result<u32, CallError> {
    let digger = GrainId::<DiggerApi>::new(n);
    match client.request_local(&digger, Dig { n }).await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

/// One member, and room for `mailbox` more pieces of work.
fn lone(mailbox: Capacity) -> PoolConfig {
    PoolConfig::builder()
        .members(NonZeroUsize::MIN)
        .mailbox(mailbox)
        .build()
}

/// Clients and grains get the value of their work, whatever its type.
pub async fn blocking_work_gives_its_value<H: Harness>(binding: H::Binding) {
    let (mut client, _running) = Quarry::start(binding, lone(Capacity::Unbounded));
    assert_eq!(dig(client, 7).await, Ok(7));
    assert_eq!(client.blocking(|| "done").await, Ok("done"));
    assert_eq!(client.blocking(|| ()).await, Ok(()));
}

/// Work that finds the pool busy and its mailbox full waits for room.
pub async fn blocking_work_beyond_the_pool_waits_its_turn<H: Harness>(binding: H::Binding) {
    let (client, _running) = Quarry::start(binding, lone(Capacity::ONE));
    let dug = join_all((0..8).map(|n| dig(client, n))).await;
    assert_eq!(dug, (0..8).map(Ok).collect::<Vec<_>>());
}

/// The pool goes on while its silo drains: work running, queued, and waiting
/// for room still gives its value.
pub async fn blocking_work_goes_on_while_its_silo_drains<H: Harness>(binding: H::Binding) {
    let (client, running) = Quarry::start(binding, lone(Capacity::ONE));
    let digs = join_all((0..4).map(|n| {
        let mut client = client;
        async move { client.blocking(move || n).await }
    }));
    let drain = async { Ok::<_, NotStarted>(running?.drain(DrainConfig::default()).await) };
    let (dug, drained) = join(digs, drain).await;
    assert_eq!(dug, (0..4).map(Ok).collect::<Vec<_>>());
    assert!(drained.is_ok_and(|drained| drained.is_clean()));
}
