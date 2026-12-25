//! The same slow hash offered by three kinds of hosting, and a small grain
//! that has nothing to do with them. Nothing here says how many of each run:
//! the program that hosts them does.
//!
//! The hash is a demonstration of CPU-bound work, not a way to store
//! passwords.

use core::future::Future;
use core::future::ready;
use std::time::Instant;

use sha2::Digest as _;
use sha2::Sha256;
use teatro::LocalDispatch;
use teatro::grain::Grain;
use teatro::grain::LocalHandle;
use teatro::grain::LocalQuery;
use teatro::grain::Pinned;
use teatro::grain::Stateless;
use teatro::grain::Virtual;
use teatro::messaging::LocalBlocking;
use teatro::messaging::NoReply;
use teatro::placement::Anywhere;
use teatro::placement::Worker;

/// How many times SHA-256 runs for one hash. Each round takes the output of
/// the one before, so the rounds of one hash cannot run side by side.
pub const ROUNDS: u32 = 500_000;

/// The work. It never awaits, so it holds its thread until it is done.
#[must_use]
pub fn slow_hash(data: &str) -> [u8; 32] {
    let mut digest: [u8; 32] = Sha256::digest(data).into();
    for _ in 1..ROUNDS {
        digest = Sha256::digest(digest).into();
    }
    digest
}

/// A grain's reply: the hash, and when its thread started and finished it.
#[derive(Debug, Clone, Copy)]
pub struct Hashed {
    /// The hash of the data.
    pub digest: [u8; 32],
    /// When the hashing began.
    pub started: Instant,
    /// When it ended.
    pub finished: Instant,
}

/// The most hashes that were running at the same moment.
#[must_use]
pub fn most_at_once(hashed: &[Hashed]) -> usize {
    // The number running only rises when one starts, so look at each start.
    let running_at = |instant| {
        let running = |one: &&Hashed| one.started <= instant && instant < one.finished;
        hashed.iter().filter(running).count()
    };
    let at_each_start = hashed.iter().map(|one| running_at(one.started));
    at_each_start.max().unwrap_or(0)
}

/// Hash in the silo's pool for blocking work, not in this turn: the turns of
/// other grains go on meanwhile.
async fn hash_aside<C: LocalBlocking>(cx: &mut C, data: String) -> Result<Hashed, NoReply> {
    let hashing = cx.blocking(move || {
        let started = Instant::now();
        let digest = slow_hash(&data);
        let finished = Instant::now();
        Hashed {
            digest,
            started,
            finished,
        }
    });
    // An error says that the silo did not run the work, or cannot tell.
    hashing.await.map_err(|_| NoReply)
}

/// The virtual hasher. `digest` is a write, so its turns run one at a time.
/// It declares the message `Digest`, which the other hashers accept too.
#[teatro::interface(name = "example.virtual-hasher", version = 1, key = (), placement = Anywhere, derive(Debug))]
pub trait VirtualHasherApi {
    /// Hash the data.
    fn digest(data: String) -> Hashed;
}

/// The stateless hasher. A stateless grain keeps nothing between messages, so
/// it takes only queries, which cannot change it.
#[teatro::interface(name = "example.stateless-hasher", version = 1, key = (), placement = Worker, derive(Debug))]
pub trait StatelessHasherApi {
    /// Hash the data.
    #[accepts]
    #[query]
    fn digest(_: Digest);
}

/// The pooled hasher.
#[teatro::interface(name = "example.pooled-hasher", version = 1, key = (), placement = Anywhere, derive(Debug))]
pub trait PooledHasherApi {
    /// Hash the data.
    #[accepts]
    fn digest(_: Digest);
}

/// The small grain that the program keeps asking while the others hash.
#[teatro::interface(name = "example.pulse", version = 1, key = (), placement = Anywhere, derive(Debug))]
pub trait PulseApi {
    /// Answer, and do nothing else.
    #[query]
    fn beat();
}

/// One virtual grain: a single activation of it in the cluster.
#[derive(Debug, Default, Clone, LocalDispatch)]
pub struct VirtualHasher;

impl Grain for VirtualHasher {
    type Interface = VirtualHasherApi;
    type Error = NoReply;
}

impl Virtual for VirtualHasher {}

impl<C: LocalBlocking> LocalHandle<Digest, C> for VirtualHasher {
    async fn handle(&mut self, msg: Digest, cx: &mut C) -> Result<Hashed, NoReply> {
        hash_aside(cx, msg.data).await
    }
}

/// A stateless grain: the silo makes a new one for every request.
#[derive(Debug, Default, LocalDispatch)]
pub struct StatelessHasher;

impl Grain for StatelessHasher {
    type Interface = StatelessHasherApi;
    type Error = NoReply;
}

impl Stateless for StatelessHasher {}

impl<C: LocalBlocking> LocalQuery<Digest, C> for StatelessHasher {
    async fn query(&self, msg: Digest, cx: &mut C) -> Result<Hashed, NoReply> {
        hash_aside(cx, msg.data).await
    }
}

/// One member of a pool: the silo starts a fixed number at most, and each
/// takes one request at a time.
#[derive(Debug, Default, LocalDispatch)]
pub struct PooledHasher;

impl Grain for PooledHasher {
    type Interface = PooledHasherApi;
    type Error = NoReply;
}

// A pool is made of pinned grains: they stay as long as their silo.
impl Pinned for PooledHasher {}

impl<C: LocalBlocking> LocalHandle<Digest, C> for PooledHasher {
    async fn handle(&mut self, msg: Digest, cx: &mut C) -> Result<Hashed, NoReply> {
        hash_aside(cx, msg.data).await
    }
}

/// The small grain.
#[derive(Debug, LocalDispatch)]
pub struct Pulse;

impl Grain for Pulse {
    type Interface = PulseApi;
    type Error = NoReply;
}

impl Pinned for Pulse {}

impl<C> LocalQuery<Beat, C> for Pulse {
    fn query(&self, _: Beat, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}
