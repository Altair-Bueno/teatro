//! Standard-library binding for teatro silos, and in-memory system grains
//! that other bindings on `std` reuse.
//!
//! - [`Threads`] runs activations on a thread pool, for grains implementing
//!   [`Dispatch`](teatro::runtime::Dispatch).
//! - [`Local`] runs them on a [`LocalPool`] driven by the caller, for grains
//!   implementing [`LocalDispatch`](teatro::runtime::LocalDispatch).
//! - [`StdChannels`] carries their messages over tokio's runtime-free `mpsc`
//!   channels.
//! - [`block_on`] lets synchronous code wait for a silo, such as a client
//!   awaiting a reply.
//! - [`MemoryStore`] is a system grain kept in memory; timers are hosted with
//!   [`host_timers`](teatro_silo::local::host_timers), on any binding.
//! - [`entropy`] draws correlation ids for calls between silos.

extern crate alloc;

mod channels;

use core::time::Duration;
use std::time::Instant;

pub use channels::MAX_BOUNDED;
pub use channels::StdChannels;
pub use futures_executor::LocalPool;
use futures_executor::LocalSpawner;
use futures_executor::ThreadPool;
pub use futures_executor::block_on;
use futures_util::task::LocalSpawn as _;
use futures_util::task::LocalSpawnExt as _;
use teatro_silo::Binding;
use teatro_silo::LocalTask;
pub use teatro_silo::MemoryStore;
pub use teatro_silo::MemoryStores;
use teatro_silo::SendTask;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;

/// A random correlation id from the operating system, for
/// [`Joining::entropy`](teatro_silo::Joining::entropy). Falls back to the
/// time since the Unix epoch when the operating system cannot provide one.
#[must_use]
pub fn entropy() -> u64 {
    getrandom::u64().unwrap_or_else(|_| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_nanos() & u128::from(u64::MAX)).unwrap_or_default()
            })
    })
}

/// Runs activations on a thread pool.
#[derive(Debug, Clone)]
pub struct Threads {
    origin: Instant,
    pool: ThreadPool,
}

impl Threads {
    /// Run activations on `pool`.
    #[must_use]
    pub fn new(pool: ThreadPool) -> Self {
        Self {
            origin: Instant::now(),
            pool,
        }
    }
}

impl Binding for Threads {
    type Channels = StdChannels;
    type Sleep = futures_timer::Delay;

    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        futures_timer::Delay::new(duration)
    }
}

impl Spawn for Threads {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        self.pool.spawn_ok(task);
        Ok(())
    }
}

/// Runs activations on the thread driving a [`LocalPool`].
#[derive(Debug, Clone)]
pub struct Local {
    origin: Instant,
    spawner: LocalSpawner,
}

impl Local {
    /// Run activations on the pool behind `spawner`.
    #[must_use]
    pub fn new(spawner: LocalSpawner) -> Self {
        Self {
            origin: Instant::now(),
            spawner,
        }
    }
}

impl Binding for Local {
    type Channels = StdChannels;
    type Sleep = futures_timer::Delay;

    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        futures_timer::Delay::new(duration)
    }
}

impl SpawnLocal for Local {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        if self.spawner.status_local().is_err() {
            return Err(task);
        }
        let _pool_gone = self.spawner.spawn_local(task);
        Ok(())
    }
}
