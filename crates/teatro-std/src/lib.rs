//! Standard-library binding for teatro silos, and in-memory system grains
//! that other bindings on `std` reuse.
//!
//! - [`Threads`] runs activations on a thread pool, for grains implementing
//!   [`Dispatch`](teatro::runtime::Dispatch).
//! - [`Local`] runs them on a [`LocalPool`](futures_executor::LocalPool)
//!   driven by the caller, for grains implementing
//!   [`LocalDispatch`](teatro::runtime::LocalDispatch).
//! - [`block_on`] lets synchronous code wait for a silo, such as a client
//!   awaiting a reply.
//! - [`MemoryStore`] and [`Timers`] are system grains kept in memory.

extern crate alloc;

mod store;
mod timers;

use core::time::Duration;
use std::time::Instant;

use futures_executor::{LocalSpawner, ThreadPool};
use futures_util::task::LocalSpawnExt as _;
use teatro_silo::{Binding, LocalTask, LockedChannels, SendTask, Spawn, SpawnLocal};

pub use futures_executor::{LocalPool, block_on};
pub use store::MemoryStore;
pub use timers::Timers;

/// Lock used by the bindings of this crate.
pub type RawMutex = parking_lot::RawMutex;

/// Channels used by the bindings of this crate.
pub type StdChannels = LockedChannels<RawMutex>;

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
    type RawMutex = RawMutex;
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
    fn spawn(&self, task: SendTask) {
        self.pool.spawn_ok(task);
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
    type RawMutex = RawMutex;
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
    fn spawn_local(&self, task: LocalTask) {
        let _pool_gone = self.spawner.spawn_local(task);
    }
}
