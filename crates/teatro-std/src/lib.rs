//! Standard-library binding for teatro silos, and in-memory system grains
//! that other bindings on `std` reuse.
//!
//! - [`Threads`] runs activations on a thread pool, for grains implementing
//!   [`Dispatch`](teatro::runtime::Dispatch).
//! - [`Local`] runs them on a [`LocalPool`](futures_executor::LocalPool)
//!   driven by the caller, for grains implementing
//!   [`LocalDispatch`](teatro::runtime::LocalDispatch).
//! - [`StdChannels`] carries their messages over `async-channel`.
//! - [`block_on`] lets synchronous code wait for a silo, such as a client
//!   awaiting a reply.
//! - [`MemoryStore`] and [`Timers`] are system grains kept in memory.

extern crate alloc;

mod store;
mod timers;

use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::time::Instant;

use futures_executor::{LocalSpawner, ThreadPool};
use futures_util::Stream as _;
use futures_util::task::{LocalSpawn as _, LocalSpawnExt as _};
use teatro_silo::{Binding, Capacity, Channels, LocalTask, SendTask, Spawn, SpawnLocal};

pub use futures_executor::{LocalPool, block_on};
pub use store::MemoryStore;
pub use timers::Timers;

/// [`Channels`] over `async-channel`, usable from any thread and executor.
#[derive(Debug, Clone, Copy)]
pub struct StdChannels;

impl Channels for StdChannels {
    type Sender<T: 'static> = async_channel::Sender<T>;
    type Receiver<T: 'static> = Pin<Box<async_channel::Receiver<T>>>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        let (sender, receiver) = match capacity {
            Capacity::Bounded(capacity) => async_channel::bounded(capacity.get()),
            Capacity::Unbounded => async_channel::unbounded(),
        };
        (sender, Box::pin(receiver))
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        sender
            .try_send(value)
            .map_err(async_channel::TrySendError::into_inner)
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        if sender.is_closed() {
            return None;
        }
        Some(
            sender
                .capacity()
                .map_or(usize::MAX, |capacity| capacity.saturating_sub(sender.len())),
        )
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        receiver.try_recv().ok()
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        receiver.as_mut().poll_next(cx)
    }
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
