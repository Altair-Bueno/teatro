//! Tokio binding for teatro silos.
//!
//! Two bindings share tokio's channels and timers and differ in how they
//! spawn activations:
//!
//! - [`Tokio`] spawns on a runtime through its [`Handle`], from any thread, for
//!   grains implementing [`Dispatch`](teatro::runtime::Dispatch), hosted with
//!   [`shared`](teatro_silo::shared).
//! - [`TokioLocal`] spawns on a [`LocalSet`] it owns, for grains implementing
//!   [`LocalDispatch`](teatro::runtime::LocalDispatch), hosted with
//!   [`local`](teatro_silo::local). Activations run while the set is driven
//!   with [`TokioLocal::run_until`].
//!
//! [`TokioLocal`] does not use [`tokio::task::spawn_local`], which panics
//! outside a [`LocalSet`]: spawning on the owned set works from any context,
//! and the set being `!Send` keeps the binding out of
//! [`shared`](teatro_silo::shared) silos at compile time.
//!
//! One silo can also run on both kinds of executor: with a binding that wraps
//! [`Tokio`] and implements [`SpawnLocal`] with [`tokio::task::spawn_local`],
//! started inside a [`LocalSet`] on a thread of its own, grains pinned or
//! pooled with [`local`](teatro_silo::local) and placed
//! [`SiloOnly`](teatro::SiloOnly) run on that thread, and the others on the
//! runtime. The test `two_executors` of this crate shows how, and the limits.
//!
//! Neither binding owns a runtime: build one with `#[tokio::main]` or
//! [`tokio::runtime::Builder`], with its timer enabled, and hand its
//! [`Handle`] to the binding.
//!
//! Both read the system's clock once, as they are built, and tell the time
//! since the Unix epoch from there on by tokio's clock, which a runtime with
//! paused time moves as well; `with_since_epoch` gives another time.
//!
//! Reminders, hosted with
//! [`host_reminders`](teatro_silo::local::host_reminders), are woken by the silo's
//! [`TokioClock`], which sleeps on tokio's timer, and [`MemoryStore`] keeps
//! grains in memory. Silos on either binding host the
//! [`Spawner`](teatro_silo::Spawner) grain, through which activations and
//! the clock's sleeper reach the binding's executor.

extern crate alloc;

mod channels;

use alloc::rc::Rc;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::time::UNIX_EPOCH;

pub use channels::MAX_BOUNDED;
pub use channels::TokioChannels;
use teatro_silo::Binding;
use teatro_silo::LocalTask;
pub use teatro_silo::MemoryStore;
pub use teatro_silo::MemoryStores;
use teatro_silo::SendTask;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use tokio::runtime::Handle;
use tokio::runtime::TryCurrentError;
use tokio::task::JoinHandle;
use tokio::task::LocalSet;
use tokio::time::Instant;
use tokio::time::Sleep;

/// A [`Seed`](teatro_silo::Seed) of sixteen bytes from the operating
/// system's random source, for the listener, the directory and the
/// [`Joining`](teatro_silo::Joining) of one start of one silo. Draw it
/// before anything else starts, and draw another for every silo and every
/// start.
///
/// # Errors
///
/// When the operating system cannot provide random bytes: the silo must not
/// start then, since nothing else gives it ids nobody else draws.
pub fn seed() -> Result<teatro_silo::Seed, getrandom::Error> {
    let mut key = [0; 16];
    getrandom::fill(&mut key)?;
    Ok(teatro_silo::Seed::from_bytes(key))
}

/// The clock of a silo on either binding: the one grain of the silo that
/// sleeps, on tokio's timer, until the deadlines of the reminder grains
/// keeping its reminders. `K` is [`Local`](teatro_silo::Local) for a silo on
/// [`TokioLocal`], hosted with [`local::clock`](teatro_silo::local::clock),
/// and [`Shared`](teatro_silo::Shared) for one on [`Tokio`], hosted with
/// [`shared::clock`](teatro_silo::shared::clock).
pub type TokioClock<K = teatro_silo::Local> = teatro_silo::Clock<K, TokioChannels>;

/// The clock of the runtime behind a handle, read in that runtime's context
/// so that paused time applies on every thread.
#[derive(Debug, Clone)]
struct Clock {
    handle: Handle,
    origin: Instant,
    /// The time since the Unix epoch, and when it was that.
    epoch: Option<(Duration, Instant)>,
}

impl Clock {
    fn new(handle: Handle) -> Self {
        let origin = {
            let _context = handle.enter();
            Instant::now()
        };
        let epoch = UNIX_EPOCH.elapsed().ok().map(|since| (since, origin));
        Self {
            handle,
            origin,
            epoch,
        }
    }

    fn with_since_epoch(self, since_epoch: Duration) -> Self {
        let read = {
            let _context = self.handle.enter();
            Instant::now()
        };
        Self {
            epoch: Some((since_epoch, read)),
            ..self
        }
    }

    fn since_epoch(&self) -> Option<Duration> {
        let (since_epoch, read) = self.epoch?;
        let _context = self.handle.enter();
        since_epoch.checked_add(read.elapsed())
    }

    fn now(&self) -> Duration {
        let _context = self.handle.enter();
        self.origin.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        let _context = self.handle.enter();
        tokio::time::sleep(duration)
    }

    fn sleep_until(&self, until: Duration) -> Sleep {
        let _context = self.handle.enter();
        match self.origin.checked_add(until) {
            Some(until) => tokio::time::sleep_until(until),
            None => tokio::time::sleep(until),
        }
    }
}

/// Runs activations as tasks of a tokio runtime, on any of its threads.
///
/// Its runtime must have its timer enabled: tokio panics when a sleep is
/// created on a runtime without one.
#[derive(Debug, Clone)]
pub struct Tokio {
    clock: Clock,
}

impl Tokio {
    /// Run activations on the runtime behind `handle`.
    #[must_use]
    pub fn new(handle: Handle) -> Self {
        Self {
            clock: Clock::new(handle),
        }
    }

    /// Run activations on the runtime of the current context.
    ///
    /// # Errors
    ///
    /// When called outside a tokio runtime.
    pub fn current() -> Result<Self, TryCurrentError> {
        Handle::try_current().map(Self::new)
    }

    /// This binding, telling that `since_epoch` passed since the Unix epoch
    /// by now, instead of what the system's clock said as it was built.
    /// Clones made before keep telling what they told.
    #[must_use]
    pub fn with_since_epoch(self, since_epoch: Duration) -> Self {
        Self {
            clock: self.clock.with_since_epoch(since_epoch),
        }
    }

    /// The runtime activations run on.
    #[must_use]
    pub const fn handle(&self) -> &Handle {
        &self.clock.handle
    }

    /// Spawn `future` on the runtime, returning its handle.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.clock.handle.spawn(future)
    }
}

impl Binding for Tokio {
    type Channels = TokioChannels;
    type Sleep = Sleep;

    fn now(&self) -> Duration {
        self.clock.now()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.clock.sleep(duration)
    }

    fn sleep_until(&self, until: Duration) -> Sleep {
        self.clock.sleep_until(until)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.clock.since_epoch()
    }
}

impl Spawn for Tokio {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        let _detached = self.clock.handle.spawn(task);
        Ok(())
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        ready(Spawn::spawn(self, task))
    }
}

/// Runs activations on a [`LocalSet`] owned by the binding, on the thread
/// that drives it with [`run_until`](Self::run_until).
///
/// Activations spawned while the set is not driven wait for the next
/// [`run_until`](Self::run_until). Clones share the set. Its runtime must
/// have its timer enabled: tokio panics when a sleep is created on a runtime
/// without one.
#[derive(Debug, Clone)]
pub struct TokioLocal {
    clock: Clock,
    set: Rc<LocalSet>,
}

impl TokioLocal {
    /// Run activations on a new [`LocalSet`], timed by the runtime behind
    /// `handle`.
    #[must_use]
    pub fn new(handle: Handle) -> Self {
        Self {
            clock: Clock::new(handle),
            set: Rc::new(LocalSet::new()),
        }
    }

    /// Run activations on a new [`LocalSet`], timed by the runtime of the
    /// current context.
    ///
    /// # Errors
    ///
    /// When called outside a tokio runtime.
    pub fn current() -> Result<Self, TryCurrentError> {
        Handle::try_current().map(Self::new)
    }

    /// This binding, telling that `since_epoch` passed since the Unix epoch
    /// by now, instead of what the system's clock said as it was built.
    /// Clones made before keep telling what they told.
    #[must_use]
    pub fn with_since_epoch(self, since_epoch: Duration) -> Self {
        Self {
            clock: self.clock.with_since_epoch(since_epoch),
            ..self
        }
    }

    /// The runtime timing activations.
    #[must_use]
    pub const fn handle(&self) -> &Handle {
        &self.clock.handle
    }

    /// The set activations run on.
    #[must_use]
    pub fn local_set(&self) -> &LocalSet {
        &self.set
    }

    /// Spawn `future` on the set, returning its handle.
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.set.spawn_local(future)
    }

    /// Drive the activations of the set until `future` completes, and
    /// return its output.
    ///
    /// Await it inside a runtime, such as in
    /// [`Runtime::block_on`](tokio::runtime::Runtime::block_on) or a
    /// `#[tokio::main(flavor = "current_thread")]` function.
    pub async fn run_until<F: Future>(&self, future: F) -> F::Output {
        self.set.run_until(future).await
    }
}

impl Binding for TokioLocal {
    type Channels = TokioChannels;
    type Sleep = Sleep;

    fn now(&self) -> Duration {
        self.clock.now()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.clock.sleep(duration)
    }

    fn sleep_until(&self, until: Duration) -> Sleep {
        self.clock.sleep_until(until)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.clock.since_epoch()
    }
}

impl SpawnLocal for TokioLocal {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        let _detached = self.set.spawn_local(task);
        Ok(())
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        ready(SpawnLocal::spawn_local(self, task))
    }
}
