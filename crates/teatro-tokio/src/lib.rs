//! Run a teatro silo on tokio.
//!
//! A silo takes its channels, timers and tasks from a binding. Use this crate
//! when your program runs on tokio; on a microcontroller, use
//! `teatro-embassy`.
//!
//! # A first grain
//!
//! A lamp that is switched and asked whether it is lit. The silo hosts it,
//! keeps its state in memory, is called, and is drained before `main` ends.
//!
//! ```
//! use teatro::Dispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::Handle;
//! use teatro::grain::Query;
//! use teatro::grain::Virtual;
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro_silo::DrainConfig;
//! use teatro_silo::MemoryStores;
//! use teatro_silo::part::Stored;
//! use teatro_tokio::TokioLocal;
//!
//! // What a caller may ask of a lamp. `key = u8` numbers the lamps.
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! // The grain: its state, and what it does with each message.
//! #[derive(Clone, Default, Dispatch)]
//! pub struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Lamp {}
//!
//! impl<C> Handle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> Query<Lit, C> for Lamp {
//!     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//!         Ok(self.0)
//!     }
//! }
//!
//! // The silo: the grains it hosts, one field each.
//! teatro_silo::silo! {
//!     struct Node on TokioLocal {
//!         lamps: stored LampApi => Lamp in MemoryStores,
//!     }
//! }
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<(), Box<dyn core::error::Error>> {
//!     let binding = TokioLocal::current()?;
//!     let node = Node { lamps: Stored::new(MemoryStores) };
//!     let running = node.start(binding.clone())?;
//!
//!     // The grains run while the binding is driven.
//!     binding
//!         .run_until(async {
//!             let client = running.client();
//!             let lit = async {
//!                 let mut lamp = client.grain::<LampApi>(1_u8);
//!                 lamp.switch(true).await?;
//!                 lamp.lit().await
//!             }
//!             .await;
//!
//!             // A silo that started is drained, also after an error.
//!             let drained = running.drain(DrainConfig::default()).await;
//!             assert!(lit?);
//!             assert!(drained.is_clean());
//!             Ok(())
//!         })
//!         .await
//! }
//! ```
//!
//! # The pieces
//!
//! - [`silo!`](teatro_silo::silo!) declares the silo, a struct with a field for
//!   each grain it hosts, and the binding it runs on. A field says how the
//!   grain is hosted, its interface and the grain, and takes a part with the
//!   settings.
//! - The silo also hosts a [`Spawner`](teatro_silo::Spawner), through which
//!   activations and the clock's sleeper reach tokio.
//! - `start` gives back the [`Running`](teatro_silo::Running) silo. Its
//!   [`client`](teatro_silo::Running::client) calls it from outside, and
//!   [`drain`](teatro_silo::Running::drain) ends it. Await the drain where you
//!   build it: its future is not `Send`.
//! - [`MemoryStores`] loses the state with the process. A store of another
//!   crate keeps it.
//!
//! # One thread or many
//!
//! Grains implement [`Dispatch`](teatro::runtime::Dispatch) on either.
//!
//! - [`TokioLocal`] runs grains on one thread, on a [`LocalSet`] it owns. Their
//!   state need not be `Send`. Activations run while the set is driven with
//!   [`TokioLocal::run_until`].
//! - [`Tokio`] runs grains on any thread of a runtime. Their state and the
//!   futures of their handlers must be `Send`.
//!
//! A silo [written by hand](teatro_silo::part#on-a-silo-written-by-hand) hosts
//! the former with [`local`](teatro_silo::local) and the latter with
//! [`shared`](teatro_silo::shared), and names with
//! [`tasks!`](teatro_silo::tasks) the grains of several threads that are not
//! teatro-silo's own.
//!
//! Neither binding owns a runtime: build one with `#[tokio::main]` or
//! [`tokio::runtime::Builder`], with its timer enabled.
//!
//! One silo can use both, for grains that must stay on one thread. Write a
//! binding that wraps [`Tokio`] and implements [`SpawnLocal`] with
//! [`tokio::task::spawn_local`], and start it inside a [`LocalSet`] on a
//! thread of its own. Only pinned and pooled grains placed
//! [`SiloOnly`](teatro::placement::SiloOnly) can run on that thread, and
//! their fields say `on local`. Such a silo names its binding with
//! `on shared`. The test `two_executors` of this crate shows the other limits.
//!
//! # Time and reminders
//!
//! Both bindings read the system's clock once, as they are built. From there
//! on they tell the time since the Unix epoch by tokio's clock, which a
//! runtime with paused time moves too. `with_since_epoch` gives another time.
//!
//! Reminders, a `reminders` field of the silo beside its `clock` field, are
//! woken by the silo's [`TokioClock`].
//!
//! # More than one silo
//!
//! A silo that joins a cluster needs a [`seed`], a transport such as
//! `teatro-tonic` and a directory.

extern crate alloc;

mod channels;
mod tasks;

use alloc::rc::Rc;
use alloc::sync::Arc;
use alloc::sync::Weak;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::time::UNIX_EPOCH;

pub use channels::MAX_BOUNDED;
pub use channels::TokioChannels;
use tasks::Tasks;
use teatro::system::Work;
use teatro::system::Worked;
use teatro_silo::Binding;
use teatro_silo::CountedLocal;
use teatro_silo::Handles;
use teatro_silo::Local;
use teatro_silo::LocalTask;
#[doc(hidden)]
pub use teatro_silo::MemoryStore;
#[doc(hidden)]
pub use teatro_silo::MemoryStores;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use teatro_silo::binding::Threading;
use tokio::runtime::Handle;
use tokio::runtime::TryCurrentError;
use tokio::task::JoinHandle;
use tokio::task::LocalSet;
use tokio::time::Instant;
use tokio::time::Sleep;

/// Draw a [`Seed`](teatro_silo::Seed) of sixteen random bytes from the
/// operating system, for the listener, the directory and the
/// [`Joining`](teatro_silo::Joining) of one start of one silo.
///
/// Draw it before anything else starts, and another for every silo and every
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

/// The clock grain of a silo: it sleeps on tokio's timer until the next
/// reminder is due.
///
/// `K` is [`Local`] for a silo on [`TokioLocal`], hosted
/// with [`local::clock`](teatro_silo::local::clock), and
/// [`Shared`] for one on [`Tokio`], hosted with
/// [`shared::clock`](teatro_silo::shared::clock).
pub type TokioClock<K = Local> = teatro_silo::Clock<K, TokioChannels>;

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
/// Clones share the runtime, but each has tasks of its own, so the
/// [end](Binding::end) of one silo's tasks leaves those of the silos that were
/// given another clone.
///
/// Its runtime must have its timer enabled: tokio panics when a sleep is
/// created on a runtime without one.
#[derive(Debug, Clone)]
pub struct Tokio {
    clock: Clock,
    tasks: Tasks,
}

impl Tokio {
    /// Run activations on the runtime behind `handle`.
    #[must_use]
    pub fn new(handle: Handle) -> Self {
        Self {
            clock: Clock::new(handle),
            tasks: Tasks::new(),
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
            ..self
        }
    }

    /// The runtime activations run on.
    #[must_use]
    pub const fn handle(&self) -> &Handle {
        &self.clock.handle
    }

    /// Spawn `future` on the runtime, returning its handle. It is the
    /// caller's: [`end`](Binding::end) leaves it alone.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.clock.handle.spawn(future)
    }
}

/// The [`Handles`] of a silo on [`Tokio`], counted with [`Arc`] as any thread
/// may drop one.
#[derive(Debug)]
pub enum Counted {}

impl Handles for Counted {
    type Ref<T: 'static> = Arc<T>;
    type Weak<T: 'static> = Weak<T>;

    fn share<T: 'static>(value: T) -> Arc<T> {
        Arc::new(value)
    }

    fn weaken<T: 'static>(strong: &Arc<T>) -> Weak<T> {
        Arc::downgrade(strong)
    }

    fn upgrade<T: 'static>(weak: &Weak<T>) -> Option<Arc<T>> {
        weak.upgrade()
    }
}

impl Binding for Tokio {
    type Handles = Counted;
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

    /// Do `work` on one of the runtime's threads for blocking work. A panic in
    /// it gives `None`.
    ///
    /// Dropping the runtime waits for work that runs, however long it takes,
    /// also after a drain that was cut short;
    /// [`Runtime::shutdown_background`](tokio::runtime::Runtime::shutdown_background)
    /// does not.
    fn block(&self, work: Work) -> impl Future<Output = Option<Worked>> + Send {
        block(self.clock.handle.clone(), work)
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.tasks.end()
    }
}

impl Threading for Tokio {
    type Flavor = Shared;
}

impl Spawn for Tokio {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        let _detached = self.clock.handle.spawn(self.tasks.hold(task)?);
        Ok(())
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        ready(Spawn::spawn(self, task))
    }
}

async fn block(runtime: Handle, work: Work) -> Option<Worked> {
    runtime.spawn_blocking(|| work.run()).await.ok()
}

/// Runs activations on a [`LocalSet`] owned by the binding, on the thread
/// that drives it with [`run_until`](Self::run_until).
///
/// Activations spawned while the set is not driven wait for the next
/// [`run_until`](Self::run_until). Its runtime must have its timer enabled:
/// tokio panics when a sleep is created on a runtime without one.
///
/// Clones share the set, but each has tasks of its own, so the
/// [end](Binding::end) of one silo's tasks leaves those of the silos that were
/// given another clone. Await that end inside [`run_until`](Self::run_until),
/// as the tasks are dropped only while the set is driven.
#[derive(Debug, Clone)]
pub struct TokioLocal {
    clock: Clock,
    set: Rc<LocalSet>,
    tasks: Tasks,
}

impl TokioLocal {
    /// Run activations on a new [`LocalSet`], timed by the runtime behind
    /// `handle`.
    #[must_use]
    pub fn new(handle: Handle) -> Self {
        Self {
            clock: Clock::new(handle),
            set: Rc::new(LocalSet::new()),
            tasks: Tasks::new(),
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

    /// Spawn `future` on the set, returning its handle. It is the caller's:
    /// [`end`](Binding::end) leaves it alone.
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
    type Handles = CountedLocal;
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

    /// Do `work` on one of the runtime's threads for blocking work. A panic in
    /// it gives `None`.
    ///
    /// Dropping the runtime waits for work that runs, however long it takes,
    /// also after a drain that was cut short;
    /// [`Runtime::shutdown_background`](tokio::runtime::Runtime::shutdown_background)
    /// does not.
    fn block(&self, work: Work) -> impl Future<Output = Option<Worked>> + Send {
        block(self.clock.handle.clone(), work)
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.tasks.end()
    }
}

impl Threading for TokioLocal {
    type Flavor = Local;
}

impl SpawnLocal for TokioLocal {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        let _detached = self.set.spawn_local(self.tasks.hold(task)?);
        Ok(())
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        ready(SpawnLocal::spawn_local(self, task))
    }
}
