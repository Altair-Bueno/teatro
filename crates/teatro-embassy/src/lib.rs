//! Run a teatro silo on embassy, without `std`.
//!
//! A silo takes its channels, timers and tasks from a binding. Use this crate
//! on a microcontroller or anywhere else embassy runs; on tokio, use
//! `teatro-tokio`. Grains are written as for any silo. What differs from
//! tokio:
//!
//! - **`no_std` with an allocator.** The crate and its binding need a global
//!   allocator, not the standard library.
//! - **One task runs every grain.** Embassy tasks are allocated statically, so
//!   a silo cannot spawn one for each activation. The binding queues
//!   activations to its [`Tasks`], and one embassy task runs them all with
//!   [`drive`], which returns once the tasks of the binding and of each clone
//!   [ended](Binding::end).
//! - **Nothing is `Send`.** The binding counts references with
//!   [`Rc`](alloc::rc::Rc) and uses no atomics: the silo, its clients and the
//!   driving task stay on one executor. Grains implement
//!   [`Dispatch`](teatro::runtime::Dispatch) and [`local`](teatro_silo::local)
//!   hosts them.
//! - **Work that holds its thread runs in place.** There is no other thread for
//!   what grains hand to
//!   [`blocking`](teatro::messaging#work-that-holds-its-thread), so until it is
//!   done it holds up every grain and timer of the executor, and the renewals
//!   of the silo's lease.
//! - **Sizes are fixed.** Channels hold `N` values and the queue of new tasks
//!   `T`, both const parameters of [`Embassy`]; see [capacity](#capacity).
//! - **The silo is `'static`.** An embassy task cannot borrow it, so leak it or
//!   keep it in a static cell. An embassy task cannot be generic either: the
//!   task that drives the silo names the type of [`Tasks`].
//!
//! For two silos on the cores of one chip, see [`cores`].
//!
//! # A first grain
//!
//! A lamp that one embassy task switches on, on a silo that another task
//! drives.
//!
//! ```no_run
//! use embassy_executor::Spawner;
//! use teatro::Dispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::Handle;
//! use teatro::grain::Query;
//! use teatro::grain::Virtual;
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_embassy::Embassy;
//! use teatro_embassy::Tasks;
//! use teatro_embassy::drive;
//! use teatro_silo::Boot;
//! use teatro_silo::Client;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::LocalTask;
//! use teatro_silo::MemoryStores;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Standalone;
//! use teatro_silo::Stored;
//! use teatro_silo::StoredConfig;
//! use teatro_silo::local;
//!
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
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
//! struct Node {
//!     binding: Embassy,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     lamps: Stored<Lamp, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = Embassy;
//!     type Flavor = teatro_silo::binding::Local;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &Embassy {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     stored LampApi = Lamp => lamps,
//! });
//!
//! // Runs every grain of the silo.
//! #[embassy_executor::task]
//! async fn silo(tasks: Tasks) {
//!     drive(tasks).await;
//! }
//!
//! #[embassy_executor::task]
//! async fn switch_on(client: Client<Node>) {
//!     let _switched = client.grain::<LampApi>(1_u8).switch(true).await;
//! }
//!
//! fn start(spawner: Spawner) -> Result<(), embassy_executor::SpawnError> {
//!     let (binding, tasks): (Embassy, Tasks) = Embassy::new();
//!     let mut boot = Boot::new();
//!     let node: &'static Node = Box::leak(Box::new(Node {
//!         spawner: local::spawner(&mut boot, HostConfig::default()),
//!         lamps: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//!         config: SiloConfig::default(),
//!         binding,
//!     }));
//!     let _running = boot.start(node).unwrap();
//!     spawner.spawn(silo(tasks)?);
//!     spawner.spawn(switch_on(Client::new(node))?);
//!     Ok(())
//! }
//! # fn main() {}
//! ```
//!
//! # Stores and reminders
//!
//! [`MemoryStores`] keeps grain state in memory, and
//! it is gone after a reset. Reminders are hosted with
//! [`host_reminders`](teatro_silo::local::host_reminders) and woken by the
//! silo's [`EmbassyClock`].
//!
//! # Seed
//!
//! A silo that joins a cluster draws its ids from a
//! [`Seed`](teatro_silo::Seed). This crate draws none: fill sixteen bytes
//! from the board's hardware random number generator through its HAL,
//! fail the start if the generator reports an error, and pass them to
//! [`Seed::from_bytes`](teatro_silo::Seed::from_bytes). The bytes must
//! differ on every boot of every board: a weak generator or an image cloned
//! with its seed gives silos the same ids.
//!
//! # The time of day
//!
//! Embassy's clock counts from the start of the board. An application that
//! knows the time, from a real-time clock or a time server, gives it to the
//! binding with [`Embassy::with_since_epoch`] before it builds the silo.
//! Without it, a silo refuses reminders whose store outlives it, such as one in
//! flash; those in a [`MemoryStores`] need no time
//! of day.
//!
//! # Sleeping
//!
//! Embassy keeps an entry for a timer until its deadline, even after the
//! timer is dropped, in a queue of fixed size that keeps its tasks awake
//! when it is full. A silo drops most of its timers early: every request
//! answered in time leaves a response timeout behind. So a [`Sleep`] of the
//! binding is no embassy timer. It asks the task running [`drive`] to wake
//! it, and that task holds one embassy timer, for the earliest deadline,
//! and forgets the sleeps that were dropped. How many sleep at once is
//! bounded by the allocator only.
//!
//! - Sleeps end only while [`drive`] runs. Those polled before it starts end
//!   once it does. Once it returned, or its [`Tasks`] are dropped, nobody is
//!   left to wake a sleep, so each ends at once, before its time.
//! - No sleep waits for another: the driving task takes in all that started
//!   since its last turn at once.
//! - That one timer works with embassy's integrated timer queue if an embassy
//!   task awaits [`drive`] directly.
//!
//! The code of grains, and all else that [`drive`] runs, must sleep with the
//! binding's [`sleep`](Binding::sleep). [`drive`] polls it with wakers of its
//! own, and an `embassy_time::Timer` polled with those panics on embassy's
//! integrated queue. An application whose grains await embassy timers,
//! themselves or inside a driver they call, must enable one of the
//! `generic-queue-*` features of `embassy-time`. Such a queue keeps the entry
//! of each of those timers until its deadline, dropped or not, and must have
//! room for them all: when it is full, its entries wake each other, and the
//! board does not sleep until some expire.
//!
//! # Capacity
//!
//! Embassy channels hold a fixed number of values, so every channel of an
//! [`Embassy`] binding allocates `N` slots, `N` being a parameter of the
//! binding, and queues at most `min(n, N)` values when configured with
//! [`Capacity::Bounded(n)`](teatro_silo::Capacity::Bounded) and `N` when
//! configured as [`Capacity::Unbounded`].
//! Single-reply channels take `N` slots too, though they hold one value.
//! `N` is at least 3, or [`Embassy::new`] does not build, since the silo's
//! clock steers its sleeper over a channel of three.
//!
//! Senders that wait for room are listed on the heap, 16 bytes each on
//! thumbv7em. `N` does not bound how many wait at once. The list grows with
//! them, and gives its memory back once nobody waits. Room goes to the sender
//! that waited longest, and only that one is woken, so making room costs the
//! same however many wait.
//!
//! Queues the silo configures as unbounded by default, such as activator
//! and spawner mailboxes, therefore make senders wait once `N` are queued,
//! and hand their messages back if no room comes before the response
//! timeout. The outcome of a call made with
//! [`CallInto`](teatro::CallInto) has no sender that could wait: once the spawner's mailbox is full, `N`
//! more wait beside it, and the silo gives up
//! [further ones](teatro_silo::Silo::undelivered). Calls from other silos
//! beyond the `N` that the mailbox of the silo's ingress holds are refused at
//! once. Choose `N` above the largest burst of requests one interface usually
//! receives before the driver runs again, so that senders rarely wait.
//!
//! A call to a grain on another silo that is full waits on its caller's silo,
//! which has at most `N` of them, to all grains together, wait at those grains'
//! silos at a time, however many
//! [`ClusterConfig::offers`](teatro_silo::ClusterConfig::offers) allows each.
//! There they wait in one line with the senders on that silo, which cannot
//! overtake them.
//!
//! The queue of tasks to start has a capacity of its own, `T`, the second
//! parameter of [`Embassy`]. It must hold every task handed to the binding
//! before the driver runs: one per pinned grain and activator when the
//! silo starts, and one more for each host of reminders whose silo looks for
//! those of crashed silos (see [`Lookout`](teatro_silo::Lookout)). A pinned or pooled host whose interface is not
//! [`SiloOnly`](teatro::SiloOnly) brings one activator too, so
//! on a silo in a cluster it counts one task more, and a [persistent
//! channel](teatro_silo::local::channel) counts two. A task the queue cannot
//! take then makes
//! [`Boot::start`](teatro_silo::Boot::start) fail with
//! [`NotStarted::Refused`](teatro_silo::NotStarted::Refused). Once the silo runs, the spawner grain
//! waits for room when it starts more tasks in one turn of the driver than
//! the queue holds, and the driver makes room at its next turn.
#![no_std]

extern crate alloc;

mod channel;
pub mod cores;
mod lent;
mod sleep;

use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::pin::pin;
use core::time::Duration;

pub use channel::EmbassyChannels;
pub use channel::EmbassyPermit;
pub use channel::EmbassyReceiver;
pub use channel::EmbassySender;
use embassy_time::Instant;
pub use sleep::Sleep;
use sleep::Sleepers;
use sleep::Sleeps;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Local;
use teatro_silo::LocalDriver;
use teatro_silo::LocalTask;
use teatro_silo::LocalTasks;
#[doc(hidden)]
pub use teatro_silo::MemoryStore;
#[doc(hidden)]
pub use teatro_silo::MemoryStores;
use teatro_silo::SpawnLocal;
use teatro_silo::binding::Threading;

/// Default capacity of every channel of an [`Embassy`] binding; see
/// [Capacity](crate#capacity).
pub const CAPACITY: usize = 8;

/// Default number of tasks an [`Embassy`] binding queues before its
/// [`Tasks`] pick them up; see [Capacity](crate#capacity).
pub const TASK_CAPACITY: usize = 16;

/// The clock grain of a silo with channels of `N` slots: it sleeps on
/// embassy's clock until the next reminder is due.
///
/// Host it with [`local::clock`](teatro_silo::local::clock), and bound how
/// many grains it wakes with
/// [`ClockConfig::entries`](teatro_silo::ClockConfig::entries).
pub type EmbassyClock<const N: usize = CAPACITY> = teatro_silo::Clock<Local, EmbassyChannels<N>>;

/// The activations of an [`Embassy`] binding and its clones, and their
/// sleeps, for one embassy task to run with [`drive`].
pub struct Tasks<const T: usize = TASK_CAPACITY> {
    activations: LocalTasks<EmbassyChannels<T>>,
    sleepers: Sleepers,
}

impl<const T: usize> fmt::Debug for Tasks<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Tasks")
    }
}

/// The binding of silos running on embassy.
///
/// - `N` is the capacity of every channel of the silo: no mailbox or reply
///   channel holds more than `N` values, whatever its configured capacity.
/// - `T` is the capacity of the queue of tasks to start: it must hold every
///   task the silo starts before the driver runs, such as the pinned grains and
///   activators [`Boot::start`](teatro_silo::Boot::start) hands it.
///
/// See [Capacity](crate#capacity).
///
/// Activations are queued to the binding's [`Tasks`], which one embassy task
/// runs with [`drive`]. Clones of the binding share them, but each has
/// activations of its own, so the [end](Binding::end) of one silo's leaves
/// those of the silos that were given another clone.
///
/// `N` is at least 3, since the silo's clock steers its sleeper over a channel
/// of three, so a binding with less does not build:
///
/// ```compile_fail,E0080
/// let _binding_and_tasks = teatro_embassy::Embassy::<2>::new();
/// ```
#[derive(Clone)]
pub struct Embassy<const N: usize = CAPACITY, const T: usize = TASK_CAPACITY> {
    origin: Instant,
    /// The time since the Unix epoch, and when it was that.
    epoch: Option<(Duration, Instant)>,
    driver: LocalDriver<EmbassyChannels<T>>,
    sleeps: Sleeps,
}

impl<const N: usize, const T: usize> fmt::Debug for Embassy<N, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embassy")
            .field("origin", &self.origin)
            .field("epoch", &self.epoch)
            .field("capacity", &N)
            .field("task_capacity", &T)
            .finish_non_exhaustive()
    }
}

impl<const N: usize, const T: usize> Embassy<N, T> {
    /// A binding queuing up to `T` activations not yet picked up, and the
    /// runner of those activations and of its sleeps. Its clock starts now.
    #[must_use]
    pub fn new() -> (Self, Tasks<T>) {
        const {
            assert!(
                N >= 3,
                "Embassy<N, T> needs N of at least 3: the silo's clock steers its sleeper over a channel of three"
            );
        }
        let (driver, activations) = LocalDriver::new(Capacity::Unbounded);
        let (sleeps, sleepers) = Sleepers::new();
        let binding = Self {
            origin: Instant::now(),
            epoch: None,
            driver,
            sleeps,
        };
        let tasks = Tasks {
            activations,
            sleepers,
        };
        (binding, tasks)
    }

    /// This binding, telling that `since_epoch` passed since the Unix epoch
    /// by now, as a real-time clock or a time server said. It needs that to
    /// keep reminders in a store that outlives the silo. Clones made before
    /// keep telling what they told.
    #[must_use]
    pub fn with_since_epoch(self, since_epoch: Duration) -> Self {
        Self {
            epoch: Some((since_epoch, Instant::now())),
            ..self
        }
    }
}

/// How long ago `then` was.
fn elapsed(then: Instant) -> Duration {
    Instant::now()
        .checked_duration_since(then)
        .map_or_default(Duration::from)
}

impl<const N: usize, const T: usize> Binding for Embassy<N, T> {
    type Channels = EmbassyChannels<N>;
    type Sleep = Sleep;

    fn now(&self) -> Duration {
        elapsed(self.origin)
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.sleeps.until(deadline(Instant::now(), duration))
    }

    fn since_epoch(&self) -> Option<Duration> {
        let (since_epoch, read) = self.epoch?;
        since_epoch.checked_add(elapsed(read))
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.driver.end()
    }
}

impl<const N: usize, const T: usize> Threading for Embassy<N, T> {
    type Flavor = Local;
}

impl<const N: usize, const T: usize> SpawnLocal for Embassy<N, T> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.driver.spawn(task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.driver.offer(task)
    }
}

/// Runs every activation queued to `tasks` and wakes their sleeps, until no
/// other can be queued: each clone of the binding [ended](Binding::end) its
/// tasks, or was dropped and its tasks are over.
///
/// Await it from the one embassy task dedicated to the silo. Once that
/// returns, it can be spawned again, with the [`Tasks`] of a new
/// [`Embassy`].
pub async fn drive<const T: usize>(tasks: Tasks<T>) {
    let Tasks {
        activations,
        mut sleepers,
    } = tasks;
    let mut activations = pin!(activations.run());
    poll_fn(|cx| {
        let ended = activations.as_mut().poll(cx);
        sleepers.poll(cx);
        ended
    })
    .await;
}

/// The instant `after` past `from`, rounded up to the next tick; the end of
/// time when that is not representable.
fn deadline(from: Instant, after: Duration) -> Instant {
    u64::try_from(after.as_nanos().div_ceil(1_000))
        .ok()
        .and_then(embassy_time::Duration::try_from_micros)
        .and_then(|after| from.checked_add(after))
        .unwrap_or(Instant::MAX)
}
