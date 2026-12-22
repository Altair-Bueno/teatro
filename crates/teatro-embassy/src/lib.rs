//! Embassy binding for teatro silos, and system grains that need neither
//! `std` nor dynamic task spawning.
//!
//! - [`Embassy`] is the [`Binding`]: channels from [`EmbassyChannels`], on
//!   embassy-sync's [`Channel`](embassy_sync::channel::Channel), and time from
//!   [`embassy_time`]. It hosts grains implementing
//!   [`LocalDispatch`](teatro::runtime::LocalDispatch).
//! - Embassy tasks are allocated statically, so a silo cannot spawn one per
//!   activation. The binding queues every activation to a [`Driver`] instead,
//!   and a single embassy task runs them all with [`drive`].
//! - [`MemoryStore`] is a system grain kept in memory; timers are hosted with
//!   [`host_timers`](teatro_silo::local::host_timers), and woken by the silo's
//!   [`EmbassyClock`], on embassy's clock and channels.
//!
//! The binding shares nothing across threads: its channels and driver are
//! reference counted with [`Rc`](alloc::rc::Rc) and use no atomics, so the
//! silo, its clients and the driving task stay on one executor.
//!
//! # Wiring a silo into an embassy application
//!
//! Embassy tasks cannot be generic, so the task driving the silo names the
//! concrete runner type. The silo lives for the whole program, and the
//! binding needs the global allocator.
//!
//! ```no_run
//! use embassy_executor::Spawner;
//! use teatro_embassy::{Embassy, Tasks, drive};
//!
//! #[embassy_executor::task]
//! async fn silo(tasks: Tasks) -> ! {
//!     drive(tasks).await
//! }
//!
//! fn start(spawner: Spawner) -> Result<(), embassy_executor::SpawnError> {
//!     let (_binding, tasks): (Embassy, Tasks) = Embassy::new();
//!     spawner.spawn(silo(tasks)?);
//!     // Build the silo with the binding, leak it, and start its grains.
//!     Ok(())
//! }
//! # fn main() {}
//! ```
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
//! # Timer queue
//!
//! The driver runs many activations inside one embassy task, and polls each
//! with a waker of its own rather than the task's. Embassy's integrated
//! timer queue only accepts wakers of embassy tasks, and panics on any
//! other, so applications must enable one of the `generic-queue-*` features
//! of `embassy-time`.
//!
//! The generic queue keeps one entry per waker. Size it for everything that
//! may sleep at once: the silo's clock, which sleeps once however many
//! timers are armed, each activation awaiting
//! an idle timeout or a reply with its response timeout, each read turn
//! awaiting a reply, each activation waiting for room in a full mailbox,
//! plus the application's own timers. Over capacity, the queue wakes its
//! most recent entry to make room, which polls it again and makes it
//! register again: correct, but a busy loop while it lasts.
//!
//! # Capacity
//!
//! Embassy channels hold a fixed number of values, so every channel of an
//! [`Embassy`] binding allocates `N` slots, `N` being a parameter of the
//! binding, and queues at most `min(n, N)` values when configured with
//! [`Capacity::Bounded(n)`](teatro_silo::Capacity::Bounded) and `N` when
//! configured as [`Capacity::Unbounded`].
//! Single-reply channels take `N` slots too, though they hold one value.
//!
//! Queues the silo configures as unbounded by default, such as activator
//! and spawner mailboxes, therefore make senders wait once `N` are queued,
//! and hand their messages back if no room comes before the response
//! timeout. Calls from other silos do not wait: those beyond the `N` that
//! the mailbox of the silo's ingress holds are refused at once. Choose `N`
//! above the largest burst of requests one interface
//! usually receives before the driver runs again, so that senders rarely
//! wait.
//!
//! The [`Driver`]'s task queue has a capacity of its own, `T`, the second
//! parameter of [`Embassy`]. It must hold every task handed to the binding
//! before the driver runs: one per pinned grain and activator when the
//! silo starts. A task the queue cannot take then makes
//! [`Boot::start`](teatro_silo::Boot::start) fail with
//! [`Refused`](teatro_silo::Refused). Once the silo runs, the spawner grain
//! waits for room when it starts more tasks in one turn of the driver than
//! the queue holds, and the driver makes room at its next turn.
#![no_std]

extern crate alloc;

mod channel;

use core::fmt;
use core::future::Future;
use core::time::Duration;

pub use channel::EmbassyChannels;
pub use channel::EmbassyPermit;
pub use channel::EmbassyReceiver;
pub use channel::EmbassySender;
use embassy_time::Instant;
use embassy_time::Timer;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::LocalDriver;
use teatro_silo::LocalTask;
use teatro_silo::LocalTasks;
pub use teatro_silo::MemoryStore;
pub use teatro_silo::MemoryStores;
use teatro_silo::SpawnLocal;

/// Default capacity of every channel of an [`Embassy`] binding; see
/// [Capacity](crate#capacity).
pub const CAPACITY: usize = 8;

/// Default number of tasks the [`Driver`] of an [`Embassy`] binding queues
/// before its [`Tasks`] pick them up; see [Capacity](crate#capacity).
pub const TASK_CAPACITY: usize = 16;

/// Queues up to `T` activations of an [`Embassy`] binding for its
/// [`Tasks`].
pub type Driver<const T: usize = TASK_CAPACITY> = LocalDriver<EmbassyChannels<T>>;

/// The clock of a silo on an [`Embassy`] binding with channels of `N` slots:
/// the one grain of the silo that sleeps, on embassy's clock, until the
/// deadlines of the reminder grains keeping its timers. Host it with
/// [`local::clock`](teatro_silo::local::clock), bounding how many grains it
/// wakes with [`ClockConfig::entries`](teatro_silo::ClockConfig::entries).
pub type EmbassyClock<const N: usize = CAPACITY> =
    teatro_silo::Clock<teatro_silo::Local, EmbassyChannels<N>>;

/// Runs the activations queued to its [`Driver`]s inside one embassy task;
/// see [`drive`].
pub type Tasks<const T: usize = TASK_CAPACITY> = LocalTasks<EmbassyChannels<T>>;

/// The binding of silos running on embassy.
///
/// - `N` is the capacity of every channel of the silo: no mailbox or reply
///   channel holds more than `N` values, whatever its configured capacity.
/// - `T` is the capacity of the [`Driver`]'s task queue: it must hold every
///   task the silo starts before the driver runs, such as the pinned grains and
///   activators [`Boot::start`](teatro_silo::Boot::start) hands it.
///
/// See [Capacity](crate#capacity).
///
/// Activations are queued to a [`Driver`] whose [`Tasks`] one embassy task
/// runs with [`drive`]. Clones of the binding share the driver.
#[derive(Clone)]
pub struct Embassy<const N: usize = CAPACITY, const T: usize = TASK_CAPACITY> {
    origin: Instant,
    driver: Driver<T>,
}

impl<const N: usize, const T: usize> fmt::Debug for Embassy<N, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embassy")
            .field("origin", &self.origin)
            .field("capacity", &N)
            .field("task_capacity", &T)
            .finish_non_exhaustive()
    }
}

impl<const N: usize, const T: usize> Embassy<N, T> {
    /// A binding queuing activations to a new driver holding up to `T`
    /// tasks not yet picked up, and the runner of those tasks. Its clock
    /// starts now.
    #[must_use]
    pub fn new() -> (Self, Tasks<T>) {
        let (driver, tasks) = Driver::new(Capacity::Unbounded);
        (Self::with_driver(driver), tasks)
    }

    /// A binding queuing activations to `driver`, such as one made with
    /// [`LocalDriver::new`] for a smaller task queue. Its clock starts now.
    #[must_use]
    pub fn with_driver(driver: Driver<T>) -> Self {
        Self {
            origin: Instant::now(),
            driver,
        }
    }
}

impl<const N: usize, const T: usize> Binding for Embassy<N, T> {
    type Channels = EmbassyChannels<N>;
    type Sleep = Timer;

    fn now(&self) -> Duration {
        Instant::now()
            .checked_duration_since(self.origin)
            .map_or_default(Duration::from)
    }

    fn sleep(&self, duration: Duration) -> Timer {
        Timer::at(deadline(Instant::now(), duration))
    }
}

impl<const N: usize, const T: usize> SpawnLocal for Embassy<N, T> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.driver.spawn(task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.driver.offer(task)
    }
}

/// Run every activation queued to the drivers of `tasks`, forever. Await it
/// from the one embassy task dedicated to the silo.
pub async fn drive<const T: usize>(tasks: Tasks<T>) -> ! {
    match tasks.run().await {}
}

/// The instant `after` past `from`, rounded up to the next tick; the end of
/// time when that is not representable.
fn deadline(from: Instant, after: Duration) -> Instant {
    u64::try_from(after.as_micros())
        .ok()
        .and_then(embassy_time::Duration::try_from_micros)
        .and_then(|after| from.checked_add(after))
        .unwrap_or(Instant::MAX)
}
