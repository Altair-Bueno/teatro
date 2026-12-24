//! Embassy binding for teatro silos, and system grains that need neither
//! `std` nor dynamic task spawning.
//!
//! - [`Embassy`] is the [`Binding`]: channels from [`EmbassyChannels`], on
//!   embassy-sync's [`Channel`](embassy_sync::channel::Channel), and time from
//!   [`embassy_time`]. It hosts grains implementing
//!   [`LocalDispatch`](teatro::runtime::LocalDispatch).
//! - Embassy tasks are allocated statically, so a silo cannot spawn one per
//!   activation. The binding queues every activation to its [`Tasks`] instead,
//!   and a single embassy task runs them all with [`drive`], which also wakes
//!   whatever sleeps in the silo.
//! - [`MemoryStore`] is a system grain kept in memory; reminders are hosted
//!   with [`host_reminders`](teatro_silo::local::host_reminders), and woken by
//!   the silo's [`EmbassyClock`], on embassy's clock and channels.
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
//! # The time of day
//!
//! Embassy's clock counts from the start of the board. An application that
//! knows the time, from a real-time clock or a time server, gives it to the
//! binding with [`Embassy::with_since_epoch`] before it builds the silo.
//! Without it, a silo refuses reminders whose store outlives it, such as one in
//! flash; those in a [`MemoryStores`] need no time of day.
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
//!   once it does, and none ends after its [`Tasks`] are dropped.
//! - The driving task reads up to `T` sleeps, the second parameter of
//!   [`Embassy`], each time it reads its queue, and makes room for more as it
//!   does. More that start at once wait for that room.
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
//! Queues the silo configures as unbounded by default, such as activator
//! and spawner mailboxes, therefore make senders wait once `N` are queued,
//! and hand their messages back if no room comes before the response
//! timeout. The outcome of a call made with [`CallInto`](teatro::CallInto)
//! has no sender that could wait: once the spawner's mailbox is full, `N`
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
//! Embassy wakes all that wait for room in a channel, and the first to run
//! takes it, so there is no line: senders on the silo that never pause can keep
//! such a call from its turn until its time runs out.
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
use teatro_silo::LocalDriver;
use teatro_silo::LocalTask;
use teatro_silo::LocalTasks;
pub use teatro_silo::MemoryStore;
pub use teatro_silo::MemoryStores;
use teatro_silo::SpawnLocal;

/// Default capacity of every channel of an [`Embassy`] binding; see
/// [Capacity](crate#capacity).
pub const CAPACITY: usize = 8;

/// Default number of tasks an [`Embassy`] binding queues before its
/// [`Tasks`] pick them up; see [Capacity](crate#capacity).
pub const TASK_CAPACITY: usize = 16;

/// The clock of a silo on an [`Embassy`] binding with channels of `N` slots:
/// the one grain of the silo that sleeps, on embassy's clock, until the
/// deadlines of the reminder grains keeping its reminders. Host it with
/// [`local::clock`](teatro_silo::local::clock), bounding how many grains it
/// wakes with [`ClockConfig::entries`](teatro_silo::ClockConfig::entries).
pub type EmbassyClock<const N: usize = CAPACITY> =
    teatro_silo::Clock<teatro_silo::Local, EmbassyChannels<N>>;

/// The activations of an [`Embassy`] binding and its clones, and their
/// sleeps, for one embassy task to run with [`drive`].
pub struct Tasks<const T: usize = TASK_CAPACITY> {
    activations: LocalTasks<EmbassyChannels<T>>,
    sleepers: Sleepers<T>,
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
/// runs with [`drive`]. Clones of the binding share them.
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
    sleeps: Sleeps<T>,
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
    type Sleep = Sleep<T>;

    fn now(&self) -> Duration {
        elapsed(self.origin)
    }

    fn sleep(&self, duration: Duration) -> Sleep<T> {
        self.sleeps.until(deadline(Instant::now(), duration))
    }

    fn since_epoch(&self) -> Option<Duration> {
        let (since_epoch, read) = self.epoch?;
        since_epoch.checked_add(elapsed(read))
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

/// Runs every activation queued to `tasks` and wakes their sleeps, forever.
/// Await it from the one embassy task dedicated to the silo.
pub async fn drive<const T: usize>(tasks: Tasks<T>) -> ! {
    let Tasks {
        activations,
        mut sleepers,
    } = tasks;
    let mut activations = pin!(activations.run());
    let ended = poll_fn(|cx| {
        let ended = activations.as_mut().poll(cx);
        sleepers.poll(cx);
        ended
    });
    match ended.await {}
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
