//! Embassy binding for teatro silos, and system grains that need neither
//! `std` nor dynamic task spawning.
//!
//! - [`Embassy`] is the [`Binding`]: locks from [`Lock`], channels from
//!   [`EmbassyChannels`], time from [`embassy_time`]. It hosts grains
//!   implementing [`LocalDispatch`](teatro::runtime::LocalDispatch).
//! - Embassy tasks are allocated statically, so a silo cannot spawn one per
//!   activation. Every activation runs inside one [`Driver`] instead, which
//!   a single embassy task drives with [`drive`].
//! - [`MemoryStore`] and [`Timers`] are system grains kept in memory.
//!
//! # Wiring a silo into an embassy application
//!
//! Embassy tasks cannot be generic, so the task driving the silo names the
//! concrete driver type. The silo, like the driver, lives for the whole
//! program; both need the global allocator.
//!
//! ```no_run
//! use embassy_executor::Spawner;
//! use teatro_embassy::{Driver, Embassy, drive};
//!
//! #[embassy_executor::task]
//! async fn silo(driver: &'static Driver) -> ! {
//!     drive(driver).await
//! }
//!
//! fn start(spawner: Spawner) -> Result<(), embassy_executor::SpawnError> {
//!     let binding: Embassy = Embassy::new();
//!     spawner.spawn(silo(binding.driver())?);
//!     // Build the silo with `binding`, leak it, and register its grains.
//!     Ok(())
//! }
//! # fn main() {}
//! ```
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
//! may sleep at once: each armed [`Timers`] timer, each activation awaiting
//! an idle timeout or a reply with its response timeout, each read turn
//! awaiting a reply, plus the application's own timers. Over capacity, the
//! queue wakes its most recent entry to make room, which polls it again and
//! makes it register again: correct, but a busy loop while it lasts.
//!
//! # Capacity
//!
//! Every channel holds at most `N` values, `N` being a parameter of
//! [`Embassy`]. That includes the mailbox of each pinned store: when more
//! than `N` activations start at once, the loads that find the store's
//! mailbox full are lost, and those activations answer their requests with
//! [`NoReply`](teatro::NoReply). Choose `N` above the largest burst of new
//! activations. Single-reply channels get `N` slots too.
#![no_std]

extern crate alloc;

mod channel;
mod lock;
mod store;
mod timers;

use alloc::boxed::Box;
use core::fmt;
use core::time::Duration;

use embassy_time::{Instant, Timer};
use teatro_silo::{Binding, LocalDriver, LocalTask, SpawnLocal};

pub use channel::{EmbassyChannels, EmbassyReceiver, EmbassySender};
pub use lock::{CriticalSectionRawMutex, LocalRawMutex, Lock};
pub use store::MemoryStore;
pub use timers::Timers;

/// Runs the activations of a silo on lock `R` inside one embassy task.
pub type Driver<R = LocalRawMutex> = LocalDriver<R>;

/// Default capacity of every channel of an [`Embassy`] binding; see
/// [Capacity](crate#capacity).
pub const CAPACITY: usize = 8;

/// The binding of silos running on embassy.
///
/// - `R` guards the silo's tables and channels: [`LocalRawMutex`] when the
///   silo and its clients stay on one executor, [`CriticalSectionRawMutex`]
///   when they are reached from interrupt handlers or other cores.
/// - `N` is the capacity of every channel: a mailbox holding `N` requests
///   hands further ones back to their sender. See
///   [Capacity](crate#capacity).
///
/// Activations are queued to a [`Driver`] that one embassy task runs with
/// [`drive`]. Copies of the binding share it.
pub struct Embassy<R: Lock = LocalRawMutex, const N: usize = CAPACITY> {
    origin: Instant,
    driver: &'static Driver<R>,
}

impl<R: Lock, const N: usize> fmt::Debug for Embassy<R, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embassy")
            .field("origin", &self.origin)
            .field("capacity", &N)
            .finish_non_exhaustive()
    }
}

impl<R: Lock, const N: usize> Clone for Embassy<R, N> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R: Lock, const N: usize> Copy for Embassy<R, N> {}

impl<R: Lock, const N: usize> Default for Embassy<R, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R: Lock, const N: usize> Embassy<R, N> {
    /// A binding queuing activations to a new driver, allocated for the
    /// rest of the program. Its clock starts now.
    ///
    /// The driver cannot live in a `static`: the tasks it holds are not
    /// `Send`, so neither is the driver `Sync`.
    #[must_use]
    pub fn new() -> Self {
        Self::with_driver(Box::leak(Box::new(LocalDriver::new())))
    }

    /// A binding queuing activations to `driver`. Its clock starts now.
    #[must_use]
    pub fn with_driver(driver: &'static Driver<R>) -> Self {
        Self {
            origin: Instant::now(),
            driver,
        }
    }

    /// The driver running this binding's activations, for the embassy task
    /// that calls [`drive`].
    #[must_use]
    pub const fn driver(&self) -> &'static Driver<R> {
        self.driver
    }
}

impl<R: Lock, const N: usize> Binding for Embassy<R, N> {
    type RawMutex = R;
    type Channels = EmbassyChannels<R, N>;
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

impl<R: Lock, const N: usize> SpawnLocal for Embassy<R, N> {
    fn spawn_local(&self, task: LocalTask) {
        self.driver.spawn(task);
    }
}

/// Run every activation queued to `driver`, forever. Await it from the one
/// embassy task dedicated to the silo.
pub async fn drive<R: Lock>(driver: &Driver<R>) -> ! {
    match driver.run().await {}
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
