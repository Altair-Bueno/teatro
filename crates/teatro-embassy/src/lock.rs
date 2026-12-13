use core::cell::Cell;
use core::fmt;

use critical_section::{CriticalSection, RestoreState};
use embassy_sync::blocking_mutex::raw::{ConstInit, ScopedRawMutex};
use lock_api::GuardNoSend;

/// A lock usable both by the silo engine, through [`lock_api`], and by
/// embassy-sync primitives such as the channels of this crate.
pub trait Lock: lock_api::RawMutex + ScopedRawMutex + ConstInit + 'static {}

impl<R> Lock for R where R: lock_api::RawMutex + ScopedRawMutex + ConstInit + 'static {}

/// The critical section this thread or core holds on behalf of every
/// [`CriticalSectionRawMutex`] it has locked: how many are locked, and the
/// restore state of the outermost acquisition.
///
/// It is only read or written inside a critical section, as long as guards
/// keep to the rule in the documentation of [`CriticalSectionRawMutex`].
static HELD: critical_section::Mutex<Cell<(usize, Option<RestoreState>)>> =
    critical_section::Mutex::new(Cell::new((0, None)));

/// A lock built on the [`critical_section`] crate: while any of these
/// mutexes is locked, the locking context holds the critical section, so
/// interrupts and other cores stay out. Use it when grains or wakers share
/// state with interrupt handlers or other executors.
///
/// [`lock_api`] lets guards drop in any order, while critical sections must
/// be released in the reverse order they were acquired. Every lock therefore
/// shares one acquisition of the critical section: the first lock enters
/// it, the last unlock leaves it, and nested locks only count.
///
/// Locking a mutex that the current context already holds never returns: it
/// is a deadlock, as with any non-reentrant mutex.
///
/// # Soundness
///
/// Guards of [`lock_api`] are free values, while critical sections are
/// scoped. Counting only orders this type's own acquisitions: a guard taken
/// inside a critical section entered by other code, such as
/// [`critical_section::with`], must be dropped before that section ends.
/// Keeping it longer leaves the guard's data unprotected, and releases the
/// critical section out of order. Nothing enforces this; prefer
/// [`LocalRawMutex`] unless the silo is reached from interrupt handlers or
/// other cores.
pub struct CriticalSectionRawMutex {
    locked: critical_section::Mutex<Cell<bool>>,
}

impl fmt::Debug for CriticalSectionRawMutex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CriticalSectionRawMutex")
            .finish_non_exhaustive()
    }
}

impl CriticalSectionRawMutex {
    /// An unlocked mutex.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            locked: critical_section::Mutex::new(Cell::new(false)),
        }
    }

    /// Enter the critical section, or count one more lock inside it.
    #[expect(unsafe_code, reason = "critical sections outlive a closure scope")]
    fn enter() -> CriticalSection<'static> {
        // SAFETY: the restore state is kept in `HELD` and handed to
        // `release` by `leave` once every lock counted here is unlocked,
        // which keeps acquisitions properly nested whatever order guards
        // drop in.
        let restore = unsafe { critical_section::acquire() };
        // SAFETY: the critical section was acquired just above, and stays
        // held until `leave` balances this call.
        let cs = unsafe { CriticalSection::new() };
        let held = HELD.borrow(cs);
        match held.get() {
            (0, _) => held.set((1, Some(restore))),
            (depth, outer) => {
                held.set((depth + 1, outer));
                // SAFETY: `restore` comes from the `acquire` above, nested
                // inside the outer acquisition kept in `HELD`, and is
                // released before anything else is acquired.
                unsafe { critical_section::release(restore) };
            }
        }
        cs
    }

    /// Count one lock less, leaving the critical section after the last.
    #[expect(unsafe_code, reason = "critical sections outlive a closure scope")]
    fn leave(cs: CriticalSection<'_>) {
        let held = HELD.borrow(cs);
        match held.get() {
            (1, Some(outer)) => {
                held.set((0, None));
                // SAFETY: `outer` is the restore state of the outermost
                // acquisition, and every lock counted inside it is gone.
                unsafe { critical_section::release(outer) };
            }
            (depth, outer) => held.set((depth.saturating_sub(1), outer)),
        }
    }
}

impl Default for CriticalSectionRawMutex {
    fn default() -> Self {
        Self::new()
    }
}

impl ConstInit for CriticalSectionRawMutex {
    const INIT: Self = Self::new();
}

#[expect(
    unsafe_code,
    reason = "a raw mutex promises mutual exclusion to lock_api"
)]
// SAFETY: a guard exists only while the `locked` flag is set, and the flag is
// set and cleared inside the critical section, which no other context can
// enter meanwhile; the critical section's acquire and release orderings give
// the required acquire and release semantics. Guards are `!Send`, since a
// critical section must be released where it was acquired. A forgotten guard
// keeps the critical section held, which blocks but is sound. This holds
// only while no guard outlives a critical section entered by other code
// before it was locked, as the type's documentation requires: then the
// section `enter` counts the guard in ends early, and `unlock` and `HELD`
// run outside any critical section.
unsafe impl lock_api::RawMutex for CriticalSectionRawMutex {
    const INIT: Self = Self::new();

    type Guard = GuardNoSend;

    fn lock(&self) -> GuardNoSend {
        loop {
            if let Some(guard) = lock_api::RawMutex::try_lock(self) {
                return guard;
            }
            core::hint::spin_loop();
        }
    }

    fn try_lock(&self) -> Option<GuardNoSend> {
        let cs = Self::enter();
        let locked = self.locked.borrow(cs);
        if locked.get() {
            Self::leave(cs);
            None
        } else {
            locked.set(true);
            Some(GuardNoSend::new())
        }
    }

    #[expect(unsafe_code, reason = "implements an unsafe trait method")]
    unsafe fn unlock(&self, _: GuardNoSend) {
        // SAFETY: the caller hands back a guard of this mutex, so this
        // context still holds the critical section `enter` counted it in.
        let cs = unsafe { CriticalSection::new() };
        self.locked.borrow(cs).set(false);
        Self::leave(cs);
    }

    fn is_locked(&self) -> bool {
        critical_section::with(|cs| self.locked.borrow(cs).get())
    }
}

#[expect(
    unsafe_code,
    reason = "a scoped raw mutex promises mutual exclusion to embassy-sync"
)]
// SAFETY: `f` runs between a successful lock and its unlock, so it runs with
// mutual exclusion; see the `lock_api::RawMutex` implementation.
unsafe impl ScopedRawMutex for CriticalSectionRawMutex {
    fn try_with_lock<R>(&self, f: impl FnOnce() -> R) -> Option<R> {
        let guard = lock_api::RawMutex::try_lock(self)?;
        Some(under(self, guard, f))
    }

    fn with_lock<R>(&self, f: impl FnOnce() -> R) -> R {
        let guard = lock_api::RawMutex::lock(self);
        under(self, guard, f)
    }

    fn is_locked(&self) -> bool {
        lock_api::RawMutex::is_locked(self)
    }
}

/// A lock for silos whose locks are only ever taken by one executor on one
/// thread, and never from interrupt handlers: it only flags that it is
/// held, without entering a critical section. It is not `Sync`, so the
/// compiler rejects sharing it, or a silo built on it, with another thread
/// or with a task spawned through a `SendSpawner`.
///
/// This is all a silo of grains implementing
/// [`LocalDispatch`](teatro::runtime::LocalDispatch) needs when its clients
/// are tasks of the executor running its [`Driver`](crate::Driver).
///
/// Locking a mutex that is already held never returns: it is a deadlock, as
/// with any non-reentrant mutex.
pub struct LocalRawMutex {
    locked: Cell<bool>,
}

impl fmt::Debug for LocalRawMutex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalRawMutex")
            .field("locked", &self.locked.get())
            .finish()
    }
}

impl LocalRawMutex {
    /// An unlocked mutex.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            locked: Cell::new(false),
        }
    }
}

impl Default for LocalRawMutex {
    fn default() -> Self {
        Self::new()
    }
}

impl ConstInit for LocalRawMutex {
    const INIT: Self = Self::new();
}

#[expect(
    unsafe_code,
    reason = "a raw mutex promises mutual exclusion to lock_api"
)]
// SAFETY: the type is `!Sync`, so only the thread owning it locks it, and a
// guard exists only while the `locked` flag is set. Guards are `!Send`, so
// they unlock on that thread. A forgotten guard leaves the mutex locked,
// which blocks but is sound.
unsafe impl lock_api::RawMutex for LocalRawMutex {
    const INIT: Self = Self::new();

    type Guard = GuardNoSend;

    fn lock(&self) -> GuardNoSend {
        loop {
            if let Some(guard) = lock_api::RawMutex::try_lock(self) {
                return guard;
            }
            core::hint::spin_loop();
        }
    }

    fn try_lock(&self) -> Option<GuardNoSend> {
        if self.locked.replace(true) {
            None
        } else {
            Some(GuardNoSend::new())
        }
    }

    #[expect(unsafe_code, reason = "implements an unsafe trait method")]
    unsafe fn unlock(&self, _: GuardNoSend) {
        self.locked.set(false);
    }

    fn is_locked(&self) -> bool {
        self.locked.get()
    }
}

#[expect(
    unsafe_code,
    reason = "a scoped raw mutex promises mutual exclusion to embassy-sync"
)]
// SAFETY: `f` runs between a successful lock and its unlock, so it runs with
// mutual exclusion; see the `lock_api::RawMutex` implementation.
unsafe impl ScopedRawMutex for LocalRawMutex {
    fn try_with_lock<R>(&self, f: impl FnOnce() -> R) -> Option<R> {
        let guard = lock_api::RawMutex::try_lock(self)?;
        Some(under(self, guard, f))
    }

    fn with_lock<R>(&self, f: impl FnOnce() -> R) -> R {
        let guard = lock_api::RawMutex::lock(self);
        under(self, guard, f)
    }

    fn is_locked(&self) -> bool {
        lock_api::RawMutex::is_locked(self)
    }
}

/// A raw mutex held by the current scope, unlocked when dropped, also when
/// the closure run under it unwinds.
struct Held<'a, R: lock_api::RawMutex> {
    mutex: &'a R,
    guard: Option<R::Guard>,
}

/// Run `f` holding `mutex`, locked with `guard`, and unlock it afterwards.
fn under<R: lock_api::RawMutex, T>(mutex: &R, guard: R::Guard, f: impl FnOnce() -> T) -> T {
    let _held = Held {
        mutex,
        guard: Some(guard),
    };
    f()
}

impl<R: lock_api::RawMutex> Drop for Held<'_, R> {
    #[expect(unsafe_code, reason = "unlocks a raw mutex")]
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            // SAFETY: `guard` was returned by a successful lock of `mutex`
            // and is handed back once.
            unsafe { self.mutex.unlock(guard) };
        }
    }
}
