//! Run silos on an executor of your own.
//!
//! You need this page to write a binding. To run a silo on tokio or embassy,
//! take the one of teatro-tokio or teatro-embassy.
//!
//! # Writing a binding
//!
//! A binding gives a silo its channels, its time and its tasks:
//!
//! 1. Implement [`Channels`] for the executor's channels: multi-producer,
//!    single-consumer ones, whose senders can wait for room and reserve it, and
//!    whose receiver can refuse further values.
//! 2. Implement [`Binding`]: a monotonic clock, a sleep, and the [`Handles`]
//!    that count who uses the silo. [`CountedLocal`] is there for one thread; a
//!    binding of several threads counts with `Arc`, as the one of teatro-tokio.
//! 3. Implement [`SpawnLocal`] to host grains with [`local`](crate::local), and
//!    [`Spawn`] to host them with [`shared`](crate::shared). `shared` also
//!    needs [`SendChannels`].
//!
//! A silo names the binding as its [`Silo::Binding`],
//! and hosts a [`Spawner`], which hands tasks to it.
//!
//! This one changes how another binding spawns: it reports each task on a
//! channel and passes all else on.
//!
//! ```
//! use core::time::Duration;
//! use teatro::system::{Work, Worked};
//! use teatro_silo::binding::{Binding, LocalTask, SpawnLocal};
//!
//! struct Counted<B> {
//!     inner: B,
//!     tasks: std::sync::mpsc::Sender<()>,
//! }
//!
//! impl<B: Binding> Binding for Counted<B> {
//!     type Handles = B::Handles;
//!     type Channels = B::Channels;
//!     type Sleep = B::Sleep;
//!
//!     fn now(&self) -> Duration {
//!         self.inner.now()
//!     }
//!
//!     fn sleep(&self, duration: Duration) -> B::Sleep {
//!         self.inner.sleep(duration)
//!     }
//!
//!     fn sleep_until(&self, until: Duration) -> B::Sleep {
//!         self.inner.sleep_until(until)
//!     }
//!
//!     fn since_epoch(&self) -> Option<Duration> {
//!         self.inner.since_epoch()
//!     }
//!
//!     fn block(&self, work: Work) -> impl Future<Output = Option<Worked>> + Send {
//!         self.inner.block(work)
//!     }
//!
//!     async fn end(&self) {
//!         self.inner.end().await;
//!     }
//! }
//!
//! impl<B: SpawnLocal> SpawnLocal for Counted<B> {
//!     fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
//!         self.inner.spawn_local(task)?;
//!         let _ = self.tasks.send(());
//!         Ok(())
//!     }
//!
//!     async fn offer_local(&self, task: LocalTask) -> Result<(), LocalTask> {
//!         self.inner.offer_local(task).await?;
//!         let _ = self.tasks.send(());
//!         Ok(())
//!     }
//! }
//! ```
//!
//! # What a binding must keep to
//!
//! - **Locks:** none are needed. A silo shares no mutable state outside grains,
//!   and channels are its only means of synchronisation.
//! - **Threads:** `now` and `sleep` may be called from any thread that awaits a
//!   reply, also from one outside the executor.
//! - **Room in channels:** a channel may queue fewer values than asked for, but
//!   one asked for up to three holds as many as asked, and one asked for more
//!   holds at least three. The silo's clock relies on it.
//! - **Room for tasks:** `offer_local` and `offer` wait while the executor is
//!   full. That room must come without any running task having to end, as the
//!   running tasks may wait for the one offered. A binding that queues tasks
//!   frees its queue as the executor picks them up. One that runs a fixed
//!   number of tasks at once runs a [`LocalDriver`] in one of them, which has
//!   no such limit.
//! - **The end of tasks:** [`end`](Binding::end) drops every task handed to
//!   this very value and polls none of them again, not even one that the drop
//!   of another wakes: a grain that saw the rest of its silo go would act on
//!   it. So look whether the end was asked for before each poll of a task. A
//!   clone has tasks of its own, which `end` leaves alone. A wrapper that keeps
//!   tasks itself drops those too, and passes the rest on.
//! - **Wall clock:** return `None` from `since_epoch` if the binding does not
//!   know the time. The silo then refuses reminders in a store that outlives
//!   it. It also refuses messages with a time to live that go through a
//!   persistent channel.
//! - **Work that holds its thread:** where the executor has threads for it,
//!   override [`block`](Binding::block). The provided one holds up the silo.
//! - **Panics:** a panic in any grain [ends the
//!   process](crate::lifecycle#when-a-grain-panics). Run a loop of your own
//!   that the silo cannot do without under [`fatal`], so that a panic in it
//!   does so too.

use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::ops::Deref;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::system::Work;
use teatro::system::Worked;

pub use crate::blocking::Blocker;
pub use crate::crash::fatal;
pub use crate::driver::CountedLocal;
pub use crate::driver::LocalDriver;
pub use crate::driver::LocalTasks;
pub use crate::flavor::Flavor;
pub use crate::flavor::Local;
pub use crate::flavor::MakesOn;
pub use crate::flavor::Shared;
pub(crate) use crate::host::Capacity;
pub use crate::part::Threading;
pub(crate) use crate::silo::Route;
pub(crate) use crate::silo::Silo;
pub use crate::spawner::Refused;
pub use crate::spawner::Spawner;

/// A future the silo hands to its binding to run on the current thread.
pub type LocalTask = Pin<Box<dyn Future<Output = ()>>>;

/// A future the silo hands to its binding to run on any thread.
pub type SendTask = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The executor-specific primitives a silo runs on: channels, time and
/// spawning. Implemented once per executor by crates such as `teatro-tokio`
/// or `teatro-embassy`.
///
/// The silo shares no mutable state outside grains, so a binding provides no
/// locks: channels are its only means of synchronisation. `now` and `sleep`
/// may be called from any thread that awaits a reply, including threads
/// outside the binding's executor.
pub trait Binding: 'static {
    /// What counts the handles of the silo: [`CountedLocal`] where all of its
    /// tasks stay on one thread. A binding that wraps another names that one's.
    type Handles: Handles;
    /// Channels carrying requests to grains and replies to callers.
    type Channels: Channels;
    /// Future returned by [`sleep`](Self::sleep).
    type Sleep: Future<Output = ()>;

    /// Time elapsed on a monotonic clock since an arbitrary origin, used for
    /// time to live and timeouts.
    fn now(&self) -> Duration;

    /// Wait for `duration`.
    fn sleep(&self, duration: Duration) -> Self::Sleep;

    /// Wait until [`now`](Self::now) reaches `until`, or not at all once it
    /// did. By default it reads the clock and [sleeps](Self::sleep) for what
    /// is left. A binding whose timers take an instant overrides it, as every
    /// awaited call sleeps this way.
    fn sleep_until(&self, until: Duration) -> Self::Sleep {
        self.sleep(until.saturating_sub(self.now()))
    }

    /// The time since the Unix epoch, for what is kept longer than the silo
    /// runs, such as the deadlines of reminders in a store that outlives it.
    /// `None`, the default, when the binding does not know it: the silo then
    /// refuses such reminders.
    ///
    /// It advances as [`now`](Self::now) does, from one reading of the wall
    /// clock, so that a wall clock set while the silo runs moves no deadline.
    /// A binding that wraps another passes it on.
    fn since_epoch(&self) -> Option<Duration> {
        None
    }

    /// Do `work`, which may hold its thread for long, and give its value:
    /// `None` when it panicked and the executor caught that, or when the
    /// executor is gone. The pool that [`local::blocking`](crate::local::blocking)
    /// or [`shared::blocking`](crate::shared::blocking) hosts calls it, as many
    /// times at once as the pool has members.
    ///
    /// By default the work runs right here, one piece after the other. **It
    /// then holds up everything on this thread** until it is done: every grain
    /// and timer of the executor, and the renewals of the silo's lease, so that
    /// a silo in a cluster can lose its lease. A panic in it is one in a pinned
    /// grain, which [ends the process](crate::lifecycle#when-a-grain-panics).
    /// A binding whose executor has threads for such work overrides it. A
    /// binding that wraps another passes it on.
    ///
    /// Work that began cannot be cancelled: where it runs on another thread,
    /// dropping the future only ignores its value.
    ///
    /// The future is `Send` also where the binding is not [`Sync`], so an
    /// implementation takes what it needs from `self` before the future it
    /// returns.
    fn block(&self, work: Work) -> impl Future<Output = Option<Worked>> + Send {
        async move { Some(work.run()) }
    }

    /// End the tasks handed to this very value by [`Spawn`] and
    /// [`SpawnLocal`], each at its next `await`, and complete once all of
    /// them are dropped.
    ///
    /// The end is asked for as the future is first polled. From then on:
    ///
    /// - No task is polled again. A poll that is under way on another thread
    ///   still runs until it next has to wait, and may see that other tasks are
    ///   gone.
    /// - A task handed over later never runs: it is handed back or dropped.
    /// - Dropping the future does not undo it. The tasks end all the same.
    /// - Work that [`block`](Self::block) began on another thread goes on, as
    ///   nothing can cancel it, and this does not wait for it.
    ///
    /// Asking again is harmless, and waits for the same tasks. A clone of the
    /// binding has tasks of its own, which go on. Tasks end only while the
    /// executor runs, so await this where it does, and not in one of the
    /// tasks that end, which would be dropped as it waits.
    ///
    /// A binding that wraps another passes it on.
    fn end(&self) -> impl Future<Output = ()>;
}

/// Run activations of grains implementing
/// [`Dispatch`](teatro::runtime::Dispatch) on the current thread.
pub trait SpawnLocal: Binding {
    /// Run `task` to completion, detached.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor cannot take it, such as a full
    /// task queue.
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask>;

    /// [`spawn_local`](Self::spawn_local), waiting while the executor has no
    /// room for `task`.
    ///
    /// The silo's [`Spawner`] starts no other task
    /// meanwhile, and the tasks running may be waiting for one it holds. So
    /// room must come without any of them having to end: a binding that
    /// queues tasks frees its queue as the executor picks them up. One that
    /// can only run a fixed number of tasks at once runs a
    /// [`LocalDriver`] in one of them instead, which has
    /// no such limit.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor will never take it, such as once
    /// it is gone. The spawner then drops it.
    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>>;
}

/// Run activations of grains on any thread.
pub trait Spawn: Binding {
    /// Run `task` to completion, detached.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor cannot take it.
    fn spawn(&self, task: SendTask) -> Result<(), SendTask>;

    /// [`spawn`](Self::spawn), waiting while the executor has no room for
    /// `task`, as [`SpawnLocal::offer_local`] does.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor will never take it, such as once
    /// it is gone.
    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send;
}

/// Counted handles, which keep a silo in memory until the last one is dropped.
///
/// The types are those of `Rc` or `Arc`. For the silo to run on several
/// threads, both must be `Send` and `Sync` for a silo that is.
pub trait Handles: 'static {
    /// Keeps the value.
    type Ref<T: 'static>: Clone + Deref<Target = T> + 'static;
    /// Reaches the value while something else keeps it.
    type Weak<T: 'static>: Clone + 'static;

    /// Share `value`, which is dropped with the last [`Ref`](Self::Ref) to it.
    fn share<T: 'static>(value: T) -> Self::Ref<T>;

    /// A handle that does not keep the value.
    fn weaken<T: 'static>(strong: &Self::Ref<T>) -> Self::Weak<T>;

    /// The value, or `None` once the last [`Ref`](Self::Ref) to it is gone,
    /// also while the value is being dropped.
    fn upgrade<T: 'static>(weak: &Self::Weak<T>) -> Option<Self::Ref<T>>;
}

/// Multi-producer, single-consumer channels whose senders can wait for
/// room.
pub trait Channels: 'static {
    /// Sending half; cloning it adds a producer.
    type Sender<T: 'static>: Clone;
    /// Receiving half.
    type Receiver<T: 'static>;
    /// Room for one value, reserved in a channel by
    /// [`reserve`](Self::reserve).
    type Permit<'a, T: 'static>
    where
        Self: 'a;

    /// A new channel queueing up to `capacity` values. A binding whose
    /// channels have a size of their own may queue fewer, but one asked for
    /// up to three values must hold as many as asked, and one asked for more
    /// at least three, which the silo's clock relies on.
    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>);

    /// Queue `value` without waiting.
    ///
    /// # Errors
    ///
    /// Hands `value` back when the channel is full or its receiver is gone.
    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T>;

    /// Wait until the channel has room, and reserve it: `None` once the
    /// receiver is gone or closed. Dropping the future or the permit gives the
    /// room back. The future has its task woken only while it lives, so
    /// whoever polls it by hand keeps it and polls the same one again.
    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>>;

    /// Reserve room in the channel without waiting: `None` when it is full,
    /// or once the receiver is gone or closed. Dropping the permit gives
    /// the room back.
    fn try_reserve<T: 'static>(sender: &Self::Sender<T>) -> Option<Self::Permit<'_, T>>;

    /// Queue `value` in the room `permit` reserved.
    fn send<T: 'static>(permit: Self::Permit<'_, T>, value: T);

    /// Refuse further values while still handing out those already queued.
    fn close<T: 'static>(receiver: &mut Self::Receiver<T>);

    /// How many more values `sender` can queue right now: `None` once the
    /// receiver is gone, `Some(0)` when the channel is full.
    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize>;

    /// Take the next value if one is queued.
    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T>;

    /// Poll for the next value: `Ready(None)` once every sender is gone, or
    /// once the channel was [closed](Self::close) and is empty.
    ///
    /// A closed channel may still have a [permit](Self::Permit) out, whose value
    /// comes later. Unless a permit cannot be held on another thread than the
    /// receiver's, return `Pending` until each is used or dropped, and wake the
    /// receiver then. A silo that stops relies on it to refuse the last
    /// messages.
    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>>;

    /// Wait for the next value: `None` once every sender is gone.
    fn recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Recv<'_, Self, T> {
        Recv { receiver }
    }
}

/// Future of [`Channels::recv`].
pub struct Recv<'a, C: Channels + ?Sized, T: 'static> {
    receiver: &'a mut C::Receiver<T>,
}

impl<C: Channels + ?Sized, T: 'static> fmt::Debug for Recv<'_, C, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Recv")
    }
}

impl<C: Channels + ?Sized, T: 'static> Future for Recv<'_, C, T> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        C::poll_recv(self.receiver, cx)
    }
}

/// [`Channels`] whose ends move between threads, for silos of several threads.
/// The virtual grains of a user wait with [`reserve`](Channels::reserve) on
/// such a silo, so its future must be `Send` too.
pub trait SendChannels: Channels {
    /// [`reserve`](Channels::reserve), as a future that moves between
    /// threads.
    fn reserve_send<T: Send + 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> + Send;
}

pub use crate::crash::Fatal;
