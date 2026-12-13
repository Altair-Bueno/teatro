use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;

use teatro::GrainInterface;

use crate::host::Host;

/// A future the silo hands to its binding to run on the current thread.
pub type LocalTask = Pin<Box<dyn Future<Output = ()>>>;

/// A future the silo hands to its binding to run on any thread.
pub type SendTask = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The executor-specific primitives a silo runs on: locks, channels and
/// time. Implemented once per executor by crates such as `teatro-tokio` or
/// `teatro-embassy`.
pub trait Binding: 'static {
    /// Lock guarding the silo's activation tables. Critical sections never
    /// span an `.await`.
    type RawMutex: lock_api::RawMutex;
    /// Channels carrying requests to activations and replies to callers.
    type Channels: Channels;
    /// Future returned by [`sleep`](Self::sleep).
    type Sleep: Future<Output = ()>;

    /// Time elapsed on a monotonic clock since an arbitrary origin, used for
    /// time to live and timeouts.
    fn now(&self) -> Duration;

    /// Wait for `duration`.
    fn sleep(&self, duration: Duration) -> Self::Sleep;
}

/// Run activations of grains implementing
/// [`LocalDispatch`](teatro::runtime::LocalDispatch) on the current thread.
pub trait SpawnLocal: Binding {
    /// Run `task` to completion, detached.
    fn spawn_local(&self, task: LocalTask);
}

/// Run activations of grains implementing
/// [`Dispatch`](teatro::runtime::Dispatch) on any thread.
pub trait Spawn: Binding {
    /// Run `task` to completion, detached.
    fn spawn(&self, task: SendTask);
}

/// Multi-producer, single-consumer channels with a non-blocking send.
pub trait Channels: 'static {
    /// Sending half; cloning it adds a producer.
    type Sender<T: 'static>: Clone;
    /// Receiving half.
    type Receiver<T: 'static>;

    /// A new channel.
    fn channel<T: 'static>() -> (Self::Sender<T>, Self::Receiver<T>);

    /// Queue `value` without waiting.
    ///
    /// # Errors
    ///
    /// Hands `value` back when the channel is full or its receiver is gone.
    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T>;

    /// How many more values `sender` can queue right now: `None` once the
    /// receiver is gone, `Some(0)` when the channel is full.
    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize>;

    /// Take the next value if one is queued.
    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T>;

    /// Poll for the next value: `Ready(None)` once every sender is gone.
    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>>;
}

/// A deployment: the grains and capabilities one silo hosts, declared as a
/// type so that a grain asking for a capability the silo lacks fails to
/// register at compile time.
///
/// Silos live for the whole program, so the engine takes them as
/// `&'static`: leak a `Box`, or use a `static` cell on targets without a
/// heap allocator for boxes.
pub trait Silo: Sized + 'static {
    /// Primitives the silo runs on.
    type Binding: Binding;

    /// The silo's binding.
    fn binding(&self) -> &Self::Binding;

    /// How long an awaited reply may take before it resolves to
    /// [`NoReply`](teatro::NoReply).
    fn response_timeout(&self) -> Duration {
        Duration::from_secs(30)
    }
}

/// The silo hosts, or knows how to reach, grains of interface `I`.
///
/// Grain contexts implement messaging and capability traits for `I` only
/// when their silo implements `Route<I>`.
pub trait Route<I: GrainInterface>: Silo {
    /// Where requests for grains of `I` go.
    fn host(&self) -> &Host<I, Self>;
}
