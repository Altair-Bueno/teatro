use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_silo::Binding;
use teatro_silo::Channels;
use teatro_silo::LocalTask;
use teatro_silo::SendTask;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;

/// A binding that behaves as `B` in everything but its [`Channels`], which
/// are `C`.
pub struct Rechanneled<B, C> {
    inner: B,
    channels: PhantomData<fn() -> C>,
}

impl<B, C> Rechanneled<B, C> {
    /// Wrap `inner`.
    pub const fn new(inner: B) -> Self {
        Self {
            inner,
            channels: PhantomData,
        }
    }

    /// The wrapped binding.
    pub const fn inner(&self) -> &B {
        &self.inner
    }
}

impl<B: Clone, C> Clone for Rechanneled<B, C> {
    fn clone(&self) -> Self {
        Self::new(self.inner.clone())
    }
}

impl<B, C> fmt::Debug for Rechanneled<B, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rechanneled")
    }
}

impl<B: Binding, C: Channels> Binding for Rechanneled<B, C> {
    type Channels = C;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.inner.sleep(duration)
    }
}

impl<B: SpawnLocal, C: Channels> SpawnLocal for Rechanneled<B, C> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.inner.spawn_local(task)
    }
}

impl<B: Spawn, C: Channels> Spawn for Rechanneled<B, C> {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        self.inner.spawn(task)
    }
}
