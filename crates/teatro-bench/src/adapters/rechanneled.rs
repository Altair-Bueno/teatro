use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use teatro::system::Work;
use teatro::system::Worked;
use teatro_silo::Binding;
use teatro_silo::Channels;
use teatro_silo::LocalTask;
use teatro_silo::SendTask;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use teatro_silo::binding::Threading;

/// A binding that behaves as `B` in everything but its [`Channels`], which
/// are `C`.
#[derive_where(Clone; B)]
pub struct Rechanneled<B, C> {
    inner: B,
    channels: PhantomData<fn() -> C>,
}

impl<B, C> fmt::Debug for Rechanneled<B, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rechanneled")
    }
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

impl<B: Binding, C: Channels> Binding for Rechanneled<B, C> {
    type Channels = C;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.inner.sleep(duration)
    }

    fn sleep_until(&self, until: Duration) -> Self::Sleep {
        self.inner.sleep_until(until)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    fn block(&self, work: Work) -> impl Future<Output = Option<Worked>> + Send {
        self.inner.block(work)
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: SpawnLocal, C: Channels> SpawnLocal for Rechanneled<B, C> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.inner.spawn_local(task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.inner.offer_local(task)
    }
}

impl<B: Threading, C: Channels> Threading for Rechanneled<B, C> {
    type Flavor = B::Flavor;
}

impl<B: Spawn, C: Channels> Spawn for Rechanneled<B, C> {
    fn spawn(&self, task: SendTask) -> Result<(), SendTask> {
        self.inner.spawn(task)
    }

    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send {
        self.inner.offer(task)
    }
}
