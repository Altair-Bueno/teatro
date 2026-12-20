use alloc::boxed::Box;
use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::time::Duration;

use teatro_silo::Binding;

type Sleeping = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The clock of a silo's binding, for the directory to wait on.
#[derive(Clone)]
pub(crate) struct Timer {
    sleep: Arc<dyn Fn(Duration) -> Sleeping + Send + Sync>,
    now: Arc<dyn Fn() -> Duration + Send + Sync>,
}

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timer").finish_non_exhaustive()
    }
}

impl Timer {
    pub(crate) fn new<B>(binding: &B) -> Self
    where
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        let waiting = binding.clone();
        let reading = binding.clone();
        Self {
            sleep: Arc::new(move |limit| Box::pin(waiting.sleep(limit))),
            now: Arc::new(move || reading.now()),
        }
    }

    pub(crate) fn now(&self) -> Duration {
        (self.now)()
    }

    pub(crate) fn sleep(&self, limit: Duration) -> impl Future<Output = ()> + Send + use<> {
        (self.sleep)(limit)
    }
}
