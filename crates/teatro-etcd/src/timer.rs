use alloc::boxed::Box;
use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro_silo::Binding;

type Sleeping = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The clock of a silo's binding, for the directory to wait on and read.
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
    pub(crate) fn of<B>(binding: &B) -> Self
    where
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        let sleeper = binding.clone();
        let clock = binding.clone();
        Self {
            sleep: Arc::new(move |limit| Box::pin(sleeper.sleep(limit))),
            now: Arc::new(move || clock.now()),
        }
    }

    pub(crate) fn sleep(&self, limit: Duration) -> impl Future<Output = ()> + Send + use<> {
        (self.sleep)(limit)
    }

    /// The time on the binding's clock.
    pub(crate) fn now(&self) -> Duration {
        (self.now)()
    }

    /// The output of `future`, or `None` if it did not finish within `limit`.
    pub(crate) async fn timeout<T>(
        &self,
        limit: Duration,
        future: impl Future<Output = T>,
    ) -> Option<T> {
        match select(pin!(future), pin!(self.sleep(limit))).await {
            Either::Left((output, _)) => Some(output),
            Either::Right(_) => None,
        }
    }
}
