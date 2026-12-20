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

/// The clock the directory waits on: tokio's until
/// [`on`](crate::EtcdDirectory::on) hands it the binding's.
#[derive(Clone)]
pub(crate) struct Timer(Arc<dyn Fn(Duration) -> Sleeping + Send + Sync>);

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timer").finish_non_exhaustive()
    }
}

impl Timer {
    pub(crate) fn tokio() -> Self {
        Self(Arc::new(|limit| Box::pin(tokio::time::sleep(limit))))
    }

    pub(crate) fn of<B>(binding: &B) -> Self
    where
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        let binding = binding.clone();
        Self(Arc::new(move |limit| Box::pin(binding.sleep(limit))))
    }

    pub(crate) fn sleep(&self, limit: Duration) -> impl Future<Output = ()> + Send + use<> {
        (self.0)(limit)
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
