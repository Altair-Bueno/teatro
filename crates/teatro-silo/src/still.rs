//! A silo's binding for unit tests that take a grain's turns by hand.

use core::future::Future;
use core::future::Pending;
use core::future::pending;
use core::future::ready;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use tokio::sync::mpsc;

use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::CountedLocal;

/// Channels over tokio's, which need no runtime.
pub(crate) struct Wires;

async fn reserve<T>(sender: &mpsc::Sender<T>) -> Option<mpsc::Permit<'_, T>> {
    sender.reserve().await.ok()
}

impl Channels for Wires {
    type Sender<T: 'static> = mpsc::Sender<T>;
    type Receiver<T: 'static> = mpsc::Receiver<T>;
    type Permit<'a, T: 'static> = mpsc::Permit<'a, T>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        mpsc::channel(capacity.limit().unwrap_or(1 << 16))
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        sender.try_send(value).map_err(|error| match error {
            mpsc::error::TrySendError::Full(value) | mpsc::error::TrySendError::Closed(value) => {
                value
            }
        })
    }

    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> {
        reserve(sender)
    }

    fn try_reserve<T: 'static>(sender: &Self::Sender<T>) -> Option<Self::Permit<'_, T>> {
        sender.try_reserve().ok()
    }

    fn send<T: 'static>(permit: Self::Permit<'_, T>, value: T) {
        permit.send(value);
    }

    fn close<T: 'static>(receiver: &mut Self::Receiver<T>) {
        receiver.close();
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        (!sender.is_closed()).then(|| sender.capacity())
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        receiver.try_recv().ok()
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        receiver.poll_recv(cx)
    }
}

/// A binding whose clock stands still at an instant.
pub(crate) struct Still(pub(crate) Duration);

impl Binding for Still {
    type Handles = CountedLocal;
    type Channels = Wires;
    type Sleep = Pending<()>;

    fn now(&self) -> Duration {
        self.0
    }

    fn sleep(&self, _: Duration) -> Pending<()> {
        pending()
    }

    /// It runs no tasks.
    fn end(&self) -> impl Future<Output = ()> {
        ready(())
    }
}
