use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;

use futures_util::Stream as _;
use teatro_silo::SendChannels;

use super::Backend;
use super::Emulated;

/// The queues of the `async-channel` crate.
#[derive(Debug)]
pub struct AsyncChannel(());

impl Backend for AsyncChannel {
    type Tx<T: 'static> = async_channel::Sender<T>;
    type Rx<T: 'static> = async_channel::Receiver<T>;
    type Poller<T: 'static> = Pin<Box<async_channel::Receiver<T>>>;

    fn bounded<T: 'static>(capacity: usize) -> (Self::Tx<T>, Self::Rx<T>) {
        async_channel::bounded(capacity)
    }

    fn unbounded<T: 'static>() -> (Self::Tx<T>, Self::Rx<T>) {
        async_channel::unbounded()
    }

    fn poller<T: 'static>(rx: &Self::Rx<T>) -> Self::Poller<T> {
        Box::pin(rx.clone())
    }

    fn try_send<T: 'static>(tx: &Self::Tx<T>, value: T) -> Result<(), T> {
        tx.try_send(value)
            .map_err(async_channel::TrySendError::into_inner)
    }

    fn try_recv<T: 'static>(rx: &Self::Rx<T>) -> Option<T> {
        rx.try_recv().ok()
    }

    fn recv<T: 'static>(rx: &Self::Rx<T>) -> impl Future<Output = Option<T>> {
        let received = rx.recv();
        async move { received.await.ok() }
    }

    fn poll_recv<T: 'static>(
        poller: &mut Self::Poller<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        poller.as_mut().poll_next(cx)
    }

    fn close_tx<T: 'static>(tx: &Self::Tx<T>) {
        tx.close();
    }

    fn close_rx<T: 'static>(rx: &Self::Rx<T>) {
        rx.close();
    }

    fn is_closed<T: 'static>(tx: &Self::Tx<T>) -> bool {
        tx.is_closed()
    }

    fn len<T: 'static>(rx: &Self::Rx<T>) -> usize {
        rx.len()
    }
}

impl SendChannels for Emulated<AsyncChannel> {
    fn reserve_send<T: Send + 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> + Send {
        super::emulated::reserve(sender)
    }
}
