use core::future::Future;
use core::task::Context;
use core::task::Poll;

use derive_where::derive_where;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::SendChannels;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Permit;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;

/// [`Channels`] over tokio's bounded multi-producer, single-consumer
/// channels.
///
/// They need no tokio runtime, so they carry messages for any executor and
/// thread. Every channel is bounded, so that every reservation holds a real
/// permit: [`Capacity::Unbounded`] is a channel of [`MAX_BOUNDED`] values,
/// as are larger bounded capacities, which tokio cannot represent. Tokio
/// allocates a channel's slots as values arrive, so a large capacity costs
/// nothing until it is used.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct TokioChannels(());

/// The largest capacity of a tokio channel: the permit limit of tokio's
/// semaphore, `usize::MAX >> 3`, above which `mpsc::channel` panics.
pub const MAX_BOUNDED: usize = usize::MAX >> 3;

async fn reserve<T>(sender: &Sender<T>) -> Option<Permit<'_, T>> {
    sender.reserve().await.ok()
}

impl Channels for TokioChannels {
    type Sender<T: 'static> = Sender<T>;
    type Receiver<T: 'static> = Receiver<T>;
    type Permit<'a, T: 'static> = Permit<'a, T>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        let capacity = match capacity {
            Capacity::Bounded(capacity) => capacity.get().min(MAX_BOUNDED),
            Capacity::Unbounded => MAX_BOUNDED,
        };
        mpsc::channel(capacity)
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

impl SendChannels for TokioChannels {
    fn reserve_send<T: Send + 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> + Send {
        reserve(sender)
    }
}
