use core::fmt;
use core::task::{Context, Poll};

use teatro_silo::{Capacity, Channels};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

/// [`Channels`] over tokio's multi-producer, single-consumer channels:
/// [`mpsc::channel`] when bounded and [`mpsc::unbounded_channel`] otherwise.
///
/// Tokio caps bounded channels at [`MAX_BOUNDED`]; larger capacities are
/// clamped to it.
pub struct TokioChannels(());

/// The largest capacity of a bounded tokio channel: the permit limit of
/// tokio's semaphore, `usize::MAX >> 3`, above which `mpsc::channel`
/// panics.
pub const MAX_BOUNDED: usize = usize::MAX >> 3;

impl fmt::Debug for TokioChannels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TokioChannels")
    }
}

/// Sending half of a [`TokioChannels`] channel.
pub enum TokioSender<T> {
    /// Of a bounded channel.
    Bounded(mpsc::Sender<T>),
    /// Of an unbounded channel.
    Unbounded(UnboundedSender<T>),
}

impl<T> Clone for TokioSender<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Bounded(sender) => Self::Bounded(sender.clone()),
            Self::Unbounded(sender) => Self::Unbounded(sender.clone()),
        }
    }
}

impl<T> fmt::Debug for TokioSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bounded(sender) => f.debug_tuple("Bounded").field(sender).finish(),
            Self::Unbounded(sender) => f.debug_tuple("Unbounded").field(sender).finish(),
        }
    }
}

/// Receiving half of a [`TokioChannels`] channel.
pub enum TokioReceiver<T> {
    /// Of a bounded channel.
    Bounded(mpsc::Receiver<T>),
    /// Of an unbounded channel.
    Unbounded(UnboundedReceiver<T>),
}

impl<T> fmt::Debug for TokioReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bounded(receiver) => f.debug_tuple("Bounded").field(receiver).finish(),
            Self::Unbounded(receiver) => f.debug_tuple("Unbounded").field(receiver).finish(),
        }
    }
}

impl Channels for TokioChannels {
    type Sender<T: 'static> = TokioSender<T>;
    type Receiver<T: 'static> = TokioReceiver<T>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        match capacity {
            Capacity::Bounded(capacity) => {
                let (sender, receiver) = mpsc::channel(capacity.get().min(MAX_BOUNDED));
                (
                    TokioSender::Bounded(sender),
                    TokioReceiver::Bounded(receiver),
                )
            }
            Capacity::Unbounded => {
                let (sender, receiver) = mpsc::unbounded_channel();
                (
                    TokioSender::Unbounded(sender),
                    TokioReceiver::Unbounded(receiver),
                )
            }
        }
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        match sender {
            TokioSender::Bounded(sender) => sender.try_send(value).map_err(|error| match error {
                mpsc::error::TrySendError::Full(value)
                | mpsc::error::TrySendError::Closed(value) => value,
            }),
            TokioSender::Unbounded(sender) => sender.send(value).map_err(|returned| returned.0),
        }
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        match sender {
            TokioSender::Bounded(sender) => (!sender.is_closed()).then(|| sender.capacity()),
            TokioSender::Unbounded(sender) => (!sender.is_closed()).then_some(usize::MAX),
        }
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        match receiver {
            TokioReceiver::Bounded(receiver) => receiver.try_recv().ok(),
            TokioReceiver::Unbounded(receiver) => receiver.try_recv().ok(),
        }
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        match receiver {
            TokioReceiver::Bounded(receiver) => receiver.poll_recv(cx),
            TokioReceiver::Unbounded(receiver) => receiver.poll_recv(cx),
        }
    }
}
