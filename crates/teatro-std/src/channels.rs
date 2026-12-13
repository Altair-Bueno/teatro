use core::fmt;
use core::future::Future;
use core::task::{Context, Poll};

use teatro_silo::{Capacity, Channels, SendChannels};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

/// [`Channels`] over tokio's multi-producer, single-consumer channels:
/// [`mpsc::channel`] when bounded and [`mpsc::unbounded_channel`] otherwise.
///
/// They need no tokio runtime, so they carry messages for any executor and
/// thread. Tokio caps bounded channels at [`MAX_BOUNDED`]; larger
/// capacities are clamped to it.
pub struct StdChannels(());

/// The largest capacity of a bounded tokio channel: the permit limit of
/// tokio's semaphore, `usize::MAX >> 3`, above which `mpsc::channel`
/// panics.
pub const MAX_BOUNDED: usize = usize::MAX >> 3;

impl fmt::Debug for StdChannels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StdChannels")
    }
}

/// Sending half of a [`StdChannels`] channel.
pub enum StdSender<T> {
    /// Of a bounded channel.
    Bounded(mpsc::Sender<T>),
    /// Of an unbounded channel.
    Unbounded(UnboundedSender<T>),
}

impl<T> Clone for StdSender<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Bounded(sender) => Self::Bounded(sender.clone()),
            Self::Unbounded(sender) => Self::Unbounded(sender.clone()),
        }
    }
}

impl<T> fmt::Debug for StdSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bounded(sender) => f.debug_tuple("Bounded").field(sender).finish(),
            Self::Unbounded(sender) => f.debug_tuple("Unbounded").field(sender).finish(),
        }
    }
}

/// Receiving half of a [`StdChannels`] channel.
pub enum StdReceiver<T> {
    /// Of a bounded channel.
    Bounded(mpsc::Receiver<T>),
    /// Of an unbounded channel.
    Unbounded(UnboundedReceiver<T>),
}

impl<T> fmt::Debug for StdReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bounded(receiver) => f.debug_tuple("Bounded").field(receiver).finish(),
            Self::Unbounded(receiver) => f.debug_tuple("Unbounded").field(receiver).finish(),
        }
    }
}

/// Room reserved in a [`StdChannels`] channel.
pub enum StdPermit<'a, T> {
    /// In a bounded channel.
    Bounded(mpsc::Permit<'a, T>),
    /// In an unbounded channel, which always has room.
    Unbounded(&'a UnboundedSender<T>),
}

impl<T> fmt::Debug for StdPermit<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bounded(_) => f.write_str("Bounded"),
            Self::Unbounded(_) => f.write_str("Unbounded"),
        }
    }
}

async fn reserve<T>(sender: &StdSender<T>) -> Option<StdPermit<'_, T>> {
    match sender {
        StdSender::Bounded(sender) => sender.reserve().await.ok().map(StdPermit::Bounded),
        StdSender::Unbounded(sender) => {
            (!sender.is_closed()).then_some(StdPermit::Unbounded(sender))
        }
    }
}

impl Channels for StdChannels {
    type Sender<T: 'static> = StdSender<T>;
    type Receiver<T: 'static> = StdReceiver<T>;
    type Permit<'a, T: 'static> = StdPermit<'a, T>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        match capacity {
            Capacity::Bounded(capacity) => {
                let (sender, receiver) = mpsc::channel(capacity.get().min(MAX_BOUNDED));
                (StdSender::Bounded(sender), StdReceiver::Bounded(receiver))
            }
            Capacity::Unbounded => {
                let (sender, receiver) = mpsc::unbounded_channel();
                (
                    StdSender::Unbounded(sender),
                    StdReceiver::Unbounded(receiver),
                )
            }
        }
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        match sender {
            StdSender::Bounded(sender) => sender.try_send(value).map_err(|error| match error {
                mpsc::error::TrySendError::Full(value)
                | mpsc::error::TrySendError::Closed(value) => value,
            }),
            StdSender::Unbounded(sender) => sender.send(value).map_err(|returned| returned.0),
        }
    }

    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> {
        reserve(sender)
    }

    fn send<T: 'static>(permit: Self::Permit<'_, T>, value: T) {
        match permit {
            StdPermit::Bounded(permit) => permit.send(value),
            StdPermit::Unbounded(sender) => {
                let _closed_meanwhile = sender.send(value);
            }
        }
    }

    fn close<T: 'static>(receiver: &mut Self::Receiver<T>) {
        match receiver {
            StdReceiver::Bounded(receiver) => receiver.close(),
            StdReceiver::Unbounded(receiver) => receiver.close(),
        }
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        match sender {
            StdSender::Bounded(sender) => (!sender.is_closed()).then(|| sender.capacity()),
            StdSender::Unbounded(sender) => (!sender.is_closed()).then_some(usize::MAX),
        }
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        match receiver {
            StdReceiver::Bounded(receiver) => receiver.try_recv().ok(),
            StdReceiver::Unbounded(receiver) => receiver.try_recv().ok(),
        }
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        match receiver {
            StdReceiver::Bounded(receiver) => receiver.poll_recv(cx),
            StdReceiver::Unbounded(receiver) => receiver.poll_recv(cx),
        }
    }
}

impl SendChannels for StdChannels {
    fn reserve_send<T: Send + 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> + Send {
        reserve(sender)
    }
}
