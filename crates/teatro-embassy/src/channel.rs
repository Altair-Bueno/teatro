use alloc::rc::{Rc, Weak};
use core::cmp;
use core::fmt;
use core::task::{Context, Poll};

use embassy_sync::blocking_mutex::raw::NoopRawMutex;
use embassy_sync::channel::{Channel, TrySendError};
use teatro_silo::{Capacity, Channels};

/// [`Channels`] built on [`embassy_sync::channel::Channel`] with
/// [`NoopRawMutex`]: single-threaded channels whose ends are neither `Send`
/// nor `Sync`, for silos that stay on one executor.
///
/// # Capacity
///
/// Every channel allocates a buffer of `N` slots with it, whatever the
/// capacity asked for, and queues at most:
///
/// - `min(n, N)` values for [`Capacity::Bounded(n)`](Capacity::Bounded),
///   counting the queued values against that limit;
/// - `N` values for [`Capacity::Unbounded`].
///
/// `N` is therefore the largest number of values any queue of the silo
/// holds at once, including those configured as unbounded.
///
/// # Ends
///
/// Embassy channels never close, so senders reach the queue through a
/// shared token holding a weak reference to it: the receiver owns the
/// queue, and dropping it drops every queued value and makes sending fail.
/// When the token's last sender is gone it posts to a second, single-slot
/// channel, which wakes the receiver to end once the queue is empty.
#[derive(Clone, Copy)]
pub struct EmbassyChannels<const N: usize>;

impl<const N: usize> fmt::Debug for EmbassyChannels<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbassyChannels")
            .field("capacity", &N)
            .finish()
    }
}

struct Queue<T, const N: usize> {
    values: Channel<NoopRawMutex, T, N>,
    closed: Channel<NoopRawMutex, (), 1>,
    limit: usize,
}

impl<T, const N: usize> Queue<T, N> {
    fn room(&self) -> usize {
        self.limit.saturating_sub(self.values.len())
    }
}

struct Senders<T, const N: usize>(Weak<Queue<T, N>>);

impl<T, const N: usize> Drop for Senders<T, N> {
    fn drop(&mut self) {
        if let Some(queue) = self.0.upgrade() {
            let _already_closed = queue.closed.try_send(());
        }
    }
}

/// Sending half of an [`EmbassyChannels`] channel.
pub struct EmbassySender<T, const N: usize>(Rc<Senders<T, N>>);

/// Receiving half of an [`EmbassyChannels`] channel.
pub struct EmbassyReceiver<T, const N: usize> {
    queue: Rc<Queue<T, N>>,
    senders: Weak<Senders<T, N>>,
}

impl<T, const N: usize> fmt::Debug for EmbassySender<T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmbassySender")
    }
}

impl<T, const N: usize> fmt::Debug for EmbassyReceiver<T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmbassyReceiver")
    }
}

impl<T, const N: usize> Clone for EmbassySender<T, N> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<const N: usize> Channels for EmbassyChannels<N> {
    type Sender<T: 'static> = EmbassySender<T, N>;
    type Receiver<T: 'static> = EmbassyReceiver<T, N>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        let limit = match capacity {
            Capacity::Bounded(n) => cmp::min(n.get(), N),
            Capacity::Unbounded => N,
        };
        let queue = Rc::new(Queue {
            values: Channel::new(),
            closed: Channel::new(),
            limit,
        });
        let senders = Rc::new(Senders(Rc::downgrade(&queue)));
        let receiver = EmbassyReceiver {
            queue,
            senders: Rc::downgrade(&senders),
        };
        (EmbassySender(senders), receiver)
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        match sender.0.0.upgrade() {
            Some(queue) if queue.room() > 0 => queue
                .values
                .try_send(value)
                .map_err(|TrySendError::Full(value)| value),
            Some(_) | None => Err(value),
        }
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        sender.0.0.upgrade().map(|queue| queue.room())
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        receiver.queue.values.try_receive().ok()
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        let queue = &receiver.queue;
        if let Poll::Ready(value) = queue.values.poll_receive(cx) {
            return Poll::Ready(Some(value));
        }
        if receiver.senders.strong_count() == 0 || queue.closed.poll_receive(cx).is_ready() {
            return Poll::Ready(queue.values.try_receive().ok());
        }
        Poll::Pending
    }
}
