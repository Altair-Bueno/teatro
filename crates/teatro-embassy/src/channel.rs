use alloc::rc::Rc;
use alloc::rc::Weak;
use core::cmp;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::task::Context;
use core::task::Poll;

use embassy_sync::blocking_mutex::raw::NoopRawMutex;
use embassy_sync::channel::Channel;
use embassy_sync::channel::TrySendError;
use teatro_silo::Capacity;
use teatro_silo::Channels;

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
/// shared token holding weak references to it and to the receiver's
/// `open` token: the receiver owns the queue, closing drops `open` so that
/// sending fails while queued values are still received, and dropping the
/// receiver drops every queued value. When the token's last sender is gone
/// it posts to a single-slot `closed` channel, which wakes the receiver to
/// end once the queue is empty. Every value taken posts to a single-slot
/// `space` channel, which wakes a sender waiting for room.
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
    space: Channel<NoopRawMutex, (), 1>,
    limit: usize,
}

impl<T, const N: usize> Queue<T, N> {
    fn room(&self) -> usize {
        self.limit.saturating_sub(self.values.len())
    }

    fn took(&self) {
        let _already_signalled = self.space.try_send(());
    }
}

struct Senders<T, const N: usize> {
    queue: Weak<Queue<T, N>>,
    open: Weak<()>,
}

impl<T, const N: usize> Senders<T, N> {
    fn queue(&self) -> Option<Rc<Queue<T, N>>> {
        if self.open.strong_count() == 0 {
            return None;
        }
        self.queue.upgrade()
    }
}

impl<T, const N: usize> Drop for Senders<T, N> {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.upgrade() {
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
    open: Option<Rc<()>>,
}

impl<T, const N: usize> Drop for EmbassyReceiver<T, N> {
    fn drop(&mut self) {
        self.queue.took();
    }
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
    type Permit<'a, T: 'static> = &'a EmbassySender<T, N>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        let limit = match capacity {
            Capacity::Bounded(n) => cmp::min(n.get(), N),
            Capacity::Unbounded => N,
        };
        let queue = Rc::new(Queue {
            values: Channel::new(),
            closed: Channel::new(),
            space: Channel::new(),
            limit,
        });
        let open = Rc::new(());
        let senders = Rc::new(Senders {
            queue: Rc::downgrade(&queue),
            open: Rc::downgrade(&open),
        });
        let receiver = EmbassyReceiver {
            queue,
            senders: Rc::downgrade(&senders),
            open: Some(open),
        };
        (EmbassySender(senders), receiver)
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        match sender.0.queue() {
            Some(queue) if queue.room() > 0 => queue
                .values
                .try_send(value)
                .map_err(|TrySendError::Full(value)| value),
            Some(_) | None => Err(value),
        }
    }

    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> {
        poll_fn(move |cx| {
            loop {
                let Some(queue) = sender.0.queue() else {
                    return Poll::Ready(None);
                };
                if queue.room() > 0 {
                    return Poll::Ready(Some(sender));
                }
                if queue.space.poll_receive(cx).is_pending() {
                    return Poll::Pending;
                }
            }
        })
    }

    fn send<T: 'static>(permit: Self::Permit<'_, T>, value: T) {
        let _closed_meanwhile = Self::try_send(permit, value);
    }

    fn close<T: 'static>(receiver: &mut Self::Receiver<T>) {
        receiver.open = None;
        receiver.queue.took();
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        sender.0.queue().map(|queue| queue.room())
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        let value = receiver.queue.values.try_receive().ok();
        if value.is_some() {
            receiver.queue.took();
        }
        value
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        let queue = &receiver.queue;
        if let Poll::Ready(value) = queue.values.poll_receive(cx) {
            queue.took();
            return Poll::Ready(Some(value));
        }
        let ended = receiver.open.is_none()
            || receiver.senders.strong_count() == 0
            || queue.closed.poll_receive(cx).is_ready();
        if ended {
            return Poll::Ready(Self::try_recv(receiver));
        }
        Poll::Pending
    }
}
